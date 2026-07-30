# Payment Flow Simulator

> Interactive backend simulation of payment processing flows, failure handling, and financial consistency.

Built in Go as a portfolio project demonstrating backend engineering concepts common in financial/payment systems — without simulating Visa/Mastercard, but showing the real engineering challenges behind them.

## Stack

| Layer | Tech | Why |
|---|---|---|
| HTTP API | Go + Gin | idiomatic, fast, testable |
| Message queue | RabbitMQ + amqp091-go | persistent jobs, DLQ, backpressure |
| Database | PostgreSQL + pgx/v5 | no ORM, explicit SQL, atomic transactions |
| Worker | Separate Go binary | horizontal scaling, independent lifecycle |
| Infra | Docker Compose | one command to run everything |
| Tests | testcontainers-go | integration tests against real Postgres |

## Quick start

```bash
docker compose up --build
curl http://localhost:8080/health
./scripts/sandbox.sh   # interactive terminal sandbox
```

## API

| Method | Path | Description |
|---|---|---|
| GET | `/health` | health check |
| POST | `/v1/payments` | submit a payment |
| GET | `/v1/payments` | list transactions (latest 50) |
| GET | `/v1/payments/:id` | get transaction + full timeline |
| POST | `/v1/payments/:id/reverse` | reverse an authorized/settled transaction |
| GET | `/v1/reconcile` | reconciliation report |

## Architecture

```
POST /v1/payments
  │
  ├─ idempotency check     (Postgres: ON CONFLICT DO NOTHING)
  ├─ antifraud rules       (sync, pre-queue: blocks before persisting)
  ├─ INSERT transaction
  └─ publish → RabbitMQ (payments exchange → payments.process queue)
                  │
        ┌─────────┴─────────┐
      Worker 1           Worker 2      ← horizontal scaling (replicas: 2)
        │
        ├─ antifraud (defense-in-depth: second check in worker)
        ├─ simulate acquirer latency (configurable; 200–500ms default)
        │
        ├─ SUCCESS → AuthorizeAndRecord (single Postgres Tx):
        │              UPDATE status=authorized
        │              INSERT timeline event
        │              INSERT ledger debit  (customer → escrow)
        │              INSERT ledger credit (escrow → merchant)
        │            → goroutine: settle after 5s
        │
        └─ FAILURE → FailAndRecord (single Postgres Tx):
                       UPDATE status=failed
                       INSERT timeline event
                     │
                     ├─ attempt < max → republish with exponential backoff (1s, 2s, 4s)
                     └─ attempt = max → NACK → payments.dlq (dead letter queue)
```

## Transaction state machine

```
created ──→ processing ──→ authorized ──→ settled
                │    ↖          │
                │     └─ failed ┘ (retry: back to processing)
                │          │
                │          └─ (max retries) → DLQ
                └──→ authorized ──→ reversed
```

Only legal transitions are accepted. Attempting an invalid transition (e.g. `created → authorized`) returns an error and leaves the record unchanged.

## Key engineering concepts

### Atomicity: the financial critical path

The core problem in payment systems: if the process crashes between step 1 and step 2 of a multi-step write, you get inconsistent data.

```
// WITHOUT a DB transaction (broken):
UpdateStatus(authorized)   // ← crash here = authorized with no ledger entry
InsertLedger(debit)
InsertLedger(credit)       // ← or crash here = debit without credit
```

**Solution: `DBTX` interface + `WithTx`**

`DBTX` is an interface satisfied by both `*pgxpool.Pool` and `pgx.Tx`. Internal query functions accept `DBTX` — they work inside or outside a transaction without code duplication. `WithTx` wraps `BEGIN`/`COMMIT`/`ROLLBACK`; callers pass a function and never see transaction primitives.

```go
// AuthorizeAndRecord — all four writes in one Postgres transaction:
func (p *Pool) AuthorizeAndRecord(ctx, txID, merchantID, currency string, amount int64, retryCount int) error {
    return p.WithTx(ctx, func(q DBTX) error {
        updateTransactionStatus(ctx, q, txID, StatusAuthorized, ...)
        insertTimelineEvent(ctx, q, txID, Processing, Authorized, ...)
        insertLedgerEntry(ctx, q, txID, "debit",  ...) // customer → escrow
        insertLedgerEntry(ctx, q, txID, "credit", ...) // escrow → merchant
        return nil // → COMMIT: all four or none
    })
}
```

If any step fails, `defer tx.Rollback()` undoes everything. The reconciliation report will always show `delta_cents = 0` in a healthy system.

### Idempotency

Every payment submission requires an `idempotency_key`. The key is stored in Postgres with `ON CONFLICT DO NOTHING`. If a duplicate request arrives (network retry, client bug), the existing transaction is returned with `"idempotent": true` — no double charge.

### RabbitMQ topology

```
Exchange: payments (direct)
  │
  ├─ routing_key: payment.created → payments.process (main queue)
  │     x-dead-letter-exchange: payments
  │     x-dead-letter-routing-key: dlq
  │
  └─ routing_key: dlq            → payments.dlq (dead letter queue)
```

Messages that exhaust retries are NACK'd without requeue. The dead-letter config on the main queue routes them automatically to `payments.dlq`. No manual DLQ logic in the worker.

### Double-entry ledger

Every authorized payment creates exactly two ledger entries:
- `debit`: `customer:{txID}` → `escrow:holding`
- `credit`: `escrow:holding` → `merchant:{merchantID}`

Reversals add a third entry (`reversal`). The reconciliation query compares `SUM(transactions.amount WHERE authorized OR settled)` against `SUM(ledger_entries.amount WHERE type='credit')`. In a healthy system, `delta_cents` is always 0.

### Failure modes (FAILURE_MODE env var)

| Mode | Behavior | Use case |
|---|---|---|
| `random` | ~25% failure rate | default, realistic |
| `always` | every attempt fails | test DLQ exhaustion |
| `never` | always succeeds | test happy path |
| `flaky` | fails attempts 1–2, succeeds on 3rd | test retry + backoff |

### Worker tuning env vars

| Var | Default | Description |
|---|---:|---|
| `MAX_ATTEMPTS` | `3` | max acquirer attempts before DLQ |
| `PREFETCH_COUNT` | `5` | unacked RabbitMQ messages held by each worker |
| `ACQUIRER_LATENCY_MS` | unset | fixed simulated acquirer latency; overrides min/max |
| `ACQUIRER_LATENCY_MIN_MS` | `200` | minimum randomized acquirer latency |
| `ACQUIRER_LATENCY_MAX_MS` | `500` | maximum randomized acquirer latency |

To observe backpressure, increase latency and watch queue depth in RabbitMQ:

```bash
ACQUIRER_LATENCY_MS=2000 docker compose up --build
```

## Running tests

```bash
# Unit tests (no Docker needed — state machine + antifraud rules)
go test ./internal/payment/... ./internal/antifraud/... -v

# Integration tests (requires Docker — real Postgres via testcontainers)
go test ./internal/db/... -v -count=1

# All tests with race detector
go test ./... -race -count=1

# CI with external Postgres (no Docker-in-Docker needed)
DATABASE_URL=postgres://payments:payments@localhost:5432/payments_test?sslmode=disable \
  go test ./internal/db/... -v -count=1
```

### Test strategy

| Layer | Type | What it proves |
|---|---|---|
| `internal/payment` | unit | state machine: legal transitions, illegal transitions, timeline immutability |
| `internal/antifraud` | unit | each rule in isolation + engine scoring + determinism |
| `internal/db` | integration | `AuthorizeAndRecord` atomicity, reconcile invariant, idempotency dedup |

Integration tests share one Postgres container per package (`TestMain`) and call `TruncateAll` between tests for isolation. If `DATABASE_URL` is set, the container is skipped — clean CI integration.

## Project structure

```
cmd/
  api/        HTTP server (Gin) — validates, persists, publishes to RabbitMQ
  worker/     RabbitMQ consumer — processes payments, writes to Postgres

internal/
  payment/    domain: Transaction entity, state machine, status types
  antifraud/  rule engine: HighValueRule, SuspiciousCardRule, MerchantVelocityRule
  db/         Postgres queries (pgx/v5), WithTx, AuthorizeAndRecord, Reconcile
  broker/     RabbitMQ publish/consume, topology declaration
  api/
    handler/  Gin HTTP handlers
    middleware/ logger, request ID
  testhelper/ shared test utilities: Postgres container, TruncateAll

migrations/
  001_initial_schema.sql   tables, indexes, updated_at trigger

scripts/
  sandbox.sh   interactive bash sandbox (curl wrapper with colored output)
```

## Curl examples

```bash
# Submit payment
curl -s -X POST http://localhost:8080/v1/payments \
  -H "Content-Type: application/json" \
  -d '{"idempotency_key":"order-001","amount":4999,"merchant_id":"ACME","card_last_four":"4242"}' | jq

# Same key again → idempotent: true, no double charge
curl -s -X POST http://localhost:8080/v1/payments \
  -H "Content-Type: application/json" \
  -d '{"idempotency_key":"order-001","amount":4999,"merchant_id":"ACME","card_last_four":"4242"}' | jq

# Antifraud: blocked card → 422
curl -s -X POST http://localhost:8080/v1/payments \
  -H "Content-Type: application/json" \
  -d '{"idempotency_key":"fraud-001","amount":1000,"merchant_id":"ACME","card_last_four":"0000"}' | jq

# Antifraud: high value (> R$1000) → 422
curl -s -X POST http://localhost:8080/v1/payments \
  -H "Content-Type: application/json" \
  -d '{"idempotency_key":"fraud-002","amount":200000,"merchant_id":"ACME","card_last_four":"4242"}' | jq

# Get transaction + full timeline
curl -s http://localhost:8080/v1/payments/<id> | jq

# Reverse
curl -s -X POST http://localhost:8080/v1/payments/<id>/reverse | jq

# Reconciliation report
curl -s http://localhost:8080/v1/reconcile | jq
```

## RabbitMQ management UI

http://localhost:15672 (guest / guest)

Watch `payments.process` queue depth grow under load, and `payments.dlq` accumulate when `FAILURE_MODE=always`.

## Roadmap

- [ ] **Queue persistence across restarts** — jobs waiting for retry in memory are lost if the worker dies. Options: use RabbitMQ's durable queues with visibility timeout, or implement a Postgres-backed outbox pattern.
- [ ] **Distributed circuit breaker** — each worker instance holds its own in-memory circuit breaker. With 3 replicas, each needs to independently discover that the acquirer is down. Redis would let them share state.
- [x] **Acquirer latency simulation** — configurable slow responses (e.g. `ACQUIRER_LATENCY_MS=2000`) to observe worker pool backpressure: how many workers block, when the queue starts backing up, and how prefetch count affects throughput.
- [ ] **Prometheus metrics** — expose `payments_submitted_total`, `payments_authorized_total`, `payments_failed_total`, `processing_latency_histogram` at `/metrics`.
- [ ] **Redis idempotency store** — lower latency than Postgres for the hot path; TTL-based eviction instead of manual cleanup.
- [ ] **`go test -race` in CI** — GitHub Actions workflow running unit + integration tests with race detector.
- [ ] **Webhook delivery** — notify merchants on `authorized`, `settled`, `reversed` with retry and signature verification.
