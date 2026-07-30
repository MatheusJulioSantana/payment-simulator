// cmd/worker — payment processing worker.
// Consome jobs do RabbitMQ, roda antifraud, simula adquirente, persiste via Postgres.
// Pode ser escalado horizontalmente: N réplicas consomem mensagens independentes.
//
// Config via env:
//
//	DATABASE_URL    postgres://payments:payments@postgres:5432/payments?sslmode=disable
//	RABBITMQ_URL    amqp://guest:guest@rabbitmq:5672/
//	FAILURE_MODE    random|always|never|flaky  (default: random)
//	MAX_ATTEMPTS    3 (default)
//	PREFETCH_COUNT  5 (default)
//	ACQUIRER_LATENCY_MS       fixed acquirer latency in milliseconds
//	ACQUIRER_LATENCY_MIN_MS   200 (default)
//	ACQUIRER_LATENCY_MAX_MS   500 (default)
package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/payment-simulator/internal/antifraud"
	"github.com/payment-simulator/internal/broker"
	"github.com/payment-simulator/internal/db"
	"github.com/payment-simulator/internal/payment"
)

type failureMode int

const (
	modeRandom failureMode = iota
	modeAlways
	modeNever
	modeFlaky
)

var (
	maxAttempts = 3
	prefetch    = 5
	mode        = modeRandom
	latency     = acquirerLatencyConfig{
		Min: 200 * time.Millisecond,
		Max: 500 * time.Millisecond,
	}
	fraudEngine = antifraud.NewEngine()
)

type acquirerLatencyConfig struct {
	Min time.Duration
	Max time.Duration
}

func main() {
	ctx := context.Background()

	dbURL := getEnv("DATABASE_URL", "postgres://payments:payments@localhost:5432/payments?sslmode=disable")
	rabbitURL := getEnv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
	maxAttempts = mustGetPositiveIntEnv("MAX_ATTEMPTS", 3)
	prefetch = mustGetPositiveIntEnv("PREFETCH_COUNT", 5)
	latency = mustLoadAcquirerLatency()

	switch getEnv("FAILURE_MODE", "random") {
	case "always":
		mode = modeAlways
	case "never":
		mode = modeNever
	case "flaky":
		mode = modeFlaky
	}

	log.Printf("[worker] failure_mode=%s max_attempts=%d prefetch=%d acquirer_latency=%s",
		getEnv("FAILURE_MODE", "random"), maxAttempts, prefetch, latency)

	pool, err := db.Connect(ctx, dbURL)
	if err != nil {
		log.Fatalf("[worker] postgres: %v", err)
	}
	defer pool.Close()

	// Retry RabbitMQ — pode não estar pronto no startup do container
	var b *broker.Broker
	for i := 0; i < 10; i++ {
		b, err = broker.Connect(rabbitURL)
		if err == nil {
			break
		}
		log.Printf("[worker] rabbitmq retry %d/10: %v", i+1, err)
		time.Sleep(2 * time.Second)
	}
	if b == nil {
		log.Fatalf("[worker] rabbitmq: falhou após 10 tentativas")
	}
	defer b.Close()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-quit
		log.Println("[worker] shutdown...")
		b.Close()
		os.Exit(0)
	}()

	log.Println("[worker] consumindo payments.process...")
	err = b.Consume(broker.QueueMain, prefetch, func(job broker.PaymentJob) bool {
		return processJob(context.Background(), pool, b, job)
	})
	log.Fatalf("[worker] consumer parou: %v", err)
}

// processJob é o pipeline completo de processamento de uma mensagem.
// Retorna true para ACK, false para NACK (vai pra DLQ via dead-letter config).
func processJob(ctx context.Context, pool *db.Pool, b *broker.Broker, job broker.PaymentJob) bool {
	log.Printf("[worker] job tx=%s attempt=%d", job.TransactionID[:8], job.Attempt)

	tx, err := pool.GetTransactionByID(ctx, job.TransactionID)
	if err != nil {
		log.Printf("[worker] tx não encontrada: %v — ACK (descarta)", err)
		return true
	}

	// Move para processing (fora da Tx atômica: é um estado intermediário,
	// não financeiro — se falhar aqui é aceitável, o retry vai corrigir)
	if err := pool.UpdateTransactionStatus(ctx, tx.ID, payment.StatusProcessing, "", job.Attempt-1); err != nil {
		log.Printf("[worker] erro ao mover para processing: %v — NACK", err)
		return false
	}
	_ = pool.InsertTimelineEvent(ctx, tx.ID, tx.Status, payment.StatusProcessing,
		fmt.Sprintf("attempt %d", job.Attempt))

	// ── Antifraud ─────────────────────────────────────────────────────────────
	decision := fraudEngine.Evaluate(tx)
	if !decision.Approved {
		// FailAndRecord é atômico: status=failed + timeline em uma Tx
		_ = pool.FailAndRecord(ctx, tx.ID, "fraud: "+decision.Reason, job.Attempt)
		log.Printf("[worker] FRAUD tx=%s score=%d reason=%s", tx.ID[:8], decision.Score, decision.Reason)
		return true // ACK — falha terminal, não retenta
	}

	// ── Simula latência do adquirente ─────────────────────────────────────────
	sleepAcquirerLatency()

	// ── Simula resposta do adquirente ─────────────────────────────────────────
	failed, reason := simulateAcquirer(job.Attempt)

	if !failed {
		// ── SUCESSO: AuthorizeAndRecord é a operação crítica ──────────────────
		// Uma única transação Postgres garante que status=authorized e as
		// duas ledger entries (debit + credit) são gravadas juntas ou não.
		// O reconcile nunca verá authorized sem ledger entries.
		err := pool.AuthorizeAndRecord(ctx, tx.ID, tx.MerchantID, tx.Currency, tx.Amount, job.Attempt)
		if err != nil {
			log.Printf("[worker] ERRO AuthorizeAndRecord tx=%s: %v — NACK", tx.ID[:8], err)
			return false
		}
		log.Printf("[worker] AUTHORIZED tx=%s amount=%.2f BRL attempt=%d",
			tx.ID[:8], float64(tx.Amount)/100.0, job.Attempt)

		// Settlement assíncrono (simula batch de fim do dia)
		// Não precisa de Tx atômica com ledger: o settlement não move dinheiro,
		// apenas confirma que o dinheiro já alocado foi liquidado.
		go func() {
			time.Sleep(5 * time.Second)
			bgCtx := context.Background()
			settled, err := pool.SettleAndRecord(bgCtx, tx.ID, job.Attempt)
			if err != nil {
				log.Printf("[worker] SETTLEMENT ERROR tx=%s: %v", tx.ID[:8], err)
				return
			}
			if settled {
				log.Printf("[worker] SETTLED tx=%s", tx.ID[:8])
				return
			}
			log.Printf("[worker] settlement skipped tx=%s status changed before batch", tx.ID[:8])
		}()

		return true
	}

	// ── FALHA: FailAndRecord atômico ──────────────────────────────────────────
	if err := pool.FailAndRecord(ctx, tx.ID, reason, job.Attempt); err != nil {
		log.Printf("[worker] ERRO FailAndRecord tx=%s: %v — NACK", tx.ID[:8], err)
		return false
	}

	if job.Attempt >= maxAttempts {
		log.Printf("[worker] EXAUSTO tx=%s após %d tentativas → DLQ", tx.ID[:8], job.Attempt)
		return false // NACK sem requeue → dead-letter exchange → payments.dlq
	}

	// Recoloca na fila com backoff exponencial: 1s, 2s, 4s...
	backoff := time.Duration(1<<uint(job.Attempt)) * time.Second
	log.Printf("[worker] RETRY tx=%s attempt=%d→%d backoff=%v reason=%s",
		tx.ID[:8], job.Attempt, job.Attempt+1, backoff, reason)

	time.Sleep(backoff)

	retryJob := broker.PaymentJob{
		TransactionID:  job.TransactionID,
		Attempt:        job.Attempt + 1,
		IdempotencyKey: job.IdempotencyKey,
		EnqueuedAt:     time.Now(),
	}
	if err := b.Publish(context.Background(), retryJob); err != nil {
		log.Printf("[worker] falha ao republicar retry: %v — NACK original", err)
		return false
	}

	return true
}

func simulateAcquirer(attempt int) (failed bool, reason string) {
	switch mode {
	case modeAlways:
		return true, randomReason()
	case modeNever:
		return false, ""
	case modeFlaky:
		if attempt <= 2 {
			return true, "acquirer_timeout"
		}
		return false, ""
	default:
		if rand.Float64() < 0.25 {
			return true, randomReason()
		}
		return false, ""
	}
}

func randomReason() string {
	reasons := []string{
		"acquirer_timeout", "insufficient_funds", "do_not_honor",
		"card_declined", "network_error", "invalid_account",
	}
	return reasons[rand.Intn(len(reasons))]
}

func sleepAcquirerLatency() {
	time.Sleep(latency.Duration())
}

func (c acquirerLatencyConfig) Duration() time.Duration {
	if c.Max <= c.Min {
		return c.Min
	}
	return c.Min + time.Duration(rand.Int63n(int64(c.Max-c.Min)+1))
}

func (c acquirerLatencyConfig) String() string {
	if c.Min == c.Max {
		return c.Min.String()
	}
	return c.Min.String() + "-" + c.Max.String()
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func mustGetPositiveIntEnv(key string, fallback int) int {
	value := getEnv(key, "")
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		log.Fatalf("[worker] invalid %s=%q: must be a positive integer", key, value)
	}
	return parsed
}

func mustGetNonNegativeIntEnv(key string, fallback int) int {
	value := getEnv(key, "")
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed < 0 {
		log.Fatalf("[worker] invalid %s=%q: must be a non-negative integer", key, value)
	}
	return parsed
}

func mustLoadAcquirerLatency() acquirerLatencyConfig {
	if fixed := getEnv("ACQUIRER_LATENCY_MS", ""); fixed != "" {
		ms := mustGetNonNegativeIntEnv("ACQUIRER_LATENCY_MS", 0)
		d := time.Duration(ms) * time.Millisecond
		return acquirerLatencyConfig{Min: d, Max: d}
	}

	minMS := mustGetNonNegativeIntEnv("ACQUIRER_LATENCY_MIN_MS", 200)
	maxMS := mustGetNonNegativeIntEnv("ACQUIRER_LATENCY_MAX_MS", 500)
	if maxMS < minMS {
		log.Fatalf("[worker] invalid acquirer latency range: max %dms is lower than min %dms", maxMS, minMS)
	}
	return acquirerLatencyConfig{
		Min: time.Duration(minMS) * time.Millisecond,
		Max: time.Duration(maxMS) * time.Millisecond,
	}
}
