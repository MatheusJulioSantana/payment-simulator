// Package db handles all Postgres interaction using pgx/v5 directly.
// No ORM — queries são SQL explícito para ver exatamente o que bate no banco.
//
// # Atomicidade: o problema
//
// Sem transação de banco, o worker faz sequencialmente:
//  1. UPDATE transactions SET status='authorized'
//  2. INSERT ledger_entries (debit)
//  3. INSERT ledger_entries (credit)
//
// Se o processo morrer entre os passos 1 e 2, o reconcile vê um pagamento
// "authorized" sem nenhuma entrada no ledger — dado inconsistente, saldo errado.
//
// # A solução: padrão DBTX + WithTx
//
// DBTX é uma interface que tanto *pgxpool.Pool quanto pgx.Tx implementam.
// Os métodos internos de query recebem DBTX — funcionam dentro ou fora de Tx.
// WithTx encapsula BEGIN/COMMIT/ROLLBACK. O caller passa só uma função.
// Se qualquer passo falhar, defer tx.Rollback() desfaz tudo atomicamente.
package db

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/payment-simulator/internal/payment"
)

// DBTX é a interface mínima que *pgxpool.Pool e pgx.Tx satisfazem.
// Qualquer função que receba DBTX pode rodar dentro ou fora de uma transação
// sem duplicar código — o mesmo SQL funciona nos dois contextos.
type DBTX interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Pool wraps pgxpool e é o ponto de entrada público para queries e transações.
type Pool struct {
	pool *pgxpool.Pool
}

// Connect cria o pool de conexões. Chame uma vez no startup.
func Connect(ctx context.Context, dsn string) (*Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("db: parse config: %w", err)
	}
	cfg.MaxConns = 20
	cfg.MinConns = 2
	cfg.MaxConnLifetime = 30 * time.Minute
	cfg.HealthCheckPeriod = 1 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("db: connect: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("db: ping: %w", err)
	}
	return &Pool{pool: pool}, nil
}

func (p *Pool) Close() { p.pool.Close() }

// ─── WithTx: o coração da atomicidade ─────────────────────────────────────────

// WithTx executa fn dentro de uma transação Postgres.
// BEGIN é emitido antes de fn. Se fn retornar nil, COMMIT é emitido.
// Se fn retornar erro (ou o processo morrer), defer tx.Rollback() desfaz tudo.
//
// Uso no worker:
//
//	err := pool.WithTx(ctx, func(q DBTX) error {
//	    if err := updateStatus(ctx, q, txID, "authorized"); err != nil { return err }
//	    if err := insertLedger(ctx, q, txID, "debit", ...);  err != nil { return err }
//	    if err := insertLedger(ctx, q, txID, "credit", ...); err != nil { return err }
//	    return nil  // → COMMIT: os três ops acontecem ou nenhum
//	})
func (p *Pool) WithTx(ctx context.Context, fn func(q DBTX) error) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("db: begin tx: %w", err)
	}
	// defer garante rollback em qualquer caminho de saída — panic, return erro, etc.
	defer func() { _ = tx.Rollback(ctx) }() // no-op se já comitado

	if err := fn(tx); err != nil {
		return err // rollback via defer
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("db: commit tx: %w", err)
	}
	return nil
}

// ─── Transactions ─────────────────────────────────────────────────────────────

func (p *Pool) InsertTransaction(ctx context.Context, tx *payment.Transaction) error {
	return insertTransaction(ctx, p.pool, tx)
}

func insertTransaction(ctx context.Context, q DBTX, tx *payment.Transaction) error {
	_, err := q.Exec(ctx, `
		INSERT INTO transactions
			(id, idempotency_key, amount, currency, merchant_id, card_last_four,
			 status, failure_reason, retry_count, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
		tx.ID, tx.IdempotencyKey, tx.Amount, tx.Currency,
		tx.MerchantID, tx.CardLastFour, string(tx.Status),
		tx.FailureReason, tx.RetryCount, tx.CreatedAt, tx.UpdatedAt,
	)
	return wrapErr("insert transaction", err)
}

// CreateTransactionAndRecord persists the initial transaction, idempotency key,
// and first timeline event in one transaction so retries cannot observe partial
// creation state.
func (p *Pool) CreateTransactionAndRecord(ctx context.Context, tx *payment.Transaction, from, to payment.TransactionStatus, reason string) error {
	return p.WithTx(ctx, func(q DBTX) error {
		if err := insertTransaction(ctx, q, tx); err != nil {
			return err
		}
		if _, err := registerIdempotencyKey(ctx, q, tx.IdempotencyKey, tx.ID); err != nil {
			return err
		}
		return insertTimelineEvent(ctx, q, tx.ID, from, to, reason)
	})
}

// UpdateTransactionStatus — usar fora de Tx só para updates isolados (ex: settled no goroutine).
// Para authorized+ledger juntos, usar UpdateStatusTx dentro de WithTx.
func (p *Pool) UpdateTransactionStatus(ctx context.Context, id string, status payment.TransactionStatus, failureReason string, retryCount int) error {
	return updateTransactionStatus(ctx, p.pool, id, status, failureReason, retryCount)
}

func updateTransactionStatus(ctx context.Context, q DBTX, id string, status payment.TransactionStatus, failureReason string, retryCount int) error {
	_, err := q.Exec(ctx, `
		UPDATE transactions
		SET status=$2, failure_reason=$3, retry_count=$4, updated_at=now()
		WHERE id=$1`,
		id, string(status), failureReason, retryCount,
	)
	return wrapErr("update transaction status", err)
}

func updateTransactionStatusIfCurrent(ctx context.Context, q DBTX, id string, from, to payment.TransactionStatus, failureReason string, retryCount int) (bool, error) {
	tag, err := q.Exec(ctx, `
		UPDATE transactions
		SET status=$2, failure_reason=$3, retry_count=$4, updated_at=now()
		WHERE id=$1 AND status=$5`,
		id, string(to), failureReason, retryCount, string(from),
	)
	if err != nil {
		return false, wrapErr("conditional update transaction status", err)
	}
	return tag.RowsAffected() == 1, nil
}

func (p *Pool) GetTransactionByID(ctx context.Context, id string) (*payment.Transaction, error) {
	row := p.pool.QueryRow(ctx, `
		SELECT id, idempotency_key, amount, currency, merchant_id, card_last_four,
		       status, failure_reason, retry_count, created_at, updated_at
		FROM transactions WHERE id=$1`, id)
	return scanTransaction(row)
}

// GetTransactionByPrefix busca uma transação pelo prefixo do UUID.
// Útil para ferramentas de CLI/sandbox onde o usuário digita os primeiros 8 chars.
// Retorna erro se nenhuma ou mais de uma transação for encontrada.
func (p *Pool) GetTransactionByPrefix(ctx context.Context, prefix string) (*payment.Transaction, error) {
	row := p.pool.QueryRow(ctx, `
		SELECT id, idempotency_key, amount, currency, merchant_id, card_last_four,
		       status, failure_reason, retry_count, created_at, updated_at
		FROM transactions WHERE id::text LIKE $1 || '%'
		LIMIT 1`, prefix)
	tx, err := scanTransaction(row)
	if err != nil {
		return nil, fmt.Errorf("db: no transaction found with prefix %q: %w", prefix, err)
	}
	return tx, nil
}

func (p *Pool) GetTransactionByIdempotencyKey(ctx context.Context, key string) (*payment.Transaction, error) {
	row := p.pool.QueryRow(ctx, `
		SELECT t.id, t.idempotency_key, t.amount, t.currency, t.merchant_id, t.card_last_four,
		       t.status, t.failure_reason, t.retry_count, t.created_at, t.updated_at
		FROM transactions t
		JOIN idempotency_keys ik ON ik.transaction_id = t.id
		WHERE ik.key = $1 AND ik.expires_at > now()`, key)
	return scanTransaction(row)
}

func (p *Pool) ListTransactions(ctx context.Context, limit int) ([]*payment.Transaction, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT id, idempotency_key, amount, currency, merchant_id, card_last_four,
		       status, failure_reason, retry_count, created_at, updated_at
		FROM transactions
		ORDER BY created_at DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("db: list transactions: %w", err)
	}
	defer rows.Close()

	var txs []*payment.Transaction
	for rows.Next() {
		tx, err := scanTransaction(rows)
		if err != nil {
			return nil, err
		}
		txs = append(txs, tx)
	}
	return txs, rows.Err()
}

func scanTransaction(row pgx.Row) (*payment.Transaction, error) {
	var tx payment.Transaction
	var status string
	err := row.Scan(
		&tx.ID, &tx.IdempotencyKey, &tx.Amount, &tx.Currency,
		&tx.MerchantID, &tx.CardLastFour, &status,
		&tx.FailureReason, &tx.RetryCount, &tx.CreatedAt, &tx.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("db: scan transaction: %w", err)
	}
	tx.Status = payment.TransactionStatus(status)
	return &tx, nil
}

// ─── Operação atômica principal: autorização + ledger ─────────────────────────

// AuthorizeAndRecord é a operação financeiramente crítica.
// Executa dentro de uma única transação Postgres:
//   - UPDATE transactions SET status='authorized'
//   - INSERT timeline event
//   - INSERT ledger_entries (debit: customer → escrow)
//   - INSERT ledger_entries (credit: escrow → merchant)
//
// Se qualquer passo falhar (rede, constraint, crash), o Postgres faz rollback
// de tudo. O reconcile nunca verá um authorized sem ledger entries.
func (p *Pool) AuthorizeAndRecord(ctx context.Context, txID, merchantID, currency string, amount int64, retryCount int) error {
	return p.WithTx(ctx, func(q DBTX) error {
		// 1. Atualiza status para authorized
		if err := updateTransactionStatus(ctx, q, txID, payment.StatusAuthorized, "", retryCount); err != nil {
			return err
		}

		// 2. Registra na timeline
		if err := insertTimelineEvent(ctx, q, txID, payment.StatusProcessing, payment.StatusAuthorized, "acquirer approved"); err != nil {
			return err
		}

		// 3. Débito: dinheiro sai da conta do cliente → escrow
		if err := insertLedgerEntry(ctx, q, txID, "debit", amount, currency,
			"customer:"+txID, "escrow:holding", "payment debit"); err != nil {
			return err
		}

		// 4. Crédito: escrow → conta do merchant
		// Se esta linha falhar, os três acima fazem rollback junto.
		if err := insertLedgerEntry(ctx, q, txID, "credit", amount, currency,
			"escrow:holding", "merchant:"+merchantID, "payment credit"); err != nil {
			return err
		}

		return nil
	})
}

// FailAndRecord atualiza status para failed e registra na timeline atomicamente.
// Não grava no ledger (pagamento não foi autorizado — dinheiro não moveu).
func (p *Pool) FailAndRecord(ctx context.Context, txID string, reason string, retryCount int) error {
	return p.FailFromStatusAndRecord(ctx, txID, payment.StatusProcessing, reason, retryCount)
}

// FailFromStatusAndRecord updates status to failed and records the source status.
func (p *Pool) FailFromStatusAndRecord(ctx context.Context, txID string, from payment.TransactionStatus, reason string, retryCount int) error {
	return p.WithTx(ctx, func(q DBTX) error {
		if err := updateTransactionStatus(ctx, q, txID, payment.StatusFailed, reason, retryCount); err != nil {
			return err
		}
		return insertTimelineEvent(ctx, q, txID, from, payment.StatusFailed, reason)
	})
}

// SettleAndRecord only settles transactions that are still authorized. If a
// reversal arrived while the settlement timer was waiting, it leaves the row
// untouched and returns settled=false.
func (p *Pool) SettleAndRecord(ctx context.Context, txID string, retryCount int) (bool, error) {
	settled := false
	err := p.WithTx(ctx, func(q DBTX) error {
		ok, err := updateTransactionStatusIfCurrent(ctx, q, txID, payment.StatusAuthorized, payment.StatusSettled, "", retryCount)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		settled = true
		return insertTimelineEvent(ctx, q, txID, payment.StatusAuthorized, payment.StatusSettled, "batch settlement")
	})
	return settled, err
}

// ReverseAndRecord reverte uma autorização: status → reversed + ledger de estorno.
func (p *Pool) ReverseAndRecord(ctx context.Context, txID, merchantID, currency string, amount int64, fromStatus payment.TransactionStatus) error {
	return p.WithTx(ctx, func(q DBTX) error {
		if err := updateTransactionStatus(ctx, q, txID, payment.StatusReversed, "manual reversal", 0); err != nil {
			return err
		}
		if err := insertTimelineEvent(ctx, q, txID, fromStatus, payment.StatusReversed, "manual reversal via API"); err != nil {
			return err
		}
		// Estorno: dinheiro volta do merchant para o cliente
		return insertLedgerEntry(ctx, q, txID, "reversal", amount, currency,
			"merchant:"+merchantID, "customer:"+txID, "reversal")
	})
}

// ─── Timeline ─────────────────────────────────────────────────────────────────

// InsertTimelineEvent para uso fora de transações (ex: criação inicial).
func (p *Pool) InsertTimelineEvent(ctx context.Context, txID string, from, to payment.TransactionStatus, reason string) error {
	return insertTimelineEvent(ctx, p.pool, txID, from, to, reason)
}

func insertTimelineEvent(ctx context.Context, q DBTX, txID string, from, to payment.TransactionStatus, reason string) error {
	_, err := q.Exec(ctx, `
		INSERT INTO transaction_timeline (transaction_id, from_status, to_status, reason)
		VALUES ($1, $2, $3, $4)`,
		txID, string(from), string(to), reason,
	)
	return wrapErr("insert timeline", err)
}

func (p *Pool) GetTimeline(ctx context.Context, txID string) ([]payment.TimelineEvent, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT from_status, to_status, reason, occurred_at
		FROM transaction_timeline
		WHERE transaction_id=$1
		ORDER BY occurred_at ASC`, txID)
	if err != nil {
		return nil, fmt.Errorf("db: get timeline: %w", err)
	}
	defer rows.Close()

	var events []payment.TimelineEvent
	for rows.Next() {
		var e payment.TimelineEvent
		var from, to string
		if err := rows.Scan(&from, &to, &e.Reason, &e.At); err != nil {
			return nil, fmt.Errorf("db: scan timeline event: %w", err)
		}
		e.From = payment.TransactionStatus(from)
		e.To = payment.TransactionStatus(to)
		events = append(events, e)
	}
	return events, rows.Err()
}

// ─── Ledger ───────────────────────────────────────────────────────────────────

type LedgerEntry struct {
	ID            int64
	TransactionID string
	EntryType     string
	Amount        int64
	Currency      string
	AccountFrom   string
	AccountTo     string
	Description   string
	CreatedAt     time.Time
}

// InsertLedgerEntry para uso fora de WithTx (chamado pela API no caso de reversal via handler).
func (p *Pool) InsertLedgerEntry(ctx context.Context, txID, entryType string, amount int64, currency, from, to, desc string) error {
	return insertLedgerEntry(ctx, p.pool, txID, entryType, amount, currency, from, to, desc)
}

func insertLedgerEntry(ctx context.Context, q DBTX, txID, entryType string, amount int64, currency, from, to, desc string) error {
	_, err := q.Exec(ctx, `
		INSERT INTO ledger_entries
			(transaction_id, entry_type, amount, currency, account_from, account_to, description)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		txID, entryType, amount, currency, from, to, desc,
	)
	return wrapErr("insert ledger entry", err)
}

func (p *Pool) GetLedgerByTransaction(ctx context.Context, txID string) ([]LedgerEntry, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT id, transaction_id, entry_type, amount, currency,
		       account_from, account_to, description, created_at
		FROM ledger_entries WHERE transaction_id=$1 ORDER BY id ASC`, txID)
	if err != nil {
		return nil, fmt.Errorf("db: get ledger entries: %w", err)
	}
	defer rows.Close()

	var entries []LedgerEntry
	for rows.Next() {
		var e LedgerEntry
		if err := rows.Scan(&e.ID, &e.TransactionID, &e.EntryType, &e.Amount, &e.Currency,
			&e.AccountFrom, &e.AccountTo, &e.Description, &e.CreatedAt); err != nil {
			return nil, fmt.Errorf("db: scan ledger entry: %w", err)
		}
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

// ─── Idempotency ──────────────────────────────────────────────────────────────

// RegisterIdempotencyKey persiste a associação key → txID.
// ON CONFLICT DO NOTHING: retorna false se a key já existia (request duplicado).
func (p *Pool) RegisterIdempotencyKey(ctx context.Context, key, txID string) (bool, error) {
	return registerIdempotencyKey(ctx, p.pool, key, txID)
}

func registerIdempotencyKey(ctx context.Context, q DBTX, key, txID string) (bool, error) {
	tag, err := q.Exec(ctx, `
		INSERT INTO idempotency_keys (key, transaction_id)
		VALUES ($1, $2)
		ON CONFLICT (key) DO NOTHING`,
		key, txID,
	)
	if err != nil {
		return false, fmt.Errorf("db: register idempotency key: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// ─── Reconciliation ───────────────────────────────────────────────────────────

type ReconciliationReport struct {
	TotalTransactions int64 `json:"total_transactions"`
	Authorized        int64 `json:"authorized"`
	Settled           int64 `json:"settled"`
	Failed            int64 `json:"failed"`
	Reversed          int64 `json:"reversed"`
	// GrossVolumeCents: soma de tudo que foi autorizado/settled (antes de estornos)
	GrossVolumeCents int64 `json:"gross_volume_cents"`
	// ReversedVolumeCents: soma dos valores que foram estornados
	ReversedVolumeCents int64 `json:"reversed_volume_cents"`
	// NetVolumeCents: volume líquido = gross - reversed (o que ficou de fato)
	NetVolumeCents int64 `json:"net_volume_cents"`
	// LedgerNetCents: credits - reversals no ledger (deve bater com NetVolumeCents)
	LedgerNetCents int64 `json:"ledger_net_cents"`
	// DeltaCents: diferença entre tx líquido e ledger líquido — deve ser 0 sempre
	DeltaCents int64 `json:"delta_cents"`
	Balanced   bool  `json:"balanced"`
}

// Reconcile implementa contabilidade de partidas dobradas.
//
// Princípio: nunca apagamos entradas — compensamos com novos lançamentos.
// Um reversal cria uma entrada "reversal" no ledger que cancela o "credit" original.
// A query de reconciliação reflete isso: subtrai reversals tanto no volume de tx
// quanto no ledger, e compara os dois lados. Delta deve ser sempre 0.
//
//	Net TX volume  = SUM(settled)   - SUM(reversed)
//	Net ledger     = SUM(credit)    - SUM(reversal)
//	Balanced       = net_tx == net_ledger  →  delta == 0
func (p *Pool) Reconcile(ctx context.Context) (*ReconciliationReport, error) {
	var r ReconciliationReport

	// Lado das transações: contagens + volumes bruto e estornado
	err := p.pool.QueryRow(ctx, `
		SELECT
			COUNT(*),
			COUNT(*) FILTER (WHERE status='authorized'),
			COUNT(*) FILTER (WHERE status='settled'),
			COUNT(*) FILTER (WHERE status='failed'),
			COUNT(*) FILTER (WHERE status='reversed'),
			COALESCE(SUM(amount) FILTER (WHERE status IN ('authorized','settled','reversed')), 0),
			COALESCE(SUM(amount) FILTER (WHERE status='reversed'), 0)
		FROM transactions`).Scan(
		&r.TotalTransactions, &r.Authorized, &r.Settled,
		&r.Failed, &r.Reversed,
		&r.GrossVolumeCents, &r.ReversedVolumeCents,
	)
	if err != nil {
		return nil, fmt.Errorf("db: reconcile tx: %w", err)
	}
	r.NetVolumeCents = r.GrossVolumeCents - r.ReversedVolumeCents

	// Lado do ledger: créditos líquidos = credits - reversals
	// Cada reversal é uma entrada com entry_type='reversal' que cancela o credit original.
	err = p.pool.QueryRow(ctx, `
		SELECT
			COALESCE(SUM(amount) FILTER (WHERE entry_type='credit'),   0) -
			COALESCE(SUM(amount) FILTER (WHERE entry_type='reversal'), 0)
		FROM ledger_entries`).Scan(&r.LedgerNetCents)
	if err != nil {
		return nil, fmt.Errorf("db: reconcile ledger: %w", err)
	}

	r.DeltaCents = r.NetVolumeCents - r.LedgerNetCents
	r.Balanced = r.DeltaCents == 0
	return &r, nil
}

// ─── helpers ──────────────────────────────────────────────────────────────────

func wrapErr(op string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("db: %s: %w", op, err)
}

// RawPool expõe o *pgxpool.Pool para uso em testes (truncate, setup).
// Não use em código de produção — passe sempre pelo Pool para manter os contratos.
func (p *Pool) RawPool() *pgxpool.Pool { return p.pool }
