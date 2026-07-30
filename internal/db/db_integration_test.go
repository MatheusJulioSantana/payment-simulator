package db_test

// Testes de integração para a camada db.
// Requer Docker para subir o container Postgres via testcontainers-go.
//
// Rodar localmente:
//   go test ./internal/db/... -v -count=1
//
// Rodar no CI com Postgres como serviço:
//   DATABASE_URL=postgres://payments:payments@localhost:5432/payments_test?sslmode=disable \
//   go test ./internal/db/... -v -count=1
//
// Detectar race conditions:
//   go test ./internal/db/... -race -count=1

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/payment-simulator/internal/db"
	"github.com/payment-simulator/internal/payment"
	"github.com/payment-simulator/internal/testhelper"
)

// sharedPool é compartilhado entre todos os Test* do pacote.
// O container sobe UMA vez (TestMain), e cada teste limpa com TruncateAll.
var sharedPool *db.Pool

func TestMain(m *testing.M) {
	var cleanup func()
	sharedPool, cleanup = testhelper.NewPostgresForMain()
	code := m.Run()
	cleanup()
	os.Exit(code)
}

// ─── AuthorizeAndRecord ───────────────────────────────────────────────────────

// TestAuthorizeAndRecord_CommitsAllOrNothing é o teste do invariante central:
// status=authorized, timeline e ledger (debit+credit) devem ser gravados juntos
// ou não ser gravados. Nunca deve existir authorized sem ledger entries.
func TestAuthorizeAndRecord_CommitsAllOrNothing(t *testing.T) {
	ctx := context.Background()
	testhelper.TruncateAll(t, sharedPool)

	tx := newTx(4999)
	testhelper.MustInsertTx(t, sharedPool, tx)
	mustUpdateStatus(t, ctx, tx.ID, payment.StatusProcessing, "", 0)

	if err := sharedPool.AuthorizeAndRecord(ctx, tx.ID, tx.MerchantID, tx.Currency, tx.Amount, 1); err != nil {
		t.Fatalf("AuthorizeAndRecord: %v", err)
	}

	// status correto
	got, err := sharedPool.GetTransactionByID(ctx, tx.ID)
	if err != nil {
		t.Fatalf("GetTransactionByID: %v", err)
	}
	assertEqual(t, "status", string(payment.StatusAuthorized), string(got.Status))

	// ledger: exatamente debit + credit com o valor correto
	entries, err := sharedPool.GetLedgerByTransaction(ctx, tx.ID)
	if err != nil {
		t.Fatalf("GetLedgerByTransaction: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("ledger entries: quero 2, tenho %d", len(entries))
	}
	assertLedgerEntry(t, entries[0], "debit", tx.Amount)
	assertLedgerEntry(t, entries[1], "credit", tx.Amount)

	// timeline: tem o evento processing → authorized
	timeline, err := sharedPool.GetTimeline(ctx, tx.ID)
	if err != nil {
		t.Fatalf("GetTimeline: %v", err)
	}
	assertTimelineHas(t, timeline, payment.StatusProcessing, payment.StatusAuthorized)
}

// TestAuthorizeAndRecord_UnknownTxLeavesNoLedger garante que uma Tx com ID
// inexistente não grava nada no ledger — o Postgres faz rollback.
func TestAuthorizeAndRecord_UnknownTxLeavesNoLedger(t *testing.T) {
	ctx := context.Background()
	testhelper.TruncateAll(t, sharedPool)

	fakeID := uuid.New().String()
	// Não esperamos erro aqui: UPDATE com WHERE id=inexistente afeta 0 rows
	// mas não é erro no pgx. Em produção, adicionaríamos RowsAffected check.
	_ = sharedPool.AuthorizeAndRecord(ctx, fakeID, "MERCHANT", "BRL", 5000, 1)

	entries, _ := sharedPool.GetLedgerByTransaction(ctx, fakeID)
	if len(entries) != 0 {
		t.Errorf("não deve ter ledger entries para tx inexistente, tenho %d", len(entries))
	}
}

// ─── FailAndRecord ────────────────────────────────────────────────────────────

func TestFailAndRecord_StatusAndTimelineNoLedger(t *testing.T) {
	ctx := context.Background()
	testhelper.TruncateAll(t, sharedPool)

	tx := newTx(2500)
	testhelper.MustInsertTx(t, sharedPool, tx)
	mustUpdateStatus(t, ctx, tx.ID, payment.StatusProcessing, "", 0)

	reason := "acquirer_timeout"
	if err := sharedPool.FailAndRecord(ctx, tx.ID, reason, 1); err != nil {
		t.Fatalf("FailAndRecord: %v", err)
	}

	got, _ := sharedPool.GetTransactionByID(ctx, tx.ID)
	assertEqual(t, "status", string(payment.StatusFailed), string(got.Status))
	assertEqual(t, "failure_reason", reason, got.FailureReason)

	// Falha NÃO deve criar ledger entries — dinheiro não moveu
	entries, _ := sharedPool.GetLedgerByTransaction(ctx, tx.ID)
	if len(entries) != 0 {
		t.Errorf("falha não deve criar ledger entries, tenho %d", len(entries))
	}

	timeline, _ := sharedPool.GetTimeline(ctx, tx.ID)
	assertTimelineHas(t, timeline, payment.StatusProcessing, payment.StatusFailed)
}

// ─── ReverseAndRecord ─────────────────────────────────────────────────────────

func TestReverseAndRecord_ThreeLedgerEntries(t *testing.T) {
	ctx := context.Background()
	testhelper.TruncateAll(t, sharedPool)

	tx := newTx(7500)
	testhelper.MustInsertTx(t, sharedPool, tx)
	mustUpdateStatus(t, ctx, tx.ID, payment.StatusProcessing, "", 0)
	_ = sharedPool.AuthorizeAndRecord(ctx, tx.ID, tx.MerchantID, tx.Currency, tx.Amount, 1)

	if err := sharedPool.ReverseAndRecord(ctx, tx.ID, tx.MerchantID, tx.Currency, tx.Amount, payment.StatusAuthorized); err != nil {
		t.Fatalf("ReverseAndRecord: %v", err)
	}

	got, _ := sharedPool.GetTransactionByID(ctx, tx.ID)
	assertEqual(t, "status", string(payment.StatusReversed), string(got.Status))

	// debit (auth) + credit (auth) + reversal = 3 entries
	entries, _ := sharedPool.GetLedgerByTransaction(ctx, tx.ID)
	if len(entries) != 3 {
		t.Fatalf("ledger: quero 3 entries (debit+credit+reversal), tenho %d", len(entries))
	}
	assertLedgerEntry(t, entries[2], "reversal", tx.Amount)

	timeline, _ := sharedPool.GetTimeline(ctx, tx.ID)
	assertTimelineHas(t, timeline, payment.StatusAuthorized, payment.StatusReversed)
}

// ─── Reconciliation ───────────────────────────────────────────────────────────

// TestReconcile_BalancedAfterAuthorizations verifica o invariante financeiro:
// SUM(transactions.amount WHERE authorized OR settled)
//
//	== SUM(ledger_entries.amount WHERE type='credit')
//
// Se esse invariante quebrar, há dinheiro "perdido" ou "duplicado" no sistema.
func TestReconcile_BalancedAfterAuthorizations(t *testing.T) {
	ctx := context.Background()
	testhelper.TruncateAll(t, sharedPool)

	amounts := []int64{4999, 10000, 599, 25000}
	var total int64
	for _, amount := range amounts {
		tx := newTx(amount)
		testhelper.MustInsertTx(t, sharedPool, tx)
		mustUpdateStatus(t, ctx, tx.ID, payment.StatusProcessing, "", 0)
		if err := sharedPool.AuthorizeAndRecord(ctx, tx.ID, tx.MerchantID, tx.Currency, amount, 1); err != nil {
			t.Fatalf("AuthorizeAndRecord(%d): %v", amount, err)
		}
		total += amount
	}

	report, err := sharedPool.Reconcile(ctx)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !report.Balanced {
		t.Errorf("reconcile não balanceado: tx_volume=%d ledger_credit=%d delta=%d",
			report.NetVolumeCents, report.LedgerNetCents, report.DeltaCents)
	}
	if report.NetVolumeCents != total {
		t.Errorf("volume: quero %d, tenho %d", total, report.NetVolumeCents)
	}
	if report.Authorized != int64(len(amounts)) {
		t.Errorf("authorized count: quero %d, tenho %d", len(amounts), report.Authorized)
	}
}

// TestReconcile_FailuresDoNotInflateBalance: falhas não devem afetar volume nem créditos.
func TestReconcile_FailuresDoNotInflateBalance(t *testing.T) {
	ctx := context.Background()
	testhelper.TruncateAll(t, sharedPool)

	// 1 autorizada
	txOk := newTx(5000)
	testhelper.MustInsertTx(t, sharedPool, txOk)
	mustUpdateStatus(t, ctx, txOk.ID, payment.StatusProcessing, "", 0)
	_ = sharedPool.AuthorizeAndRecord(ctx, txOk.ID, txOk.MerchantID, txOk.Currency, txOk.Amount, 1)

	// 2 falhadas
	for i := 0; i < 2; i++ {
		txFail := newTx(9999)
		testhelper.MustInsertTx(t, sharedPool, txFail)
		mustUpdateStatus(t, ctx, txFail.ID, payment.StatusProcessing, "", 0)
		_ = sharedPool.FailAndRecord(ctx, txFail.ID, "card_declined", 1)
	}

	report, _ := sharedPool.Reconcile(ctx)
	if !report.Balanced {
		t.Errorf("reconcile não balanceado com falhas presentes: delta=%d", report.DeltaCents)
	}
	if report.NetVolumeCents != 5000 {
		t.Errorf("volume: quero 5000 (só a autorizada), tenho %d", report.NetVolumeCents)
	}
	if report.Failed != 2 {
		t.Errorf("failed count: quero 2, tenho %d", report.Failed)
	}
}

// TestReconcile_ReversalKeepsBalance é o teste que captura exatamente o bug
// encontrado em produção: após um reversal, delta_cents voltava a -2500 porque
// a query somava credits sem descontar reversals.
// Invariante: net_volume == ledger_net sempre, mesmo com reversals.
func TestReconcile_ReversalKeepsBalance(t *testing.T) {
	ctx := context.Background()
	testhelper.TruncateAll(t, sharedPool)

	// Tx 1: settled normalmente
	tx1 := newTx(5000)
	testhelper.MustInsertTx(t, sharedPool, tx1)
	mustUpdateStatus(t, ctx, tx1.ID, payment.StatusProcessing, "", 0)
	_ = sharedPool.AuthorizeAndRecord(ctx, tx1.ID, tx1.MerchantID, tx1.Currency, tx1.Amount, 1)
	mustUpdateStatus(t, ctx, tx1.ID, payment.StatusSettled, "", 1)

	// Tx 2: settled e depois revertida
	tx2 := newTx(2500)
	testhelper.MustInsertTx(t, sharedPool, tx2)
	mustUpdateStatus(t, ctx, tx2.ID, payment.StatusProcessing, "", 0)
	_ = sharedPool.AuthorizeAndRecord(ctx, tx2.ID, tx2.MerchantID, tx2.Currency, tx2.Amount, 1)
	mustUpdateStatus(t, ctx, tx2.ID, payment.StatusSettled, "", 1)
	_ = sharedPool.ReverseAndRecord(ctx, tx2.ID, tx2.MerchantID, tx2.Currency, tx2.Amount, payment.StatusSettled)

	report, err := sharedPool.Reconcile(ctx)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	// Net = tx1 only: tx2 foi settled e revertida, cancela-se
	wantNet := int64(5000)
	if report.NetVolumeCents != wantNet {
		t.Errorf("net_volume: quero %d, tenho %d", wantNet, report.NetVolumeCents)
	}
	if report.GrossVolumeCents != 7500 {
		t.Errorf("gross_volume: quero 7500 (tx1+tx2), tenho %d", report.GrossVolumeCents)
	}
	if report.ReversedVolumeCents != 2500 {
		t.Errorf("reversed_volume: quero 2500, tenho %d", report.ReversedVolumeCents)
	}
	// O invariante central: sempre balanceado
	if !report.Balanced {
		t.Errorf("NÃO BALANCEADO após reversal: net_tx=%d ledger_net=%d delta=%d",
			report.NetVolumeCents, report.LedgerNetCents, report.DeltaCents)
	}
	if report.DeltaCents != 0 {
		t.Errorf("delta_cents deve ser 0, tenho %d", report.DeltaCents)
	}
}

// ─── Idempotency ─────────────────────────────────────────────────────────────

func TestRegisterIdempotencyKey_SecondCallReturnsFalse(t *testing.T) {
	ctx := context.Background()
	testhelper.TruncateAll(t, sharedPool)

	tx := newTx(1000)
	testhelper.MustInsertTx(t, sharedPool, tx)

	ok1, err := sharedPool.RegisterIdempotencyKey(ctx, tx.IdempotencyKey, tx.ID)
	if err != nil || !ok1 {
		t.Fatalf("primeira inserção: err=%v ok=%v", err, ok1)
	}

	ok2, err := sharedPool.RegisterIdempotencyKey(ctx, tx.IdempotencyKey, tx.ID)
	if err != nil {
		t.Fatalf("segunda inserção: %v", err)
	}
	if ok2 {
		t.Error("segunda inserção com mesma key devia retornar false (ON CONFLICT DO NOTHING)")
	}
}

func TestCreateTransactionAndRecord_PersistsInitialStateAtomically(t *testing.T) {
	ctx := context.Background()
	testhelper.TruncateAll(t, sharedPool)

	tx := newTx(3200)
	if err := sharedPool.CreateTransactionAndRecord(ctx, tx, payment.StatusCreated, payment.StatusCreated, "created"); err != nil {
		t.Fatalf("CreateTransactionAndRecord: %v", err)
	}

	got, err := sharedPool.GetTransactionByIdempotencyKey(ctx, tx.IdempotencyKey)
	if err != nil {
		t.Fatalf("GetTransactionByIdempotencyKey: %v", err)
	}
	assertEqual(t, "id", tx.ID, got.ID)

	timeline, err := sharedPool.GetTimeline(ctx, tx.ID)
	if err != nil {
		t.Fatalf("GetTimeline: %v", err)
	}
	assertTimelineHas(t, timeline, payment.StatusCreated, payment.StatusCreated)
}

func TestSettleAndRecord_DoesNotOverwriteReversal(t *testing.T) {
	ctx := context.Background()
	testhelper.TruncateAll(t, sharedPool)

	tx := newTx(4100)
	testhelper.MustInsertTx(t, sharedPool, tx)
	mustUpdateStatus(t, ctx, tx.ID, payment.StatusProcessing, "", 0)
	_ = sharedPool.AuthorizeAndRecord(ctx, tx.ID, tx.MerchantID, tx.Currency, tx.Amount, 1)
	_ = sharedPool.ReverseAndRecord(ctx, tx.ID, tx.MerchantID, tx.Currency, tx.Amount, payment.StatusAuthorized)

	settled, err := sharedPool.SettleAndRecord(ctx, tx.ID, 1)
	if err != nil {
		t.Fatalf("SettleAndRecord: %v", err)
	}
	if settled {
		t.Fatal("SettleAndRecord não deve assentar transação já revertida")
	}

	got, err := sharedPool.GetTransactionByID(ctx, tx.ID)
	if err != nil {
		t.Fatalf("GetTransactionByID: %v", err)
	}
	assertEqual(t, "status", string(payment.StatusReversed), string(got.Status))

	report, err := sharedPool.Reconcile(ctx)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !report.Balanced {
		t.Errorf("reconcile não balanceado após settlement skipped: delta=%d", report.DeltaCents)
	}
}

// ─── helpers ─────────────────────────────────────────────────────────────────

func newTx(amount int64) *payment.Transaction {
	now := time.Now()
	return &payment.Transaction{
		ID:             uuid.New().String(),
		IdempotencyKey: uuid.New().String(),
		Amount:         amount,
		Currency:       "BRL",
		MerchantID:     "MERCHANT_TEST",
		CardLastFour:   "4242",
		Status:         payment.StatusCreated,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
}

func mustUpdateStatus(t *testing.T, ctx context.Context, id string, s payment.TransactionStatus, reason string, retry int) {
	t.Helper()
	if err := sharedPool.UpdateTransactionStatus(ctx, id, s, reason, retry); err != nil {
		t.Fatalf("UpdateTransactionStatus(%s): %v", s, err)
	}
}

func assertEqual(t *testing.T, field, want, got string) {
	t.Helper()
	if want != got {
		t.Errorf("%s: quero %q, tenho %q", field, want, got)
	}
}

func assertLedgerEntry(t *testing.T, e db.LedgerEntry, wantType string, wantAmount int64) {
	t.Helper()
	if e.EntryType != wantType {
		t.Errorf("entry_type: quero %s, tenho %s", wantType, e.EntryType)
	}
	if e.Amount != wantAmount {
		t.Errorf("amount: quero %d, tenho %d", wantAmount, e.Amount)
	}
}

func assertTimelineHas(t *testing.T, events []payment.TimelineEvent, from, to payment.TransactionStatus) {
	t.Helper()
	for _, e := range events {
		if e.From == from && e.To == to {
			return
		}
	}
	t.Errorf("timeline não tem evento %s → %s (total eventos: %d)", from, to, len(events))
}
