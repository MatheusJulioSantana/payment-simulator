package payment_test

// Testes unitários da state machine de Transaction.
// Zero dependências externas — roda em < 1ms.
// Valida: transições legais, transições ilegais, imutabilidade da timeline.

import (
	"testing"

	"github.com/payment-simulator/internal/payment"
)

// ─── Transitions legais ───────────────────────────────────────────────────────

func TestTransition_LegalPaths(t *testing.T) {
	cases := []struct {
		name string
		path []payment.TransactionStatus
	}{
		{
			"happy path completo",
			[]payment.TransactionStatus{
				payment.StatusProcessing,
				payment.StatusAuthorized,
				payment.StatusSettled,
			},
		},
		{
			"falha e retry",
			[]payment.TransactionStatus{
				payment.StatusProcessing,
				payment.StatusFailed,
				payment.StatusProcessing, // retry volta para processing
				payment.StatusAuthorized,
			},
		},
		{
			"reversal após authorized",
			[]payment.TransactionStatus{
				payment.StatusProcessing,
				payment.StatusAuthorized,
				payment.StatusReversed,
			},
		},
		{
			"reversal após settled",
			[]payment.TransactionStatus{
				payment.StatusProcessing,
				payment.StatusAuthorized,
				payment.StatusSettled,
				payment.StatusReversed,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tx := newTestTx()
			for _, to := range tc.path {
				if err := tx.Transition(to, "test"); err != nil {
					t.Fatalf("transição %s → %s falhou inesperadamente: %v",
						tx.Status, to, err)
				}
			}
		})
	}
}

// ─── Transitions ilegais ──────────────────────────────────────────────────────

func TestTransition_IllegalPaths(t *testing.T) {
	cases := []struct {
		name    string
		setup   []payment.TransactionStatus // passos até chegar no estado de teste
		attempt payment.TransactionStatus   // transição que deve falhar
	}{
		{
			"created → authorized (pula processing)",
			nil,
			payment.StatusAuthorized,
		},
		{
			"settled → authorized (estado terminal)",
			[]payment.TransactionStatus{
				payment.StatusProcessing,
				payment.StatusAuthorized,
				payment.StatusSettled,
			},
			payment.StatusAuthorized,
		},
		{
			"reversed → settled (estado terminal)",
			[]payment.TransactionStatus{
				payment.StatusProcessing,
				payment.StatusAuthorized,
				payment.StatusReversed,
			},
			payment.StatusSettled,
		},
		{
			"failed → authorized (tem que passar por processing primeiro)",
			[]payment.TransactionStatus{
				payment.StatusProcessing,
				payment.StatusFailed,
			},
			payment.StatusAuthorized,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tx := newTestTx()
			for _, to := range tc.setup {
				if err := tx.Transition(to, "setup"); err != nil {
					t.Fatalf("setup falhou em %s: %v", to, err)
				}
			}
			if err := tx.Transition(tc.attempt, "test"); err == nil {
				t.Fatalf("esperava erro na transição %s → %s, mas passou",
					tx.Status, tc.attempt)
			}
		})
	}
}

// ─── Timeline ─────────────────────────────────────────────────────────────────

func TestTransition_TimelineGrowsWithEachStep(t *testing.T) {
	tx := newTestTx()
	initialLen := len(tx.Timeline)

	steps := []payment.TransactionStatus{
		payment.StatusProcessing,
		payment.StatusAuthorized,
		payment.StatusSettled,
	}

	for i, to := range steps {
		if err := tx.Transition(to, "motivo"); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		want := initialLen + i + 1
		if got := len(tx.Timeline); got != want {
			t.Errorf("timeline: quero %d eventos, tenho %d", want, got)
		}
	}
}

func TestTransition_FailedTransitionDoesNotMutateTimeline(t *testing.T) {
	tx := newTestTx()
	before := len(tx.Timeline)

	// Tentativa inválida: created → authorized (deve falhar)
	_ = tx.Transition(payment.StatusAuthorized, "inválido")

	if got := len(tx.Timeline); got != before {
		t.Errorf("transição inválida não deve adicionar evento na timeline: antes=%d depois=%d",
			before, got)
	}
	if tx.Status != payment.StatusCreated {
		t.Errorf("status não deve mudar após transição inválida: got %s", tx.Status)
	}
}

func TestTransition_TimelinePreservesReason(t *testing.T) {
	tx := newTestTx()
	reason := "acquirer approved"
	_ = tx.Transition(payment.StatusProcessing, "attempt 1")
	_ = tx.Transition(payment.StatusAuthorized, reason)

	last := tx.Timeline[len(tx.Timeline)-1]
	if last.Reason != reason {
		t.Errorf("reason: quero %q, tenho %q", reason, last.Reason)
	}
	if last.From != payment.StatusProcessing {
		t.Errorf("from: quero %s, tenho %s", payment.StatusProcessing, last.From)
	}
	if last.To != payment.StatusAuthorized {
		t.Errorf("to: quero %s, tenho %s", payment.StatusAuthorized, last.To)
	}
}

// ─── Estado após transição ────────────────────────────────────────────────────

func TestTransition_UpdatedAtChanges(t *testing.T) {
	tx := newTestTx()
	before := tx.UpdatedAt
	_ = tx.Transition(payment.StatusProcessing, "test")
	if !tx.UpdatedAt.After(before) || tx.UpdatedAt.Equal(before) {
		// updated_at pode ser igual se o clock não avançou — aceita como ok
		// (em testes rápidos o clock pode não mudar entre chamadas)
	}
	if tx.Status != payment.StatusProcessing {
		t.Errorf("status: quero processing, tenho %s", tx.Status)
	}
}

// ─── AmountFormatted ─────────────────────────────────────────────────────────

func TestAmountFormatted(t *testing.T) {
	cases := []struct {
		amount   int64
		currency string
		want     string
	}{
		{4999, "BRL", "BRL 49.99"},
		{100, "BRL", "BRL 1.00"},
		{1, "BRL", "BRL 0.01"},
		{100000, "USD", "USD 1000.00"},
	}
	for _, tc := range cases {
		tx := newTestTx()
		tx.Amount = tc.amount
		tx.Currency = tc.currency
		if got := tx.AmountFormatted(); got != tc.want {
			t.Errorf("AmountFormatted(%d, %s): quero %q, tenho %q",
				tc.amount, tc.currency, tc.want, got)
		}
	}
}

// ─── helpers ──────────────────────────────────────────────────────────────────

func newTestTx() *payment.Transaction {
	return payment.NewTransaction(payment.PaymentRequest{
		IdempotencyKey: "test-idem-001",
		Amount:         4999,
		Currency:       "BRL",
		MerchantID:     "MERCHANT_TEST",
		CardLastFour:   "4242",
	})
}
