package antifraud_test

// Testes unitários do antifraud engine.
// Cada rule é testada isoladamente + o engine completo com casos compostos.
// Zero I/O — puro cálculo de score e decisão de bloqueio.

import (
	"testing"

	"github.com/payment-simulator/internal/antifraud"
	"github.com/payment-simulator/internal/payment"
)

// ─── Engine: decisões esperadas ───────────────────────────────────────────────

func TestEngine_Evaluate(t *testing.T) {
	engine := antifraud.NewEngine()

	cases := []struct {
		name        string
		amount      int64
		merchantID  string
		cardLast4   string
		wantApprove bool
		wantBlocked bool // block = recusa imediata por uma regra, não por score
	}{
		{
			name:        "pagamento normal",
			amount:      4999,
			merchantID:  "MERCHANT_ACME",
			cardLast4:   "4242",
			wantApprove: true,
		},
		{
			name:        "card bloqueado (0000)",
			amount:      1000,
			merchantID:  "MERCHANT_ACME",
			cardLast4:   "0000",
			wantApprove: false,
			wantBlocked: true,
		},
		{
			name:        "card bloqueado (1337)",
			amount:      1000,
			merchantID:  "MERCHANT_ACME",
			cardLast4:   "1337",
			wantApprove: false,
			wantBlocked: true,
		},
		{
			name:        "valor acima do limite (> R$1000)",
			amount:      150_000,
			merchantID:  "MERCHANT_ACME",
			cardLast4:   "4242",
			wantApprove: false,
			wantBlocked: true,
		},
		{
			name:        "valor alto mas abaixo do limite (R$600)",
			amount:      60_000,
			merchantID:  "MERCHANT_ACME",
			cardLast4:   "4242",
			wantApprove: true, // score=40, abaixo do threshold=70
		},
		{
			name:        "merchant de risco (score alto)",
			amount:      4999,
			merchantID:  "RISKY_MERCHANT",
			cardLast4:   "4242",
			wantApprove: false, // score=80, acima do threshold=70
		},
		{
			name:        "merchant de risco + valor pequeno",
			amount:      100,
			merchantID:  "RISKY_MERCHANT",
			cardLast4:   "4242",
			wantApprove: false, // score=80 só pelo merchant, threshold=70
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tx := txWith(tc.amount, tc.merchantID, tc.cardLast4)
			d := engine.Evaluate(tx)

			if d.Approved != tc.wantApprove {
				t.Errorf("Approved: quero %v, tenho %v | reason: %s | score: %d",
					tc.wantApprove, d.Approved, d.Reason, d.Score)
			}

			if tc.wantBlocked && d.Score != 100 {
				t.Errorf("bloqueio hard: score deve ser 100, tenho %d", d.Score)
			}

			// Decisão de bloquear nunca deve ter reason vazia
			if !d.Approved && d.Reason == "" {
				t.Error("recusa sem reason — sempre deve ter motivo")
			}
		})
	}
}

// ─── HighValueRule ────────────────────────────────────────────────────────────

func TestHighValueRule(t *testing.T) {
	rule := &antifraud.HighValueRule{LimitCents: 100_000}

	cases := []struct {
		amount    int64
		wantScore int
		wantBlock bool
	}{
		{1_000, 0, false},       // normal
		{50_000, 0, false},      // exatamente no limite/2
		{60_000, 40, false},     // acima de limite/2, score sobe
		{100_001, 0, true},      // hard block
		{999_999, 0, true},      // hard block
	}

	for _, tc := range cases {
		tx := txWith(tc.amount, "ACME", "4242")
		score, block, _ := rule.Evaluate(tx)
		if block != tc.wantBlock {
			t.Errorf("amount=%d: block quero %v, tenho %v", tc.amount, tc.wantBlock, block)
		}
		if !block && score != tc.wantScore {
			t.Errorf("amount=%d: score quero %d, tenho %d", tc.amount, tc.wantScore, score)
		}
	}
}

// ─── SuspiciousCardRule ───────────────────────────────────────────────────────

func TestSuspiciousCardRule(t *testing.T) {
	rule := &antifraud.SuspiciousCardRule{Blocklist: []string{"0000", "1337", "9999"}}

	blocked := []string{"0000", "1337", "9999"}
	for _, card := range blocked {
		tx := txWith(1000, "ACME", card)
		_, block, _ := rule.Evaluate(tx)
		if !block {
			t.Errorf("card %s: devia ser bloqueado", card)
		}
	}

	allowed := []string{"4242", "1234", "5678"}
	for _, card := range allowed {
		tx := txWith(1000, "ACME", card)
		_, block, _ := rule.Evaluate(tx)
		if block {
			t.Errorf("card %s: não devia ser bloqueado", card)
		}
	}
}

// ─── Idempotência ─────────────────────────────────────────────────────────────

func TestEngine_SameInputSameOutput(t *testing.T) {
	engine := antifraud.NewEngine()
	tx := txWith(4999, "MERCHANT_ACME", "4242")

	d1 := engine.Evaluate(tx)
	d2 := engine.Evaluate(tx)

	if d1.Approved != d2.Approved || d1.Score != d2.Score {
		t.Error("engine não é determinístico para o mesmo input")
	}
}

// ─── helpers ──────────────────────────────────────────────────────────────────

func txWith(amount int64, merchantID, card string) *payment.Transaction {
	return payment.NewTransaction(payment.PaymentRequest{
		IdempotencyKey: "test-idem",
		Amount:         amount,
		Currency:       "BRL",
		MerchantID:     merchantID,
		CardLastFour:   card,
	})
}
