// Package antifraud implements a simple rule-based fraud detection engine.
// In production, this would call an ML model or external service.
// Here we demonstrate the concept: every transaction runs through a rule chain,
// each rule can block, flag, or pass the transaction.
package antifraud

import (
	"fmt"

	"github.com/payment-simulator/internal/payment"
)

// Decision is the result of a fraud check.
type Decision struct {
	Approved bool
	Score    int    // 0-100, higher = riskier
	Reason   string
}

// Rule is a single fraud check.
type Rule interface {
	Name() string
	Evaluate(t *payment.Transaction) (score int, block bool, reason string)
}

// Engine runs all rules and aggregates the decision.
type Engine struct {
	rules     []Rule
	threshold int // score above this = blocked
}

func NewEngine() *Engine {
	e := &Engine{threshold: 70}
	e.rules = []Rule{
		&HighValueRule{LimitCents: 100_000},
		&SuspiciousCardRule{Blocklist: []string{"1337", "0000", "9999"}},
		&MerchantVelocityRule{},
	}
	return e
}

// Evaluate runs all rules and returns a final decision.
func (e *Engine) Evaluate(t *payment.Transaction) Decision {
	totalScore := 0
	reasons := []string{}

	for _, rule := range e.rules {
		score, block, reason := rule.Evaluate(t)
		totalScore += score
		if reason != "" {
			reasons = append(reasons, fmt.Sprintf("[%s] %s", rule.Name(), reason))
		}
		if block {
			return Decision{
				Approved: false,
				Score:    100,
				Reason:   fmt.Sprintf("blocked by rule %s: %s", rule.Name(), reason),
			}
		}
	}

	approved := totalScore < e.threshold
	reason := "passed all rules"
	if !approved {
		if len(reasons) > 0 {
			reason = reasons[0]
		} else {
			reason = "risk score too high"
		}
	}

	return Decision{
		Approved: approved,
		Score:    totalScore,
		Reason:   reason,
	}
}

// ─── Rules ────────────────────────────────────────────────────────────────────

// HighValueRule flags or blocks very large transactions.
// LimitCents é exportado para permitir testes unitários com valores customizados.
type HighValueRule struct {
	LimitCents int64
}

func (r *HighValueRule) Name() string { return "HIGH_VALUE" }
func (r *HighValueRule) Evaluate(t *payment.Transaction) (int, bool, string) {
	if t.Amount > r.LimitCents {
		return 0, true, fmt.Sprintf("amount %d exceeds limit %d cents", t.Amount, r.LimitCents)
	}
	if t.Amount > r.LimitCents/2 {
		return 40, false, fmt.Sprintf("large amount: %d cents", t.Amount)
	}
	return 0, false, ""
}

// SuspiciousCardRule blocks known bad card patterns.
// Blocklist é exportado para testes unitários injetarem listas customizadas.
type SuspiciousCardRule struct {
	Blocklist []string
}

func (r *SuspiciousCardRule) Name() string { return "SUSPICIOUS_CARD" }
func (r *SuspiciousCardRule) Evaluate(t *payment.Transaction) (int, bool, string) {
	for _, blocked := range r.Blocklist {
		if t.CardLastFour == blocked {
			return 0, true, fmt.Sprintf("card ending %s is on blocklist", blocked)
		}
	}
	return 0, false, ""
}

// MerchantVelocityRule adds risk score for certain merchant IDs (demo).
type MerchantVelocityRule struct{}

func (r *MerchantVelocityRule) Name() string { return "MERCHANT_VELOCITY" }
func (r *MerchantVelocityRule) Evaluate(t *payment.Transaction) (int, bool, string) {
	if t.MerchantID == "RISKY_MERCHANT" {
		return 80, false, "merchant flagged for high velocity"
	}
	return 0, false, ""
}
