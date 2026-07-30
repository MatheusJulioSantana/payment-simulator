package payment

import (
	"fmt"
	"time"

	"github.com/google/uuid"
)

// TransactionStatus represents the lifecycle of a payment.
type TransactionStatus string

const (
	StatusCreated    TransactionStatus = "created"
	StatusProcessing TransactionStatus = "processing"
	StatusAuthorized TransactionStatus = "authorized"
	StatusFailed     TransactionStatus = "failed"
	StatusReversed   TransactionStatus = "reversed"
	StatusSettled    TransactionStatus = "settled"
)

// StatusTransitions defines legal state machine transitions.
var StatusTransitions = map[TransactionStatus][]TransactionStatus{
	StatusCreated:    {StatusProcessing},
	StatusProcessing: {StatusAuthorized, StatusFailed},
	StatusAuthorized: {StatusSettled, StatusReversed},
	StatusFailed:     {StatusProcessing}, // allows retry
	StatusSettled:    {StatusReversed},
	StatusReversed:   {},
}

// Transaction is the core domain entity.
type Transaction struct {
	ID             string            `json:"id"`
	IdempotencyKey string            `json:"idempotency_key"`
	Amount         int64             `json:"amount"` // in cents
	Currency       string            `json:"currency"`
	MerchantID     string            `json:"merchant_id"`
	CardLastFour   string            `json:"card_last_four"`
	Status         TransactionStatus `json:"status"`
	FailureReason  string            `json:"failure_reason,omitempty"`
	RetryCount     int               `json:"retry_count"`
	CreatedAt      time.Time         `json:"created_at"`
	UpdatedAt      time.Time         `json:"updated_at"`
	Timeline       []TimelineEvent   `json:"timeline"`
}

// TimelineEvent records each state transition with context.
type TimelineEvent struct {
	At     time.Time         `json:"at"`
	From   TransactionStatus `json:"from"`
	To     TransactionStatus `json:"to"`
	Reason string            `json:"reason,omitempty"`
}

// PaymentRequest is the inbound DTO.
type PaymentRequest struct {
	IdempotencyKey string `json:"idempotency_key"`
	Amount         int64  `json:"amount"`
	Currency       string `json:"currency"`
	MerchantID     string `json:"merchant_id"`
	CardLastFour   string `json:"card_last_four"`
}

// NewTransaction creates a Transaction from a PaymentRequest.
func NewTransaction(req PaymentRequest) *Transaction {
	now := time.Now()
	id := uuid.New().String()
	t := &Transaction{
		ID:             id,
		IdempotencyKey: req.IdempotencyKey,
		Amount:         req.Amount,
		Currency:       req.Currency,
		MerchantID:     req.MerchantID,
		CardLastFour:   req.CardLastFour,
		Status:         StatusCreated,
		CreatedAt:      now,
		UpdatedAt:      now,
		Timeline:       []TimelineEvent{},
	}
	t.addEvent(StatusCreated, StatusCreated, "transaction created")
	return t
}

// Transition moves the transaction to a new status, enforcing the state machine.
func (t *Transaction) Transition(to TransactionStatus, reason string) error {
	allowed := StatusTransitions[t.Status]
	for _, s := range allowed {
		if s == to {
			event := TimelineEvent{
				At:     time.Now(),
				From:   t.Status,
				To:     to,
				Reason: reason,
			}
			t.Timeline = append(t.Timeline, event)
			t.Status = to
			t.UpdatedAt = time.Now()
			return nil
		}
	}
	return fmt.Errorf("invalid transition: %s -> %s", t.Status, to)
}

func (t *Transaction) addEvent(from, to TransactionStatus, reason string) {
	t.Timeline = append(t.Timeline, TimelineEvent{
		At:     time.Now(),
		From:   from,
		To:     to,
		Reason: reason,
	})
}

// AmountFormatted returns a human-readable amount string.
func (t *Transaction) AmountFormatted() string {
	return fmt.Sprintf("%s %.2f", t.Currency, float64(t.Amount)/100.0)
}
