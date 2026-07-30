// Package handler implementa os HTTP handlers para a payment API.
package handler

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/payment-simulator/internal/antifraud"
	"github.com/payment-simulator/internal/broker"
	"github.com/payment-simulator/internal/db"
	"github.com/payment-simulator/internal/payment"
)

type Handler struct {
	db     *db.Pool
	broker *broker.Broker
	fraud  *antifraud.Engine
}

func New(database *db.Pool, b *broker.Broker) *Handler {
	return &Handler{db: database, broker: b, fraud: antifraud.NewEngine()}
}

// ─── POST /v1/payments ────────────────────────────────────────────────────────

type createPaymentRequest struct {
	IdempotencyKey string `json:"idempotency_key" binding:"required"`
	Amount         int64  `json:"amount"          binding:"required,min=1"`
	Currency       string `json:"currency"`
	MerchantID     string `json:"merchant_id"     binding:"required"`
	CardLastFour   string `json:"card_last_four"  binding:"required,len=4"`
}

func (h *Handler) CreatePayment(c *gin.Context) {
	var req createPaymentRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if req.Currency == "" {
		req.Currency = "BRL"
	}

	ctx := c.Request.Context()

	// ── Idempotency check ─────────────────────────────────────────────────────
	existing, err := h.db.GetTransactionByIdempotencyKey(ctx, req.IdempotencyKey)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "db error"})
		return
	}
	if existing != nil {
		c.JSON(http.StatusOK, gin.H{"transaction": existing, "idempotent": true})
		return
	}

	// ── Build transaction ─────────────────────────────────────────────────────
	now := time.Now()
	tx := &payment.Transaction{
		ID:             uuid.New().String(),
		IdempotencyKey: req.IdempotencyKey,
		Amount:         req.Amount,
		Currency:       req.Currency,
		MerchantID:     req.MerchantID,
		CardLastFour:   req.CardLastFour,
		Status:         payment.StatusCreated,
		CreatedAt:      now,
		UpdatedAt:      now,
	}

	// ── Antifraud síncrono (antes de persistir) ────────────────────────────────
	decision := h.fraud.Evaluate(tx)
	if !decision.Approved {
		tx.Status = payment.StatusFailed
		tx.FailureReason = "fraud: " + decision.Reason
		if err := h.db.CreateTransactionAndRecord(ctx, tx, payment.StatusCreated, payment.StatusFailed, tx.FailureReason); err != nil {
			if existing := h.findIdempotentTransaction(ctx, req.IdempotencyKey); existing != nil {
				c.JSON(http.StatusOK, gin.H{"transaction": existing, "idempotent": true})
				return
			}
			c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to save blocked transaction"})
			return
		}
		c.JSON(http.StatusUnprocessableEntity, gin.H{
			"error":       "payment blocked by antifraud",
			"reason":      decision.Reason,
			"score":       decision.Score,
			"transaction": tx,
		})
		return
	}

	// ── Persist + idempotency key ─────────────────────────────────────────────
	if err := h.db.CreateTransactionAndRecord(ctx, tx, payment.StatusCreated, payment.StatusCreated, "created"); err != nil {
		if existing := h.findIdempotentTransaction(ctx, req.IdempotencyKey); existing != nil {
			c.JSON(http.StatusOK, gin.H{"transaction": existing, "idempotent": true})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to save transaction"})
		return
	}

	// ── Publica no RabbitMQ ────────────────────────────────────────────────────
	job := broker.PaymentJob{
		TransactionID:  tx.ID,
		Attempt:        1,
		IdempotencyKey: req.IdempotencyKey,
		EnqueuedAt:     time.Now(),
	}
	if err := h.broker.Publish(ctx, job); err != nil {
		_ = h.db.FailFromStatusAndRecord(ctx, tx.ID, payment.StatusCreated, "broker publish error", 0)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to enqueue payment"})
		return
	}

	c.JSON(http.StatusAccepted, gin.H{
		"transaction": tx,
		"message":     "payment accepted and queued for processing",
	})
}

func (h *Handler) findIdempotentTransaction(ctx context.Context, key string) *payment.Transaction {
	existing, err := h.db.GetTransactionByIdempotencyKey(ctx, key)
	if err != nil {
		return nil
	}
	return existing
}

// ─── GET /v1/payments/:id ─────────────────────────────────────────────────────

func (h *Handler) GetPayment(c *gin.Context) {
	id := c.Param("id")
	ctx := c.Request.Context()

	// Aceita UUID completo ou prefixo (ex: "c18f5d36") — útil no sandbox
	tx, err := h.db.GetTransactionByPrefix(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			c.JSON(http.StatusNotFound, gin.H{"error": "transaction not found"})
		} else {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "db error"})
		}
		return
	}

	timeline, err := h.db.GetTimeline(ctx, tx.ID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to load timeline"})
		return
	}
	tx.Timeline = timeline

	c.JSON(http.StatusOK, tx)
}

// ─── GET /v1/payments ─────────────────────────────────────────────────────────

func (h *Handler) ListPayments(c *gin.Context) {
	ctx := c.Request.Context()
	txs, err := h.db.ListTransactions(ctx, 50)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "db error"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"transactions": txs, "count": len(txs)})
}

// ─── POST /v1/payments/:id/reverse ───────────────────────────────────────────

func (h *Handler) ReversePayment(c *gin.Context) {
	id := c.Param("id")
	ctx := c.Request.Context()

	// Aceita UUID completo ou prefixo
	tx, err := h.db.GetTransactionByPrefix(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			c.JSON(http.StatusNotFound, gin.H{"error": "transaction not found"})
		} else {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "db error"})
		}
		return
	}

	if tx.Status != payment.StatusAuthorized && tx.Status != payment.StatusSettled {
		c.JSON(http.StatusUnprocessableEntity, gin.H{
			"error":          "only authorized or settled transactions can be reversed",
			"current_status": tx.Status,
		})
		return
	}

	// ReverseAndRecord é atômico: status=reversed + timeline + ledger estorno
	// em uma única Tx Postgres. Se qualquer um falhar, nada é persistido.
	if err := h.db.ReverseAndRecord(ctx, tx.ID, tx.MerchantID, tx.Currency, tx.Amount, tx.Status); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to reverse"})
		return
	}

	c.JSON(http.StatusOK, gin.H{"message": "transaction reversed", "transaction_id": tx.ID})
}

// ─── GET /v1/reconcile ────────────────────────────────────────────────────────

func (h *Handler) Reconcile(c *gin.Context) {
	ctx := context.Background()
	report, err := h.db.Reconcile(ctx)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "reconciliation failed"})
		return
	}
	c.JSON(http.StatusOK, report)
}
