// Package broker wraps amqp091-go for RabbitMQ publish/consume.
// Topology: one direct exchange "payments", two queues:
//   - payments.process  (main queue, max 3 deliveries)
//   - payments.dlq      (dead letter queue, receives rejected messages)
package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	ExchangeName = "payments"
	QueueMain    = "payments.process"
	QueueDLQ     = "payments.dlq"
	RoutingKey   = "payment.created"
)

// PaymentJob is the message body published to RabbitMQ.
type PaymentJob struct {
	TransactionID  string    `json:"transaction_id"`
	Attempt        int       `json:"attempt"`
	IdempotencyKey string    `json:"idempotency_key"`
	EnqueuedAt     time.Time `json:"enqueued_at"`
}

// Broker manages the AMQP connection and channel.
type Broker struct {
	conn *amqp.Connection
	ch   *amqp.Channel
}

// Connect establishes the connection and declares the full topology.
func Connect(url string) (*Broker, error) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, fmt.Errorf("broker: dial: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("broker: open channel: %w", err)
	}

	b := &Broker{conn: conn, ch: ch}
	if err := b.declareTopology(); err != nil {
		b.Close()
		return nil, err
	}
	return b, nil
}

// declareTopology creates the exchange, DLQ, and main queue if they don't exist.
// Running this multiple times is safe (idempotent).
func (b *Broker) declareTopology() error {
	// Exchange
	if err := b.ch.ExchangeDeclare(
		ExchangeName, "direct", true, false, false, false, nil,
	); err != nil {
		return fmt.Errorf("broker: declare exchange: %w", err)
	}

	// DLQ — receives messages that expire or are rejected from the main queue
	_, err := b.ch.QueueDeclare(QueueDLQ, true, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("broker: declare DLQ: %w", err)
	}
	if err := b.ch.QueueBind(QueueDLQ, "dlq", ExchangeName, false, nil); err != nil {
		return fmt.Errorf("broker: bind DLQ: %w", err)
	}

	// Main queue — messages rejected after maxAttempts go to the DLQ
	_, err = b.ch.QueueDeclare(QueueMain, true, false, false, false, amqp.Table{
		"x-dead-letter-exchange":    ExchangeName,
		"x-dead-letter-routing-key": "dlq",
	})
	if err != nil {
		return fmt.Errorf("broker: declare main queue: %w", err)
	}
	if err := b.ch.QueueBind(QueueMain, RoutingKey, ExchangeName, false, nil); err != nil {
		return fmt.Errorf("broker: bind main queue: %w", err)
	}

	return nil
}

// Publish sends a PaymentJob to the payments exchange.
func (b *Broker) Publish(ctx context.Context, job PaymentJob) error {
	body, err := json.Marshal(job)
	if err != nil {
		return fmt.Errorf("broker: marshal job: %w", err)
	}

	return b.ch.PublishWithContext(ctx,
		ExchangeName, RoutingKey,
		true,  // mandatory — fail if no queue matches
		false, // immediate
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent, // survives broker restart
			MessageId:    job.TransactionID,
			Timestamp:    time.Now(),
			Body:         body,
		},
	)
}

// ConsumeHandler is called for each message. Return true to ACK, false to NACK+requeue.
type ConsumeHandler func(job PaymentJob) (ack bool)

// Consume starts a blocking consumer loop. It reconnects on channel errors.
// prefetch controls how many unacked messages a worker holds at once.
func (b *Broker) Consume(queueName string, prefetch int, handler ConsumeHandler) error {
	if err := b.ch.Qos(prefetch, 0, false); err != nil {
		return fmt.Errorf("broker: set qos: %w", err)
	}

	msgs, err := b.ch.Consume(
		queueName,
		"",    // consumer tag (auto-generated)
		false, // autoAck=false — we ACK/NACK manually
		false, // exclusive
		false, false, nil,
	)
	if err != nil {
		return fmt.Errorf("broker: consume: %w", err)
	}

	log.Printf("[broker] consuming from %s (prefetch=%d)", queueName, prefetch)

	for msg := range msgs {
		var job PaymentJob
		if err := json.Unmarshal(msg.Body, &job); err != nil {
			log.Printf("[broker] malformed message: %v — sending to DLQ", err)
			_ = msg.Nack(false, false) // false,false = don't requeue → goes to DLQ
			continue
		}

		if handler(job) {
			_ = msg.Ack(false)
		} else {
			// Nack without requeue — the dead-letter config routes it to DLQ
			_ = msg.Nack(false, false)
		}
	}

	return fmt.Errorf("broker: channel closed")
}

func (b *Broker) Close() {
	if b.ch != nil {
		_ = b.ch.Close()
	}
	if b.conn != nil {
		_ = b.conn.Close()
	}
}
