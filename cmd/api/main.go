// cmd/api — HTTP API server.
// Config via env vars:
//   DATABASE_URL  postgres://user:pass@localhost:5432/payments
//   RABBITMQ_URL  amqp://guest:guest@localhost:5672/
//   PORT          8080 (default)
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/payment-simulator/internal/api/handler"
	"github.com/payment-simulator/internal/api/middleware"
	"github.com/payment-simulator/internal/broker"
	"github.com/payment-simulator/internal/db"
)

func main() {
	ctx := context.Background()

	dbURL    := getEnv("DATABASE_URL", "postgres://payments:payments@localhost:5432/payments?sslmode=disable")
	rabbitURL := getEnv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
	port     := getEnv("PORT", "8080")

	log.Println("[api] connecting to postgres...")
	pool, err := db.Connect(ctx, dbURL)
	if err != nil {
		log.Fatalf("[api] postgres: %v", err)
	}
	defer pool.Close()

	log.Println("[api] connecting to rabbitmq...")
	b, err := broker.Connect(rabbitURL)
	if err != nil {
		log.Fatalf("[api] rabbitmq: %v", err)
	}
	defer b.Close()

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery(), middleware.Logger(), middleware.RequestID())

	h := handler.New(pool, b)

	r.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok", "time": time.Now()})
	})

	v1 := r.Group("/v1")
	v1.POST("/payments",              h.CreatePayment)
	v1.GET("/payments",               h.ListPayments)
	v1.GET("/payments/:id",           h.GetPayment)
	v1.POST("/payments/:id/reverse",  h.ReversePayment)
	v1.GET("/reconcile",              h.Reconcile)

	srv := &http.Server{Addr: ":" + port, Handler: r}

	go func() {
		log.Printf("[api] listening on :%s", port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("[api] listen: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("[api] shutting down...")
	ctx2, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx2)
	log.Println("[api] stopped")
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
