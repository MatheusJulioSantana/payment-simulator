// Package testhelper fornece utilitários para testes de integração.
//
// Levanta um container Postgres real via testcontainers-go, roda as migrations
// e devolve um *db.Pool pronto para uso. Subir um container por pacote (via
// TestMain) é a estratégia certa: mais rápido que um container por teste,
// e cada teste limpa as tabelas com TruncateAll para manter isolamento.
//
// Se DATABASE_URL estiver setada no ambiente, o container é pulado e o banco
// externo é usado — útil para CI com serviço Postgres dedicado.
package testhelper

import (
	"context"
	"log"
	"os"
	"path/filepath"
	"runtime"

	"testing"

	"github.com/payment-simulator/internal/db"
	"github.com/payment-simulator/internal/payment"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
)

// NewPostgres levanta (ou reutiliza) um Postgres e retorna pool + cleanup.
// Use em TestMain via NewPostgresForMain, ou diretamente em testes individuais.
func NewPostgres(tb testing.TB) (*db.Pool, func()) {
	tb.Helper()
	pool, cleanup := startPostgres(func(msg string) { tb.Log(msg) }, func(msg string) { tb.Fatalf(msg) })
	return pool, cleanup
}

// NewPostgresForMain é igual a NewPostgres mas sem testing.TB — para uso em TestMain
// onde ainda não temos um *testing.T disponível.
func NewPostgresForMain() (*db.Pool, func()) {
	return startPostgres(
		func(msg string) { log.Println(msg) },
		func(msg string) { log.Fatal(msg) },
	)
}

func startPostgres(logf, fatalf func(string)) (*db.Pool, func()) {
	ctx := context.Background()

	// CI: banco externo via DATABASE_URL
	if dsn := os.Getenv("DATABASE_URL"); dsn != "" {
		pool, err := db.Connect(ctx, dsn)
		if err != nil {
			fatalf("testhelper: connect to DATABASE_URL: " + err.Error())
			return nil, nil
		}
		logf("testhelper: usando banco externo DATABASE_URL")
		return pool, func() { pool.Close() }
	}

	// Caminho absoluto para o migration file, independente de onde go test é chamado
	_, thisFile, _, _ := runtime.Caller(0)
	migrationFile := filepath.Join(filepath.Dir(thisFile), "..", "..", "migrations", "001_initial_schema.sql")

	ctr, err := tcpostgres.Run(ctx,
		"postgres:16-alpine",
		tcpostgres.WithDatabase("payments_test"),
		tcpostgres.WithUsername("payments"),
		tcpostgres.WithPassword("payments"),
		tcpostgres.WithInitScripts(migrationFile),
		tcpostgres.BasicWaitStrategies(),
	)
	if err != nil {
		fatalf("testhelper: start postgres container: " + err.Error())
		return nil, nil
	}

	dsn, err := ctr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		fatalf("testhelper: connection string: " + err.Error())
		return nil, nil
	}

	pool, err := db.Connect(ctx, dsn)
	if err != nil {
		fatalf("testhelper: db connect: " + err.Error())
		return nil, nil
	}

	logf("testhelper: postgres container pronto")
	return pool, func() {
		pool.Close()
		if err := ctr.Terminate(ctx); err != nil {
			logf("testhelper: terminate container: " + err.Error())
		}
	}
}

// TruncateAll limpa todas as tabelas entre testes para garantir isolamento.
// Sempre chame no início de cada Test* que usa o banco compartilhado.
func TruncateAll(tb testing.TB, pool *db.Pool) {
	tb.Helper()
	_, err := pool.RawPool().Exec(context.Background(), `
		TRUNCATE TABLE ledger_entries, transaction_timeline, idempotency_keys, transactions
		RESTART IDENTITY CASCADE
	`)
	if err != nil {
		tb.Fatalf("testhelper: truncate: %v", err)
	}
}

// MustInsertTx insere uma transação de teste; falha o teste em caso de erro.
func MustInsertTx(tb testing.TB, pool *db.Pool, tx *payment.Transaction) {
	tb.Helper()
	if err := pool.InsertTransaction(context.Background(), tx); err != nil {
		tb.Fatalf("testhelper: insert transaction: %v", err)
	}
}
