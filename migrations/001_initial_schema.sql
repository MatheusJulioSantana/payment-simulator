-- migrations/001_initial_schema.sql
-- Run: psql $DATABASE_URL -f migrations/001_initial_schema.sql

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- ─── transactions ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS transactions (
    id               UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    idempotency_key  TEXT NOT NULL UNIQUE,
    amount           BIGINT NOT NULL CHECK (amount > 0),
    currency         CHAR(3) NOT NULL DEFAULT 'BRL',
    merchant_id      TEXT NOT NULL,
    card_last_four   CHAR(4) NOT NULL,
    status           TEXT NOT NULL DEFAULT 'created'
                         CHECK (status IN ('created','processing','authorized','failed','reversed','settled')),
    failure_reason   TEXT,
    retry_count      INT NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_transactions_status       ON transactions(status);
CREATE INDEX IF NOT EXISTS idx_transactions_merchant_id  ON transactions(merchant_id);
CREATE INDEX IF NOT EXISTS idx_transactions_created_at   ON transactions(created_at DESC);

-- ─── transaction_timeline ────────────────────────────────────────────────────
-- Immutable log of every state transition. Never UPDATE, only INSERT.
CREATE TABLE IF NOT EXISTS transaction_timeline (
    id             BIGSERIAL PRIMARY KEY,
    transaction_id UUID NOT NULL REFERENCES transactions(id),
    from_status    TEXT NOT NULL,
    to_status      TEXT NOT NULL,
    reason         TEXT,
    occurred_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_timeline_tx_id ON transaction_timeline(transaction_id);

-- ─── ledger_entries ──────────────────────────────────────────────────────────
-- Append-only double-entry ledger.
CREATE TABLE IF NOT EXISTS ledger_entries (
    id             BIGSERIAL PRIMARY KEY,
    transaction_id UUID NOT NULL REFERENCES transactions(id),
    entry_type     TEXT NOT NULL CHECK (entry_type IN ('debit','credit','reversal')),
    amount         BIGINT NOT NULL CHECK (amount > 0),
    currency       CHAR(3) NOT NULL DEFAULT 'BRL',
    account_from   TEXT NOT NULL,
    account_to     TEXT NOT NULL,
    description    TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_ledger_tx_id      ON ledger_entries(transaction_id);
CREATE INDEX IF NOT EXISTS idx_ledger_account_to ON ledger_entries(account_to);

-- ─── idempotency_keys ────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS idempotency_keys (
    key            TEXT PRIMARY KEY,
    transaction_id UUID NOT NULL REFERENCES transactions(id),
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at     TIMESTAMPTZ NOT NULL DEFAULT now() + INTERVAL '24 hours'
);

-- ─── auto updated_at ──────────────────────────────────────────────────────────
CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN NEW.updated_at = now(); RETURN NEW; END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_transactions_updated_at
    BEFORE UPDATE ON transactions
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
