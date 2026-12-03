-- The original transfer table assumes both accounts share one database. The
-- sender's shard is the system of record; recipient references are logical.
ALTER TABLE transfers DROP CONSTRAINT IF EXISTS fk_sender;
ALTER TABLE transfers DROP CONSTRAINT IF EXISTS fk_recipient;
ALTER TABLE transfers DROP CONSTRAINT IF EXISTS transfers_status_check;
ALTER TABLE transfers ALTER COLUMN status TYPE VARCHAR(20);
ALTER TABLE transfers ADD CONSTRAINT transfers_status_check
  CHECK (status IN ('PENDING','PREPARING','COMMITTING','SUCCESS','FAILED'));

CREATE TABLE IF NOT EXISTS shard_control (
  shard_id TEXT PRIMARY KEY,
  epoch BIGINT NOT NULL CHECK (epoch >= 0),
  writable BOOLEAN NOT NULL DEFAULT TRUE,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS shard_moves (
  account_id UUID PRIMARY KEY,
  source_shard TEXT NOT NULL,
  destination_shard TEXT NOT NULL,
  phase VARCHAR(16) NOT NULL CHECK (phase IN ('STARTED','COPIED','ROUTED','CLEANED')),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


CREATE TABLE IF NOT EXISTS transfer_credits (
  transfer_id UUID PRIMARY KEY,
  recipient_id UUID NOT NULL,
  amount_value NUMERIC(15,2) NOT NULL CHECK (amount_value > 0),
  amount_currency_code VARCHAR(3) NOT NULL CHECK (LENGTH(amount_currency_code)=3),
  status VARCHAR(16) NOT NULL CHECK (status IN ('PREPARED','CREDITED')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  completed_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_transfer_credits_recipient ON transfer_credits(recipient_id, created_at DESC);

CREATE TABLE IF NOT EXISTS topups (
  id UUID PRIMARY KEY,
  account_id UUID NOT NULL,
  amount_value NUMERIC(15,2) NOT NULL CHECK (amount_value > 0),
  amount_currency_code VARCHAR(3) NOT NULL CHECK (LENGTH(amount_currency_code)=3),
  balance_after_value NUMERIC(15,2) NOT NULL CHECK (balance_after_value >= 0),
  idempotency_key VARCHAR(255) NOT NULL UNIQUE,
  source TEXT NOT NULL DEFAULT '',
  external_transaction_id TEXT NOT NULL DEFAULT '',
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_topups_account_created ON topups(account_id, created_at DESC);

CREATE TABLE IF NOT EXISTS bank_outbox (
  id UUID PRIMARY KEY,
  transfer_id UUID NOT NULL UNIQUE,
  payload JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  published_at TIMESTAMPTZ,
  attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0)
);
CREATE INDEX IF NOT EXISTS idx_bank_outbox_pending ON bank_outbox(created_at) WHERE published_at IS NULL;
