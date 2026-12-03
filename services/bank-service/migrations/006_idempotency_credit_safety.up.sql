-- Stable idempotency ownership is independent of the account ring. The key
-- owner ring is anchored to the initial HA shards so account shard expansion
-- does not remap existing idempotency records.
CREATE TABLE IF NOT EXISTS transfer_idempotency (
  idempotency_key VARCHAR(255) PRIMARY KEY,
  operation_id UUID NOT NULL UNIQUE,
  sender_id UUID NOT NULL,
  recipient_id UUID NOT NULL,
  amount_value NUMERIC(15,2) NOT NULL CHECK (amount_value > 0),
  amount_currency_code VARCHAR(3) NOT NULL CHECK (LENGTH(amount_currency_code)=3),
  status VARCHAR(16) NOT NULL CHECK (status IN ('RESERVED','SUCCESS','FAILED')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS shard_moves (
  account_id UUID PRIMARY KEY,
  source_shard TEXT NOT NULL,
  destination_shard TEXT NOT NULL,
  phase VARCHAR(16) NOT NULL CHECK (phase IN ('STARTED','COPIED','ROUTED','CLEANED')),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE accounts ADD COLUMN IF NOT EXISTS reserved_credit_value NUMERIC(15,2) NOT NULL DEFAULT 0 CHECK (reserved_credit_value >= 0);
ALTER TABLE topups ADD COLUMN IF NOT EXISTS balance_after_value NUMERIC(15,2) NOT NULL DEFAULT 0 CHECK (balance_after_value >= 0);
ALTER TABLE transfer_credits ADD COLUMN IF NOT EXISTS sender_id UUID;
ALTER TABLE transfer_credits DROP CONSTRAINT IF EXISTS transfer_credits_status_check;
ALTER TABLE transfer_credits ADD CONSTRAINT transfer_credits_status_check CHECK (status IN ('PREPARED','CREDITED','CANCELLED'));

-- Preserve in-flight work created by an earlier release that did not persist
-- the destination's capacity reservation.
UPDATE accounts a SET reserved_credit_value = COALESCE((SELECT SUM(c.amount_value) FROM transfer_credits c WHERE c.recipient_id=a.id AND c.status='PREPARED'),0);
UPDATE topups t SET balance_after_value = a.balance_value FROM accounts a WHERE a.id=t.account_id AND t.balance_after_value=0;
