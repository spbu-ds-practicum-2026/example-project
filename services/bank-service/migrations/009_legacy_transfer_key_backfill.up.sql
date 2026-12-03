-- Materialize only operations that predate the global key-owner registry.
-- Startup drains this queue before the Bank begins serving requests.
CREATE TABLE IF NOT EXISTS transfer_key_backfill (
  operation_id UUID PRIMARY KEY,
  idempotency_key VARCHAR(255) NOT NULL,
  sender_id UUID NOT NULL,
  recipient_id UUID NOT NULL,
  amount_value NUMERIC(15,2) NOT NULL,
  amount_currency_code VARCHAR(3) NOT NULL,
  status VARCHAR(16) NOT NULL,
  message TEXT NOT NULL DEFAULT '',
  created_at TIMESTAMPTZ NOT NULL,
  completed_at TIMESTAMPTZ
);

INSERT INTO transfer_key_backfill(
  operation_id,idempotency_key,sender_id,recipient_id,amount_value,
  amount_currency_code,status,message,created_at,completed_at
)
SELECT id,idempotency_key,sender_id,recipient_id,amount_value,
       amount_currency_code,status,COALESCE(message,''),created_at,completed_at
FROM transfers
ON CONFLICT(operation_id) DO NOTHING;
