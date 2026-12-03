ALTER TABLE transfer_credits DROP CONSTRAINT IF EXISTS transfer_credits_status_check;
DELETE FROM transfer_credits WHERE status='CANCELLED';
ALTER TABLE transfer_credits ADD CONSTRAINT transfer_credits_status_check CHECK (status IN ('PREPARED','CREDITED'));
ALTER TABLE transfer_credits DROP COLUMN IF EXISTS sender_id;
ALTER TABLE topups DROP COLUMN IF EXISTS balance_after_value;
ALTER TABLE accounts DROP COLUMN IF EXISTS reserved_credit_value;
DROP TABLE IF EXISTS transfer_idempotency;
