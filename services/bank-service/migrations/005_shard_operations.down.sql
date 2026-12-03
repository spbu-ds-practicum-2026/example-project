DROP TABLE IF EXISTS bank_outbox;
DROP TABLE IF EXISTS topups;
DROP TABLE IF EXISTS transfer_credits;
DROP TABLE IF EXISTS shard_moves;
DROP TABLE IF EXISTS shard_control;
ALTER TABLE transfers DROP CONSTRAINT IF EXISTS transfers_status_check;
ALTER TABLE transfers ADD CONSTRAINT transfers_status_check CHECK (status IN ('PENDING','SUCCESS','FAILED'));
ALTER TABLE transfers ADD CONSTRAINT fk_sender FOREIGN KEY (sender_id) REFERENCES accounts(id) ON DELETE RESTRICT;
ALTER TABLE transfers ADD CONSTRAINT fk_recipient FOREIGN KEY (recipient_id) REFERENCES accounts(id) ON DELETE RESTRICT;
