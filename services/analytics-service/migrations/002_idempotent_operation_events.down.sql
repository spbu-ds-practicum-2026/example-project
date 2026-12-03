-- Copy back the projections written after the upgrade, retaining all history
-- before removing the canonical replay-safe table.
INSERT INTO operations (
    id, account_id, operation_type, timestamp,
    amount_value, amount_currency, sender_id, recipient_id
)
SELECT DISTINCT
    operation_id, account_id, operation_type, timestamp,
    amount_value, amount_currency, sender_id, recipient_id
FROM operation_events;

DROP TABLE IF EXISTS operation_events;
