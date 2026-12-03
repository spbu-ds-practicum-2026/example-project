-- Earlier Bank versions published after commit. Replay completed operations
-- with their original IDs so Analytics also receives events missed on upgrade.
WITH operations AS (
    SELECT id, idempotency_key, amount_value, amount_currency_code,
           COALESCE(completed_at, created_at) AS occurred,
           jsonb_build_object('eventType', 'transfer.completed',
                              'senderId', sender_id, 'recipientId', recipient_id,
                              'message', 'Transfer completed successfully') AS detail
    FROM transfers WHERE status = 'SUCCESS'
    UNION ALL
    SELECT id, idempotency_key, amount_value, amount_currency_code, created_at,
           jsonb_build_object('eventType', 'topup.completed', 'accountId', account_id,
                              'message', 'Account topped up successfully')
    FROM topups
), missing AS (
    SELECT operations.*,
           to_char(occurred AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS stamp
    FROM operations
    WHERE NOT EXISTS (SELECT 1 FROM bank_outbox WHERE transfer_id = operations.id)
)
INSERT INTO bank_outbox (id, transfer_id, created_at, payload)
SELECT id, id, occurred, detail || jsonb_build_object(
    'eventId', id, 'operationId', id, 'idempotencyKey', idempotency_key,
    'timestamp', stamp, 'eventTimestamp', stamp, 'status', 'SUCCESS',
    'amount', jsonb_build_object('value', amount_value::text, 'currencyCode', amount_currency_code))
FROM missing
ON CONFLICT (transfer_id) DO NOTHING;
