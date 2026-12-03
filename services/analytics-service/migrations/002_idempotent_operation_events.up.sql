-- Keep the v1 `operations` table intact and copy its rows into the canonical
-- replay-safe table. The event-history table stores account projections under
-- their own payload fingerprint: equal replays share a sorting key and are
-- collapsed by ReplacingMergeTree, while conflicting payloads remain visible
-- as different keys and can be rejected by the consumer before ACK.
CREATE TABLE IF NOT EXISTS operation_events (
    operation_id String,
    account_id String,
    operation_type String,
    timestamp DateTime64(3, 'UTC'),
    amount_value Decimal(18, 2),
    amount_currency String,
    sender_id String,
    recipient_id String,
    payload_fingerprint String,
    created_at DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree()
ORDER BY (account_id, operation_id, payload_fingerprint)
PRIMARY KEY (account_id, operation_id);

-- v1 used MergeTree and could contain duplicate operation projections. DISTINCT
-- removes byte-identical legacy rows during the one-time bootstrap. The hash
-- components and ordering match Operation.PayloadFingerprint in Go.
INSERT INTO operation_events (
    operation_id, account_id, operation_type, timestamp,
    amount_value, amount_currency, sender_id, recipient_id, payload_fingerprint
)
SELECT DISTINCT
    id,
    account_id,
    toString(operation_type),
    timestamp,
    amount_value,
    amount_currency,
    sender_id,
    recipient_id,
    lower(hex(SHA256(concat(
        id, char(0),
        account_id, char(0),
        toString(operation_type), char(0),
        toString(toUnixTimestamp64Milli(timestamp)), char(0),
        toString(toInt64(amount_value * 100)), char(0),
        amount_currency, char(0),
        sender_id, char(0),
        recipient_id
    ))))
FROM operations;
