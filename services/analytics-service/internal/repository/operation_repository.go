package repository

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/spbu-ds-practicum-2026/example-project/services/analytics-service/internal/db"
	"github.com/spbu-ds-practicum-2026/example-project/services/analytics-service/internal/models"
)

// OperationRepository handles durable operation history in ClickHouse.
type OperationRepository struct {
	db *db.ClickHouseClient
}

func NewOperationRepository(db *db.ClickHouseClient) *OperationRepository {
	return &OperationRepository{db: db}
}

// InsertOperation preserves the API consumed by AnalyticsService. Bank events
// use InsertOperations so both transfer projections share one insert block.
func (r *OperationRepository) InsertOperation(ctx context.Context, operation *models.Operation) error {
	return r.InsertOperations(ctx, []*models.Operation{operation})
}

// InsertOperations writes every account projection for one bank event in one
// ClickHouse insert block, then reads them back and verifies the canonical
// payload. The read-after-write makes ambiguous insert outcomes safe: a replay
// sees the same fingerprint and succeeds; a conflicting payload fails before
// the broker delivery is acknowledged.
func (r *OperationRepository) InsertOperations(ctx context.Context, operations []*models.Operation) error {
	_, err := r.InsertEvent(ctx, operations)
	return err
}

// InsertEvent reports whether it wrote any new account projections. The flag
// lets the demo failpoint fire only for a fresh durable insert, not a replay
// after process restart.
func (r *OperationRepository) InsertEvent(ctx context.Context, operations []*models.Operation) (bool, error) {
	if len(operations) == 0 {
		return false, fmt.Errorf("at least one operation projection is required")
	}
	if operations[0] == nil || operations[0].ID == "" {
		return false, fmt.Errorf("operation ID is required")
	}
	operationID := operations[0].ID
	expectedByAccount := make(map[string]*models.Operation, len(operations))
	for _, op := range operations {
		if op == nil || op.ID != operationID {
			return false, fmt.Errorf("%w: all projections must share one non-empty operation ID", models.ErrInvalidBankEvent)
		}
		if op.AccountID == "" {
			return false, fmt.Errorf("%w: account ID is required", models.ErrInvalidBankEvent)
		}
		if previous, exists := expectedByAccount[op.AccountID]; exists && previous.PayloadFingerprint() != op.PayloadFingerprint() {
			return false, fmt.Errorf("%w: event has conflicting projections for account %s", models.ErrInvalidBankEvent, op.AccountID)
		}
		expectedByAccount[op.AccountID] = op
	}

	missing, err := r.findMissingProjections(ctx, operationID, expectedByAccount)
	if err != nil {
		return false, err
	}
	if len(missing) == 0 {
		return false, nil
	}
	batch, err := r.db.Conn().PrepareBatch(ctx, `
		INSERT INTO operation_events (
			operation_id, account_id, operation_type, timestamp,
			amount_value, amount_currency, sender_id, recipient_id, payload_fingerprint
		)
	`)
	if err != nil {
		return false, fmt.Errorf("prepare ClickHouse operation insert: %w", err)
	}
	for _, op := range missing {
		if err := batch.Append(
			op.ID,
			op.AccountID,
			string(op.OperationType),
			op.Timestamp.UTC().Truncate(time.Millisecond),
			op.Amount.Value,
			op.Amount.CurrencyCode,
			op.SenderID,
			op.RecipientID,
			op.PayloadFingerprint(),
		); err != nil {
			_ = batch.Abort()
			return false, fmt.Errorf("append operation %s for account %s: %w", op.ID, op.AccountID, err)
		}
	}
	if err := batch.Send(); err != nil {
		return false, fmt.Errorf("insert operation event %s: %w", operationID, err)
	}
	if err := r.verifyEvent(ctx, operationID, operations); err != nil {
		return false, fmt.Errorf("verify durable operation event %s: %w", operationID, err)
	}
	return true, nil
}

func (r *OperationRepository) findMissingProjections(ctx context.Context, operationID string, expected map[string]*models.Operation) ([]*models.Operation, error) {
	rows, err := r.db.Conn().Query(ctx, `
		SELECT account_id, any(payload_fingerprint), uniqExact(payload_fingerprint)
		FROM operation_events
		WHERE operation_id = ?
		GROUP BY account_id
	`, operationID)
	if err != nil {
		return nil, fmt.Errorf("read existing operation projections: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var accountID, fingerprint string
		var fingerprintCount uint64
		if err := rows.Scan(&accountID, &fingerprint, &fingerprintCount); err != nil {
			return nil, fmt.Errorf("scan existing operation projection: %w", err)
		}
		op, ok := expected[accountID]
		if !ok {
			return nil, fmt.Errorf("%w: operation ID is already associated with unexpected account %s", models.ErrOperationConflict, accountID)
		}
		if fingerprintCount != 1 || fingerprint != op.PayloadFingerprint() {
			return nil, fmt.Errorf("%w for account %s (stored=%s expected=%s versions=%d)", models.ErrOperationConflict, accountID, fingerprint, op.PayloadFingerprint(), fingerprintCount)
		}
		delete(expected, accountID)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate existing operation projections: %w", err)
	}
	missing := make([]*models.Operation, 0, len(expected))
	for _, op := range expected {
		missing = append(missing, op)
	}
	return missing, nil
}

// verifyEvent confirms all expected projections are visible and rejects both
// payload conflicts and projections from a conflicting account set. Since the
// sorting key includes the fingerprint, ClickHouse merges cannot erase the
// evidence of a conflicting delivery.
func (r *OperationRepository) verifyEvent(ctx context.Context, operationID string, expected []*models.Operation) error {
	expectedByAccount := make(map[string]string, len(expected))
	for _, op := range expected {
		fingerprint := op.PayloadFingerprint()
		if old, ok := expectedByAccount[op.AccountID]; ok && old != fingerprint {
			return fmt.Errorf("%w: event has conflicting projections for account %s", models.ErrInvalidBankEvent, op.AccountID)
		}
		expectedByAccount[op.AccountID] = fingerprint
	}
	rows, err := r.db.Conn().Query(ctx, `
		SELECT account_id, any(payload_fingerprint), uniqExact(payload_fingerprint)
		FROM operation_events
		WHERE operation_id = ?
		GROUP BY account_id
	`, operationID)
	if err != nil {
		return fmt.Errorf("query event projections: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var accountID string
		var actualFingerprint string
		var fingerprintCount uint64
		if err := rows.Scan(&accountID, &actualFingerprint, &fingerprintCount); err != nil {
			return fmt.Errorf("scan event projection: %w", err)
		}
		fingerprint, ok := expectedByAccount[accountID]
		if !ok {
			return fmt.Errorf("%w: operation ID is already associated with unexpected account %s", models.ErrOperationConflict, accountID)
		}
		if fingerprintCount != 1 {
			return fmt.Errorf("%w for account %s (%d payloads)", models.ErrOperationConflict, accountID, fingerprintCount)
		}
		if actualFingerprint != fingerprint {
			return fmt.Errorf("%w for account %s", models.ErrOperationConflict, accountID)
		}
		delete(expectedByAccount, accountID)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate event projections: %w", err)
	}
	if len(expectedByAccount) != 0 {
		return fmt.Errorf("operation event is not fully visible yet; missing projections for %v", mapKeys(expectedByAccount))
	}
	return nil
}

// ListAccountOperations returns a stable page ordered by timestamp descending,
// then operation ID descending. afterID remains the last operation ID for wire
// compatibility; its timestamp is looked up so equal-timestamp rows are never
// skipped or repeated between pages.
func (r *OperationRepository) ListAccountOperations(
	ctx context.Context,
	accountID string,
	limit int32,
	afterID string,
) ([]*models.Operation, error) {
	var cursorTimestamp time.Time
	if afterID != "" {
		rows, err := r.db.Conn().Query(ctx, `
			SELECT any(timestamp), uniqExact(payload_fingerprint)
			FROM operation_events
			WHERE account_id = ? AND operation_id = ?
			GROUP BY operation_id
		`, accountID, afterID)
		if err != nil {
			return nil, fmt.Errorf("find history cursor %s: %w", afterID, err)
		}
		if !rows.Next() {
			rows.Close()
			if err := rows.Err(); err != nil {
				return nil, fmt.Errorf("read history cursor %s: %w", afterID, err)
			}
			return nil, fmt.Errorf("history cursor %s was not found for account %s", afterID, accountID)
		}
		var fingerprintCount uint64
		if err := rows.Scan(&cursorTimestamp, &fingerprintCount); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan history cursor %s: %w", afterID, err)
		}
		rows.Close()
		if fingerprintCount != 1 {
			return nil, fmt.Errorf("history cursor %s has conflicting payloads", afterID)
		}
	}

	query := `
		SELECT
			operation_id, account_id, raw_type, op_timestamp,
			decimal_value, raw_currency, raw_sender, raw_recipient,
			representative_fingerprint, fingerprint_count
		FROM (
			SELECT
				operation_id,
				account_id,
				any(operation_type) AS raw_type,
				any(timestamp) AS op_timestamp,
				toString(any(amount_value)) AS decimal_value,
				any(amount_currency) AS raw_currency,
				any(sender_id) AS raw_sender,
				any(recipient_id) AS raw_recipient,
				any(payload_fingerprint) AS representative_fingerprint,
				uniqExact(payload_fingerprint) AS fingerprint_count
			FROM operation_events
			WHERE account_id = ?
			GROUP BY operation_id, account_id
		)
		WHERE 1 = 1
	`
	args := []any{accountID}
	if afterID != "" {
		query += ` AND (op_timestamp < ? OR (op_timestamp = ? AND operation_id < ?))`
		args = append(args, cursorTimestamp, cursorTimestamp, afterID)
	}
	query += ` ORDER BY op_timestamp DESC, operation_id DESC`
	if limit > 0 {
		query += ` LIMIT ?`
		args = append(args, limit)
	}
	rows, err := r.db.Conn().Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query operations for account %s: %w", accountID, err)
	}
	defer rows.Close()

	operations := make([]*models.Operation, 0)
	for rows.Next() {
		var op models.Operation
		var operationType, amountValue, fingerprint string
		var fingerprintCount uint64
		if err := rows.Scan(
			&op.ID,
			&op.AccountID,
			&operationType,
			&op.Timestamp,
			&amountValue,
			&op.Amount.CurrencyCode,
			&op.SenderID,
			&op.RecipientID,
			&fingerprint,
			&fingerprintCount,
		); err != nil {
			return nil, fmt.Errorf("scan operation row: %w", err)
		}
		if fingerprintCount != 1 {
			return nil, fmt.Errorf("operation %s has %d conflicting history payloads", op.ID, fingerprintCount)
		}
		op.OperationType = models.OperationType(operationType)
		formattedAmount, err := formatAmount(amountValue)
		if err != nil {
			return nil, fmt.Errorf("format amount for operation %s: %w", op.ID, err)
		}
		op.Amount.Value = formattedAmount
		operations = append(operations, &op)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate operations for account %s: %w", accountID, err)
	}
	return operations, nil
}

func formatAmount(value string) (string, error) {
	whole, fraction, hasDecimal := strings.Cut(value, ".")
	if whole == "" {
		return "", fmt.Errorf("missing integer part in decimal %q", value)
	}
	for _, digit := range whole {
		if digit < '0' || digit > '9' {
			return "", fmt.Errorf("invalid decimal %q", value)
		}
	}
	if !hasDecimal {
		return whole + ".00", nil
	}
	if len(fraction) > 2 || len(fraction) == 0 {
		return "", fmt.Errorf("expected at most two fractional digits in %q", value)
	}
	for _, digit := range fraction {
		if digit < '0' || digit > '9' {
			return "", fmt.Errorf("invalid decimal %q", value)
		}
	}
	if len(fraction) == 1 {
		fraction += "0"
	}
	return whole + "." + fraction, nil
}

func mapKeys[V any](values map[string]V) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	return keys
}
