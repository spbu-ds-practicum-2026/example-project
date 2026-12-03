package models

import (
	"errors"
	"fmt"
	"regexp"
	"time"
)

var ErrInvalidBankEvent = errors.New("invalid bank operation event")

// BankOperationEvent is the stable JSON envelope published by Bank's outbox.
// Transfer and top-up events intentionally share one envelope so they can be
// consumed and replayed through the same at-least-once pipeline.
type BankOperationEvent struct {
	EventID        string `json:"eventId"`
	EventType      string `json:"eventType"`
	EventTimestamp string `json:"eventTimestamp"`
	OperationID    string `json:"operationId"`
	SenderID       string `json:"senderId,omitempty"`
	RecipientID    string `json:"recipientId,omitempty"`
	AccountID      string `json:"accountId,omitempty"`
	Amount         Amount `json:"amount"`
	IdempotencyKey string `json:"idempotencyKey"`
	Status         string `json:"status"`
	Timestamp      string `json:"timestamp"`
	Message        string `json:"message,omitempty"`
}

// TransferCompletedEvent remains as a source-compatible name for older tests
// and consumers while the envelope now also represents top-ups.
type TransferCompletedEvent = BankOperationEvent

var (
	amountPattern   = regexp.MustCompile(`^[0-9]+\.[0-9]{2}$`)
	currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)
)

// Operations validates an event and returns its account-history projections.
// A transfer has one projection per account; a top-up has one projection.
func (e BankOperationEvent) Operations() ([]*Operation, error) {
	if e.EventID == "" {
		return nil, fmt.Errorf("event ID is required")
	}
	if e.OperationID == "" {
		return nil, fmt.Errorf("operation ID is required")
	}
	if e.IdempotencyKey == "" {
		return nil, fmt.Errorf("idempotency key is required")
	}
	if e.Status != "SUCCESS" {
		return nil, fmt.Errorf("only SUCCESS events are processed, got %q", e.Status)
	}
	if !amountPattern.MatchString(e.Amount.Value) {
		return nil, fmt.Errorf("amount must have exactly two decimal places")
	}
	if !currencyPattern.MatchString(e.Amount.CurrencyCode) {
		return nil, fmt.Errorf("currency code must be a three-letter uppercase code")
	}
	if _, err := time.Parse(time.RFC3339Nano, e.EventTimestamp); err != nil {
		return nil, fmt.Errorf("invalid event timestamp: %w", err)
	}
	timestamp, err := time.Parse(time.RFC3339Nano, e.Timestamp)
	if err != nil {
		return nil, fmt.Errorf("invalid operation timestamp: %w", err)
	}
	// The history API exposes millisecond timestamps. Persist exactly that
	// precision so old DateTime64(3) records can be bootstrapped consistently.
	timestamp = timestamp.UTC().Truncate(time.Millisecond)
	base := Operation{
		ID:        e.OperationID,
		Timestamp: timestamp,
		Amount:    e.Amount,
	}

	switch e.EventType {
	case "transfer.completed":
		if e.SenderID == "" || e.RecipientID == "" {
			return nil, fmt.Errorf("sender and recipient IDs are required for transfers")
		}
		if e.AccountID != "" {
			return nil, fmt.Errorf("account ID is not valid for transfer events")
		}
		return []*Operation{
			{ID: base.ID, AccountID: e.SenderID, OperationType: OperationTypeTransfer, Timestamp: base.Timestamp, Amount: base.Amount, SenderID: e.SenderID, RecipientID: e.RecipientID},
			{ID: base.ID, AccountID: e.RecipientID, OperationType: OperationTypeTransfer, Timestamp: base.Timestamp, Amount: base.Amount, SenderID: e.SenderID, RecipientID: e.RecipientID},
		}, nil
	case "topup.completed":
		if e.AccountID == "" {
			return nil, fmt.Errorf("account ID is required for top-up events")
		}
		if e.SenderID != "" || e.RecipientID != "" {
			return nil, fmt.Errorf("sender and recipient IDs are not valid for top-up events")
		}
		return []*Operation{{
			ID: base.ID, AccountID: e.AccountID, OperationType: OperationTypeTopup,
			Timestamp: base.Timestamp, Amount: base.Amount,
		}}, nil
	default:
		return nil, fmt.Errorf("unsupported event type %q", e.EventType)
	}
}
