package models

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"
)

var ErrOperationConflict = errors.New("conflicting operation history payload")

// OperationType represents the type of operation
type OperationType string

const (
	OperationTypeTopup    OperationType = "TOPUP"
	OperationTypeTransfer OperationType = "TRANSFER"
)

// Operation represents an account operation in the analytics system
type Operation struct {
	ID            string
	AccountID     string
	OperationType OperationType
	Timestamp     time.Time
	Amount        Amount
	SenderID      string // Only populated for TRANSFER operations
	RecipientID   string // Only populated for TRANSFER operations
}

// PayloadFingerprint identifies the account-history projection, rather than a
// transport delivery. It is stable across replays and lets ClickHouse retain
// conflicting payloads as distinct keys so they can be rejected even before
// background merges run.
func (o Operation) PayloadFingerprint() string {
	canonical := strings.Join([]string{
		o.ID,
		o.AccountID,
		string(o.OperationType),
		strconv.FormatInt(o.Timestamp.UTC().Truncate(time.Millisecond).UnixMilli(), 10),
		amountMinorUnits(o.Amount.Value),
		o.Amount.CurrencyCode,
		o.SenderID,
		o.RecipientID,
	}, "\x00")
	sum := sha256.Sum256([]byte(canonical))
	return hex.EncodeToString(sum[:])
}

func amountMinorUnits(value string) string {
	minorUnits := strings.Replace(value, ".", "", 1)
	minorUnits = strings.TrimLeft(minorUnits, "0")
	if minorUnits == "" {
		return "0"
	}
	return minorUnits
}

// Amount represents a monetary amount with currency
type Amount struct {
	Value        string // Decimal value as string to preserve precision (e.g., "100.50")
	CurrencyCode string // ISO 4217 currency code (e.g., "RUB")
}
