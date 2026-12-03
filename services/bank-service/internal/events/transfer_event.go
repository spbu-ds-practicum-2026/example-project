// Code generated from AsyncAPI specification. DO NOT EDIT.
package events

import "time"

// TransferCompletedEvent represents the event emitted when a money transfer is successfully completed
type TransferCompletedEvent struct {
	// Unique identifier for this event instance
	EventID string `json:"eventId"`

	// Type of the event
	EventType string `json:"eventType"`

	// Timestamp when the event was created (ISO 8601)
	EventTimestamp time.Time `json:"eventTimestamp"`

	// Unique identifier of the transfer operation
	OperationID string `json:"operationId"`

	// Unique identifier of the sender's account
	SenderID string `json:"senderId"`

	// Unique identifier of the recipient's account
	RecipientID string `json:"recipientId"`

	// The monetary amount transferred
	Amount Amount `json:"amount"`

	// Idempotency key used for the transfer operation
	IdempotencyKey string `json:"idempotencyKey"`

	// Status of the transfer operation
	Status string `json:"status"`

	// Timestamp when the transfer was executed (ISO 8601)
	Timestamp time.Time `json:"timestamp"`

	// Optional human-readable message about the transfer
	Message *string `json:"message,omitempty"`
}

// Amount represents a monetary value with its currency
type Amount struct {
	// The numeric value of the amount as a string to preserve precision
	Value string `json:"value"`

	// ISO 4217 currency code (e.g., "RUB" for Russian Ruble)
	CurrencyCode string `json:"currencyCode"`
}
