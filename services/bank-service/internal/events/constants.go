// Code generated from AsyncAPI specification. DO NOT EDIT.
package events

const (
	// EventTypeTransferCompleted is the event type for completed transfers
	EventTypeTransferCompleted = "transfer.completed"

	// RoutingKeyTransferCompleted is the RabbitMQ routing key for transfer events
	RoutingKeyTransferCompleted = "bank.operations.transfer.completed"

	// ExchangeName is the RabbitMQ exchange name for bank operations
	ExchangeName = "bank.operations"

	// ExchangeType is the type of RabbitMQ exchange
	ExchangeType = "topic"
)
