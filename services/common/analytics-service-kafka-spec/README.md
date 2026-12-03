# Bank Operations Event Specifications

This directory contains the AsyncAPI specification and JSON schemas for bank operation events published from the Bank Service to the Analytics Service via RabbitMQ.

## Overview

The Bank Service publishes transactional outbox events to RabbitMQ when transfers and card top-ups complete. The Analytics Service persists the account-history projections to ClickHouse before manually acknowledging each delivery.

## Event Types

### Transfer Completed Event (`transfer.completed`)

Published when a money transfer between two accounts is successfully completed.

**Routing Key**: `bank.operations.transfer.completed`  
**Schema**: [`schemas/transfer_event.json`](./schemas/transfer_event.json)

**Key Fields**:
- `operationId`: Unique identifier for the transfer
- `senderId`: Account that sent the money
- `recipientId`: Account that received the money
- `amount`: Monetary amount transferred
- `idempotencyKey`: Key identifying a repeated logical request
- `timestamp`: When the transfer was executed

**Example**:
```json
{
  "eventId": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "eventType": "transfer.completed",
  "eventTimestamp": "2025-11-08T14:30:00.000Z",
  "operationId": "987e6543-e21b-34d3-c456-426614174999",
  "senderId": "123e4567-e89b-12d3-a456-426614174000",
  "recipientId": "987e6543-e21b-34d3-c456-426614174999",
  "amount": {
    "value": "150.50",
    "currencyCode": "RUB"
  },
  "idempotencyKey": "550e8400-e29b-41d4-a716-446655440000",
  "status": "SUCCESS",
  "timestamp": "2025-11-08T14:30:00.000Z"
}
```

### Card Top-up Completed Event (`topup.completed`)

Published when a card top-up completes successfully.

**Routing Key**: `bank.operations.topup.completed`

The top-up payload uses the same event metadata, amount, idempotency key and status fields as a transfer. Its account-specific field is `accountId`; Analytics creates one history operation for that account.

Both event types reuse their `eventId` and `operationId` when the outbox retries publication. Transfer events create one history projection for each account; top-ups create one. Repeated deliveries are safe and conflicting history payloads are rejected before ACK.

## RabbitMQ Configuration

### Exchange

- **Name**: `bank.operations`
- **Type**: `topic`
- **Durable**: `true`
- **Auto-Delete**: `false`
- **VHost**: `/`

### Routing Keys

- **Transfer Events**: `bank.operations.transfer.completed`
- **Top-up Events**: `bank.operations.topup.completed`

### Consumer Configuration

Analytics Service consumers should:
- **ACK Mode**: Manual acknowledgment (`ack: true`)
- **Binding**: Subscribe to routing keys via topic exchange
- Bind both routes to the existing durable queue (default: `analytics.transfer.completed`, retained for backlog compatibility)
- Configure a durable quarantine queue for malformed or conflicting events (default: `analytics.operations.quarantine`)

## Message Format

All messages are published in JSON format (`application/json`) and follow a consistent structure:

- **Event Metadata**: `eventId`, `eventType`, `eventTimestamp`
- **Operation Data**: Domain-specific fields from the bank service
- **Traceability**: `idempotencyKey`, `timestamp`

## Data Model Mapping

### From Bank Service gRPC API

The events are derived from the Bank Service gRPC API responses:

| gRPC Response Field | Event Field | Notes |
|---------------------|-------------|-------|
| `TransferMoneyResponse.operation_id` | `operationId` | Direct mapping |
| `TransferMoneyRequest.sender_id` | `senderId` | From request context |
| `TransferMoneyRequest.recipient_id` | `recipientId` | From request context |
| `TransferMoneyRequest.amount` | `amount` | Converted to Amount schema |
| `TransferMoneyRequest.idempotency_key` | `idempotencyKey` | Direct mapping |
| `TransferMoneyResponse.timestamp` | `timestamp` | Direct mapping |

### Common Amount Schema

Both events use a shared `Amount` schema:

```json
{
  "value": "150.50",
  "currencyCode": "RUB"
}
```

- **value**: String with exactly 2 decimal places (preserves precision)
- **currencyCode**: ISO 4217 currency code (3 uppercase letters)

## Files

- **asyncapi.yaml**: Complete AsyncAPI 3.0 specification
- **schemas/transfer_event.json**: JSON Schema for transfer and top-up events

## Validation

The Go consumer validates both envelope variants in
`services/analytics-service/internal/models/event.go`; integration tests cover
delivery, ClickHouse persistence, replay, and history pagination.

## References

- [AsyncAPI 3.0 Specification](https://www.asyncapi.com/docs/reference/specification/v3.0.0)
- [AsyncAPI AMQP Bindings](https://github.com/asyncapi/bindings/tree/master/amqp)
- [JSON Schema Draft 07](https://json-schema.org/draft-07/schema)
- [RabbitMQ Tutorials](https://www.rabbitmq.com/tutorials)
- [ISO 4217 Currency Codes](https://en.wikipedia.org/wiki/ISO_4217)
