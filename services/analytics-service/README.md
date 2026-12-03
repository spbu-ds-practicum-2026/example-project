# Analytics Service

Analytics Service is a Go microservice that provides operations history and analytics for the Electronic Wallet system.

## Overview

The Analytics Service:
- **Consumes events** from RabbitMQ (transfer and card top-up events from Bank Service)
- **Stores operation history** in ClickHouse for fast analytical queries
- **Provides gRPC API** for querying account operations with pagination

## Architecture

```
┌─────────────┐         ┌──────────────┐
│ RabbitMQ    │────────>│  Analytics   │
│ (Events)    │         │  Service     │
└─────────────┘         └──────────────┘
                              │
                              │ Store
                              ▼
                        ┌──────────────┐
                        │ ClickHouse   │
                        │ (Analytics)  │
                        └──────────────┘
                              │
                              │ Query
                              ▼
                        ┌──────────────┐
                        │  gRPC API    │
                        └──────────────┘
```

## Technology Stack

- **Language**: Go 1.24+
- **Database**: ClickHouse (analytical database)
- **Message Broker**: RabbitMQ (AMQP)
- **API Protocol**: gRPC

## API

### gRPC API

Defined in `services/common/analytics-service-api/analytics_service.proto`:

- **ListAccountOperations** - Returns operation history for a specific account with optional pagination

### Event Consumption

Defined in `services/common/analytics-service-kafka-spec/asyncapi.yaml`:

- **Channels**: `bank.operations.transfer.completed` and `bank.operations.topup.completed`
- **Events**: `TransferCompletedEvent` and `TopupCompletedEvent`

## Development

### Prerequisites

- Go 1.24 or higher
- ClickHouse (for data storage)
- RabbitMQ (for event consumption)
- Protocol Buffer compiler (`protoc`) with Go plugins

### Setup

1. **Clone the repository**
   ```bash
   cd services/analytics-service
   ```

2. **Install dependencies**
   ```bash
   go mod download
   ```

3. **Generate protobuf code**

   Use the existing proto generation scripts in `services/common/scripts/generate/`

4. **Configure environment variables**

   See Configuration section below for available options.

### Building

```bash
go build -o bin/server ./cmd/server
```

### Running

```bash
./bin/server
```

Or run directly:

```bash
go run ./cmd/server
```

## Configuration

The service is configured via environment variables:

### gRPC Server
- `GRPC_PORT` - gRPC server port (default: `50053`)

### ClickHouse
- `CLICKHOUSE_HOST` - ClickHouse host and port (default: `localhost:9000`)
- `CLICKHOUSE_DB` - Database name (default: `analytics`)
- `CLICKHOUSE_USER` - Username (default: `default`)
- `CLICKHOUSE_PASSWORD` - Password (default: empty)

### RabbitMQ
- `RABBITMQ_URL` - Connection URL (default: `amqp://guest:guest@localhost:5672/`)
- `RABBITMQ_QUEUE` - Queue name (default: `analytics.transfer.completed`; retained for durable backlog compatibility)
- `RABBITMQ_EXCHANGE` - Exchange name (default: `bank.operations`)
- `RABBITMQ_ROUTING_KEYS` - Comma-separated routes (defaults to transfer and top-up routes)
- `RABBITMQ_ROUTING_KEY` - Optional legacy single-route override
- `RABBITMQ_QUARANTINE_QUEUE` - Durable queue for malformed or conflicting events (default: `analytics.operations.quarantine`)
- `ANALYTICS_STOP_AFTER_INSERT_EVENT_ID` - Demo-only one-shot failpoint: when this matches an event ID, operation ID, or idempotency key, stop after a fresh ClickHouse insert and before ACK so RabbitMQ redelivers it on restart

## Testing

```bash
go test ./...
```

Run tests with coverage:

```bash
go test -v -coverprofile=coverage.out ./...
go tool cover -html=coverage.out -o coverage.html
```

## Project Structure

```
analytics-service/
├── cmd/
│   └── server/
│       └── main.go              # Application entrypoint
├── internal/
│   ├── config/
│   │   └── config.go            # Configuration management
│   ├── db/
│   │   └── clickhouse.go        # ClickHouse client
│   ├── models/
│   │   ├── operation.go         # Domain models
│   │   └── event.go             # Event models
│   ├── repository/
│   │   └── operation_repository.go  # Data access layer
│   ├── service/
│   │   └── analytics_service.go # Business logic
│   ├── messaging/
│   │   └── rabbitmq_consumer.go # Event consumer
│   └── grpc/
│       └── server/
│           └── server.go        # gRPC server setup
├── proto/
│   └── analytics.v1/            # Generated protobuf code
├── go.mod                        # Go module definition
├── go.sum                        # Dependency checksums
└── README.md                     # This file
```

## Database Schema

### Canonical Operation Events Table (ClickHouse)

```sql
CREATE TABLE operation_events (
    operation_id String,
    account_id String,
    operation_type String,
    timestamp DateTime64(3, 'UTC'),
    amount_value Decimal(18, 2),
    amount_currency String,
    sender_id String,
    recipient_id String,
    payload_fingerprint String
) ENGINE = ReplacingMergeTree()
ORDER BY (account_id, operation_id, payload_fingerprint)
PRIMARY KEY (account_id, operation_id)
```

Migration `002_idempotent_operation_events` copies v1 `operations` rows into this table without removing the v1 source. Equal payload replays share a key and read as one row even before background merges; a different payload has a different fingerprint and is rejected before the message is acknowledged. History pages sort by timestamp and operation ID, so equal timestamps remain stable across `afterId` cursors.

## License

See the LICENSE file in the project root.
