package config

import (
	"os"
	"strings"
)

// Config holds all configuration for the Analytics Service
type Config struct {
	GRPCPort   string
	ClickHouse ClickHouseConfig
	RabbitMQ   RabbitMQConfig
}

// ClickHouseConfig holds ClickHouse connection configuration
type ClickHouseConfig struct {
	Host     string
	Database string
	User     string
	Password string
}

// RabbitMQConfig holds RabbitMQ connection configuration
type RabbitMQConfig struct {
	URL                    string
	Queue                  string
	Exchange               string
	RoutingKey             string
	RoutingKeys            []string
	QuarantineQueue        string
	StopAfterInsertEventID string
}

// Load loads configuration from environment variables with default values
func Load() *Config {
	routingKey := getEnv("RABBITMQ_ROUTING_KEY", "")
	routingKeys := splitRoutingKeys(getEnv("RABBITMQ_ROUTING_KEYS", "bank.operations.transfer.completed,bank.operations.topup.completed"))
	if routingKey != "" {
		// Keep the pre-existing single-key override working for local users.
		routingKeys = []string{routingKey}
	} else if len(routingKeys) > 0 {
		routingKey = routingKeys[0]
	}
	return &Config{
		GRPCPort: getEnv("GRPC_PORT", "50053"),
		ClickHouse: ClickHouseConfig{
			Host:     getEnv("CLICKHOUSE_HOST", "localhost:9000"),
			Database: getEnv("CLICKHOUSE_DB", "analytics"),
			User:     getEnv("CLICKHOUSE_USER", "default"),
			Password: getEnv("CLICKHOUSE_PASSWORD", ""),
		},
		RabbitMQ: RabbitMQConfig{
			URL:                    getEnv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/"),
			Queue:                  getEnv("RABBITMQ_QUEUE", "analytics.transfer.completed"),
			Exchange:               getEnv("RABBITMQ_EXCHANGE", "bank.operations"),
			RoutingKey:             routingKey,
			RoutingKeys:            routingKeys,
			QuarantineQueue:        getEnv("RABBITMQ_QUARANTINE_QUEUE", "analytics.operations.quarantine"),
			StopAfterInsertEventID: getEnv("ANALYTICS_STOP_AFTER_INSERT_EVENT_ID", ""),
		},
	}
}

func splitRoutingKeys(value string) []string {
	var result []string
	for _, key := range strings.Split(value, ",") {
		if key = strings.TrimSpace(key); key != "" {
			result = append(result, key)
		}
	}
	return result
}

// getEnv retrieves an environment variable or returns a default value if not set
func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
