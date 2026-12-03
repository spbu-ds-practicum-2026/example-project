package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/spbu-ds-practicum-2026/example-project/services/analytics-service/internal/config"
	"github.com/spbu-ds-practicum-2026/example-project/services/analytics-service/internal/models"
)

var ErrStopAfterInsert = errors.New("demo failpoint: stopping after durable insert before broker acknowledgement")

type operationWriter interface {
	InsertEvent(context.Context, []*models.Operation) (bool, error)
}

// RabbitMQConsumer reconnects forever after broker/channel failures. It does
// not acknowledge a delivery until every account projection is visible in
// ClickHouse and verified against the event's canonical payload.
type RabbitMQConsumer struct {
	config         config.RabbitMQConfig
	repo           operationWriter
	dialBroker     func(string) (*amqp.Connection, error)
	closed         chan struct{}
	closeOnce      atomic.Bool
	failpointFired atomic.Bool
}

func NewRabbitMQConsumer(cfg config.RabbitMQConfig, repo operationWriter) (*RabbitMQConsumer, error) {
	if cfg.URL == "" {
		return nil, fmt.Errorf("RabbitMQ URL is required")
	}
	if cfg.Queue == "" || cfg.Exchange == "" {
		return nil, fmt.Errorf("RabbitMQ queue and exchange are required")
	}
	if cfg.QuarantineQueue == "" {
		cfg.QuarantineQueue = "analytics.operations.quarantine"
	}
	if len(cfg.RoutingKeys) == 0 {
		if cfg.RoutingKey == "" {
			return nil, fmt.Errorf("at least one RabbitMQ routing key is required")
		}
		cfg.RoutingKeys = []string{cfg.RoutingKey}
	}
	return &RabbitMQConsumer{config: cfg, repo: repo, dialBroker: amqp.Dial, closed: make(chan struct{})}, nil
}

// Start runs reconnecting consume sessions until the context is cancelled or
// the demo failpoint fires. Exponential backoff is capped to keep a long broker
// outage from causing a tight reconnect loop.
func (c *RabbitMQConsumer) Start(ctx context.Context) error {
	backoff := 250 * time.Millisecond
	const maxBackoff = 10 * time.Second
	for {
		if c.isStopped(ctx) {
			return nil
		}
		err := c.consumeSession(ctx)
		if errors.Is(err, ErrStopAfterInsert) {
			return err
		}
		if c.isStopped(ctx) {
			return nil
		}
		if err != nil {
			log.Printf("[Analytics] RabbitMQ session ended: %v; reconnecting in %s", err, backoff)
		} else {
			log.Printf("[Analytics] RabbitMQ session ended; reconnecting in %s", backoff)
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-c.closed:
			timer.Stop()
			return nil
		case <-timer.C:
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

func (c *RabbitMQConsumer) consumeSession(ctx context.Context) error {
	conn, err := c.dialBroker(c.config.URL)
	if err != nil {
		return fmt.Errorf("connect to RabbitMQ: %w", err)
	}
	defer conn.Close()
	channel, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open RabbitMQ channel: %w", err)
	}
	defer channel.Close()

	if err := channel.ExchangeDeclare(c.config.Exchange, "topic", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare exchange %s: %w", c.config.Exchange, err)
	}
	quarantine, err := channel.QueueDeclare(c.config.QuarantineQueue, true, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("declare quarantine queue %s: %w", c.config.QuarantineQueue, err)
	}
	if err := channel.Confirm(false); err != nil {
		return fmt.Errorf("enable RabbitMQ publisher confirms: %w", err)
	}
	confirms := channel.NotifyPublish(make(chan amqp.Confirmation, 1))
	returns := channel.NotifyReturn(make(chan amqp.Return, 1))
	queue, err := channel.QueueDeclare(c.config.Queue, true, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("declare queue %s: %w", c.config.Queue, err)
	}
	for _, routingKey := range c.config.RoutingKeys {
		if err := channel.QueueBind(queue.Name, routingKey, c.config.Exchange, false, nil); err != nil {
			return fmt.Errorf("bind queue %s to %s: %w", queue.Name, routingKey, err)
		}
	}
	if err := channel.Qos(1, 0, false); err != nil {
		return fmt.Errorf("set consumer prefetch: %w", err)
	}
	deliveries, err := channel.Consume(queue.Name, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("register RabbitMQ consumer: %w", err)
	}
	channelClosed := channel.NotifyClose(make(chan *amqp.Error, 1))
	connectionClosed := conn.NotifyClose(make(chan *amqp.Error, 1))
	log.Printf("[Analytics] Consuming RabbitMQ queue=%s exchange=%s routes=%v", queue.Name, c.config.Exchange, c.config.RoutingKeys)

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-c.closed:
			return nil
		case closeErr, ok := <-channelClosed:
			if !ok || closeErr == nil {
				return fmt.Errorf("RabbitMQ channel closed")
			}
			return fmt.Errorf("RabbitMQ channel closed: %w", closeErr)
		case closeErr, ok := <-connectionClosed:
			if !ok || closeErr == nil {
				return fmt.Errorf("RabbitMQ connection closed")
			}
			return fmt.Errorf("RabbitMQ connection closed: %w", closeErr)
		case delivery, ok := <-deliveries:
			if !ok {
				return fmt.Errorf("RabbitMQ delivery stream closed")
			}
			var metadata struct {
				EventID     string `json:"eventId"`
				OperationID string `json:"operationId"`
			}
			_ = json.Unmarshal(delivery.Body, &metadata)
			log.Printf("[Analytics] Received delivery operationId=%s eventId=%s redelivered=%t deliveryTag=%d route=%s", metadata.OperationID, metadata.EventID, delivery.Redelivered, delivery.DeliveryTag, delivery.RoutingKey)
			if err := c.handleMessage(ctx, delivery); err != nil {
				if errors.Is(err, ErrStopAfterInsert) {
					return err // Closing the channel requeues this unacknowledged message.
				}
				if errors.Is(err, models.ErrInvalidBankEvent) || errors.Is(err, models.ErrOperationConflict) {
					log.Printf("[Analytics] Quarantining permanent event failure delivery tag=%d route=%s: %v", delivery.DeliveryTag, delivery.RoutingKey, err)
					if quarantineErr := publishQuarantine(ctx, channel, confirms, returns, quarantine.Name, delivery); quarantineErr != nil {
						log.Printf("[Analytics] Quarantine publish failed; requeueing source delivery: %v", quarantineErr)
						if nackErr := delivery.Nack(false, true); nackErr != nil {
							return fmt.Errorf("nack delivery %d after quarantine failure: %w", delivery.DeliveryTag, nackErr)
						}
						continue
					}
					if ackErr := delivery.Ack(false); ackErr != nil {
						return fmt.Errorf("ack quarantined delivery %d: %w", delivery.DeliveryTag, ackErr)
					}
					continue
				}
				log.Printf("[Analytics] Failed to process delivery tag=%d route=%s: %v; requeueing", delivery.DeliveryTag, delivery.RoutingKey, err)
				if nackErr := delivery.Nack(false, true); nackErr != nil {
					return fmt.Errorf("nack delivery %d: %w", delivery.DeliveryTag, nackErr)
				}
				continue
			}
			if err := delivery.Ack(false); err != nil {
				return fmt.Errorf("ack delivery %d: %w", delivery.DeliveryTag, err)
			}
			log.Printf("[Analytics] ACK operationId=%s eventId=%s redelivered=%t deliveryTag=%d", metadata.OperationID, metadata.EventID, delivery.Redelivered, delivery.DeliveryTag)
		}
	}
}

func publishQuarantine(ctx context.Context, channel *amqp.Channel, confirms <-chan amqp.Confirmation, returns <-chan amqp.Return, quarantineQueue string, delivery amqp.Delivery) error {
	if err := channel.PublishWithContext(ctx, "", quarantineQueue, true, false, amqp.Publishing{
		ContentType:  delivery.ContentType,
		DeliveryMode: amqp.Persistent,
		Headers: amqp.Table{
			"original_exchange":    delivery.Exchange,
			"original_routing_key": delivery.RoutingKey,
			"original_message_id":  delivery.MessageId,
		},
		Body: delivery.Body,
	}); err != nil {
		return fmt.Errorf("publish to quarantine queue %s: %w", quarantineQueue, err)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case confirmation, ok := <-confirms:
		if !ok {
			return fmt.Errorf("publisher confirmation channel closed")
		}
		if !confirmation.Ack {
			return fmt.Errorf("broker negatively confirmed quarantine publish")
		}
	}
	select {
	case returned, ok := <-returns:
		if ok {
			return fmt.Errorf("quarantine publish was returned with code %d: %s", returned.ReplyCode, returned.ReplyText)
		}
	default:
	}
	return nil
}

func (c *RabbitMQConsumer) handleMessage(ctx context.Context, delivery amqp.Delivery) error {
	var event models.BankOperationEvent
	if err := json.Unmarshal(delivery.Body, &event); err != nil {
		return fmt.Errorf("%w: decode bank operation event: %v", models.ErrInvalidBankEvent, err)
	}
	operations, err := event.Operations()
	if err != nil {
		return fmt.Errorf("%w: validate bank operation event: %v", models.ErrInvalidBankEvent, err)
	}
	inserted, err := c.repo.InsertEvent(ctx, operations)
	if err != nil {
		return fmt.Errorf("persist operation %s: %w", event.OperationID, err)
	}
	stopAfterID := c.config.StopAfterInsertEventID
	if inserted && stopAfterID != "" && (event.EventID == stopAfterID || event.OperationID == stopAfterID || event.IdempotencyKey == stopAfterID) && c.failpointFired.CompareAndSwap(false, true) {
		log.Printf("[Analytics] Demo failpoint fired for operation %s (event %s) after ClickHouse write; delivery will be requeued without ACK", event.OperationID, event.EventID)
		return ErrStopAfterInsert
	}
	return nil
}

func (c *RabbitMQConsumer) isStopped(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return true
	case <-c.closed:
		return true
	default:
		return false
	}
}

func (c *RabbitMQConsumer) Close() error {
	if c.closeOnce.CompareAndSwap(false, true) {
		close(c.closed)
	}
	return nil
}
