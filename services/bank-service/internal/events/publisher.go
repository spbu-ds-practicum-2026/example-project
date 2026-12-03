package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Publisher publishes durable messages using publisher confirms and mandatory
// routing. It reconnects lazily on the next send after a broker interruption.
type Publisher interface {
	Publish(ctx context.Context, routingKey string, body []byte) error
	PublishTransferCompleted(ctx context.Context, event *TransferCompletedEvent) error
	Close() error
}

type RabbitMQPublisher struct {
	url, exchange string
	mu            sync.Mutex
	conn          *amqp.Connection
	channel       *amqp.Channel
	confirms      <-chan amqp.Confirmation
	returns       <-chan amqp.Return
}

func NewRabbitMQPublisher(url, exchange, _ string) (*RabbitMQPublisher, error) {
	p := &RabbitMQPublisher{url: url, exchange: exchange}
	return p, nil
}

func (p *RabbitMQPublisher) connectLocked() error {
	if p.channel != nil && !p.channel.IsClosed() && p.conn != nil && !p.conn.IsClosed() {
		return nil
	}
	p.closeLocked()
	conn, err := amqp.DialConfig(p.url, amqp.Config{Heartbeat: 10 * time.Second, Locale: "en_US"})
	if err != nil {
		return fmt.Errorf("rabbitmq dial: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return fmt.Errorf("rabbitmq channel: %w", err)
	}
	if err = ch.ExchangeDeclare(p.exchange, "topic", true, false, false, false, nil); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return fmt.Errorf("declare exchange: %w", err)
	}
	if err = ch.Confirm(false); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return fmt.Errorf("enable publisher confirms: %w", err)
	}
	p.conn = conn
	p.channel = ch
	p.confirms = ch.NotifyPublish(make(chan amqp.Confirmation, 1))
	p.returns = ch.NotifyReturn(make(chan amqp.Return, 1))
	return nil
}

func (p *RabbitMQPublisher) Publish(ctx context.Context, routingKey string, body []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	var last error
	for delay := 100 * time.Millisecond; ; delay *= 2 {
		if err := ctx.Err(); err != nil {
			p.closeLocked()
			return err
		}
		if err := p.connectLocked(); err != nil {
			last = err
		} else {
			if err := p.channel.PublishWithContext(ctx, p.exchange, routingKey, true, false, amqp.Publishing{ContentType: "application/json", DeliveryMode: amqp.Persistent, Timestamp: time.Now().UTC(), Body: body}); err != nil {
				last = err
				p.closeLocked()
			} else {
				select {
				case confirmation, ok := <-p.confirms:
					if !ok {
						last = errors.New("rabbitmq confirm channel closed")
						p.closeLocked()
					} else if !confirmation.Ack {
						last = errors.New("rabbitmq rejected publish")
						p.closeLocked()
					} else {
						// With mandatory=true an unroutable publication is returned. The
						// confirmation can arrive first, so allow the broker return frame
						// to be delivered before treating the ACK as success.
						select {
						case returned := <-p.returns:
							return fmt.Errorf("unroutable rabbitmq message (%d): %s", returned.ReplyCode, returned.ReplyText)
						case <-time.After(5 * time.Millisecond):
							return nil
						case <-ctx.Done():
							p.closeLocked()
							return ctx.Err()
						}
					}
				case <-ctx.Done():
					p.closeLocked()
					return ctx.Err()
				case <-time.After(5 * time.Second):
					last = errors.New("timed out waiting for rabbitmq publisher confirm")
					p.closeLocked()
				}
			}
		}
		select {
		case <-ctx.Done():
			p.closeLocked()
			return fmt.Errorf("publish to rabbitmq: %w (last error: %v)", ctx.Err(), last)
		case <-time.After(delay):
		}
		if delay >= 3*time.Second {
			delay = 3 * time.Second
		}
	}
}

func (p *RabbitMQPublisher) PublishTransferCompleted(ctx context.Context, event *TransferCompletedEvent) error {
	body, err := json.Marshal(event)
	if err != nil {
		return err
	}
	return p.Publish(ctx, RoutingKeyTransferCompleted, body)
}

func (p *RabbitMQPublisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closeLocked()
	return nil
}
func (p *RabbitMQPublisher) closeLocked() {
	if p.channel != nil {
		_ = p.channel.Close()
	}
	if p.conn != nil {
		_ = p.conn.Close()
	}
	p.channel = nil
	p.conn = nil
	p.confirms = nil
	p.returns = nil
}
