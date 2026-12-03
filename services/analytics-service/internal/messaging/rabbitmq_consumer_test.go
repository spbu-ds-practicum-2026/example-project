package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/spbu-ds-practicum-2026/example-project/services/analytics-service/internal/config"
	"github.com/spbu-ds-practicum-2026/example-project/services/analytics-service/internal/models"
)

type recordingWriter struct {
	calls atomic.Int32
	err   error
}

func (w *recordingWriter) InsertEvent(_ context.Context, operations []*models.Operation) (bool, error) {
	calls := w.calls.Add(1)
	if w.err != nil {
		return false, w.err
	}
	return calls == 1, nil
}

func TestStopAfterInsertFailpointIsOneShotAndLeavesReplayProcessable(t *testing.T) {
	writer := &recordingWriter{}
	consumer, err := NewRabbitMQConsumer(config.RabbitMQConfig{
		URL: "amqp://unused", Queue: "q", Exchange: "x", RoutingKey: "route",
		StopAfterInsertEventID: "key-1",
	}, writer)
	if err != nil {
		t.Fatal(err)
	}
	delivery := deliveryFor(t, models.BankOperationEvent{
		EventID: "event-1", EventType: "transfer.completed", EventTimestamp: "2026-12-03T10:00:00Z",
		OperationID: "transfer-1", SenderID: "account-a", RecipientID: "account-b",
		Amount: models.Amount{Value: "100.00", CurrencyCode: "RUB"}, IdempotencyKey: "key-1",
		Status: "SUCCESS", Timestamp: "2026-12-03T10:00:00Z",
	})

	if err := consumer.handleMessage(context.Background(), delivery); !errors.Is(err, ErrStopAfterInsert) {
		t.Fatalf("first delivery error = %v, want failpoint sentinel", err)
	}
	if err := consumer.handleMessage(context.Background(), delivery); err != nil {
		t.Fatalf("replayed delivery error = %v, want success", err)
	}
	if got := writer.calls.Load(); got != 2 {
		t.Fatalf("durable insert attempts = %d, want 2", got)
	}
}

func TestTopupEventPersistsOneProjection(t *testing.T) {
	writer := &projectionWriter{}
	consumer, err := NewRabbitMQConsumer(config.RabbitMQConfig{
		URL: "amqp://unused", Queue: "q", Exchange: "x", RoutingKey: "route",
	}, writer)
	if err != nil {
		t.Fatal(err)
	}
	delivery := deliveryFor(t, models.BankOperationEvent{
		EventID: "topup-1", EventType: "topup.completed", EventTimestamp: "2026-12-03T10:00:00Z",
		OperationID: "topup-1", AccountID: "account-a",
		Amount: models.Amount{Value: "1000.00", CurrencyCode: "RUB"}, IdempotencyKey: "key-1",
		Status: "SUCCESS", Timestamp: "2026-12-03T10:00:00Z",
	})
	if err := consumer.handleMessage(context.Background(), delivery); err != nil {
		t.Fatal(err)
	}
	if len(writer.operations) != 1 {
		t.Fatalf("top-up projections = %d, want 1", len(writer.operations))
	}
	op := writer.operations[0]
	if op.AccountID != "account-a" || op.OperationType != models.OperationTypeTopup || op.Amount.Value != "1000.00" {
		t.Fatalf("unexpected top-up projection: %+v", op)
	}
}

type projectionWriter struct{ operations []*models.Operation }

func (w *projectionWriter) InsertEvent(_ context.Context, operations []*models.Operation) (bool, error) {
	w.operations = append(w.operations, operations...)
	return true, nil
}

func TestStartRetriesBrokerConnectionUntilCancelled(t *testing.T) {
	var accepted atomic.Int32
	consumer, err := NewRabbitMQConsumer(config.RabbitMQConfig{
		URL: "amqp://unused", Queue: "q", Exchange: "x", RoutingKey: "route",
	}, &recordingWriter{})
	if err != nil {
		t.Fatal(err)
	}
	consumer.dialBroker = func(string) (*amqp.Connection, error) {
		accepted.Add(1)
		return nil, errors.New("simulated broker outage")
	}
	ctx, cancel := context.WithCancel(context.Background())
	finished := make(chan error, 1)
	go func() { finished <- consumer.Start(ctx) }()
	deadline := time.After(4 * time.Second)
	for accepted.Load() < 2 {
		select {
		case <-deadline:
			cancel()
			t.Fatalf("broker connection attempts = %d, want at least 2", accepted.Load())
		case <-time.After(20 * time.Millisecond):
		}
	}
	cancel()
	select {
	case err := <-finished:
		if err != nil {
			t.Fatalf("Start after cancellation returned %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("consumer did not stop after cancellation")
	}
	_ = consumer.Close()
}

func deliveryFor(t *testing.T, event models.BankOperationEvent) amqp.Delivery {
	t.Helper()
	body, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	return amqp.Delivery{Body: body}
}
