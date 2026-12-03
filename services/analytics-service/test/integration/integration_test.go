package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/spbu-ds-practicum-2026/example-project/services/analytics-service/internal/config"
	"github.com/spbu-ds-practicum-2026/example-project/services/analytics-service/internal/db"
	grpcserver "github.com/spbu-ds-practicum-2026/example-project/services/analytics-service/internal/grpc/server"
	"github.com/spbu-ds-practicum-2026/example-project/services/analytics-service/internal/messaging"
	"github.com/spbu-ds-practicum-2026/example-project/services/analytics-service/internal/models"
	"github.com/spbu-ds-practicum-2026/example-project/services/analytics-service/internal/repository"
	"github.com/spbu-ds-practicum-2026/example-project/services/analytics-service/internal/service"
	pb "github.com/spbu-ds-practicum-2026/example-project/services/analytics-service/proto/analytics.v1"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/clickhouse"
	"github.com/testcontainers/testcontainers-go/modules/rabbitmq"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	testExchange   = "test.bank.operations"
	testQueue      = "test.analytics.transfer.completed"
	testRoutingKey = "test.bank.operations.transfer.completed"
)

func TestFullIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}

	// ===== GIVEN: Test infrastructure is set up =====
	t.Log("===== GIVEN: Setting up test infrastructure =====")

	tc, err := setupTestContext(t)
	if err != nil {
		t.Fatalf("Failed to setup test context: %v", err)
	}
	defer tc.cleanup()

	// Generate random UUIDs for test data (according to AsyncAPI spec)
	testSenderID := uuid.New().String()
	testRecipientID := uuid.New().String()
	testOperationID := uuid.New().String()
	testEventID := uuid.New().String()
	testIdempotencyKey := uuid.New().String()

	t.Logf("Test data prepared: senderID=%s, recipientID=%s, operationID=%s",
		testSenderID, testRecipientID, testOperationID)

	// ===== WHEN: Transfer event is published to RabbitMQ =====
	t.Log("===== WHEN: Publishing transfer event to RabbitMQ =====")

	if err := publishTransferEvent(tc.rabbitmqURL, testEventID, testOperationID, testSenderID, testRecipientID, testIdempotencyKey); err != nil {
		t.Fatalf("Failed to publish test event: %v", err)
	}
	t.Log("Transfer event published successfully")

	// Wait for event to be processed
	time.Sleep(3 * time.Second)

	// ===== THEN: Verify the complete flow =====
	t.Log("===== THEN: Verifying the complete flow =====")

	// 1. Verify operation is stored in ClickHouse
	t.Log("Step 1: Verifying operation is stored in ClickHouse")
	operations, err := tc.repo.ListAccountOperations(tc.ctx, testSenderID, 10, "")
	if err != nil {
		t.Fatalf("Failed to query operations from ClickHouse: %v", err)
	}

	if len(operations) == 0 {
		t.Fatal("Expected operations in ClickHouse, got none")
	}

	t.Logf("Found %d operations in ClickHouse", len(operations))

	found := false
	for _, op := range operations {
		if op.ID == testOperationID {
			found = true
			if op.AccountID != testSenderID {
				t.Errorf("Expected account ID %s, got %s", testSenderID, op.AccountID)
			}
			if op.OperationType != models.OperationTypeTransfer {
				t.Errorf("Expected operation type TRANSFER, got %s", op.OperationType)
			}
			t.Logf("✓ Operation verified in ClickHouse: %+v", op)
		}
	}

	if !found {
		t.Errorf("Operation %s not found in ClickHouse", testOperationID)
	}

	// 2. Verify operation is accessible via gRPC API
	t.Log("Step 2: Verifying operation is accessible via gRPC API")
	grpcClient, grpcConn := createGRPCClient(t, tc.grpcPort)
	defer grpcConn.Close()

	grpcResp, err := grpcClient.ListAccountOperations(tc.ctx, &pb.ListAccountOperationsRequest{
		AccountId: testSenderID,
		Limit:     10,
	})

	if err != nil {
		t.Fatalf("Failed to list operations via gRPC: %v", err)
	}

	if len(grpcResp.Content) == 0 {
		t.Fatal("Expected operations from gRPC API, got none")
	}

	t.Logf("Retrieved %d operations via gRPC API", len(grpcResp.Content))

	grpcFound := false
	for _, op := range grpcResp.Content {
		if op.Id == testOperationID {
			grpcFound = true
			if op.Type != pb.OperationType_TRANSFER {
				t.Errorf("Expected TRANSFER type, got %v", op.Type)
			}
			if op.Amount.Value != "150.50" {
				t.Errorf("Expected amount 150.50, got %s", op.Amount.Value)
			}
			if op.Amount.CurrencyCode != "RUB" {
				t.Errorf("Expected currency RUB, got %s", op.Amount.CurrencyCode)
			}
			t.Logf("✓ Operation verified via gRPC: %+v", op)
		}
	}

	if !grpcFound {
		t.Errorf("Operation %s not found in gRPC response", testOperationID)
	}

	t.Log("===== ✓ Integration test PASSED: RabbitMQ → ClickHouse → gRPC API =====")
}

func TestReplayIsIdempotentBeforeMergeAndTopupsAppearInHistory(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	tc, err := setupTestContext(t)
	if err != nil {
		t.Fatal(err)
	}
	defer tc.cleanup()

	// Simulate data written by the v1 MergeTree schema, then apply the actual
	// upgrade migration before replaying its corresponding bank event.
	legacyTimestamp := time.Date(2026, 12, 3, 8, 0, 0, 0, time.UTC)
	if err := tc.clickhouseClient.Conn().Exec(tc.ctx, `
		INSERT INTO operations (id, account_id, operation_type, timestamp, amount_value, amount_currency, sender_id, recipient_id)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
	`, "legacy-topup", "legacy-account", "TOPUP", legacyTimestamp, "25.00", "RUB", "", ""); err != nil {
		t.Fatalf("seed v1 operation: %v", err)
	}
	migration, err := os.ReadFile(filepath.Join("..", "..", "migrations", "002_idempotent_operation_events.up.sql"))
	if err != nil {
		t.Fatalf("read v2 migration: %v", err)
	}
	for _, statement := range strings.Split(string(migration), ";") {
		if statement = strings.TrimSpace(statement); statement == "" {
			continue
		}
		if err := tc.clickhouseClient.Conn().Exec(tc.ctx, statement); err != nil {
			t.Fatalf("apply v2 migration statement: %v", err)
		}
	}
	legacyProjection := &models.Operation{ID: "legacy-topup", AccountID: "legacy-account", OperationType: models.OperationTypeTopup, Timestamp: legacyTimestamp, Amount: models.Amount{Value: "25.00", CurrencyCode: "RUB"}}
	if err := tc.repo.InsertOperations(tc.ctx, []*models.Operation{legacyProjection}); err != nil {
		t.Fatalf("replay migrated v1 event: %v", err)
	}
	legacyHistory, err := tc.repo.ListAccountOperations(tc.ctx, "legacy-account", 10, "")
	if err != nil || len(legacyHistory) != 1 {
		t.Fatalf("v1 bootstrap history = %d rows, error %v; want one row", len(legacyHistory), err)
	}

	timestamp := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	transfer := []*models.Operation{
		{ID: "replay-transfer", AccountID: "replay-a", OperationType: models.OperationTypeTransfer, Timestamp: timestamp, Amount: models.Amount{Value: "100.00", CurrencyCode: "RUB"}, SenderID: "replay-a", RecipientID: "replay-b"},
		{ID: "replay-transfer", AccountID: "replay-b", OperationType: models.OperationTypeTransfer, Timestamp: timestamp, Amount: models.Amount{Value: "100.00", CurrencyCode: "RUB"}, SenderID: "replay-a", RecipientID: "replay-b"},
	}
	for i := 0; i < 2; i++ {
		if err := tc.repo.InsertOperations(tc.ctx, transfer); err != nil {
			t.Fatalf("transfer delivery %d: %v", i+1, err)
		}
	}
	topup := &models.Operation{ID: "replay-topup", AccountID: "replay-a", OperationType: models.OperationTypeTopup, Timestamp: timestamp.Add(-time.Hour), Amount: models.Amount{Value: "1000.00", CurrencyCode: "RUB"}}
	for i := 0; i < 2; i++ {
		if err := tc.repo.InsertOperations(tc.ctx, []*models.Operation{topup}); err != nil {
			t.Fatalf("top-up delivery %d: %v", i+1, err)
		}
	}
	operations, err := tc.repo.ListAccountOperations(tc.ctx, "replay-a", 10, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(operations) != 2 {
		t.Fatalf("history length after replay = %d, want one transfer and one top-up", len(operations))
	}
	seen := map[string]models.OperationType{}
	for _, operation := range operations {
		seen[operation.ID] = operation.OperationType
	}
	if seen["replay-transfer"] != models.OperationTypeTransfer || seen["replay-topup"] != models.OperationTypeTopup {
		t.Fatalf("unexpected replayed history: %+v", seen)
	}

	conflict := *transfer[0]
	conflict.Amount.Value = "101.00"
	conflictRecipient := *transfer[1]
	conflictRecipient.Amount.Value = "101.00"
	if err := tc.repo.InsertOperations(tc.ctx, []*models.Operation{&conflict, &conflictRecipient}); !errors.Is(err, models.ErrOperationConflict) {
		t.Fatal("conflicting payload for an existing operation was accepted")
	}
	operations, err = tc.repo.ListAccountOperations(tc.ctx, "replay-a", 10, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(operations) != 2 || operations[0].Amount.Value != "100.00" {
		t.Fatalf("conflicting event altered canonical account history: %+v", operations)
	}
}

func TestCursorPagesEqualTimestampsThroughGRPC(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	tc, err := setupTestContext(t)
	if err != nil {
		t.Fatal(err)
	}
	defer tc.cleanup()

	accountID := "cursor-account"
	timestamp := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	for _, id := range []string{"cursor-a", "cursor-b", "cursor-c"} {
		op := &models.Operation{
			ID: id, AccountID: accountID, OperationType: models.OperationTypeTopup,
			Timestamp: timestamp, Amount: models.Amount{Value: "1.00", CurrencyCode: "RUB"},
		}
		if err := tc.repo.InsertOperations(tc.ctx, []*models.Operation{op}); err != nil {
			t.Fatalf("insert %s: %v", id, err)
		}
	}
	client, conn := createGRPCClient(t, tc.grpcPort)
	defer conn.Close()
	first, err := client.ListAccountOperations(tc.ctx, &pb.ListAccountOperationsRequest{AccountId: accountID, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Content) != 2 || first.Content[0].Id != "cursor-c" || first.Content[1].Id != "cursor-b" || first.AfterId != "cursor-b" {
		t.Fatalf("first page did not order ties deterministically or return the gateway cursor: %+v", first)
	}
	second, err := client.ListAccountOperations(tc.ctx, &pb.ListAccountOperationsRequest{AccountId: accountID, Limit: 2, AfterId: first.AfterId})
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Content) != 1 || second.Content[0].Id != "cursor-a" {
		t.Fatalf("second page repeated or skipped equal-timestamp operations: %+v", second)
	}
}

func TestConflictingEventIsQuarantinedAndCanonicalHistoryRemains(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	tc, err := setupTestContext(t)
	if err != nil {
		t.Fatal(err)
	}
	defer tc.cleanup()

	timestamp := time.Date(2026, 12, 3, 11, 0, 0, 0, time.UTC).Format(time.RFC3339Nano)
	canonical := models.BankOperationEvent{
		EventID: "quarantine-event-1", EventType: "transfer.completed", EventTimestamp: timestamp,
		OperationID: "quarantine-operation", SenderID: "quarantine-sender", RecipientID: "quarantine-recipient",
		Amount: models.Amount{Value: "10.00", CurrencyCode: "RUB"}, IdempotencyKey: "quarantine-key-1",
		Status: "SUCCESS", Timestamp: timestamp,
	}
	conflict := canonical
	conflict.EventID = "quarantine-event-2"
	conflict.Amount.Value = "11.00"
	conflict.IdempotencyKey = "quarantine-key-2"
	if err := publishEvent(tc.rabbitmqURL, testExchange, testRoutingKey, canonical); err != nil {
		t.Fatal(err)
	}
	if err := publishEvent(tc.rabbitmqURL, testExchange, testRoutingKey, conflict); err != nil {
		t.Fatal(err)
	}

	conn, err := amqp.Dial(tc.rabbitmqURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	channel, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer channel.Close()
	deadline := time.Now().Add(10 * time.Second)
	var quarantine amqp.Queue
	for time.Now().Before(deadline) {
		quarantine, err = channel.QueueInspect("analytics.operations.quarantine")
		if err == nil && quarantine.Messages >= 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil || quarantine.Messages != 1 {
		t.Fatalf("quarantine queue messages = %d, error %v; want one conflict", quarantine.Messages, err)
	}
	source, err := channel.QueueInspect(testQueue)
	if err != nil {
		t.Fatal(err)
	}
	if source.Messages != 0 {
		t.Fatalf("source queue retained %d ready messages after quarantine", source.Messages)
	}
	quarantined, ok, err := channel.Get("analytics.operations.quarantine", true)
	if err != nil || !ok {
		t.Fatalf("read quarantined message: ok=%t error=%v", ok, err)
	}
	var quarantinedEvent models.BankOperationEvent
	if err := json.Unmarshal(quarantined.Body, &quarantinedEvent); err != nil {
		t.Fatalf("quarantined body is not the original event: %v", err)
	}
	if quarantinedEvent.EventID != conflict.EventID || quarantinedEvent.Amount.Value != "11.00" || quarantined.Headers["original_routing_key"] != testRoutingKey {
		t.Fatalf("unexpected quarantine record: event=%+v headers=%v", quarantinedEvent, quarantined.Headers)
	}
	history, err := tc.repo.ListAccountOperations(tc.ctx, "quarantine-sender", 10, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(history) != 1 || history[0].Amount.Value != "10.00" {
		t.Fatalf("conflicting delivery changed canonical history: %+v", history)
	}
}

func TestProcessRestartWithArmedFailpointDrainsRedelivery(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	tc, err := setupTestContext(t)
	if err != nil {
		t.Fatal(err)
	}
	defer tc.cleanup()
	stopInProcessConsumer(t, tc)

	timestamp := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC).Format(time.RFC3339Nano)
	for _, event := range []models.BankOperationEvent{
		{
			EventID: "process-event-t2", EventType: "transfer.completed", EventTimestamp: timestamp,
			OperationID: "process-operation-t2", SenderID: "process-sender", RecipientID: "process-recipient",
			Amount: models.Amount{Value: "50.00", CurrencyCode: "RUB"}, IdempotencyKey: "known-t2-idempotency-key",
			Status: "SUCCESS", Timestamp: timestamp,
		},
		{
			EventID: "process-event-t3", EventType: "transfer.completed", EventTimestamp: timestamp,
			OperationID: "process-operation-t3", SenderID: "process-sender", RecipientID: "process-recipient",
			Amount: models.Amount{Value: "75.00", CurrencyCode: "RUB"}, IdempotencyKey: "known-t3-idempotency-key",
			Status: "SUCCESS", Timestamp: timestamp,
		},
	} {
		if err := publishEvent(tc.rabbitmqURL, testExchange, testRoutingKey, event); err != nil {
			t.Fatalf("publish %s: %v", event.OperationID, err)
		}
	}

	workerEnv := analyticsWorkerEnv(tc, "known-t2-idempotency-key")
	first := exec.Command(os.Args[0], "-test.run=^TestAnalyticsWorkerSubprocess$")
	first.Env = workerEnv
	firstOutput, err := first.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 42 {
		t.Fatalf("first worker exit = %v, want failpoint exit 42; output:\n%s", err, firstOutput)
	}
	if !bytes.Contains(firstOutput, []byte("Demo failpoint")) {
		t.Fatalf("first worker did not report the stop-before-ACK failpoint:\n%s", firstOutput)
	}

	var secondOutput synchronizedBuffer
	second := exec.Command(os.Args[0], "-test.run=^TestAnalyticsWorkerSubprocess$")
	second.Env = workerEnv // Keep the same armed key across the process restart.
	second.Stdout = &secondOutput
	second.Stderr = &secondOutput
	if err := second.Start(); err != nil {
		t.Fatal(err)
	}
	ackT3 := "ACK operationId=process-operation-t3"
	deadline := time.Now().Add(20 * time.Second)
	for !strings.Contains(secondOutput.String(), ackT3) {
		if time.Now().After(deadline) {
			_ = second.Process.Kill()
			_ = second.Wait()
			t.Fatalf("second worker did not process and ACK T3; output:\n%s", secondOutput.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = second.Process.Kill()
	_ = second.Wait()
	logs := secondOutput.String()
	if !strings.Contains(logs, "operationId=process-operation-t2 eventId=process-event-t2 redelivered=true") {
		t.Fatalf("second worker did not observe T2 as a redelivery:\n%s", logs)
	}
	if !strings.Contains(logs, "ACK operationId=process-operation-t2 eventId=process-event-t2 redelivered=true") {
		t.Fatalf("second worker did not ACK the already-persisted T2 replay:\n%s", logs)
	}
	for _, accountID := range []string{"process-sender", "process-recipient"} {
		history, err := tc.repo.ListAccountOperations(tc.ctx, accountID, 10, "")
		if err != nil {
			t.Fatalf("list history for %s: %v", accountID, err)
		}
		if len(history) != 2 || history[0].ID != "process-operation-t3" || history[1].ID != "process-operation-t2" {
			t.Fatalf("history for %s after armed restart = %+v, want one T2 and one T3", accountID, history)
		}
		if history[0].Amount.Value != "75.00" || history[1].Amount.Value != "50.00" {
			t.Fatalf("history amounts for %s are not fixed to two decimals: %+v", accountID, history)
		}
	}
}

// TestAnalyticsWorkerSubprocess is executed by the process-restart integration
// test. It exits with 42 only when the armed hook stopped after a fresh insert.
func TestAnalyticsWorkerSubprocess(t *testing.T) {
	if os.Getenv("ANALYTICS_WORKER_SUBPROCESS") != "1" {
		t.Skip("worker subprocess helper")
	}
	cfg := config.Load()
	clickhouseClient, err := db.NewClickHouseClient(cfg.ClickHouse)
	if err != nil {
		t.Fatalf("worker ClickHouse connection: %v", err)
	}
	defer clickhouseClient.Close()
	repo := repository.NewOperationRepository(clickhouseClient)
	consumer, err := messaging.NewRabbitMQConsumer(cfg.RabbitMQ, repo)
	if err != nil {
		t.Fatalf("worker consumer setup: %v", err)
	}
	defer consumer.Close()
	err = consumer.Start(context.Background())
	if errors.Is(err, messaging.ErrStopAfterInsert) {
		os.Exit(42)
	}
	if err != nil {
		t.Fatalf("worker consumer stopped unexpectedly: %v", err)
	}
	t.Fatal("worker consumer returned without the failpoint or shutdown signal")
}

func stopInProcessConsumer(t *testing.T, tc *testContext) {
	t.Helper()
	if tc.cancelConsumer != nil {
		tc.cancelConsumer()
	}
	if tc.consumer != nil {
		_ = tc.consumer.Close()
	}
	select {
	case <-tc.consumerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("in-process consumer did not stop")
	}
}

func analyticsWorkerEnv(tc *testContext, stopAfterID string) []string {
	values := map[string]string{
		"ANALYTICS_WORKER_SUBPROCESS":          "1",
		"ANALYTICS_STOP_AFTER_INSERT_EVENT_ID": stopAfterID,
		"CLICKHOUSE_HOST":                      tc.clickhouseConfig.Host,
		"CLICKHOUSE_DB":                        tc.clickhouseConfig.Database,
		"CLICKHOUSE_USER":                      tc.clickhouseConfig.User,
		"CLICKHOUSE_PASSWORD":                  tc.clickhouseConfig.Password,
		"RABBITMQ_URL":                         tc.rabbitmqURL,
		"RABBITMQ_QUEUE":                       testQueue,
		"RABBITMQ_EXCHANGE":                    testExchange,
		"RABBITMQ_ROUTING_KEYS":                testRoutingKey,
		"RABBITMQ_ROUTING_KEY":                 "",
	}
	merged := make(map[string]string)
	for _, item := range os.Environ() {
		key, value, found := strings.Cut(item, "=")
		if found {
			merged[key] = value
		}
	}
	for key, value := range values {
		merged[key] = value
	}
	environment := make([]string, 0, len(merged))
	for key, value := range merged {
		environment = append(environment, key+"="+value)
	}
	return environment
}

type synchronizedBuffer struct {
	mu sync.Mutex
	bytes.Buffer
}

func (b *synchronizedBuffer) Write(value []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.Buffer.Write(value)
}

func (b *synchronizedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.Buffer.String()
}

// testContext holds all the components needed for integration testing
type testContext struct {
	ctx                 context.Context
	clickhouseContainer *clickhouse.ClickHouseContainer
	rabbitmqContainer   testcontainers.Container
	clickhouseClient    *db.ClickHouseClient
	repo                *repository.OperationRepository
	grpcServer          *grpc.Server
	consumer            *messaging.RabbitMQConsumer
	cancelConsumer      context.CancelFunc
	consumerDone        chan struct{}
	rabbitmqURL         string
	grpcPort            string
	clickhouseConfig    config.ClickHouseConfig
}

// setupTestContext initializes all required infrastructure for integration testing
func setupTestContext(t *testing.T) (*testContext, error) {
	ctx := context.Background()
	tc := &testContext{
		ctx: ctx,
	}

	// Start ClickHouse container
	clickhouseContainer, clickhouseHost, clickhousePassword, err := startClickHouseContainer(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to start ClickHouse: %w", err)
	}
	tc.clickhouseContainer = clickhouseContainer
	t.Logf("ClickHouse started at: %s", clickhouseHost)

	// Start RabbitMQ container
	rabbitmqContainer, rabbitmqURL, err := startRabbitMQContainer(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to start RabbitMQ: %w", err)
	}
	tc.rabbitmqContainer = rabbitmqContainer
	tc.rabbitmqURL = rabbitmqURL
	t.Logf("RabbitMQ started at: %s", rabbitmqURL)

	// Initialize ClickHouse client
	clickhouseCfg := config.ClickHouseConfig{
		Host:     clickhouseHost,
		Database: "default",
		User:     "default",
		Password: clickhousePassword,
	}
	tc.clickhouseConfig = clickhouseCfg

	clickhouseClient, err := waitForClickHouse(t, clickhouseCfg)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to ClickHouse: %w", err)
	}
	tc.clickhouseClient = clickhouseClient

	// Create schema
	if err := createSchema(ctx, clickhouseClient); err != nil {
		return nil, fmt.Errorf("failed to create schema: %w", err)
	}

	// Initialize repository
	tc.repo = repository.NewOperationRepository(clickhouseClient)

	// Start gRPC server on a random available port
	grpcServer, grpcPort, err := startGRPCServer(t, tc.repo)
	if err != nil {
		return nil, fmt.Errorf("failed to start gRPC server: %w", err)
	}
	tc.grpcServer = grpcServer
	tc.grpcPort = grpcPort
	t.Logf("gRPC server started on port %s", tc.grpcPort)

	// Start RabbitMQ consumer
	rabbitmqCfg := config.RabbitMQConfig{
		URL:        rabbitmqURL,
		Queue:      testQueue,
		Exchange:   testExchange,
		RoutingKey: testRoutingKey,
	}

	consumer, err := messaging.NewRabbitMQConsumer(rabbitmqCfg, tc.repo)
	if err != nil {
		return nil, fmt.Errorf("failed to create RabbitMQ consumer: %w", err)
	}
	tc.consumer = consumer

	// Start consumer in background
	consumerCtx, cancelConsumer := context.WithCancel(ctx)
	tc.cancelConsumer = cancelConsumer
	tc.consumerDone = make(chan struct{})

	go func() {
		defer close(tc.consumerDone)
		if err := consumer.Start(consumerCtx); err != nil && err != context.Canceled {
			t.Logf("Consumer error: %v", err)
		}
	}()

	// Wait for consumer to initialize
	time.Sleep(2 * time.Second)

	return tc, nil
}

// cleanup releases all resources used by the test context
func (tc *testContext) cleanup() {
	if tc.cancelConsumer != nil {
		tc.cancelConsumer()
	}
	if tc.consumer != nil {
		tc.consumer.Close()
	}
	if tc.consumerDone != nil {
		select {
		case <-tc.consumerDone:
		case <-time.After(5 * time.Second):
		}
	}
	if tc.grpcServer != nil {
		tc.grpcServer.Stop()
	}
	if tc.clickhouseClient != nil {
		tc.clickhouseClient.Close()
	}
	if tc.rabbitmqContainer != nil {
		tc.rabbitmqContainer.Terminate(tc.ctx)
	}
	if tc.clickhouseContainer != nil {
		tc.clickhouseContainer.Terminate(tc.ctx)
	}
}

func startClickHouseContainer(ctx context.Context) (*clickhouse.ClickHouseContainer, string, string, error) {
	clickhouseContainer, err := clickhouse.Run(ctx,
		"clickhouse/clickhouse-server:24.8-alpine",
		clickhouse.WithUsername("default"),
		clickhouse.WithPassword("clickhouse"),
		clickhouse.WithDatabase("default"),
	)
	if err != nil {
		return nil, "", "", fmt.Errorf("failed to start ClickHouse container: %w", err)
	}

	host, err := clickhouseContainer.ConnectionHost(ctx)
	if err != nil {
		return nil, "", "", err
	}

	return clickhouseContainer, host, "clickhouse", nil
}

func startRabbitMQContainer(ctx context.Context) (testcontainers.Container, string, error) {
	rabbitmqContainer, err := rabbitmq.Run(ctx,
		"rabbitmq:3.13-management-alpine",
		rabbitmq.WithAdminUsername("guest"),
		rabbitmq.WithAdminPassword("guest"),
	)
	if err != nil {
		return nil, "", fmt.Errorf("failed to start RabbitMQ container: %w", err)
	}

	connectionString, err := rabbitmqContainer.AmqpURL(ctx)
	if err != nil {
		return nil, "", err
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		conn, dialErr := amqp.Dial(connectionString)
		if dialErr == nil {
			_ = conn.Close()
			break
		}
		if time.Now().After(deadline) {
			return nil, "", fmt.Errorf("RabbitMQ AMQP endpoint did not become ready: %w", dialErr)
		}
		time.Sleep(250 * time.Millisecond)
	}

	return rabbitmqContainer, connectionString, nil
}

func waitForClickHouse(t *testing.T, cfg config.ClickHouseConfig) (*db.ClickHouseClient, error) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		client, err := db.NewClickHouseClient(cfg)
		if err == nil {
			t.Logf("ClickHouse native endpoint is healthy at %s", cfg.Host)
			return client, nil
		}
		lastErr = err
		time.Sleep(250 * time.Millisecond)
	}
	return nil, fmt.Errorf("ClickHouse native endpoint %s did not become healthy: %w", cfg.Host, lastErr)
}

func createSchema(ctx context.Context, client *db.ClickHouseClient) error {
	legacyQuery := `
	CREATE TABLE IF NOT EXISTS operations (
		id String,
		account_id String,
		operation_type Enum8('TOPUP' = 1, 'TRANSFER' = 2),
		timestamp DateTime64(3),
		amount_value Decimal(18, 2),
		amount_currency String,
		sender_id String,
		recipient_id String,
		created_at DateTime DEFAULT now()
	) ENGINE = MergeTree()
	ORDER BY (account_id, timestamp)
	PRIMARY KEY (account_id, timestamp)
	`

	if err := client.Conn().Exec(ctx, legacyQuery); err != nil {
		return err
	}
	return client.Conn().Exec(ctx, `
		CREATE TABLE IF NOT EXISTS operation_events (
			operation_id String,
			account_id String,
			operation_type String,
			timestamp DateTime64(3, 'UTC'),
			amount_value Decimal(18, 2),
			amount_currency String,
			sender_id String,
			recipient_id String,
			payload_fingerprint String,
			created_at DateTime64(3, 'UTC') DEFAULT now64(3)
		) ENGINE = ReplacingMergeTree()
		ORDER BY (account_id, operation_id, payload_fingerprint)
		PRIMARY KEY (account_id, operation_id)
	`)
}

func startGRPCServer(t *testing.T, repo *repository.OperationRepository) (*grpc.Server, string, error) {
	grpcServer := grpcserver.NewGRPCServer()
	analyticsService := service.NewAnalyticsServiceWithRepo(repo)
	grpcserver.RegisterAnalyticsServer(grpcServer, analyticsService)

	// Listen on port 0 to get a random available port
	listener, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		return nil, "", fmt.Errorf("failed to create listener: %w", err)
	}

	// Extract the actual port that was assigned
	actualPort := listener.Addr().(*net.TCPAddr).Port
	portStr := fmt.Sprintf("%d", actualPort)

	go func() {
		if err := grpcServer.Serve(listener); err != nil {
			t.Logf("gRPC server error: %v", err)
		}
	}()

	// Give server time to start
	time.Sleep(500 * time.Millisecond)

	return grpcServer, portStr, nil
}

func publishTransferEvent(rabbitmqURL, eventID, operationID, senderID, recipientID, idempotencyKey string) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	event := models.BankOperationEvent{
		EventID:        eventID,
		EventType:      "transfer.completed",
		EventTimestamp: now,
		OperationID:    operationID,
		SenderID:       senderID,
		RecipientID:    recipientID,
		Amount: models.Amount{
			Value:        "150.50",
			CurrencyCode: "RUB",
		},
		IdempotencyKey: idempotencyKey,
		Status:         "SUCCESS",
		Timestamp:      now,
	}

	return publishEvent(rabbitmqURL, testExchange, testRoutingKey, event)
}

func publishEvent(rabbitmqURL, exchange, routingKey string, event models.BankOperationEvent) error {
	conn, err := amqp.Dial(rabbitmqURL)
	if err != nil {
		return fmt.Errorf("failed to connect to RabbitMQ: %w", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("failed to open channel: %w", err)
	}
	defer ch.Close()
	if err := ch.Confirm(false); err != nil {
		return fmt.Errorf("enable RabbitMQ publisher confirms: %w", err)
	}
	confirmations := ch.NotifyPublish(make(chan amqp.Confirmation, 1))
	body, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to marshal event: %w", err)
	}

	err = ch.Publish(
		exchange,
		routingKey,
		false, // mandatory
		false, // immediate
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
		},
	)

	if err != nil {
		return fmt.Errorf("failed to publish message: %w", err)
	}
	select {
	case confirmation, ok := <-confirmations:
		if !ok || !confirmation.Ack {
			return fmt.Errorf("RabbitMQ did not confirm event publication")
		}
	case <-time.After(5 * time.Second):
		return fmt.Errorf("timed out waiting for RabbitMQ publish confirmation")
	}

	return nil
}

func createGRPCClient(t *testing.T, port string) (pb.AnalyticsServiceClient, *grpc.ClientConn) {
	conn, err := grpc.Dial(
		"localhost:"+port,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("Failed to dial gRPC server: %v", err)
	}

	client := pb.NewAnalyticsServiceClient(conn)
	return client, conn
}
