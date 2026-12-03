package domain

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/spbu-ds-practicum-2026/example-project/services/bank-service/internal/sharding"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func TestCrossShardTransferRecoveryAndTopUp(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	urlA := newPostgresForBankTest(t, ctx)
	urlB := newPostgresForBankTest(t, ctx)
	for _, dsn := range []string{urlA, urlB} {
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			t.Fatal(err)
		}
		runBankMigrations(t, ctx, pool)
		pool.Close()
	}
	router, err := sharding.New(ctx, sharding.Config{Nodes: map[string]string{"shard-a": urlA, "shard-b": urlB}, VNodes: 32})
	if err != nil {
		t.Fatal(err)
	}
	defer router.Close()
	for _, shard := range router.Shards() {
		if _, err = shard.Pool.Exec(ctx, `INSERT INTO shard_control(shard_id,epoch,writable) VALUES($1,0,TRUE)`, shard.ID); err != nil {
			t.Fatal(err)
		}
	}
	senderID, recipientID := uuid.New(), uuid.New()
	for i := 0; i < 100; i++ {
		a, _ := router.Route(ctx, senderID.String())
		b, _ := router.Route(ctx, recipientID.String())
		if a.ID != b.ID {
			break
		}
		recipientID = uuid.New()
	}
	source, _ := router.Route(ctx, senderID.String())
	dest, _ := router.Route(ctx, recipientID.String())
	if source.ID == dest.ID {
		t.Fatal("could not find account IDs on separate shards")
	}
	insertAccount(t, ctx, source.Pool, senderID, "200.00")
	insertAccount(t, ctx, dest.Pool, recipientID, "10.00")
	service := NewBankService(router, nil)
	key := uuid.NewString()
	got, err := service.ExecuteTransfer(ctx, senderID, recipientID, Amount{Value: "50.01", CurrencyCode: "RUB"}, key)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != TransferStatusSuccess {
		t.Fatalf("status=%s", got.Status)
	}
	replay, err := service.ExecuteTransfer(ctx, senderID, recipientID, Amount{Value: "50.01", CurrencyCode: "RUB"}, key)
	if err != nil || replay.ID != got.ID {
		t.Fatalf("replay=%v err=%v", replay, err)
	}
	if _, err = service.ExecuteTransfer(ctx, senderID, recipientID, Amount{Value: "50.02", CurrencyCode: "RUB"}, key); err != ErrIdempotencyConflict {
		t.Fatalf("conflicting replay error=%v", err)
	}
	otherSender := uuid.New()
	otherShard, _ := router.Route(ctx, otherSender.String())
	insertAccount(t, ctx, otherShard.Pool, otherSender, "20.00")
	if _, err = service.ExecuteTransfer(ctx, otherSender, recipientID, Amount{Value: "50.01", CurrencyCode: "RUB"}, key); err != ErrIdempotencyConflict {
		t.Fatalf("cross-shard key collision error=%v", err)
	}
	// A pre-upgrade successful transfer adopts its original operation UUID.
	legacyID, legacyKey := uuid.New(), uuid.NewString()
	legacyAt := time.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)
	if _, err = source.Pool.Exec(ctx, `INSERT INTO transfers(id,sender_id,recipient_id,amount_value,amount_currency_code,idempotency_key,status,message,created_at,completed_at) VALUES($1,$2,$3,2,'RUB',$4,'SUCCESS','legacy transfer',$5,$5)`, legacyID, senderID, recipientID, legacyKey, legacyAt); err != nil {
		t.Fatal(err)
	}
	if _, err = source.Pool.Exec(ctx, `INSERT INTO transfer_key_backfill(operation_id,idempotency_key,sender_id,recipient_id,amount_value,amount_currency_code,status,message,created_at,completed_at) SELECT id,idempotency_key,sender_id,recipient_id,amount_value,amount_currency_code,status,message,created_at,completed_at FROM transfers WHERE id=$1`, legacyID); err != nil {
		t.Fatal(err)
	}
	if err = service.BackfillLegacyTransferKeys(ctx); err != nil {
		t.Fatal(err)
	}
	legacyReplay, err := service.ExecuteTransfer(ctx, senderID, recipientID, Amount{Value: "2.00", CurrencyCode: "RUB"}, legacyKey)
	if err != nil || legacyReplay.ID != legacyID {
		t.Fatalf("legacy replay id=%v err=%v, want %s", legacyReplay, err, legacyID)
	}
	if _, err = service.ExecuteTransfer(ctx, otherSender, recipientID, Amount{Value: "2.00", CurrencyCode: "RUB"}, legacyKey); err != ErrIdempotencyConflict {
		t.Fatalf("legacy key submitted by different sender error=%v", err)
	}
	assertBalance(t, ctx, source.Pool, senderID, "149.99")
	assertBalance(t, ctx, dest.Pool, recipientID, "60.01")

	// Concurrent retries with one globally reserved key must converge on one
	// operation ID and one debit/credit.
	raceSender := uuid.New()
	raceSource, _ := router.Route(ctx, raceSender.String())
	for raceSource.ID == dest.ID {
		raceSender = uuid.New()
		raceSource, _ = router.Route(ctx, raceSender.String())
	}
	insertAccount(t, ctx, raceSource.Pool, raceSender, "10.00")
	raceKey := uuid.NewString()
	const attempts = 8
	type transferResult struct {
		transfer *Transfer
		err      error
	}
	results := make(chan transferResult, attempts)
	for i := 0; i < attempts; i++ {
		go func() {
			tr, callErr := service.ExecuteTransfer(ctx, raceSender, recipientID, Amount{Value: "1.00", CurrencyCode: "RUB"}, raceKey)
			results <- transferResult{tr, callErr}
		}()
	}
	var raceOperation uuid.UUID
	for i := 0; i < attempts; i++ {
		result := <-results
		if result.err != nil {
			t.Errorf("concurrent idempotent transfer: %v", result.err)
			continue
		}
		if raceOperation == uuid.Nil {
			raceOperation = result.transfer.ID
		} else if result.transfer.ID != raceOperation {
			t.Errorf("concurrent replay IDs differ: %s vs %s", raceOperation, result.transfer.ID)
		}
	}
	assertBalance(t, ctx, raceSource.Pool, raceSender, "9.00")

	overflowRecipient := uuid.New()
	overflowShard, _ := router.Route(ctx, overflowRecipient.String())
	insertAccount(t, ctx, overflowShard.Pool, overflowRecipient, "9999999999999.98")
	leftID, rightID := uuid.New(), uuid.New()
	leftShard, _ := router.Route(ctx, leftID.String())
	rightShard, _ := router.Route(ctx, rightID.String())
	for leftShard.ID == overflowShard.ID {
		leftID = uuid.New()
		leftShard, _ = router.Route(ctx, leftID.String())
	}
	for rightShard.ID == overflowShard.ID {
		rightID = uuid.New()
		rightShard, _ = router.Route(ctx, rightID.String())
	}
	insertAccount(t, ctx, leftShard.Pool, leftID, "1.00")
	insertAccount(t, ctx, rightShard.Pool, rightID, "1.00")
	overflowResults := make(chan error, 2)
	go func() {
		_, e := service.ExecuteTransfer(ctx, leftID, overflowRecipient, Amount{Value: "0.01", CurrencyCode: "RUB"}, uuid.NewString())
		overflowResults <- e
	}()
	go func() {
		_, e := service.ExecuteTransfer(ctx, rightID, overflowRecipient, Amount{Value: "0.01", CurrencyCode: "RUB"}, uuid.NewString())
		overflowResults <- e
	}()
	resultsOk, overflowRejected := 0, 0
	for i := 0; i < 2; i++ {
		switch e := <-overflowResults; e {
		case nil:
			resultsOk++
		case ErrAmountOverflow:
			overflowRejected++
		default:
			t.Errorf("overflow reservation result=%v", e)
		}
	}
	if resultsOk != 1 || overflowRejected != 1 {
		t.Fatalf("overflow reservations: success=%d rejected=%d", resultsOk, overflowRejected)
	}
	assertBalance(t, ctx, overflowShard.Pool, overflowRecipient, "9999999999999.99")

	// Simulate a process crash after a durable sender debit and PREPARING record.
	recoveryID := uuid.New()
	recoveryKey := uuid.NewString()
	if _, err = source.Pool.Exec(ctx, `UPDATE accounts SET balance_value=balance_value-10 WHERE id=$1`, senderID); err != nil {
		t.Fatal(err)
	}
	if _, err = source.Pool.Exec(ctx, `INSERT INTO transfers(id,sender_id,recipient_id,amount_value,amount_currency_code,idempotency_key,status,message,created_at) VALUES($1,$2,$3,10,'RUB',$4,'PREPARING','simulated crash',NOW()-INTERVAL '1 minute')`, recoveryID, senderID, recipientID, recoveryKey); err != nil {
		t.Fatal(err)
	}
	if err = service.RecoverPendingTransfers(ctx, 10); err != nil {
		t.Fatal(err)
	}
	assertBalance(t, ctx, source.Pool, senderID, "139.99")
	assertBalance(t, ctx, dest.Pool, recipientID, "71.01")
	var recoveredStatus string
	if err = source.Pool.QueryRow(ctx, `SELECT status FROM transfers WHERE id=$1`, recoveryID).Scan(&recoveredStatus); err != nil || recoveredStatus != "SUCCESS" {
		t.Fatalf("recovery status=%q err=%v", recoveredStatus, err)
	}

	// Missing recipient causes safe compensation before the irreversible commit.
	missingRecipient := uuid.New()
	missingShard, _ := router.Route(ctx, missingRecipient.String())
	for missingShard.ID == source.ID {
		missingRecipient = uuid.New()
		missingShard, _ = router.Route(ctx, missingRecipient.String())
	}
	before := balance(t, ctx, source.Pool, senderID)
	compensationKey := uuid.NewString()
	if _, err = service.ExecuteTransfer(ctx, senderID, missingRecipient, Amount{Value: "2.00", CurrencyCode: "RUB"}, compensationKey); err == nil {
		t.Fatal("expected missing recipient error")
	}
	if _, err = service.ExecuteTransfer(ctx, senderID, missingRecipient, Amount{Value: "2.00", CurrencyCode: "RUB"}, compensationKey); err != ErrTransferAborted {
		t.Fatalf("replay after compensation error=%v", err)
	}
	if after := balance(t, ctx, source.Pool, senderID); after != before {
		t.Fatalf("compensation changed sender balance: before=%s after=%s", before, after)
	}

	topupKey := uuid.NewString()
	topup, err := service.TopUp(ctx, senderID, Amount{Value: "5.25", CurrencyCode: "RUB"}, topupKey, "bank_card", "charge-1")
	if err != nil {
		t.Fatal(err)
	}
	topupReplay, err := service.TopUp(ctx, senderID, Amount{Value: "5.25", CurrencyCode: "RUB"}, topupKey, "bank_card", "charge-1")
	if err != nil || topupReplay.ID != topup.ID || topupReplay.Balance.Value != topup.Balance.Value {
		t.Fatalf("top-up replay=%+v err=%v", topupReplay, err)
	}
	if _, err = service.TopUp(ctx, senderID, Amount{Value: "5.25", CurrencyCode: "RUB"}, topupKey, "bank_card", "different-charge"); err != ErrIdempotencyConflict {
		t.Fatalf("conflicting top-up replay error=%v", err)
	}

	// Key reservation is durable before debit; a retry after account creation
	// resumes the same operation instead of allocating a second ID.
	lateSender := uuid.New()
	lateShard, _ := router.Route(ctx, lateSender.String())
	pendingKey := uuid.NewString()
	if _, err = service.ExecuteTransfer(ctx, lateSender, recipientID, Amount{Value: "1.00", CurrencyCode: "RUB"}, pendingKey); err != ErrAccountNotFound {
		t.Fatalf("first reserved-key request error=%v", err)
	}
	insertAccount(t, ctx, lateShard.Pool, lateSender, "5.00")
	resumed, err := service.ExecuteTransfer(ctx, lateSender, recipientID, Amount{Value: "1.00", CurrencyCode: "RUB"}, pendingKey)
	if err != nil {
		t.Fatalf("retry after reservation: %v", err)
	}
	var registeredID uuid.UUID
	keyShard, _ := router.RouteKey(ctx, pendingKey)
	if err = keyShard.Pool.QueryRow(ctx, `SELECT operation_id FROM transfer_idempotency WHERE idempotency_key=$1`, pendingKey).Scan(&registeredID); err != nil || registeredID != resumed.ID {
		t.Fatalf("registry operation ID=%s, result=%s, err=%v", registeredID, resumed.ID, err)
	}
}

func TestLegacyTransferUpgradeBackfillsStableEventAndKey(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dsn := newPostgresForBankTest(t, ctx)
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	runBankMigrationsRange(t, ctx, pool, 1, 5)
	senderID, recipientID, operationID := uuid.New(), uuid.New(), uuid.New()
	key := uuid.NewString()
	occurred := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Microsecond)
	insertAccount(t, ctx, pool, senderID, "20.00")
	insertAccount(t, ctx, pool, recipientID, "20.00")
	if _, err = pool.Exec(ctx, `INSERT INTO transfers(id,sender_id,recipient_id,amount_value,amount_currency_code,idempotency_key,status,message,created_at,completed_at) VALUES($1,$2,$3,2,'RUB',$4,'SUCCESS',NULL,$5,$5)`, operationID, senderID, recipientID, key, occurred); err != nil {
		t.Fatal(err)
	}
	runBankMigrationsRange(t, ctx, pool, 6, 9)
	var outboxCount int
	var eventID, eventType, eventTime string
	if err = pool.QueryRow(ctx, `SELECT count(*),max(payload->>'eventId'),max(payload->>'eventType'),max(payload->>'eventTimestamp') FROM bank_outbox WHERE transfer_id=$1`, operationID).Scan(&outboxCount, &eventID, &eventType, &eventTime); err != nil {
		t.Fatal(err)
	}
	if outboxCount != 1 || eventID != operationID.String() || eventType != "transfer.completed" {
		t.Fatalf("legacy outbox count=%d id=%s type=%s", outboxCount, eventID, eventType)
	}
	parsedTime, err := time.Parse(time.RFC3339Nano, eventTime)
	if err != nil || !parsedTime.Equal(occurred) {
		t.Fatalf("legacy event time=%q parsed=%v err=%v want=%v", eventTime, parsedTime, err, occurred)
	}
	if _, err = pool.Exec(ctx, `UPDATE bank_outbox SET published_at=NOW() WHERE transfer_id=$1`, operationID); err != nil {
		t.Fatal(err)
	}
	backfill, err := os.ReadFile(filepath.Join("..", "..", "migrations", "008_backfill_outbox.up.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, string(backfill)); err != nil {
		t.Fatalf("repeat outbox migration: %v", err)
	}
	var publishedCount int
	if err = pool.QueryRow(ctx, `SELECT count(*) FROM bank_outbox WHERE transfer_id=$1 AND published_at IS NOT NULL`, operationID).Scan(&publishedCount); err != nil || publishedCount != 1 {
		t.Fatalf("published legacy event count=%d err=%v", publishedCount, err)
	}
	router, err := sharding.New(ctx, sharding.Config{Nodes: map[string]string{"shard-a": dsn}, VNodes: 32})
	if err != nil {
		t.Fatal(err)
	}
	defer router.Close()
	if _, err = pool.Exec(ctx, `INSERT INTO shard_control(shard_id,epoch,writable) VALUES('shard-a',0,TRUE)`); err != nil {
		t.Fatal(err)
	}
	service := NewBankService(router, nil)
	if err = service.BackfillLegacyTransferKeys(ctx); err != nil {
		t.Fatal(err)
	}
	replay, err := service.ExecuteTransfer(ctx, senderID, recipientID, Amount{Value: "2.00", CurrencyCode: "RUB"}, key)
	if err != nil || replay.ID != operationID || replay.Message != "" {
		t.Fatalf("nullable-message legacy replay=%+v err=%v want operation %s", replay, err, operationID)
	}
	var queued int
	if err = pool.QueryRow(ctx, `SELECT count(*) FROM transfer_key_backfill WHERE operation_id=$1`, operationID).Scan(&queued); err != nil || queued != 0 {
		t.Fatalf("legacy key queue count=%d err=%v", queued, err)
	}
}

type recordingPublisher struct {
	mu     sync.Mutex
	routes []string
	bodies [][]byte
}

func (p *recordingPublisher) Publish(ctx context.Context, route string, body []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.routes = append(p.routes, route)
	p.bodies = append(p.bodies, append([]byte(nil), body...))
	return nil
}

func TestRecoveryContinuesAfterFirstShardUnavailable(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	urlA := newPostgresForBankTest(t, ctx)
	urlB := newPostgresForBankTest(t, ctx)
	for _, dsn := range []string{urlA, urlB} {
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			t.Fatal(err)
		}
		runBankMigrations(t, ctx, pool)
		pool.Close()
	}
	router, err := sharding.New(ctx, sharding.Config{Nodes: map[string]string{"shard-a": urlA, "shard-b": urlB}, VNodes: 32})
	if err != nil {
		t.Fatal(err)
	}
	defer router.Close()
	shards := router.Shards()
	if len(shards) != 2 || shards[0].ID != "shard-a" || shards[1].ID != "shard-b" {
		t.Fatalf("test requires deterministic A-then-B scan order, got %+v", shards)
	}
	for _, shard := range shards {
		if _, err = shard.Pool.Exec(ctx, `INSERT INTO shard_control(shard_id,epoch,writable) VALUES($1,0,TRUE)`, shard.ID); err != nil {
			t.Fatal(err)
		}
	}
	accountOn := func(shardID string) uuid.UUID {
		t.Helper()
		for i := 0; i < 1000; i++ {
			id := uuid.New()
			owner, routeErr := router.Route(ctx, id.String())
			if routeErr != nil {
				t.Fatal(routeErr)
			}
			if owner.ID == shardID {
				return id
			}
		}
		t.Fatalf("could not find account routed to %s", shardID)
		return uuid.Nil
	}
	keyOnB := func() string {
		t.Helper()
		for i := 0; i < 1000; i++ {
			key := uuid.NewString()
			owner, routeErr := router.RouteKey(ctx, key)
			if routeErr != nil {
				t.Fatal(routeErr)
			}
			if owner.ID == "shard-b" {
				return key
			}
		}
		t.Fatal("could not find idempotency key owned by shard-b")
		return ""
	}
	senderID, commitSenderID := accountOn("shard-b"), accountOn("shard-b")
	recipientID := accountOn("shard-a")
	cleanupSenderID, cleanupRecipientID := accountOn("shard-b"), accountOn("shard-b")
	for _, id := range []uuid.UUID{senderID, commitSenderID, cleanupSenderID} {
		insertAccount(t, ctx, shards[1].Pool, id, "100.00")
	}
	insertAccount(t, ctx, shards[1].Pool, cleanupRecipientID, "20.00")
	preparingID, preparingKey := uuid.New(), keyOnB()
	committingID, committingKey := uuid.New(), keyOnB()
	failedID, failedKey := uuid.New(), keyOnB()
	for _, row := range []struct {
		id, sender, recipient uuid.UUID
		key, status           string
		amount                string
	}{
		{preparingID, senderID, recipientID, preparingKey, "PREPARING", "10.00"},
		{committingID, commitSenderID, recipientID, committingKey, "COMMITTING", "10.00"},
		{failedID, cleanupSenderID, cleanupRecipientID, failedKey, "FAILED", "3.00"},
	} {
		age := "1 minute"
		if _, err = shards[1].Pool.Exec(ctx, `UPDATE accounts SET balance_value=balance_value-$2::numeric WHERE id=$1`, row.sender, row.amount); err != nil {
			t.Fatal(err)
		}
		if _, err = shards[1].Pool.Exec(ctx, `INSERT INTO transfers(id,sender_id,recipient_id,amount_value,amount_currency_code,idempotency_key,status,message,created_at) VALUES($1,$2,$3,$4,'RUB',$5,$6,'simulated process loss',NOW()-$7::interval)`, row.id, row.sender, row.recipient, row.amount, row.key, row.status, age); err != nil {
			t.Fatal(err)
		}
		registryStatus := "RESERVED"
		if row.status == "FAILED" {
			registryStatus = "FAILED"
		}
		if _, err = shards[1].Pool.Exec(ctx, `INSERT INTO transfer_idempotency(idempotency_key,operation_id,sender_id,recipient_id,amount_value,amount_currency_code,status) VALUES($1,$2,$3,$4,$5,'RUB',$6)`, row.key, row.id, row.sender, row.recipient, row.amount, registryStatus); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = shards[1].Pool.Exec(ctx, `UPDATE accounts SET reserved_credit_value=3.00 WHERE id=$1`, cleanupRecipientID); err != nil {
		t.Fatal(err)
	}
	if _, err = shards[1].Pool.Exec(ctx, `INSERT INTO transfer_credits(transfer_id,sender_id,recipient_id,amount_value,amount_currency_code,status) VALUES($1,$2,$3,3,'RUB','PREPARED')`, failedID, cleanupSenderID, cleanupRecipientID); err != nil {
		t.Fatal(err)
	}
	eventID := uuid.New()
	eventBody := []byte(fmt.Sprintf(`{"eventId":%q,"eventType":"topup.completed","accountId":%q}`, eventID.String(), cleanupRecipientID.String()))
	if _, err = shards[1].Pool.Exec(ctx, `INSERT INTO bank_outbox(id,transfer_id,payload) VALUES($1,$1,$2::jsonb)`, eventID, eventBody); err != nil {
		t.Fatal(err)
	}
	// Close only the Bank pool for A. The independent DB remains available for
	// assertions, while every A-first worker operation sees a real pool error.
	shards[0].Pool.Close()
	publisher := &recordingPublisher{}
	service := NewBankService(router, publisher)
	if err = service.RecoverPendingTransfers(ctx, 10); err == nil {
		t.Fatal("expected isolated shard-A recovery error to be reported")
	}
	var preparingStatus, committingStatus string
	if err = shards[1].Pool.QueryRow(ctx, `SELECT status FROM transfers WHERE id=$1`, preparingID).Scan(&preparingStatus); err != nil || preparingStatus != "FAILED" {
		t.Fatalf("PREPARING status=%s err=%v, want FAILED", preparingStatus, err)
	}
	if got := balance(t, ctx, shards[1].Pool, senderID); got != "100.00" {
		t.Fatalf("PREPARING sender balance=%s, want refunded 100.00", got)
	}
	if err = shards[1].Pool.QueryRow(ctx, `SELECT status FROM transfers WHERE id=$1`, committingID).Scan(&committingStatus); err != nil || committingStatus != "COMMITTING" {
		t.Fatalf("COMMITTING status=%s err=%v, expected irrevocable pending transfer", committingStatus, err)
	}
	if got := balance(t, ctx, shards[1].Pool, commitSenderID); got != "90.00" {
		t.Fatalf("COMMITTING sender balance=%s, want no refund at 90.00", got)
	}
	var creditStatus string
	var reserved string
	if err = shards[1].Pool.QueryRow(ctx, `SELECT status FROM transfer_credits WHERE transfer_id=$1`, failedID).Scan(&creditStatus); err != nil || creditStatus != "CANCELLED" {
		t.Fatalf("orphan credit state=%s err=%v, want CANCELLED", creditStatus, err)
	}
	if err = shards[1].Pool.QueryRow(ctx, `SELECT reserved_credit_value::text FROM accounts WHERE id=$1`, cleanupRecipientID).Scan(&reserved); err != nil || reserved != "0.00" {
		t.Fatalf("reservation balance=%s err=%v, want 0.00", reserved, err)
	}
	if err = service.PublishPendingOutbox(ctx, 10); err == nil {
		t.Fatal("expected isolated shard-A outbox error to be reported")
	}
	var published bool
	if err = shards[1].Pool.QueryRow(ctx, `SELECT published_at IS NOT NULL FROM bank_outbox WHERE id=$1`, eventID).Scan(&published); err != nil || !published {
		t.Fatalf("B outbox published=%t err=%v", published, err)
	}
	publisher.mu.Lock()
	defer publisher.mu.Unlock()
	if len(publisher.routes) != 1 || publisher.routes[0] != "bank.operations.topup.completed" {
		t.Fatalf("published routes=%v, expected independent B top-up event", publisher.routes)
	}
}

func newPostgresForBankTest(t *testing.T, ctx context.Context) string {
	t.Helper()
	req := testcontainers.ContainerRequest{Image: "postgres:16-alpine", ExposedPorts: []string{"5432/tcp"}, Env: map[string]string{"POSTGRES_USER": "test", "POSTGRES_PASSWORD": "test", "POSTGRES_DB": "bank"}, WaitingFor: wait.ForLog("database system is ready to accept connections").WithOccurrence(2)}
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{ContainerRequest: req, Started: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Terminate(context.Background()) })
	host, err := c.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	port, err := c.MappedPort(ctx, "5432")
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("postgres://test:test@%s:%s/bank?sslmode=disable", host, port.Port())
}

func runBankMigrations(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	runBankMigrationsRange(t, ctx, pool, 1, 999)
}

func runBankMigrationsRange(t *testing.T, ctx context.Context, pool *pgxpool.Pool, first, last int) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("..", "..", "migrations", "*.up.sql"))
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(files)
	for _, file := range files {
		base := filepath.Base(file)
		if base == "004_seed_test_data.up.sql" {
			continue
		}
		version, parseErr := strconv.Atoi(strings.SplitN(base, "_", 2)[0])
		if parseErr != nil || version < first || version > last {
			continue
		}
		sql, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = pool.Exec(ctx, string(sql)); err != nil {
			t.Fatalf("migration %s: %v", file, err)
		}
	}
}
func insertAccount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id uuid.UUID, balance string) {
	t.Helper()
	if _, err := pool.Exec(ctx, `INSERT INTO accounts(id,balance_value,balance_currency_code) VALUES($1,$2,'RUB')`, id, balance); err != nil {
		t.Fatal(err)
	}
}
func balance(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id uuid.UUID) string {
	t.Helper()
	var result string
	if err := pool.QueryRow(ctx, `SELECT balance_value::text FROM accounts WHERE id=$1`, id).Scan(&result); err != nil {
		t.Fatal(err)
	}
	return result
}
func assertBalance(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id uuid.UUID, want string) {
	t.Helper()
	got := balance(t, ctx, pool, id)
	if got != want {
		t.Fatalf("account %s balance=%s, want %s", id, got, want)
	}
}
