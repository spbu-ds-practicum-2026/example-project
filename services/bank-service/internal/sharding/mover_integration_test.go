package sharding

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

func integrationRouter(t *testing.T) *PoolRouter {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping live PostgreSQL topology tests in short mode")
	}
	if os.Getenv("WALLET_TOPOLOGY_TEST") != "1" {
		t.Skip("set WALLET_TOPOLOGY_TEST=1 to allow tests to mutate a dedicated topology lab")
	}
	if strings.TrimSpace(os.Getenv("SHARD_NODES")) == "" {
		t.Skip("SHARD_NODES is required for PostgreSQL topology integration tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	router, err := FromEnv(ctx)
	if err != nil {
		t.Fatalf("initialize integration router: %v", err)
	}
	t.Cleanup(router.Close)
	return router
}

func testAccountID(t *testing.T) string {
	t.Helper()
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func testAccountIDForRingOwners(t *testing.T, router *PoolRouter, requirements ...struct {
	ring  []point
	owner string
}) string {
	t.Helper()
	shards := integrationShards(router)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for i := 0; i < 100_000; i++ {
		candidate := testAccountID(t)
		matches := true
		for _, requirement := range requirements {
			if ownerFor(requirement.ring, candidate) != requirement.owner {
				matches = false
				break
			}
		}
		if !matches {
			continue
		}
		for _, shard := range shards {
			var exists bool
			if err := shard.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM accounts WHERE id=$1::uuid)`, candidate).Scan(&exists); err != nil {
				t.Fatalf("check generated account ID on %s: %v", shard.ID, err)
			}
			if exists {
				matches = false
				break
			}
		}
		if matches {
			return candidate
		}
	}
	t.Fatal("could not find an unused random UUID matching ring ownership constraints")
	return ""
}

func integrationShards(router *PoolRouter) map[string]*Shard {
	router.mu.RLock()
	defer router.mu.RUnlock()
	shards := make(map[string]*Shard, len(router.pools))
	for id, shard := range router.pools {
		shards[id] = shard
	}
	return shards
}

func cleanupTestAccount(t *testing.T, router *PoolRouter, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, shard := range integrationShards(router) {
		_, _ = shard.Pool.Exec(ctx, `DELETE FROM bank_outbox WHERE transfer_id IN (SELECT id FROM transfers WHERE sender_id=$1::uuid UNION SELECT id FROM topups WHERE account_id=$1::uuid)`, id)
		_, _ = shard.Pool.Exec(ctx, `DELETE FROM transfer_credits WHERE recipient_id=$1::uuid`, id)
		_, _ = shard.Pool.Exec(ctx, `DELETE FROM topups WHERE account_id=$1::uuid`, id)
		_, _ = shard.Pool.Exec(ctx, `DELETE FROM transfers WHERE sender_id=$1::uuid`, id)
		_, _ = shard.Pool.Exec(ctx, `DELETE FROM accounts WHERE id=$1::uuid`, id)
		_, _ = shard.Pool.Exec(ctx, `DELETE FROM shard_moves WHERE account_id=$1::uuid`, id)
	}
	if meta := router.metadataPool(); meta != nil {
		_, _ = meta.Pool.Exec(ctx, `DELETE FROM shard_account_routes WHERE account_id=$1::uuid`, id)
	}
}

func TestMoveAccountDoesNotReuseStaleCleanedJournal(t *testing.T) {
	router := integrationRouter(t)
	readerRouter := integrationRouter(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	if _, err := router.ensurePool(ctx, "shard-c"); err != nil {
		t.Skipf("third shard is not configured in this lab: %v", err)
	}
	initialRing := buildRing(map[string]*Shard{"shard-a": {ID: "shard-a"}, "shard-b": {ID: "shard-b"}}, router.vnodes)
	accountID := testAccountIDForRingOwners(t, router, struct {
		ring  []point
		owner string
	}{ring: initialRing, owner: "shard-a"})
	t.Cleanup(func() { cleanupTestAccount(t, router, accountID) })
	if _, err := integrationShards(router)["shard-a"].Pool.Exec(ctx, `INSERT INTO accounts(id,balance_value,balance_currency_code) VALUES($1::uuid,42.00,'USD')`, accountID); err != nil {
		t.Fatalf("create test account: %v", err)
	}
	mover := Mover{Router: router, AfterStarted: func(moveCtx context.Context, id string) error {
		if err := readerRouter.refreshMovedOwners(moveCtx); err != nil {
			return err
		}
		_, err := readerRouter.Route(moveCtx, id)
		if !errors.Is(err, ErrAccountMoving) {
			return fmt.Errorf("independent router during STARTED should request retry, got %v", err)
		}
		return nil
	}}
	for i, move := range [][2]string{{"shard-a", "shard-c"}, {"shard-c", "shard-a"}, {"shard-a", "shard-c"}} {
		if err := mover.MoveAccount(ctx, accountID, move[0], move[1]); err != nil {
			t.Fatalf("move %s -> %s: %v", move[0], move[1], err)
		}
		wantOwner := move[1]
		deadline := time.Now().Add(5 * time.Second)
		var routed *Shard
		var err error
		for time.Now().Before(deadline) {
			routed, err = readerRouter.Route(ctx, accountID)
			if err == nil && routed.ID == wantOwner {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if err != nil || routed == nil || routed.ID != wantOwner {
			t.Fatalf("independent router after hop %d expected %s, got %#v err=%v", i+1, wantOwner, routed, err)
		}
		var balance string
		if err := routed.Pool.QueryRow(ctx, `SELECT balance_value::text FROM accounts WHERE id=$1::uuid`, accountID).Scan(&balance); err != nil {
			t.Fatalf("read through independent route after hop %d: %v", i+1, err)
		}
		if want := fmt.Sprintf("%d.00", 42+i); balance != want {
			t.Fatalf("balance after hop %d = %s, want %s", i+1, balance, want)
		}
		if _, err := routed.Pool.Exec(ctx, `UPDATE accounts SET balance_value=balance_value+1,updated_at=now() WHERE id=$1::uuid`, accountID); err != nil {
			t.Fatalf("update through independent route after hop %d: %v", i+1, err)
		}
		found := 0
		for id, shard := range integrationShards(router) {
			var exists bool
			if err := shard.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM accounts WHERE id=$1::uuid)`, accountID).Scan(&exists); err != nil {
				t.Fatalf("inspect shard %s after hop %d: %v", id, i+1, err)
			}
			if exists {
				found++
				if id != wantOwner {
					t.Fatalf("after hop %d account also resides on %s", i+1, id)
				}
			}
		}
		if found != 1 {
			t.Fatalf("after hop %d expected one physical account row, found %d", i+1, found)
		}
	}
	var count int
	for id, shard := range integrationShards(router) {
		var exists bool
		if err := shard.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM accounts WHERE id=$1::uuid)`, accountID).Scan(&exists); err != nil {
			t.Fatalf("inspect shard %s: %v", id, err)
		}
		if exists {
			count++
			if id != "shard-c" {
				t.Fatalf("account should finish on shard-c, found it on %s", id)
			}
		}
	}
	if count != 1 {
		t.Fatalf("account must exist exactly once, found %d copies", count)
	}
}

func TestMoverResumesAcrossSourceAndDestinationCrashWindows(t *testing.T) {
	router := integrationRouter(t)
	readerRouter := integrationRouter(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	if _, err := router.ensurePool(ctx, "shard-c"); err != nil {
		t.Skipf("third shard is not configured in this lab: %v", err)
	}
	if _, err := readerRouter.ensurePool(ctx, "shard-c"); err != nil {
		t.Fatalf("connect reader to shard-c: %v", err)
	}
	base := []string{"shard-a", "shard-b"}
	three := []string{"shard-a", "shard-b", "shard-c"}
	if err := router.RebalanceTo(ctx, three, nil, RebalanceOptions{}); err != nil {
		t.Fatalf("activate three-shard ring: %v", err)
	}
	accountID := testAccountIDForRingOwners(t, router)
	t.Cleanup(func() { cleanupTestAccount(t, router, accountID) })
	t.Cleanup(func() {
		cleanupCtx, stop := context.WithTimeout(context.Background(), 90*time.Second)
		defer stop()
		_ = router.RebalanceTo(cleanupCtx, base, nil, RebalanceOptions{})
	})
	if _, err := integrationShards(router)["shard-a"].Pool.Exec(ctx, `INSERT INTO accounts(id,balance_value,balance_currency_code) VALUES($1::uuid,42.00,'RUB')`, accountID); err != nil {
		t.Fatalf("create test account: %v", err)
	}
	crash := errors.New("simulated process crash")
	if err := (Mover{Router: router, AfterStarted: func(context.Context, string) error { return crash }}).MoveAccount(ctx, accountID, "shard-a", "shard-c"); !errors.Is(err, crash) {
		t.Fatalf("expected simulated crash after STARTED, got %v", err)
	}
	if err := (Mover{Router: router, AfterCopied: func(context.Context, string) error { return crash }}).MoveAccount(ctx, accountID, "shard-a", "shard-c"); !errors.Is(err, crash) {
		t.Fatalf("expected simulated crash after destination copy, got %v", err)
	}
	if err := readerRouter.SetOwner(accountID, "shard-c"); err != nil {
		t.Fatal(err)
	}
	if _, err := readerRouter.Route(ctx, accountID); !errors.Is(err, ErrAccountMoving) {
		t.Fatalf("destination route must stay fenced after COPIED, got %v", err)
	}
	if err := (Mover{Router: router, AfterSourceCleanup: func(context.Context, string) error { return crash }}).MoveAccount(ctx, accountID, "shard-a", "shard-c"); !errors.Is(err, crash) {
		t.Fatalf("expected simulated crash after source cleanup, got %v", err)
	}
	if _, err := readerRouter.Route(ctx, accountID); err != nil {
		t.Fatalf("ROUTED destination should serve reads after source cleanup: %v", err)
	}
	if err := router.RebalanceTo(ctx, three, nil, RebalanceOptions{}); err != nil {
		t.Fatalf("recover unfinished destination marker: %v", err)
	}
	wantOwner := ownerFor(buildRing(map[string]*Shard{
		"shard-a": {ID: "shard-a"}, "shard-b": {ID: "shard-b"}, "shard-c": {ID: "shard-c"},
	}, router.vnodes), accountID)
	located, err := router.LocateAccount(ctx, accountID)
	if err != nil || located.ID != wantOwner {
		t.Fatalf("recovered account owner = %#v err=%v, want %s", located, err, wantOwner)
	}
	var count int
	for _, shard := range integrationShards(router) {
		var exists bool
		if err := shard.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM accounts WHERE id=$1::uuid)`, accountID).Scan(&exists); err != nil {
			t.Fatal(err)
		}
		if exists {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("recovery must preserve exactly one acknowledged account row, found %d", count)
	}
}

func TestRebalanceSerializesAcrossRouterInstances(t *testing.T) {
	routerA := integrationRouter(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	routerB, err := FromEnv(ctx)
	if err != nil {
		t.Fatalf("initialize second router: %v", err)
	}
	defer routerB.Close()
	lock, err := routerA.lockTopology(ctx)
	if err != nil {
		t.Fatalf("acquire first router lock: %v", err)
	}
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		close(started)
		done <- routerB.RebalanceTo(ctx, routerB.activeShardIDs(), nil, RebalanceOptions{})
	}()
	<-started
	select {
	case err := <-done:
		routerA.unlockTopology(lock)
		t.Fatalf("second router rebalance returned before first lock released: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	routerA.unlockTopology(lock)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serialized rebalance: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("rebalance did not continue after first lock was released")
	}
}

func TestRouteToShardBWhenMetadataShardAIsUnavailable(t *testing.T) {
	router := integrationRouter(t)
	shards := integrationShards(router)
	if shards["shard-a"] == nil || shards["shard-b"] == nil {
		t.Skip("requires shard-a metadata and shard-b")
	}
	accountID := testAccountID(t)
	if err := router.SetOwner(accountID, "shard-b"); err != nil {
		t.Fatal(err)
	}
	// Simulate metadata isolation for this Router instance. A route already
	// cached locally to B must use B's local control/journal tables only.
	shards["shard-a"].Pool.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	shard, err := router.Route(ctx, accountID)
	if err != nil {
		t.Fatalf("route with metadata shard unavailable: %v", err)
	}
	if shard.ID != "shard-b" {
		t.Fatalf("expected shard-b, routed to %s", shard.ID)
	}
}

func TestRebalanceCanRemoveActiveShardAndKeepsRegistryOwner(t *testing.T) {
	router := integrationRouter(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if _, err := router.ensurePool(ctx, "shard-c"); err != nil {
		t.Skipf("third shard is not configured in this lab: %v", err)
	}
	base := []string{"shard-a", "shard-b"}
	three := []string{"shard-a", "shard-b", "shard-c"}
	if err := router.RebalanceTo(ctx, base, nil, RebalanceOptions{}); err != nil {
		t.Fatalf("normalize two-shard topology: %v", err)
	}
	keyOwnerBefore, err := router.RouteKey(ctx, "remove-node-registry-regression")
	if err != nil {
		t.Fatal(err)
	}
	threeRing := buildRing(map[string]*Shard{
		"shard-a": {ID: "shard-a"}, "shard-b": {ID: "shard-b"}, "shard-c": {ID: "shard-c"},
	}, router.vnodes)
	baseRing := buildRing(map[string]*Shard{"shard-a": {ID: "shard-a"}, "shard-b": {ID: "shard-b"}}, router.vnodes)
	accountID := testAccountIDForRingOwners(t, router,
		struct {
			ring  []point
			owner string
		}{ring: baseRing, owner: "shard-a"},
		struct {
			ring  []point
			owner string
		}{ring: threeRing, owner: "shard-c"})
	t.Cleanup(func() { cleanupTestAccount(t, router, accountID) })
	t.Cleanup(func() {
		cleanupCtx, stop := context.WithTimeout(context.Background(), 90*time.Second)
		defer stop()
		_ = router.RebalanceTo(cleanupCtx, base, nil, RebalanceOptions{})
	})
	if _, err := integrationShards(router)["shard-a"].Pool.Exec(ctx, `INSERT INTO accounts(id,balance_value,balance_currency_code) VALUES($1::uuid,42.00,'RUB')`, accountID); err != nil {
		t.Fatalf("create test account: %v", err)
	}
	if err := router.RebalanceTo(ctx, three, nil, RebalanceOptions{}); err != nil {
		t.Fatalf("add shard-c: %v", err)
	}
	located, err := router.LocateAccount(ctx, accountID)
	if err != nil || located.ID != "shard-c" {
		t.Fatalf("added ring placement = %#v err=%v, want shard-c", located, err)
	}
	if err := router.RebalanceTo(ctx, base, nil, RebalanceOptions{}); err != nil {
		t.Fatalf("remove shard-c from active ring: %v", err)
	}
	located, err = router.LocateAccount(ctx, accountID)
	if err != nil || located.ID == "shard-c" {
		t.Fatalf("removed shard retained account: %#v err=%v", located, err)
	}
	keyOwnerAfter, err := router.RouteKey(ctx, "remove-node-registry-regression")
	if err != nil {
		t.Fatal(err)
	}
	if keyOwnerAfter.ID != keyOwnerBefore.ID {
		t.Fatalf("removing account-ring node changed registry owner %s -> %s", keyOwnerBefore.ID, keyOwnerAfter.ID)
	}
}
