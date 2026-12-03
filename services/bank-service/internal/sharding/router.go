// Package sharding provides deterministic, process-local account routing.
package sharding

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Shard is a writable database endpoint selected by the local ring.
// Epoch is the fencing generation expected by the bank's transaction guard.
type Shard struct {
	ID    string
	Pool  *pgxpool.Pool
	Epoch int64
}

// Router is the narrow interface consumed by repositories and services.
type Router interface {
	Route(ctx context.Context, accountID string) (*Shard, error)
	RouteKey(ctx context.Context, key string) (*Shard, error)
	Shards() []Shard
}

// Config contains shard DSNs keyed by stable shard ID.
type Config struct {
	Nodes             map[string]string
	VNodes            int
	Epochs            map[string]int64
	IdempotencyShards []string
	Candidates        map[string]string
	MetadataShard     string
}

type point struct {
	hash  uint64
	shard string
}

// PoolRouter owns database pools and an immutable consistent-hash ring.
type PoolRouter struct {
	mu            sync.RWMutex
	vnodes        int
	pools         map[string]*Shard
	ring          []point
	owners        map[string]string
	keyShards     []string
	candidates    map[string]string
	metadata      string
	activeIDs     []string
	generation    int64
	refreshCancel context.CancelFunc
	refreshWG     sync.WaitGroup
}

var ErrAccountMoving = errors.New("sharding: account is moving between shards")

func New(ctx context.Context, cfg Config) (*PoolRouter, error) {
	if cfg.VNodes <= 0 {
		cfg.VNodes = 128
	}
	r := &PoolRouter{vnodes: cfg.VNodes, pools: make(map[string]*Shard), owners: make(map[string]string), candidates: make(map[string]string)}
	ids := make([]string, 0, len(cfg.Nodes))
	for id := range cfg.Nodes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		dsn := strings.TrimSpace(cfg.Nodes[id])
		if id == "" || dsn == "" {
			r.Close()
			return nil, fmt.Errorf("sharding: shard ID and DSN must be non-empty")
		}
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			r.Close()
			return nil, fmt.Errorf("sharding: create pool for %s: %w", id, err)
		}
		if err := pool.Ping(ctx); err != nil {
			pool.Close()
			r.Close()
			return nil, fmt.Errorf("sharding: ping %s: %w", id, err)
		}
		r.pools[id] = &Shard{ID: id, Pool: pool, Epoch: cfg.Epochs[id]}
	}
	if len(r.pools) == 0 {
		return nil, fmt.Errorf("sharding: at least one shard is required")
	}
	if len(cfg.IdempotencyShards) == 0 {
		cfg.IdempotencyShards = ids
	}
	for _, id := range cfg.IdempotencyShards {
		if r.pools[id] == nil {
			r.Close()
			return nil, fmt.Errorf("sharding: idempotency shard %s is not configured", id)
		}
		r.keyShards = append(r.keyShards, id)
	}
	for id, dsn := range cfg.Nodes {
		r.candidates[id] = dsn
	}
	for id, dsn := range cfg.Candidates {
		r.candidates[id] = dsn
	}
	r.metadata = strings.TrimSpace(cfg.MetadataShard)
	if r.metadata == "" {
		r.metadata = ids[0]
	}
	if r.pools[r.metadata] == nil {
		r.Close()
		return nil, fmt.Errorf("sharding: metadata shard %s is not configured", r.metadata)
	}
	r.activeIDs = append([]string(nil), ids...)
	if err := r.initializeCatalog(ctx); err != nil {
		r.Close()
		return nil, err
	}
	if err := r.refreshTopology(ctx); err != nil {
		r.Close()
		return nil, err
	}
	if err := r.loadMovedOwners(ctx); err != nil {
		r.Close()
		return nil, err
	}
	r.startRefreshLoop()
	return r, nil
}

func (r *PoolRouter) startRefreshLoop() {
	ctx, cancel := context.WithCancel(context.Background())
	r.refreshCancel = cancel
	r.refreshWG.Add(1)
	go func() {
		defer r.refreshWG.Done()
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				// Use a short deadline so an unavailable metadata shard never
				// stalls local routing or shutdown.
				refreshCtx, done := context.WithTimeout(ctx, time.Second)
				_ = r.refreshTopology(refreshCtx)
				_ = r.refreshMovedOwners(refreshCtx)
				done()
			}
		}
	}()
}

func (r *PoolRouter) loadMovedOwners(ctx context.Context) error {
	return r.refreshMovedOwners(ctx)
}

func (r *PoolRouter) refreshMovedOwners(ctx context.Context) error {
	r.mu.RLock()
	meta := r.pools[r.metadata]
	r.mu.RUnlock()
	if meta == nil {
		return fmt.Errorf("sharding: metadata shard %s is unavailable", r.metadata)
	}
	rows, err := meta.Pool.Query(ctx, `SELECT account_id::text,source_shard,destination_shard,phase FROM shard_account_routes`)
	if err != nil {
		return fmt.Errorf("sharding: read shared account routes: %w", err)
	}
	defer rows.Close()
	owners := make(map[string]string)
	for rows.Next() {
		var accountID, sourceID, destinationID, phase string
		if err := rows.Scan(&accountID, &sourceID, &destinationID, &phase); err != nil {
			return err
		}
		owner := sourceID
		if phase == "ROUTED" || phase == "CLEANED" {
			owner = destinationID
		}
		owners[accountID] = owner
	}
	if err := rows.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	r.owners = owners
	r.mu.Unlock()
	return nil
}

func (r *PoolRouter) initializeCatalog(ctx context.Context) error {
	meta := r.pools[r.metadata]
	tx, err := meta.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("sharding: begin topology initialization: %w", err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('wallet-shard-catalog'))`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO shard_topology(singleton,generation) VALUES(TRUE,1) ON CONFLICT(singleton) DO NOTHING`); err != nil {
		return err
	}
	var count int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM shard_catalog`).Scan(&count); err != nil {
		return fmt.Errorf("sharding: read topology catalog: %w", err)
	}
	if count == 0 {
		for _, id := range r.activeIDs {
			if _, err := tx.Exec(ctx, `INSERT INTO shard_catalog(shard_id,state,generation) VALUES($1,'ACTIVE',1) ON CONFLICT(shard_id) DO NOTHING`, id); err != nil {
				return err
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("sharding: commit topology initialization: %w", err)
	}
	return nil
}

// refreshTopology reads the authoritative generation from the fixed metadata
// shard, lazily connects newly active candidate DSNs and atomically swaps this
// process's local ring. The catalog contains shard IDs only, never secrets.
func (r *PoolRouter) refreshTopology(ctx context.Context) error {
	r.mu.RLock()
	meta := r.pools[r.metadata]
	current := r.generation
	r.mu.RUnlock()
	if meta == nil {
		return fmt.Errorf("sharding: metadata shard %s is unavailable", r.metadata)
	}
	var generation int64
	if err := meta.Pool.QueryRow(ctx, `SELECT generation FROM shard_topology WHERE singleton=TRUE`).Scan(&generation); err != nil {
		return fmt.Errorf("sharding: read topology generation: %w", err)
	}
	if generation == current {
		return nil
	}
	rows, err := meta.Pool.Query(ctx, `SELECT shard_id FROM shard_catalog WHERE state='ACTIVE' ORDER BY shard_id`)
	if err != nil {
		return fmt.Errorf("sharding: read active shard catalog: %w", err)
	}
	var active []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		active = append(active, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	if len(active) == 0 {
		return fmt.Errorf("sharding: topology catalog has no active shards")
	}
	for _, id := range active {
		if _, err := r.ensurePool(ctx, id); err != nil {
			return err
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.activeIDs = active
	r.generation = generation
	r.rebuildRing()
	return nil
}

func (r *PoolRouter) ensurePool(ctx context.Context, id string) (*Shard, error) {
	r.mu.RLock()
	existing := r.pools[id]
	dsn := r.candidates[id]
	r.mu.RUnlock()
	if existing != nil {
		return existing, nil
	}
	if dsn == "" {
		return nil, fmt.Errorf("sharding: shard %s is active but has no configured DSN candidate", id)
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("sharding: connect shard %s: %w", id, err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("sharding: ping shard %s: %w", id, err)
	}
	shard := &Shard{ID: id, Pool: pool}
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing = r.pools[id]; existing != nil {
		pool.Close()
		return existing, nil
	}
	r.pools[id] = shard
	return shard, nil
}

func (r *PoolRouter) publishAdding(ctx context.Context, ids []string) error {
	meta := r.metadataPool()
	if meta == nil {
		return fmt.Errorf("sharding: metadata shard %s is unavailable", r.metadata)
	}
	tx, err := meta.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('wallet-shard-catalog'))`); err != nil {
		return err
	}
	var generation int64
	if err = tx.QueryRow(ctx, `SELECT generation FROM shard_topology WHERE singleton=TRUE FOR UPDATE`).Scan(&generation); err != nil {
		return err
	}
	for _, id := range ids {
		if _, err = tx.Exec(ctx, `INSERT INTO shard_catalog(shard_id,state,generation) VALUES($1,'ADDING',$2) ON CONFLICT(shard_id) DO UPDATE SET state='ADDING',generation=EXCLUDED.generation,updated_at=now()`, id, generation); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (r *PoolRouter) publishActive(ctx context.Context, ids []string) error {
	meta := r.metadataPool()
	if meta == nil {
		return fmt.Errorf("sharding: metadata shard %s is unavailable", r.metadata)
	}
	tx, err := meta.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('wallet-shard-catalog'))`); err != nil {
		return err
	}
	var generation int64
	if err = tx.QueryRow(ctx, `SELECT generation FROM shard_topology WHERE singleton=TRUE FOR UPDATE`).Scan(&generation); err != nil {
		return err
	}
	generation++
	if _, err = tx.Exec(ctx, `UPDATE shard_catalog SET state='DRAINING',generation=$2,updated_at=now() WHERE state IN ('ACTIVE','ADDING') AND NOT (shard_id=ANY($1::text[]))`, ids, generation); err != nil {
		return err
	}
	for _, id := range ids {
		if _, err = tx.Exec(ctx, `INSERT INTO shard_catalog(shard_id,state,generation) VALUES($1,'ACTIVE',$2) ON CONFLICT(shard_id) DO UPDATE SET state='ACTIVE',generation=EXCLUDED.generation,updated_at=now()`, id, generation); err != nil {
			return err
		}
	}
	if _, err = tx.Exec(ctx, `UPDATE shard_topology SET generation=$1,updated_at=now() WHERE singleton=TRUE`, generation); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r *PoolRouter) lockTopology(ctx context.Context) (*pgxpool.Conn, error) {
	meta := r.metadataPool()
	if meta == nil {
		return nil, fmt.Errorf("sharding: metadata shard is unavailable")
	}
	conn, err := meta.Pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("sharding: acquire topology lock connection: %w", err)
	}
	if _, err = conn.Exec(ctx, `SELECT pg_advisory_lock(hashtext('wallet-shard-rebalance'))`); err != nil {
		conn.Release()
		return nil, fmt.Errorf("sharding: lock topology: %w", err)
	}
	return conn, nil
}

func (r *PoolRouter) metadataPool() *Shard {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.pools[r.metadata]
}

func (r *PoolRouter) unlockTopology(conn *pgxpool.Conn) {
	if conn == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_unlock(hashtext('wallet-shard-rebalance'))`); err != nil {
		// Closing the dedicated PostgreSQL session also releases session locks.
		_ = conn.Conn().Close(ctx)
	}
	conn.Release()
}

// FromEnv constructs a router from SHARD_NODES="id=dsn,id=dsn" and
// SHARD_VNODES. DSNs may contain commas only when URL-escaped.
func FromEnv(ctx context.Context) (*PoolRouter, error) {
	vnodes, _ := strconv.Atoi(os.Getenv("SHARD_VNODES"))
	return New(ctx, Config{Nodes: ParseNodes(strings.TrimSpace(os.Getenv("SHARD_NODES"))), Candidates: ParseNodes(strings.TrimSpace(os.Getenv("SHARD_CANDIDATES"))), MetadataShard: os.Getenv("SHARD_METADATA_NODE"), VNodes: vnodes, IdempotencyShards: parseList(os.Getenv("IDEMPOTENCY_SHARDS"))})
}

func parseList(raw string) []string {
	var values []string
	for _, value := range strings.Split(raw, ",") {
		if value = strings.TrimSpace(value); value != "" {
			values = append(values, value)
		}
	}
	return values
}

// ParseNodes parses the compact environment representation.
func ParseNodes(raw string) map[string]string {
	nodes := make(map[string]string)
	for _, entry := range strings.Split(raw, ",") {
		id, dsn, ok := strings.Cut(strings.TrimSpace(entry), "=")
		if ok && strings.TrimSpace(id) != "" && strings.TrimSpace(dsn) != "" {
			nodes[strings.TrimSpace(id)] = strings.TrimSpace(dsn)
		}
	}
	return nodes
}

func (r *PoolRouter) rebuildRing() {
	active := make(map[string]*Shard, len(r.activeIDs))
	for _, id := range r.activeIDs {
		if shard := r.pools[id]; shard != nil {
			active[id] = shard
		}
	}
	r.ring = buildRing(active, r.vnodes)
}

func buildRing(pools map[string]*Shard, vnodes int) []point {
	points := make([]point, 0, len(pools)*vnodes)
	for id := range pools {
		for i := 0; i < vnodes; i++ {
			points = append(points, point{hash: hash64(fmt.Sprintf("%s#%d", id, i)), shard: id})
		}
	}
	sort.Slice(points, func(i, j int) bool { return points[i].hash < points[j].hash })
	return points
}

func ownerFor(points []point, accountID string) string {
	h := hash64(accountID)
	i := sort.Search(len(points), func(i int) bool { return points[i].hash >= h })
	if i == len(points) {
		i = 0
	}
	return points[i].shard
}

func (r *PoolRouter) Route(ctx context.Context, accountID string) (*Shard, error) {
	if accountID == "" {
		return nil, fmt.Errorf("sharding: account ID is required")
	}
	r.mu.RLock()
	if len(r.ring) == 0 {
		r.mu.RUnlock()
		return nil, fmt.Errorf("sharding: ring has no nodes")
	}
	ownerOverride := r.owners[accountID]
	ringOwner := ownerOverride
	if ringOwner == "" {
		ringOwner = ownerFor(r.ring, accountID)
	}
	r.mu.RUnlock()
	shard, err := r.ensurePool(ctx, ringOwner)
	if err != nil {
		return nil, err
	}
	// Consult only the chosen shard's durable move journal. This keeps ordinary
	// routing available when the metadata shard is isolated, while fencing stale
	// routers during a move and redirecting them after source cleanup.
	var sourceID, destinationID, phase string
	journalErr := shard.Pool.QueryRow(ctx, `SELECT source_shard,destination_shard,phase FROM shard_moves WHERE account_id=$1::uuid`, accountID).Scan(&sourceID, &destinationID, &phase)
	if journalErr != nil && journalErr != pgx.ErrNoRows {
		return nil, fmt.Errorf("sharding: read local move journal: %w", journalErr)
	}
	if journalErr == nil {
		switch phase {
		case "STARTED", "COPIED":
			return nil, ErrAccountMoving
		case "ROUTED":
			destination, err := r.ensurePool(ctx, destinationID)
			if err != nil {
				return nil, err
			}
			return r.currentShard(ctx, destination)
		case "CLEANED":
			var accountPresent bool
			if err := shard.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM accounts WHERE id=$1::uuid)`, accountID).Scan(&accountPresent); err != nil {
				return nil, fmt.Errorf("sharding: inspect local account after move: %w", err)
			}
			// A shard can contain a CLEANED journal from a previous trip. Its
			// physical account row proves this journal is stale for the current
			// placement, so do not redirect using that old destination.
			if !accountPresent && destinationID != shard.ID {
				destination, err := r.ensurePool(ctx, destinationID)
				if err != nil {
					return nil, err
				}
				return r.currentShard(ctx, destination)
			}
		}
	}
	return r.currentShard(ctx, shard)
}

// RouteKey places idempotency records on the stable, configured key-owner set.
// AddNodes never changes that set, so key ownership is not remapped on shard add.
func (r *PoolRouter) RouteKey(ctx context.Context, key string) (*Shard, error) {
	if key == "" {
		return nil, fmt.Errorf("sharding: idempotency key is required")
	}
	r.mu.RLock()
	if len(r.keyShards) == 0 {
		r.mu.RUnlock()
		return nil, fmt.Errorf("sharding: no idempotency shards configured")
	}
	idx := int(hash64(key) % uint64(len(r.keyShards)))
	id := r.keyShards[idx]
	shard := r.pools[id]
	r.mu.RUnlock()
	if shard == nil {
		return nil, fmt.Errorf("sharding: idempotency shard %s is unavailable", r.keyShards[idx])
	}
	return r.currentShard(ctx, shard)
}

func (r *PoolRouter) currentShard(ctx context.Context, shard *Shard) (*Shard, error) {
	var epoch int64
	var writable bool
	err := shard.Pool.QueryRow(ctx, `SELECT epoch,writable FROM shard_control WHERE shard_id=$1`, shard.ID).Scan(&epoch, &writable)
	if err == pgx.ErrNoRows {
		if _, initErr := shard.Pool.Exec(ctx, `INSERT INTO shard_control(shard_id,epoch,writable) VALUES($1,0,TRUE) ON CONFLICT(shard_id) DO NOTHING`, shard.ID); initErr != nil {
			return nil, fmt.Errorf("sharding: initialize control state for %s: %w", shard.ID, initErr)
		}
		err = shard.Pool.QueryRow(ctx, `SELECT epoch,writable FROM shard_control WHERE shard_id=$1`, shard.ID).Scan(&epoch, &writable)
	}
	if err != nil {
		return nil, fmt.Errorf("sharding: read control state for %s: %w", shard.ID, err)
	}
	if !writable {
		return nil, fmt.Errorf("sharding: shard %s is fenced for writes", shard.ID)
	}
	copy := *shard
	copy.Epoch = epoch
	return &copy, nil
}

// SetOwner pins an account to a shard during or after a data move.
func (r *PoolRouter) SetOwner(accountID, shardID string) error {
	if accountID == "" {
		return fmt.Errorf("sharding: account ID is required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.pools[shardID] == nil {
		return fmt.Errorf("sharding: unknown shard %s", shardID)
	}
	r.owners[accountID] = shardID
	return nil
}

// ClearOwner returns an account to hash-ring placement.
func (r *PoolRouter) ClearOwner(accountID string) {
	r.mu.Lock()
	delete(r.owners, accountID)
	r.mu.Unlock()
}

// AddNodes adds newly provisioned shards and immediately activates their ring
// points. Use Rebalance when existing accounts must be physically moved first.
func (r *PoolRouter) AddNodes(ctx context.Context, nodes map[string]string) error {
	ids := r.activeShardIDs()
	for id := range nodes {
		if !containsID(ids, id) {
			ids = append(ids, id)
		}
	}
	return r.RebalanceTo(ctx, ids, nodes, RebalanceOptions{})
}

// PrepareNodes connects to destinations while leaving the active ring intact.
func (r *PoolRouter) PrepareNodes(ctx context.Context, nodes map[string]string) error {
	for id, dsn := range nodes {
		r.mu.Lock()
		r.candidates[id] = dsn
		r.mu.Unlock()
		if _, err := r.ensurePool(ctx, id); err != nil {
			return fmt.Errorf("sharding: prepare shard %s: %w", id, err)
		}
	}
	return nil
}

// Rebalance copies every account whose owner changes, then activates the new
// ring in this process. shard_moves prevents writes while each account is in
// flight and makes a completed copy recoverable after a process restart.
type RebalanceOptions struct {
	AfterStarted func(context.Context, string) error
}

func (r *PoolRouter) Rebalance(ctx context.Context, nodes map[string]string) error {
	ids := r.activeShardIDs()
	for id := range nodes {
		if !containsID(ids, id) {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return r.RebalanceTo(ctx, ids, nodes, RebalanceOptions{})
}

func (r *PoolRouter) RebalanceWithOptions(ctx context.Context, nodes map[string]string, options RebalanceOptions) error {
	ids := r.activeShardIDs()
	for id := range nodes {
		if !containsID(ids, id) {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return r.RebalanceTo(ctx, ids, nodes, options)
}

// RebalanceTo migrates account rows to the requested active ring and publishes
// one shared generation. Metadata and key-registry shards remain permanent.
func (r *PoolRouter) RebalanceTo(ctx context.Context, targetIDs []string, nodes map[string]string, options RebalanceOptions) error {
	if len(targetIDs) == 0 {
		return fmt.Errorf("sharding: target ring cannot be empty")
	}
	targetIDs = append([]string(nil), targetIDs...)
	sort.Strings(targetIDs)
	// Metadata and idempotency pools remain available as fixed services, but
	// their account ranges may leave the ring.
	lock, err := r.lockTopology(ctx)
	if err != nil {
		return err
	}
	defer r.unlockTopology(lock)
	if err := r.PrepareNodes(ctx, nodes); err != nil {
		return err
	}
	newIDs := make([]string, 0, len(targetIDs))
	for _, id := range targetIDs {
		if !containsID(r.activeShardIDs(), id) {
			newIDs = append(newIDs, id)
		}
	}
	if err := r.publishAdding(ctx, newIDs); err != nil {
		return fmt.Errorf("sharding: publish pending topology: %w", err)
	}
	r.mu.RLock()
	activeIDs := append([]string(nil), r.activeIDs...)
	scanIDs := append([]string(nil), activeIDs...)
	for _, id := range targetIDs {
		if !containsID(scanIDs, id) {
			scanIDs = append(scanIDs, id)
		}
	}
	candidatePools := make(map[string]*Shard, len(scanIDs))
	for _, id := range scanIDs {
		if shard := r.pools[id]; shard != nil {
			candidatePools[id] = shard
		}
	}
	r.mu.RUnlock()
	// An interrupted add may have copied accounts to an ADDING shard that is
	// not in either the old or requested ring. Include those nodes for journal
	// recovery before deciding physical owners.
	adding, err := r.addingShardIDs(ctx)
	if err != nil {
		return err
	}
	for _, id := range adding {
		if !containsID(scanIDs, id) {
			shard, err := r.ensurePool(ctx, id)
			if err != nil {
				return fmt.Errorf("sharding: recover adding shard %s: %w", id, err)
			}
			candidatePools[id] = shard
			scanIDs = append(scanIDs, id)
		}
	}
	for _, id := range targetIDs {
		if candidatePools[id] == nil {
			shard, err := r.ensurePool(ctx, id)
			if err != nil {
				return err
			}
			candidatePools[id] = shard
		}
	}
	targetPools := make(map[string]*Shard, len(targetIDs))
	for _, id := range targetIDs {
		targetPools[id] = candidatePools[id]
	}
	points := buildRing(targetPools, r.vnodes)
	owners := make(map[string]string)
	duplicates := make(map[string]bool)
	ids := make([]string, 0, len(candidatePools))
	for id := range candidatePools {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, sourceID := range ids {
		rows, err := candidatePools[sourceID].Pool.Query(ctx, `SELECT id::text FROM accounts ORDER BY id`)
		if err != nil {
			return fmt.Errorf("sharding: scan accounts on %s: %w", sourceID, err)
		}
		for rows.Next() {
			var accountID string
			if err := rows.Scan(&accountID); err != nil {
				rows.Close()
				return err
			}
			if previous := owners[accountID]; previous != "" && previous != sourceID {
				duplicates[accountID] = true
				continue
			}
			owners[accountID] = sourceID
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
	}
	mover := Mover{Router: r, AfterStarted: options.AfterStarted, topologyLock: lock}
	pending, err := findPendingMoves(ctx, candidatePools)
	if err != nil {
		return err
	}
	pendingIDs := make([]string, 0, len(pending))
	for id := range pending {
		pendingIDs = append(pendingIDs, id)
	}
	sort.Strings(pendingIDs)
	for _, accountID := range pendingIDs {
		move := pending[accountID]
		if err := mover.moveAccount(ctx, accountID, move.source, move.destination); err != nil {
			return fmt.Errorf("sharding: resume pending account move %s (%s): %w", accountID, move.phase, err)
		}
	}
	for accountID := range duplicates {
		sourceID, destinationID, phase, err := findPendingMove(ctx, candidatePools, accountID)
		if err != nil {
			return err
		}
		if phase == "" {
			return fmt.Errorf("sharding: account %s exists on multiple shards without a recoverable move journal", accountID)
		}
		if err := mover.moveAccount(ctx, accountID, sourceID, destinationID); err != nil {
			return fmt.Errorf("sharding: resume account %s move (%s): %w", accountID, phase, err)
		}
	}
	if len(duplicates) > 0 || len(pending) > 0 {
		owners = make(map[string]string)
		for _, sourceID := range ids {
			rows, err := candidatePools[sourceID].Pool.Query(ctx, `SELECT id::text FROM accounts ORDER BY id`)
			if err != nil {
				return err
			}
			for rows.Next() {
				var accountID string
				if err := rows.Scan(&accountID); err != nil {
					rows.Close()
					return err
				}
				if previous := owners[accountID]; previous != "" && previous != sourceID {
					rows.Close()
					return fmt.Errorf("sharding: account %s still exists on multiple shards after recovery", accountID)
				}
				owners[accountID] = sourceID
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return err
			}
			rows.Close()
		}
	}
	accountIDs := make([]string, 0, len(owners))
	for id := range owners {
		accountIDs = append(accountIDs, id)
	}
	sort.Strings(accountIDs)
	for _, accountID := range accountIDs {
		sourceID := owners[accountID]
		destinationID := ownerFor(points, accountID)
		if sourceID != destinationID {
			if err := mover.moveAccount(ctx, accountID, sourceID, destinationID); err != nil {
				return fmt.Errorf("sharding: move account %s: %w", accountID, err)
			}
		} else if err := r.SetOwner(accountID, sourceID); err != nil {
			return err
		}
	}
	for _, id := range activeIDs {
		if containsID(targetIDs, id) {
			continue
		}
		var count int64
		if err := candidatePools[id].Pool.QueryRow(ctx, `SELECT count(*) FROM accounts`).Scan(&count); err != nil {
			return err
		}
		if count != 0 {
			return fmt.Errorf("sharding: cannot retire %s with %d accounts still present", id, count)
		}
	}
	if err := r.publishActive(ctx, targetIDs); err != nil {
		return fmt.Errorf("sharding: activate topology: %w", err)
	}
	return r.refreshTopology(ctx)
}

func (r *PoolRouter) addingShardIDs(ctx context.Context) ([]string, error) {
	meta := r.metadataPool()
	rows, err := meta.Pool.Query(ctx, `SELECT shard_id FROM shard_catalog WHERE state='ADDING' ORDER BY shard_id`)
	if err != nil {
		return nil, fmt.Errorf("sharding: read adding shard catalog: %w", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return ids, nil
}

type pendingMove struct{ source, destination, phase string }

func findPendingMoves(ctx context.Context, pools map[string]*Shard) (map[string]pendingMove, error) {
	ids := make([]string, 0, len(pools))
	for id := range pools {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	moves := make(map[string]pendingMove)
	for _, poolID := range ids {
		rows, err := pools[poolID].Pool.Query(ctx, `SELECT account_id::text,source_shard,destination_shard,phase FROM shard_moves WHERE phase <> 'CLEANED' ORDER BY account_id`)
		if err != nil {
			return nil, fmt.Errorf("sharding: scan pending moves on %s: %w", poolID, err)
		}
		for rows.Next() {
			var accountID string
			var move pendingMove
			if err := rows.Scan(&accountID, &move.source, &move.destination, &move.phase); err != nil {
				rows.Close()
				return nil, err
			}
			previous, exists := moves[accountID]
			if !exists || poolID == move.source || (previous.source != poolID && move.source == poolID) {
				moves[accountID] = move
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}
	return moves, nil
}

func findPendingMove(ctx context.Context, pools map[string]*Shard, accountID string) (string, string, string, error) {
	ids := make([]string, 0, len(pools))
	for id := range pools {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		var source, destination, phase string
		err := pools[id].Pool.QueryRow(ctx, `SELECT source_shard,destination_shard,phase FROM shard_moves WHERE account_id=$1::uuid`, accountID).Scan(&source, &destination, &phase)
		if err == pgx.ErrNoRows {
			continue
		}
		if err != nil {
			return "", "", "", fmt.Errorf("sharding: inspect move journal on %s: %w", id, err)
		}
		if phase != "CLEANED" {
			return source, destination, phase, nil
		}
	}
	return "", "", "", nil
}

func containsID(ids []string, id string) bool {
	for _, candidate := range ids {
		if candidate == id {
			return true
		}
	}
	return false
}

func (r *PoolRouter) activeShardIDs() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return append([]string(nil), r.activeIDs...)
}

func (r *PoolRouter) CandidateNodes(ids []string) (map[string]string, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make(map[string]string, len(ids))
	for _, id := range ids {
		dsn := r.candidates[id]
		if dsn == "" {
			return nil, fmt.Errorf("sharding: no DSN candidate configured for %s", id)
		}
		out[id] = dsn
	}
	return out, nil
}

func (r *PoolRouter) Generation() int64 { r.mu.RLock(); defer r.mu.RUnlock(); return r.generation }

// LocateAccount reports the physical account row location after refreshing
// shared move metadata. It fails on duplicates so interrupted copy recovery is visible.
func (r *PoolRouter) LocateAccount(ctx context.Context, accountID string) (*Shard, error) {
	if _, err := r.Route(ctx, accountID); err != nil {
		return nil, err
	}
	r.mu.RLock()
	pools := make([]*Shard, 0, len(r.pools))
	for _, s := range r.pools {
		pools = append(pools, s)
	}
	r.mu.RUnlock()
	var found *Shard
	for _, shard := range pools {
		var exists bool
		if err := shard.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM accounts WHERE id=$1::uuid)`, accountID).Scan(&exists); err != nil {
			return nil, fmt.Errorf("sharding: inspect account on %s: %w", shard.ID, err)
		}
		if exists {
			if found != nil {
				return nil, fmt.Errorf("sharding: account %s exists on both %s and %s", accountID, found.ID, shard.ID)
			}
			found = shard
		}
	}
	if found == nil {
		return nil, fmt.Errorf("sharding: account %s is not present on any shard", accountID)
	}
	return r.currentShard(ctx, found)
}

func (r *PoolRouter) Shards() []Shard {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Shard, 0, len(r.activeIDs))
	for _, id := range r.activeIDs {
		if shard := r.pools[id]; shard != nil {
			out = append(out, *shard)
		}
	}
	return out
}

func (r *PoolRouter) Close() {
	if r == nil {
		return
	}
	if r.refreshCancel != nil {
		r.refreshCancel()
		r.refreshWG.Wait()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, shard := range r.pools {
		if shard.Pool != nil {
			shard.Pool.Close()
		}
	}
	r.pools = make(map[string]*Shard)
	r.ring = nil
	r.owners = make(map[string]string)
}

func hash64(s string) uint64 {
	sum := sha256.Sum256([]byte(s))
	return binary.BigEndian.Uint64(sum[:8])
}
