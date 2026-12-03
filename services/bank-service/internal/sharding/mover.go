package sharding

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Mover copies one account and its account-owned history to another shard.
// shard_moves is the durable retry marker; bank writes must be rejected while
// its phase is STARTED or COPIED. A COPIED move is safe to finish after restart
// without recopies, because the destination is already the canonical copy.
type Mover struct {
	Router             *PoolRouter
	AfterStarted       func(context.Context, string) error
	AfterCopied        func(context.Context, string) error
	AfterSourceCleanup func(context.Context, string) error
	// topologyLock is held for the whole topology operation. It is a dedicated
	// session connection, so losing it releases the advisory lock on PostgreSQL.
	topologyLock *pgxpool.Conn
}

type moveTable struct {
	name      string
	key       string
	selectSQL string
}

func (m Mover) MoveAccount(ctx context.Context, accountID, sourceID, destinationID string) error {
	if m.Router == nil {
		return fmt.Errorf("sharding: mover has no router")
	}
	lock, err := m.Router.lockTopology(ctx)
	if err != nil {
		return err
	}
	defer m.Router.unlockTopology(lock)
	m.topologyLock = lock
	return m.moveAccount(ctx, accountID, sourceID, destinationID)
}

func (m Mover) checkTopologyLock(ctx context.Context) error {
	if m.topologyLock == nil {
		return fmt.Errorf("sharding: topology lock is not held")
	}
	var ok int
	if err := m.topologyLock.QueryRow(ctx, `SELECT 1`).Scan(&ok); err != nil {
		return fmt.Errorf("sharding: topology lock session was lost: %w", err)
	}
	return nil
}

func (m Mover) moveAccount(ctx context.Context, accountID, sourceID, destinationID string) error {
	if err := m.checkTopologyLock(ctx); err != nil {
		return err
	}
	if m.Router == nil {
		return fmt.Errorf("sharding: mover has no router")
	}
	source, destination := m.find(sourceID), m.find(destinationID)
	if source == nil || destination == nil {
		return fmt.Errorf("sharding: source or destination shard is unknown")
	}
	if sourceID == destinationID {
		return fmt.Errorf("sharding: source and destination must differ")
	}
	var phase, journalSource, journalDestination string
	err := source.Pool.QueryRow(ctx, `SELECT source_shard,destination_shard,phase FROM shard_moves WHERE account_id=$1::uuid`, accountID).Scan(&journalSource, &journalDestination, &phase)
	if err != nil && err != pgx.ErrNoRows {
		return fmt.Errorf("sharding: read move journal: %w", err)
	}
	if phase == "CLEANED" {
		var sourceHasAccount, destinationHasAccount bool
		if err := source.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM accounts WHERE id=$1::uuid)`, accountID).Scan(&sourceHasAccount); err != nil {
			return err
		}
		if sourceHasAccount {
			// A later move may have returned this key to a shard with an older
			// CLEANED marker. The marker is history; physical placement wins.
			phase = ""
		} else {
			if err := destination.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM accounts WHERE id=$1::uuid)`, accountID).Scan(&destinationHasAccount); err != nil {
				return err
			}
			if destinationHasAccount && journalDestination == destinationID {
				// The source cleanup may have committed just before a crash, leaving
				// a destination-local ROUTED marker. Complete the final phase here.
				if err := m.setDestinationPhase(ctx, accountID, sourceID, destinationID, "CLEANED"); err != nil {
					return err
				}
				if err := m.publishRoute(ctx, accountID, sourceID, destinationID, "CLEANED"); err != nil {
					return err
				}
				return m.Router.SetOwner(accountID, destinationID)
			}
			return fmt.Errorf("sharding: CLEANED journal does not match physical placement for %s", accountID)
		}
	}
	if phase != "" && (journalSource != sourceID || journalDestination != destinationID) {
		if phase == "STARTED" || phase == "COPIED" || phase == "ROUTED" {
			if err := m.moveAccount(ctx, accountID, journalSource, journalDestination); err != nil {
				return err
			}
			if journalDestination != sourceID {
				return fmt.Errorf("sharding: account %s is at %s after resuming prior move, requested source %s", accountID, journalDestination, sourceID)
			}
			phase = ""
		} else if phase == "CLEANED" {
			if journalDestination != sourceID {
				return fmt.Errorf("sharding: account %s is at %s, requested source %s", accountID, journalDestination, sourceID)
			}
			phase = ""
		}
	}
	if phase == "CLEANED" {
		if err := m.publishRoute(ctx, accountID, sourceID, destinationID, "CLEANED"); err != nil {
			return err
		}
		return m.Router.SetOwner(accountID, destinationID)
	}
	if phase == "" {
		if err := m.checkTopologyLock(ctx); err != nil {
			return err
		}
		if err := m.startMove(ctx, accountID, source, destinationID); err != nil {
			return err
		}
		if err := m.publishRoute(ctx, accountID, sourceID, destinationID, "STARTED"); err != nil {
			return fmt.Errorf("sharding: publish move start: %w", err)
		}
		if m.AfterStarted != nil {
			if err := m.AfterStarted(ctx, accountID); err != nil {
				return err
			}
		}
	} else if phase != "STARTED" && phase != "COPIED" && phase != "ROUTED" {
		return fmt.Errorf("sharding: unknown move phase %q", phase)
	}
	if phase != "COPIED" && phase != "ROUTED" {
		if err := m.checkTopologyLock(ctx); err != nil {
			return err
		}
		if err := m.copyLocked(ctx, accountID, source, destination); err != nil {
			return err
		}
		phase = "COPIED"
		if m.AfterCopied != nil {
			if err := m.AfterCopied(ctx, accountID); err != nil {
				return err
			}
		}
	}
	if err := m.checkTopologyLock(ctx); err != nil {
		return err
	}
	if err := m.publishRoute(ctx, accountID, sourceID, destinationID, "COPIED"); err != nil {
		return fmt.Errorf("sharding: publish copied account: %w", err)
	}
	if err := m.checkTopologyLock(ctx); err != nil {
		return err
	}
	if err := m.publishRoute(ctx, accountID, sourceID, destinationID, "ROUTED"); err != nil {
		return fmt.Errorf("sharding: publish destination ownership: %w", err)
	}
	if err := m.setDestinationPhase(ctx, accountID, sourceID, destinationID, "ROUTED"); err != nil {
		return err
	}
	if err := m.Router.SetOwner(accountID, destinationID); err != nil {
		return err
	}
	if err := m.checkTopologyLock(ctx); err != nil {
		return err
	}
	if err := m.deleteSource(ctx, accountID, source); err != nil {
		return err
	}
	if m.AfterSourceCleanup != nil {
		if err := m.AfterSourceCleanup(ctx, accountID); err != nil {
			return err
		}
	}
	if err := m.setDestinationPhase(ctx, accountID, sourceID, destinationID, "CLEANED"); err != nil {
		return err
	}
	if err := m.checkTopologyLock(ctx); err != nil {
		return err
	}
	if err := m.publishRoute(ctx, accountID, sourceID, destinationID, "CLEANED"); err != nil {
		return fmt.Errorf("sharding: publish move cleanup: %w", err)
	}
	return nil
}

func (m Mover) startMove(ctx context.Context, accountID string, source *Shard, destinationID string) error {
	tx, err := source.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("sharding: begin move marker: %w", err)
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, accountID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO shard_moves(account_id,source_shard,destination_shard,phase,updated_at) VALUES($1::uuid,$2,$3,'STARTED',now()) ON CONFLICT(account_id) DO UPDATE SET source_shard=EXCLUDED.source_shard,destination_shard=EXCLUDED.destination_shard,phase='STARTED',updated_at=now()`, accountID, source.ID, destinationID); err != nil {
		return fmt.Errorf("sharding: start account move: %w", err)
	}
	if _, err = tx.Exec(ctx, `INSERT INTO shard_control(shard_id,epoch,writable) VALUES($1,1,TRUE) ON CONFLICT(shard_id) DO UPDATE SET epoch=shard_control.epoch+1,updated_at=now()`, source.ID); err != nil {
		return fmt.Errorf("sharding: fence cached routes on %s: %w", source.ID, err)
	}
	return tx.Commit(ctx)
}

func (m Mover) publishRoute(ctx context.Context, accountID, sourceID, destinationID, phase string) error {
	meta := m.Router.metadataPool()
	if meta == nil {
		return fmt.Errorf("sharding: metadata shard is unavailable")
	}
	tx, err := meta.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, accountID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO shard_account_routes(account_id,source_shard,destination_shard,phase,generation,updated_at) VALUES($1::uuid,$2,$3,$4,$5,now()) ON CONFLICT(account_id) DO UPDATE SET source_shard=EXCLUDED.source_shard,destination_shard=EXCLUDED.destination_shard,phase=EXCLUDED.phase,generation=EXCLUDED.generation,updated_at=now()`, accountID, sourceID, destinationID, phase, m.Router.Generation()); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (m Mover) setDestinationPhase(ctx context.Context, accountID, sourceID, destinationID, phase string) error {
	destination := m.find(destinationID)
	if destination == nil {
		return fmt.Errorf("sharding: destination shard %s is unavailable", destinationID)
	}
	_, err := destination.Pool.Exec(ctx, `INSERT INTO shard_moves(account_id,source_shard,destination_shard,phase,updated_at) VALUES($1::uuid,$2,$3,$4,now()) ON CONFLICT(account_id) DO UPDATE SET source_shard=EXCLUDED.source_shard,destination_shard=EXCLUDED.destination_shard,phase=EXCLUDED.phase,updated_at=now()`, accountID, sourceID, destinationID, phase)
	if err != nil {
		return fmt.Errorf("sharding: mark destination move phase %s: %w", phase, err)
	}
	return nil
}

func (m Mover) copyLocked(ctx context.Context, accountID string, source, destination *Shard) error {
	srcTx, err := source.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("sharding: begin source move: %w", err)
	}
	defer srcTx.Rollback(ctx)
	if _, err = srcTx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, accountID); err != nil {
		return fmt.Errorf("sharding: lock account: %w", err)
	}
	var lockedID string
	if err = srcTx.QueryRow(ctx, `SELECT id::text FROM accounts WHERE id=$1::uuid FOR UPDATE`, accountID).Scan(&lockedID); err != nil {
		return fmt.Errorf("sharding: lock source account row: %w", err)
	}
	dstTx, err := destination.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("sharding: begin destination move: %w", err)
	}
	defer dstTx.Rollback(ctx)
	for _, table := range accountTables() {
		if err := copyRows(ctx, accountID, srcTx, dstTx, table); err != nil {
			return err
		}
	}
	if _, err = dstTx.Exec(ctx, `INSERT INTO shard_moves(account_id,source_shard,destination_shard,phase,updated_at) VALUES($1::uuid,$2,$3,'COPIED',now()) ON CONFLICT(account_id) DO UPDATE SET source_shard=EXCLUDED.source_shard,destination_shard=EXCLUDED.destination_shard,phase='COPIED',updated_at=now()`, accountID, source.ID, destination.ID); err != nil {
		return fmt.Errorf("sharding: fence destination writes after copy: %w", err)
	}
	if err := dstTx.Commit(ctx); err != nil {
		return fmt.Errorf("sharding: commit destination copy: %w", err)
	}
	if _, err := srcTx.Exec(ctx, `UPDATE shard_moves SET phase='COPIED',updated_at=now() WHERE account_id=$1::uuid`, accountID); err != nil {
		return fmt.Errorf("sharding: mark account copy complete: %w", err)
	}
	if err := srcTx.Commit(ctx); err != nil {
		return fmt.Errorf("sharding: release source snapshot: %w", err)
	}
	return nil
}

func accountTables() []moveTable {
	return []moveTable{
		{name: "accounts", key: "id", selectSQL: `SELECT id::text,to_jsonb(t) FROM accounts t WHERE id=$1::uuid FOR UPDATE`},
		{name: "transfers", key: "id", selectSQL: `SELECT id::text,to_jsonb(t) FROM transfers t WHERE sender_id=$1::uuid ORDER BY id FOR UPDATE`},
		{name: "transfer_credits", key: "transfer_id", selectSQL: `SELECT transfer_id::text,to_jsonb(t) FROM transfer_credits t WHERE recipient_id=$1::uuid ORDER BY transfer_id FOR UPDATE`},
		{name: "topups", key: "id", selectSQL: `SELECT id::text,to_jsonb(t) FROM topups t WHERE account_id=$1::uuid ORDER BY id FOR UPDATE`},
		{name: "bank_outbox", key: "id", selectSQL: `SELECT o.id::text,to_jsonb(o) FROM bank_outbox o WHERE o.transfer_id IN (SELECT id FROM transfers WHERE sender_id=$1::uuid UNION SELECT id FROM topups WHERE account_id=$1::uuid) ORDER BY o.id FOR UPDATE`},
	}
}

func copyRows(ctx context.Context, accountID string, src, dst pgx.Tx, table moveTable) error {
	rows, err := src.Query(ctx, table.selectSQL, accountID)
	if err != nil {
		return fmt.Errorf("sharding: read %s for move: %w", table.name, err)
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		var raw []byte
		if err := rows.Scan(&key, &raw); err != nil {
			return fmt.Errorf("sharding: scan %s: %w", table.name, err)
		}
		insert := fmt.Sprintf(`INSERT INTO %s SELECT (jsonb_populate_record(NULL::%s,$1::jsonb)).* ON CONFLICT (%s) DO NOTHING`, table.name, table.name, table.key)
		if _, err := dst.Exec(ctx, insert, raw); err != nil {
			return fmt.Errorf("sharding: copy %s/%s: %w", table.name, key, err)
		}
		var copied []byte
		selectCopy := fmt.Sprintf(`SELECT to_jsonb(t) FROM %s t WHERE %s::text=$1`, table.name, table.key)
		if err := dst.QueryRow(ctx, selectCopy, key).Scan(&copied); err != nil {
			return fmt.Errorf("sharding: verify %s/%s: %w", table.name, key, err)
		}
		var originalValue, copiedValue any
		originalDecoder, copiedDecoder := json.NewDecoder(bytes.NewReader(raw)), json.NewDecoder(bytes.NewReader(copied))
		originalDecoder.UseNumber()
		copiedDecoder.UseNumber()
		if err := originalDecoder.Decode(&originalValue); err != nil {
			return fmt.Errorf("sharding: decode source %s/%s: %w", table.name, key, err)
		}
		if err := copiedDecoder.Decode(&copiedValue); err != nil {
			return fmt.Errorf("sharding: decode destination %s/%s: %w", table.name, key, err)
		}
		if !reflect.DeepEqual(originalValue, copiedValue) {
			return fmt.Errorf("sharding: destination row %s/%s differs from source", table.name, key)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("sharding: iterate %s: %w", table.name, err)
	}
	return nil
}

func (m Mover) deleteSource(ctx context.Context, accountID string, source *Shard) error {
	tx, err := source.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("sharding: begin source cleanup: %w", err)
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, accountID); err != nil {
		return err
	}
	queries := []string{
		`DELETE FROM bank_outbox WHERE transfer_id IN (SELECT id FROM transfers WHERE sender_id=$1::uuid UNION SELECT id FROM topups WHERE account_id=$1::uuid)`,
		`DELETE FROM transfer_credits WHERE recipient_id=$1::uuid`,
		`DELETE FROM topups WHERE account_id=$1::uuid`,
		`DELETE FROM transfers WHERE sender_id=$1::uuid`,
		`DELETE FROM accounts WHERE id=$1::uuid`,
	}
	for _, query := range queries {
		if _, err := tx.Exec(ctx, query, accountID); err != nil {
			return fmt.Errorf("sharding: clean source account: %w", err)
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE shard_moves SET phase='CLEANED',updated_at=now() WHERE account_id=$1::uuid`, accountID); err != nil {
		return fmt.Errorf("sharding: finish move journal: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("sharding: commit source cleanup: %w", err)
	}
	return nil
}

func (m Mover) find(id string) *Shard {
	m.Router.mu.RLock()
	defer m.Router.mu.RUnlock()
	if shard := m.Router.pools[id]; shard != nil {
		copy := *shard
		return &copy
	}
	return nil
}
