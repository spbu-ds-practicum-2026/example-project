package domain

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/spbu-ds-practicum-2026/example-project/services/bank-service/internal/sharding"
)

var (
	ErrAccountNotFound       = errors.New("account not found")
	ErrInsufficientFunds     = errors.New("insufficient funds")
	ErrInvalidAmount         = errors.New("invalid amount: must be positive with at most two decimals")
	ErrInvalidIdempotencyKey = errors.New("idempotency key must be 1..255 characters")
	ErrSameAccount           = errors.New("sender and recipient must be different accounts")
	ErrCurrencyMismatch      = errors.New("currency mismatch")
	ErrIdempotencyConflict   = errors.New("idempotency key was already used with a different request")
	ErrShardFenced           = errors.New("shard is fenced or epoch does not match")
	ErrAccountMoving         = errors.New("account is being moved between shards")
	ErrTransferAborted       = errors.New("transfer was aborted before commit")
	ErrShardUnavailable      = errors.New("shard unavailable")
)

type EventPublisher interface {
	Publish(ctx context.Context, routingKey string, body []byte) error
}

type TransferService struct {
	router    sharding.Router
	publisher EventPublisher
}

func NewBankService(router sharding.Router, publisher EventPublisher) *TransferService {
	return &TransferService{router: router, publisher: publisher}
}

func wrapRouteError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, sharding.ErrAccountMoving) {
		return fmt.Errorf("%w: %v", ErrAccountMoving, err)
	}
	return fmt.Errorf("%w: %v", ErrShardUnavailable, err)
}

type transferRow struct {
	ID          uuid.UUID
	SenderID    uuid.UUID
	RecipientID uuid.UUID
	Amount      Amount
	Key         string
	Status      TransferStatus
	Message     string
	CreatedAt   time.Time
	CompletedAt *time.Time
}

func (s *TransferService) reserveTransferKey(ctx context.Context, sender, recipient uuid.UUID, amount Amount, key string) (uuid.UUID, error) {
	owner, err := s.router.RouteKey(ctx, key)
	if err != nil {
		return uuid.Nil, fmt.Errorf("%w: %v", ErrShardUnavailable, err)
	}
	tx, err := owner.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return uuid.Nil, err
	}
	defer tx.Rollback(ctx)
	if err = guardWrite(ctx, tx, owner); err != nil {
		return uuid.Nil, err
	}
	if err = lockIdempotency(ctx, tx, "transfer-key:"+key); err != nil {
		return uuid.Nil, err
	}
	var id uuid.UUID
	var oldSender, oldRecipient uuid.UUID
	var value, currency string
	err = tx.QueryRow(ctx, `SELECT operation_id,sender_id,recipient_id,amount_value::text,amount_currency_code FROM transfer_idempotency WHERE idempotency_key=$1`, key).Scan(&id, &oldSender, &oldRecipient, &value, &currency)
	if err == nil {
		if oldSender != sender || oldRecipient != recipient || value != amount.Value || currency != amount.CurrencyCode {
			return uuid.Nil, ErrIdempotencyConflict
		}
		return id, tx.Commit(ctx)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, err
	}
	id = uuid.New()
	_, err = tx.Exec(ctx, `INSERT INTO transfer_idempotency(idempotency_key,operation_id,sender_id,recipient_id,amount_value,amount_currency_code,status) VALUES($1,$2,$3,$4,$5,$6,'RESERVED')`, key, id, sender, recipient, amount.Value, amount.CurrencyCode)
	if err != nil {
		return uuid.Nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return uuid.Nil, err
	}
	return id, nil
}

// BackfillLegacyTransferKeys drains the migration-materialized queue into the
// stable key-owner registry. It must finish before serving requests after an
// upgrade. Queue markers are removed only after the registry commit succeeds.
func (s *TransferService) BackfillLegacyTransferKeys(ctx context.Context) error {
	if s.router == nil {
		return errors.New("bank router is not configured")
	}
	const batchSize = 100
	for _, source := range s.router.Shards() {
		for {
			rows, err := source.Pool.Query(ctx, `SELECT operation_id,idempotency_key,sender_id,recipient_id,amount_value::text,amount_currency_code,status,COALESCE(message,''),created_at,completed_at FROM transfer_key_backfill ORDER BY operation_id LIMIT $1`, batchSize)
			if err != nil {
				return err
			}
			batch := []transferRow{}
			for rows.Next() {
				var row transferRow
				if err = rows.Scan(&row.ID, &row.Key, &row.SenderID, &row.RecipientID, &row.Amount.Value, &row.Amount.CurrencyCode, &row.Status, &row.Message, &row.CreatedAt, &row.CompletedAt); err != nil {
					rows.Close()
					return err
				}
				batch = append(batch, row)
			}
			rows.Close()
			if err = rows.Err(); err != nil {
				return err
			}
			if len(batch) == 0 {
				break
			}
			for _, row := range batch {
				owner, routeErr := s.router.RouteKey(ctx, row.Key)
				if routeErr != nil {
					return fmt.Errorf("%w: %v", ErrShardUnavailable, routeErr)
				}
				tx, txErr := owner.Pool.BeginTx(ctx, pgx.TxOptions{})
				if txErr != nil {
					return txErr
				}
				if txErr = guardWrite(ctx, tx, owner); txErr != nil {
					_ = tx.Rollback(ctx)
					return txErr
				}
				if txErr = lockIdempotency(ctx, tx, "transfer-key:"+row.Key); txErr != nil {
					_ = tx.Rollback(ctx)
					return txErr
				}
				var id, senderID, recipientID uuid.UUID
				var value, currency string
				txErr = tx.QueryRow(ctx, `SELECT operation_id,sender_id,recipient_id,amount_value::text,amount_currency_code FROM transfer_idempotency WHERE idempotency_key=$1`, row.Key).Scan(&id, &senderID, &recipientID, &value, &currency)
				if errors.Is(txErr, pgx.ErrNoRows) {
					state := string(row.Status)
					if state != "SUCCESS" && state != "FAILED" {
						state = "RESERVED"
					}
					_, txErr = tx.Exec(ctx, `INSERT INTO transfer_idempotency(idempotency_key,operation_id,sender_id,recipient_id,amount_value,amount_currency_code,status) VALUES($1,$2,$3,$4,$5,$6,$7)`, row.Key, row.ID, row.SenderID, row.RecipientID, row.Amount.Value, row.Amount.CurrencyCode, state)
				} else if txErr == nil && (id != row.ID || senderID != row.SenderID || recipientID != row.RecipientID || value != row.Amount.Value || currency != row.Amount.CurrencyCode) {
					txErr = fmt.Errorf("%w: conflicting historical operation for key %q", ErrIdempotencyConflict, row.Key)
				}
				if txErr != nil {
					_ = tx.Rollback(ctx)
					return txErr
				}
				if txErr = tx.Commit(ctx); txErr != nil {
					return txErr
				}
				if _, err = source.Pool.Exec(ctx, `DELETE FROM transfer_key_backfill WHERE operation_id=$1`, row.ID); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (s *TransferService) setTransferKeyStatus(ctx context.Context, key string, status TransferStatus) error {
	owner, err := s.router.RouteKey(ctx, key)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrShardUnavailable, err)
	}
	tx, err := owner.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrShardUnavailable, err)
	}
	defer tx.Rollback(ctx)
	if err = guardWrite(ctx, tx, owner); err != nil {
		return err
	}
	if err = lockIdempotency(ctx, tx, "transfer-key:"+key); err != nil {
		return err
	}
	state := string(status)
	if state != "SUCCESS" && state != "FAILED" {
		return nil
	}
	_, err = tx.Exec(ctx, `UPDATE transfer_idempotency SET status=$2,updated_at=NOW() WHERE idempotency_key=$1`, key, state)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrShardUnavailable, err)
	}
	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("%w: %v", ErrShardUnavailable, err)
	}
	return nil
}

func (s *TransferService) ExecuteTransfer(ctx context.Context, senderID, recipientID uuid.UUID, amount Amount, key string) (*Transfer, error) {
	if s.router == nil {
		return nil, errors.New("bank router is not configured")
	}
	if senderID == recipientID {
		return nil, ErrSameAccount
	}
	if key == "" {
		return nil, ErrInvalidIdempotencyKey
	}
	if len(key) > 255 {
		return nil, ErrInvalidIdempotencyKey
	}
	minor, err := ParseMinorUnits(amount.Value)
	if err != nil {
		return nil, ErrInvalidAmount
	}
	amount.Value = FormatMinorUnits(minor)
	if amount.CurrencyCode != "RUB" {
		return nil, ErrCurrencyMismatch
	}
	operationID, err := s.reserveTransferKey(ctx, senderID, recipientID, amount, key)
	if err != nil {
		return nil, err
	}
	source, err := s.router.Route(ctx, senderID.String())
	if err != nil {
		return nil, wrapRouteError(err)
	}
	destination, err := s.router.Route(ctx, recipientID.String())
	if err != nil {
		return nil, wrapRouteError(err)
	}
	if source.ID == destination.ID {
		if old, lookupErr := getTransferByKey(ctx, source, key); lookupErr != nil {
			return nil, lookupErr
		} else if old != nil {
			if _, replayErr := replayTransfer(old, senderID, recipientID, amount); replayErr != nil {
				return nil, replayErr
			}
			if old.ID != operationID {
				return nil, ErrIdempotencyConflict
			}
			if old.Status == TransferStatusPreparing || old.Status == TransferStatusCommitting || old.Status == TransferStatusPending {
				return s.transferAcrossShards(ctx, source, senderID, recipientID, amount, key, operationID)
			}
			_ = s.setTransferKeyStatus(ctx, key, old.Status)
			if old.Status == TransferStatusFailed {
				return nil, ErrTransferAborted
			}
			return old, nil
		}
		return s.transferOnOneShard(ctx, source, senderID, recipientID, amount, key, operationID)
	}
	return s.transferAcrossShards(ctx, source, senderID, recipientID, amount, key, operationID)
}

func (s *TransferService) transferOnOneShard(ctx context.Context, shard *sharding.Shard, senderID, recipientID uuid.UUID, amount Amount, key string, operationID uuid.UUID) (*Transfer, error) {
	tx, err := shard.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err = lockIdempotency(ctx, tx, key); err != nil {
		return nil, err
	}
	if old, getErr := getTransfer(ctx, tx, key); getErr != nil {
		return nil, getErr
	} else if old != nil {
		if old.ID != operationID {
			return nil, ErrIdempotencyConflict
		}
		if old.Status == TransferStatusFailed {
			return nil, ErrTransferAborted
		}
		return replayTransfer(old, senderID, recipientID, amount)
	}
	var sender, recipient Account
	if senderID.String() < recipientID.String() {
		sender, err = lockAccount(ctx, tx, senderID)
		if err == nil {
			recipient, err = lockAccount(ctx, tx, recipientID)
		}
	} else {
		recipient, err = lockAccount(ctx, tx, recipientID)
		if err == nil {
			sender, err = lockAccount(ctx, tx, senderID)
		}
	}
	if err != nil {
		return nil, err
	}
	if err = guardWrite(ctx, tx, shard); err != nil {
		return nil, err
	}
	if sender.Balance.CurrencyCode != amount.CurrencyCode || recipient.Balance.CurrencyCode != amount.CurrencyCode {
		return nil, ErrCurrencyMismatch
	}
	if !sender.HasSufficientFunds(amount) {
		return nil, ErrInsufficientFunds
	}
	if err = sender.Debit(amount); err != nil {
		return nil, err
	}
	if err = recipient.Credit(amount); err != nil {
		return nil, err
	}
	if err = updateAccount(ctx, tx, &sender); err != nil {
		return nil, err
	}
	if err = updateAccount(ctx, tx, &recipient); err != nil {
		return nil, err
	}
	transfer := NewTransfer(senderID, recipientID, amount, key)
	transfer.ID = operationID
	transfer.MarkAsSuccess("Transfer completed successfully")
	if err = insertTransfer(ctx, tx, transfer, "SUCCESS"); err != nil {
		return nil, err
	}
	if err = insertTransferOutbox(ctx, tx, transfer); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	if err = s.setTransferKeyStatus(ctx, key, TransferStatusSuccess); err != nil {
		return nil, err
	}
	return transfer, nil
}

// Cross-shard transfers use a recoverable prepare/commit protocol. The sender
// is debited once in PREPARING; the recipient records PREPARED without credit.
// The source then makes an irreversible COMMITTING decision. Only then can the
// destination credit. Before that decision the source may safely refund; after
// it, retries complete the credit rather than issuing a late-credit double refund.
func (s *TransferService) transferAcrossShards(ctx context.Context, source *sharding.Shard, senderID, recipientID uuid.UUID, amount Amount, key string, operationID uuid.UUID) (*Transfer, error) {
	transfer, err := s.getOrPrepareSource(ctx, source, senderID, recipientID, amount, key, operationID)
	if err != nil {
		return nil, err
	}
	if transfer.Status == TransferStatusSuccess || transfer.Status == TransferStatusFailed {
		_ = s.setTransferKeyStatus(ctx, key, transfer.Status)
		if transfer.Status == TransferStatusFailed {
			return nil, ErrTransferAborted
		}
		return transfer, nil
	}
	if transfer.Status == TransferStatusPending || transfer.Status == TransferStatusPreparing {
		if err = s.prepareCreditWithRetry(ctx, transfer, 45*time.Second); err != nil {
			// A caller timeout leaves the durable PREPARING operation for the
			// recovery worker. The request context says nothing about whether the
			// receiver is reachable or whether its prepare transaction committed.
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, err
			}
			currentSource, routeErr := s.router.Route(ctx, transfer.SenderID.String())
			if routeErr != nil {
				return nil, fmt.Errorf("%w: %v", ErrShardUnavailable, routeErr)
			}
			if abortErr := s.abortAndRefund(ctx, currentSource, transfer); abortErr != nil {
				return nil, errors.Join(err, abortErr)
			}
			_ = s.releaseCreditReservation(ctx, transfer)
			_ = s.setTransferKeyStatus(ctx, key, TransferStatusFailed)
			return nil, err
		}
		currentSource, routeErr := s.router.Route(ctx, transfer.SenderID.String())
		if routeErr != nil {
			return nil, fmt.Errorf("%w: %v", ErrShardUnavailable, routeErr)
		}
		if err = s.markCommitting(ctx, currentSource, transfer.ID); err != nil {
			if errors.Is(err, ErrTransferAborted) {
				_ = s.releaseCreditReservation(ctx, transfer)
			}
			return nil, err
		}
	}
	currentDestination, routeErr := s.router.Route(ctx, transfer.RecipientID.String())
	if routeErr != nil {
		return nil, fmt.Errorf("%w: %v", ErrShardUnavailable, routeErr)
	}
	if err = commitCredit(ctx, currentDestination, transfer); err != nil {
		return nil, err
	}
	currentSource, routeErr := s.router.Route(ctx, transfer.SenderID.String())
	if routeErr != nil {
		return nil, fmt.Errorf("%w: %v", ErrShardUnavailable, routeErr)
	}
	if err = s.completeSource(ctx, currentSource, transfer); err != nil {
		return nil, err
	}
	completed, err := getTransferByID(ctx, currentSource, transfer.ID)
	if err != nil {
		return nil, err
	}
	if err = s.setTransferKeyStatus(ctx, key, completed.Status); err != nil {
		return nil, err
	}
	return completed, nil
}

func (s *TransferService) getOrPrepareSource(ctx context.Context, source *sharding.Shard, senderID, recipientID uuid.UUID, amount Amount, key string, operationID uuid.UUID) (*Transfer, error) {
	tx, err := source.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err = lockIdempotency(ctx, tx, key); err != nil {
		return nil, err
	}
	if old, getErr := getTransfer(ctx, tx, key); getErr != nil {
		return nil, getErr
	} else if old != nil {
		if old.ID != operationID {
			return nil, ErrIdempotencyConflict
		}
		return replayTransfer(old, senderID, recipientID, amount)
	}
	sender, err := lockAccount(ctx, tx, senderID)
	if err != nil {
		return nil, err
	}
	if err = guardWrite(ctx, tx, source); err != nil {
		return nil, err
	}
	if sender.Balance.CurrencyCode != amount.CurrencyCode {
		return nil, ErrCurrencyMismatch
	}
	if !sender.HasSufficientFunds(amount) {
		return nil, ErrInsufficientFunds
	}
	if err = sender.Debit(amount); err != nil {
		return nil, err
	}
	if err = updateAccount(ctx, tx, &sender); err != nil {
		return nil, err
	}
	transfer := NewTransfer(senderID, recipientID, amount, key)
	transfer.ID = operationID
	if err = insertTransfer(ctx, tx, transfer, "PREPARING"); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return transfer, nil
}

func prepareCredit(ctx context.Context, destination *sharding.Shard, t *Transfer) error {
	tx, err := destination.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	recipientAccount, err := lockAccount(ctx, tx, t.RecipientID)
	if err != nil {
		return err
	}
	if err = guardWrite(ctx, tx, destination); err != nil {
		return err
	}
	if recipientAccount.Balance.CurrencyCode != t.Amount.CurrencyCode {
		return ErrCurrencyMismatch
	}
	var recipient, sender uuid.UUID
	var value, currency, state string
	err = tx.QueryRow(ctx, `SELECT recipient_id,sender_id,amount_value::text,amount_currency_code,status FROM transfer_credits WHERE transfer_id=$1 FOR UPDATE`, t.ID).Scan(&recipient, &sender, &value, &currency, &state)
	if errors.Is(err, pgx.ErrNoRows) {
		if err = recipientAccount.CanCredit(t.Amount); err != nil {
			return err
		}
		reserved := recipientAccount.ReservedCredit.Value
		if reserved == "" {
			reserved = "0"
		}
		reserved, err = AddAmounts(reserved, t.Amount.Value)
		if err != nil {
			return err
		}
		recipientAccount.ReservedCredit.Value = reserved
		if _, err = tx.Exec(ctx, `UPDATE accounts SET reserved_credit_value=$2 WHERE id=$1`, recipientAccount.ID, reserved); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO transfer_credits(transfer_id,sender_id,recipient_id,amount_value,amount_currency_code,status) VALUES($1,$2,$3,$4,$5,'PREPARED')`, t.ID, t.SenderID, t.RecipientID, t.Amount.Value, t.Amount.CurrencyCode)
		if err != nil {
			return err
		}
	} else if err != nil {
		return err
	} else {
		if recipient != t.RecipientID || sender != t.SenderID || value != t.Amount.Value || currency != t.Amount.CurrencyCode {
			return ErrIdempotencyConflict
		}
		if state != "PREPARED" && state != "CREDITED" {
			return fmt.Errorf("recipient credit is %s", state)
		}
	}
	return tx.Commit(ctx)
}

func (s *TransferService) prepareCreditWithRetry(ctx context.Context, t *Transfer, maxWait time.Duration) error {
	deadline := time.Now().Add(maxWait)
	var last error
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		attemptCtx, attemptCancel := context.WithTimeout(ctx, min(remaining, time.Second))
		current, err := s.router.Route(attemptCtx, t.RecipientID.String())
		if err == nil {
			err = prepareCredit(attemptCtx, current, t)
		} else {
			err = wrapRouteError(err)
		}
		attemptCancel()
		if err == nil {
			return nil
		}
		last = err
		if errors.Is(err, ErrAccountNotFound) || errors.Is(err, ErrCurrencyMismatch) || errors.Is(err, ErrIdempotencyConflict) || errors.Is(err, ErrAmountOverflow) {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	if errors.Is(last, ErrAccountMoving) {
		return fmt.Errorf("%w: recipient remained in migration before commit decision: %w", ErrShardUnavailable, last)
	}
	return fmt.Errorf("%w: recipient shard remained unavailable before commit decision: %v", ErrShardUnavailable, last)
}

func (s *TransferService) markCommitting(ctx context.Context, source *sharding.Shard, id uuid.UUID) error {
	tx, err := source.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var senderID uuid.UUID
	if err = tx.QueryRow(ctx, `SELECT sender_id FROM transfers WHERE id=$1`, id).Scan(&senderID); err != nil {
		return err
	}
	if _, err = lockAccount(ctx, tx, senderID); err != nil {
		return err
	}
	if err = guardWrite(ctx, tx, source); err != nil {
		return err
	}
	result, err := tx.Exec(ctx, `UPDATE transfers SET status='COMMITTING', message='Recipient credit prepared' WHERE id=$1 AND status='PREPARING'`, id)
	if err != nil {
		return err
	}
	if result.RowsAffected() == 0 {
		var current string
		if err = tx.QueryRow(ctx, `SELECT status FROM transfers WHERE id=$1`, id).Scan(&current); err != nil {
			return err
		}
		if current != "COMMITTING" && current != "SUCCESS" {
			if current == "FAILED" {
				return ErrTransferAborted
			}
			return fmt.Errorf("transfer cannot commit from state %s", current)
		}
	}
	return tx.Commit(ctx)
}

func commitCredit(ctx context.Context, destination *sharding.Shard, t *Transfer) error {
	tx, err := destination.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	recipient, err := lockAccount(ctx, tx, t.RecipientID)
	if err != nil {
		return err
	}
	if err = guardWrite(ctx, tx, destination); err != nil {
		return err
	}
	var status string
	err = tx.QueryRow(ctx, `SELECT status FROM transfer_credits WHERE transfer_id=$1 FOR UPDATE`, t.ID).Scan(&status)
	if err != nil {
		return err
	}
	if status == "CREDITED" {
		return tx.Commit(ctx)
	}
	if status == "CANCELLED" {
		return fmt.Errorf("recipient credit reservation was cancelled")
	}
	if status != "PREPARED" {
		return fmt.Errorf("invalid credit state %q", status)
	}
	if recipient.Balance.CurrencyCode != t.Amount.CurrencyCode {
		return ErrCurrencyMismatch
	}
	reserved := recipient.ReservedCredit.Value
	if reserved == "" {
		reserved = "0"
	}
	reserved, err = SubtractAmounts(reserved, t.Amount.Value)
	if err != nil {
		return fmt.Errorf("missing credit reservation: %w", err)
	}
	recipient.ReservedCredit.Value = reserved
	if err = recipient.Credit(t.Amount); err != nil {
		return err
	}
	if err = updateAccount(ctx, tx, &recipient); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE transfer_credits SET status='CREDITED',completed_at=NOW() WHERE transfer_id=$1 AND status='PREPARED'`, t.ID)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *TransferService) abortAndRefund(ctx context.Context, source *sharding.Shard, t *Transfer) error {
	tx, err := source.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	sender, err := lockAccount(ctx, tx, t.SenderID)
	if err != nil {
		return err
	}
	if err = guardWrite(ctx, tx, source); err != nil {
		return err
	}
	var state string
	err = tx.QueryRow(ctx, `SELECT status FROM transfers WHERE id=$1 FOR UPDATE`, t.ID).Scan(&state)
	if err != nil {
		return err
	}
	if state == "FAILED" {
		return tx.Commit(ctx)
	}
	if state != "PREPARING" {
		return fmt.Errorf("cannot compensate transfer after commit decision (%s)", state)
	}
	if err = sender.Credit(t.Amount); err != nil {
		return err
	}
	if err = updateAccount(ctx, tx, &sender); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE transfers SET status='FAILED',message='Recipient shard unavailable; debit compensated',completed_at=NOW() WHERE id=$1 AND status='PREPARING'`, t.ID)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *TransferService) completeSource(ctx context.Context, source *sharding.Shard, t *Transfer) error {
	tx, err := source.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = lockAccount(ctx, tx, t.SenderID); err != nil {
		return err
	}
	if err = guardWrite(ctx, tx, source); err != nil {
		return err
	}
	var row transferRow
	err = tx.QueryRow(ctx, `SELECT id,sender_id,recipient_id,amount_value::text,amount_currency_code,idempotency_key,status,COALESCE(message,''),created_at,completed_at FROM transfers WHERE id=$1 FOR UPDATE`, t.ID).Scan(&row.ID, &row.SenderID, &row.RecipientID, &row.Amount.Value, &row.Amount.CurrencyCode, &row.Key, &row.Status, &row.Message, &row.CreatedAt, &row.CompletedAt)
	if err != nil {
		return err
	}
	if row.Status == TransferStatusSuccess {
		return tx.Commit(ctx)
	}
	if row.Status != "COMMITTING" {
		return fmt.Errorf("cannot complete transfer in state %s", row.Status)
	}
	_, err = tx.Exec(ctx, `UPDATE transfers SET status='SUCCESS',message='Transfer completed successfully',completed_at=NOW() WHERE id=$1`, t.ID)
	if err != nil {
		return err
	}
	t.Status = TransferStatusSuccess
	t.MarkAsSuccess("Transfer completed successfully")
	if err = insertTransferOutbox(ctx, tx, t); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func replayTransfer(t *Transfer, sender, recipient uuid.UUID, amount Amount) (*Transfer, error) {
	if t.SenderID != sender || t.RecipientID != recipient || t.Amount.Value != amount.Value || t.Amount.CurrencyCode != amount.CurrencyCode {
		return nil, ErrIdempotencyConflict
	}
	return t, nil
}

func lockIdempotency(ctx context.Context, tx pgx.Tx, key string) error {
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, key)
	return err
}

func guardWrite(ctx context.Context, tx pgx.Tx, shard *sharding.Shard) error {
	_, err := tx.Exec(ctx, `INSERT INTO shard_control(shard_id,epoch,writable) VALUES($1,$2,TRUE) ON CONFLICT(shard_id) DO NOTHING`, shard.ID, shard.Epoch)
	if err != nil {
		return err
	}
	var epoch int64
	var writable bool
	err = tx.QueryRow(ctx, `SELECT epoch,writable FROM shard_control WHERE shard_id=$1 FOR SHARE`, shard.ID).Scan(&epoch, &writable)
	if err != nil {
		return err
	}
	if epoch != shard.Epoch || !writable {
		return ErrShardFenced
	}
	return nil
}

func lockAccount(ctx context.Context, tx pgx.Tx, id uuid.UUID) (Account, error) {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, id.String()); err != nil {
		return Account{}, err
	}
	var moving bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM shard_moves WHERE account_id=$1 AND phase <> 'CLEANED')`, id).Scan(&moving); err != nil {
		return Account{}, err
	}
	if moving {
		return Account{}, ErrAccountMoving
	}
	var a Account
	err := tx.QueryRow(ctx, `SELECT id,balance_value::text,balance_currency_code,reserved_credit_value::text,created_at,updated_at FROM accounts WHERE id=$1 FOR UPDATE`, id).Scan(&a.ID, &a.Balance.Value, &a.Balance.CurrencyCode, &a.ReservedCredit.Value, &a.CreatedAt, &a.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return a, ErrAccountNotFound
	}
	return a, err
}
func updateAccount(ctx context.Context, tx pgx.Tx, a *Account) error {
	reserved := a.ReservedCredit.Value
	if reserved == "" {
		reserved = "0"
	}
	_, err := tx.Exec(ctx, `UPDATE accounts SET balance_value=$2,reserved_credit_value=$3,updated_at=NOW() WHERE id=$1`, a.ID, a.Balance.Value, reserved)
	return err
}
func insertTransfer(ctx context.Context, tx pgx.Tx, t *Transfer, state string) error {
	_, err := tx.Exec(ctx, `INSERT INTO transfers(id,sender_id,recipient_id,amount_value,amount_currency_code,idempotency_key,status,message,created_at,completed_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`, t.ID, t.SenderID, t.RecipientID, t.Amount.Value, t.Amount.CurrencyCode, t.IdempotencyKey, state, t.Message, t.CreatedAt, t.CompletedAt)
	return err
}

func getTransfer(ctx context.Context, tx pgx.Tx, key string) (*Transfer, error) {
	var r transferRow
	err := tx.QueryRow(ctx, `SELECT id,sender_id,recipient_id,amount_value::text,amount_currency_code,idempotency_key,status,COALESCE(message,''),created_at,completed_at FROM transfers WHERE idempotency_key=$1`, key).Scan(&r.ID, &r.SenderID, &r.RecipientID, &r.Amount.Value, &r.Amount.CurrencyCode, &r.Key, &r.Status, &r.Message, &r.CreatedAt, &r.CompletedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return rowTransfer(r), nil
}
func getTransferByID(ctx context.Context, shard *sharding.Shard, id uuid.UUID) (*Transfer, error) {
	var r transferRow
	err := shard.Pool.QueryRow(ctx, `SELECT id,sender_id,recipient_id,amount_value::text,amount_currency_code,idempotency_key,status,COALESCE(message,''),created_at,completed_at FROM transfers WHERE id=$1`, id).Scan(&r.ID, &r.SenderID, &r.RecipientID, &r.Amount.Value, &r.Amount.CurrencyCode, &r.Key, &r.Status, &r.Message, &r.CreatedAt, &r.CompletedAt)
	if err != nil {
		return nil, err
	}
	return rowTransfer(r), nil
}

func getTransferByKey(ctx context.Context, shard *sharding.Shard, key string) (*Transfer, error) {
	var r transferRow
	err := shard.Pool.QueryRow(ctx, `SELECT id,sender_id,recipient_id,amount_value::text,amount_currency_code,idempotency_key,status,COALESCE(message,''),created_at,completed_at FROM transfers WHERE idempotency_key=$1`, key).Scan(&r.ID, &r.SenderID, &r.RecipientID, &r.Amount.Value, &r.Amount.CurrencyCode, &r.Key, &r.Status, &r.Message, &r.CreatedAt, &r.CompletedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return rowTransfer(r), nil
}
func rowTransfer(r transferRow) *Transfer {
	return &Transfer{ID: r.ID, SenderID: r.SenderID, RecipientID: r.RecipientID, Amount: r.Amount, IdempotencyKey: r.Key, Status: r.Status, Message: r.Message, CreatedAt: r.CreatedAt, CompletedAt: r.CompletedAt}
}

func insertTransferOutbox(ctx context.Context, tx pgx.Tx, t *Transfer) error {
	occurred := t.CreatedAt.UTC()
	if occurred.IsZero() {
		occurred = time.Now().UTC()
	}
	if t.CompletedAt != nil {
		occurred = t.CompletedAt.UTC()
	}
	event := map[string]any{"eventId": t.ID.String(), "eventType": "transfer.completed", "eventTimestamp": occurred.Format(time.RFC3339Nano), "operationId": t.ID.String(), "senderId": t.SenderID.String(), "recipientId": t.RecipientID.String(), "amount": map[string]string{"value": t.Amount.Value, "currencyCode": t.Amount.CurrencyCode}, "idempotencyKey": t.IdempotencyKey, "status": "SUCCESS", "timestamp": occurred.Format(time.RFC3339Nano), "message": "Transfer completed successfully"}
	body, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO bank_outbox(id,transfer_id,payload) VALUES($1,$1,$2) ON CONFLICT(transfer_id) DO NOTHING`, t.ID, body)
	return err
}

func (s *TransferService) GetAccountBalance(ctx context.Context, accountID uuid.UUID) (*Account, error) {
	if s.router == nil {
		return nil, errors.New("bank router is not configured")
	}
	shard, err := s.router.Route(ctx, accountID.String())
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrShardUnavailable, err)
	}
	var a Account
	err = shard.Pool.QueryRow(ctx, `SELECT id,balance_value::text,balance_currency_code,created_at,updated_at FROM accounts WHERE id=$1`, accountID).Scan(&a.ID, &a.Balance.Value, &a.Balance.CurrencyCode, &a.CreatedAt, &a.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrAccountNotFound
	}
	if err != nil {
		return nil, err
	}
	return &a, nil
}

func (s *TransferService) TopUp(ctx context.Context, accountID uuid.UUID, amount Amount, key, source, externalID string) (*TopUpResult, error) {
	if s.router == nil {
		return nil, errors.New("bank router is not configured")
	}
	minor, err := ParseMinorUnits(amount.Value)
	if err != nil {
		return nil, ErrInvalidAmount
	}
	amount.Value = FormatMinorUnits(minor)
	if amount.CurrencyCode != "RUB" {
		return nil, ErrCurrencyMismatch
	}
	if key == "" {
		return nil, ErrInvalidIdempotencyKey
	}
	if len(key) > 255 {
		return nil, ErrInvalidIdempotencyKey
	}
	shard, err := s.router.Route(ctx, accountID.String())
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrShardUnavailable, err)
	}
	tx, err := shard.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err = lockIdempotency(ctx, tx, "topup:"+key); err != nil {
		return nil, err
	}
	a, err := lockAccount(ctx, tx, accountID)
	if err != nil {
		return nil, err
	}
	if err = guardWrite(ctx, tx, shard); err != nil {
		return nil, err
	}
	var oldID uuid.UUID
	var oldAccount uuid.UUID
	var oldValue, oldCurrency, oldBalance, oldSource, oldExternal string
	var occurred time.Time
	err = tx.QueryRow(ctx, `SELECT id,account_id,amount_value::text,amount_currency_code,balance_after_value::text,source,external_transaction_id,created_at FROM topups WHERE idempotency_key=$1`, key).Scan(&oldID, &oldAccount, &oldValue, &oldCurrency, &oldBalance, &oldSource, &oldExternal, &occurred)
	if err == nil {
		if oldAccount != accountID || oldValue != amount.Value || oldCurrency != amount.CurrencyCode || oldSource != source || oldExternal != externalID {
			return nil, ErrIdempotencyConflict
		}
		return &TopUpResult{ID: oldID, AccountID: accountID, Amount: amount, Balance: Amount{Value: oldBalance, CurrencyCode: amount.CurrencyCode}, CreatedAt: occurred}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if a.Balance.CurrencyCode != amount.CurrencyCode {
		return nil, ErrCurrencyMismatch
	}
	if err = a.Credit(amount); err != nil {
		return nil, err
	}
	if err = updateAccount(ctx, tx, &a); err != nil {
		return nil, err
	}
	id := uuid.New()
	now := time.Now().UTC()
	_, err = tx.Exec(ctx, `INSERT INTO topups(id,account_id,amount_value,amount_currency_code,balance_after_value,idempotency_key,source,external_transaction_id,created_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, id, accountID, amount.Value, amount.CurrencyCode, a.Balance.Value, key, source, externalID, now)
	if err != nil {
		return nil, err
	}
	if err = insertTopUpOutbox(ctx, tx, id, accountID, amount, key, now); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &TopUpResult{ID: id, AccountID: accountID, Amount: amount, Balance: a.Balance, CreatedAt: now}, nil
}

type TopUpResult struct {
	ID        uuid.UUID
	AccountID uuid.UUID
	Amount    Amount
	Balance   Amount
	CreatedAt time.Time
}

func insertTopUpOutbox(ctx context.Context, tx pgx.Tx, id, accountID uuid.UUID, amount Amount, key string, occurred time.Time) error {
	event := map[string]any{"eventId": id.String(), "eventType": "topup.completed", "eventTimestamp": occurred.UTC().Format(time.RFC3339Nano), "operationId": id.String(), "accountId": accountID.String(), "amount": map[string]string{"value": amount.Value, "currencyCode": amount.CurrencyCode}, "idempotencyKey": key, "status": "SUCCESS", "timestamp": occurred.UTC().Format(time.RFC3339Nano), "message": "Account topped up successfully"}
	body, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO bank_outbox(id,transfer_id,payload) VALUES($1,$1,$2)`, id, body)
	return err
}

// PublishPendingOutbox delivers messages at least once. The publisher marks a
// row only after broker confirmation; after a crash, the same eventId is sent.
func (s *TransferService) PublishPendingOutbox(ctx context.Context, limit int) error {
	if s.publisher == nil {
		return nil
	}
	if limit <= 0 {
		limit = 100
	}
	var shardErrors []error
	for _, shard := range s.router.Shards() {
		shardCtx, shardCancel := context.WithTimeout(ctx, 3*time.Second)
		rows, err := shard.Pool.Query(shardCtx, `SELECT id,payload FROM bank_outbox o WHERE published_at IS NULL AND NOT EXISTS (SELECT 1 FROM shard_moves m WHERE m.phase IN ('STARTED','COPIED','ROUTED') AND (m.account_id=NULLIF(o.payload->>'senderId','')::uuid OR m.account_id=NULLIF(o.payload->>'accountId','')::uuid)) ORDER BY created_at LIMIT $1`, limit)
		if err != nil {
			shardCancel()
			shardErrors = append(shardErrors, fmt.Errorf("scan outbox on shard %s: %w", shard.ID, err))
			continue
		}
		type pending struct {
			id   uuid.UUID
			body []byte
		}
		batch := []pending{}
		for rows.Next() {
			var p pending
			if err = rows.Scan(&p.id, &p.body); err != nil {
				rows.Close()
				break
			}
			batch = append(batch, p)
		}
		rows.Close()
		if err == nil {
			err = rows.Err()
		}
		shardCancel()
		if err != nil {
			shardErrors = append(shardErrors, fmt.Errorf("read outbox on shard %s: %w", shard.ID, err))
			continue
		}
		for _, p := range batch {
			var envelope struct {
				EventType string `json:"eventType"`
			}
			if err = json.Unmarshal(p.body, &envelope); err != nil {
				shardErrors = append(shardErrors, fmt.Errorf("decode outbox event %s on shard %s: %w", p.id, shard.ID, err))
				continue
			}
			route := "bank.operations.transfer.completed"
			if envelope.EventType == "topup.completed" {
				route = "bank.operations.topup.completed"
			}
			publishCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			err = s.publisher.Publish(publishCtx, route, p.body)
			cancel()
			if err != nil {
				updateCtx, updateCancel := context.WithTimeout(ctx, 2*time.Second)
				_, updateErr := shard.Pool.Exec(updateCtx, `UPDATE bank_outbox SET attempts=attempts+1 WHERE id=$1`, p.id)
				updateCancel()
				shardErrors = append(shardErrors, fmt.Errorf("publish outbox event %s from shard %s: %w", p.id, shard.ID, err))
				if updateErr != nil {
					shardErrors = append(shardErrors, fmt.Errorf("update outbox attempt %s on shard %s: %w", p.id, shard.ID, updateErr))
				}
				break
			}
			updateCtx, updateCancel := context.WithTimeout(ctx, 2*time.Second)
			updated, err := shard.Pool.Exec(updateCtx, `UPDATE bank_outbox SET published_at=NOW(),attempts=attempts+1 WHERE id=$1 AND published_at IS NULL`, p.id)
			updateCancel()
			if err != nil {
				shardErrors = append(shardErrors, fmt.Errorf("mark outbox event %s published on shard %s: %w", p.id, shard.ID, err))
				break
			}
			if updated.RowsAffected() == 1 {
				fmt.Printf("outbox event %s on %s: broker confirmed publication, published_at recorded\n", p.id, shard.ID)
			}
		}
	}
	return errors.Join(shardErrors...)
}

func (s *TransferService) RunOutboxPublisher(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 250 * time.Millisecond
	}
	recoveryInterval := interval
	recoveryDone := make(chan struct{})
	go func() {
		defer close(recoveryDone)
		ticker := time.NewTicker(recoveryInterval)
		defer ticker.Stop()
		for {
			recoverCtx, cancel := context.WithCancel(ctx)
			if err := s.RecoverPendingTransfers(recoverCtx, 100); err != nil && ctx.Err() == nil {
				fmt.Printf("warning: transfer recovery: %v\n", err)
			}
			cancel()
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := s.PublishPendingOutbox(ctx, 100); err != nil && ctx.Err() == nil {
			fmt.Printf("warning: outbox publisher: %v\n", err)
		}
		select {
		case <-ctx.Done():
			<-recoveryDone
			return
		case <-ticker.C:
		}
	}
}

// RecoverPendingTransfers resumes operations whose process stopped after the
// sender's durable prepare. PREPARING can still be refunded because no
// destination balance has changed; COMMITTING is irrevocable and is retried
// until the idempotent destination credit and source finalization complete.
func (s *TransferService) RecoverPendingTransfers(ctx context.Context, limit int) error {
	if s.router == nil {
		return errors.New("bank router is not configured")
	}
	if limit <= 0 {
		limit = 100
	}
	var shardErrors []error
	for _, candidate := range s.router.Shards() {
		scanCtx, scanCancel := context.WithTimeout(ctx, 3*time.Second)
		rows, err := candidate.Pool.Query(scanCtx, `SELECT id,sender_id,recipient_id,amount_value::text,amount_currency_code,idempotency_key,status,COALESCE(message,''),created_at,completed_at FROM transfers WHERE status IN ('PREPARING','COMMITTING') AND created_at < NOW()-INTERVAL '2 seconds' ORDER BY created_at LIMIT $1`, limit)
		if err != nil {
			scanCancel()
			shardErrors = append(shardErrors, fmt.Errorf("scan pending transfers on shard %s: %w", candidate.ID, err))
			continue
		}
		batch := []transferRow{}
		for rows.Next() {
			var r transferRow
			if err = rows.Scan(&r.ID, &r.SenderID, &r.RecipientID, &r.Amount.Value, &r.Amount.CurrencyCode, &r.Key, &r.Status, &r.Message, &r.CreatedAt, &r.CompletedAt); err != nil {
				rows.Close()
				break
			}
			batch = append(batch, r)
		}
		rows.Close()
		if err == nil {
			err = rows.Err()
		}
		scanCancel()
		if err != nil {
			shardErrors = append(shardErrors, fmt.Errorf("read pending transfers on shard %s: %w", candidate.ID, err))
			continue
		}
		for _, row := range batch {
			operationCtx, operationCancel := context.WithTimeout(ctx, 6*time.Second)
			func() {
				defer operationCancel()
				t := rowTransfer(row)
				source, routeErr := s.router.Route(operationCtx, t.SenderID.String())
				if routeErr != nil {
					return
				}
				// A move may have changed ownership after this candidate was read.
				// Re-read the durable row from the currently routed source.
				t, routeErr = getTransferByID(operationCtx, source, t.ID)
				if routeErr != nil {
					return
				}
				if t.Status == TransferStatusPreparing {
					if routeErr = s.prepareCreditWithRetry(operationCtx, t, 2*time.Second); routeErr != nil {
						if time.Since(t.CreatedAt) >= 45*time.Second {
							compensateCtx, compensateCancel := context.WithTimeout(ctx, 3*time.Second)
							defer compensateCancel()
							currentSource, currentErr := s.router.Route(compensateCtx, t.SenderID.String())
							if currentErr == nil && s.abortAndRefund(compensateCtx, currentSource, t) == nil {
								_ = s.releaseCreditReservation(compensateCtx, t)
								_ = s.setTransferKeyStatus(compensateCtx, t.IdempotencyKey, TransferStatusFailed)
							}
						}
						return
					}
					currentSource, currentErr := s.router.Route(operationCtx, t.SenderID.String())
					if currentErr != nil {
						return
					}
					if routeErr = s.markCommitting(operationCtx, currentSource, t.ID); routeErr != nil {
						if errors.Is(routeErr, ErrTransferAborted) {
							_ = s.releaseCreditReservation(operationCtx, t)
						}
						return
					}
					t.Status = TransferStatusCommitting
				}
				if t.Status == TransferStatusCommitting {
					currentDestination, currentErr := s.router.Route(operationCtx, t.RecipientID.String())
					if currentErr != nil {
						return
					}
					if routeErr = commitCredit(operationCtx, currentDestination, t); routeErr != nil {
						return
					}
					currentSource, currentErr := s.router.Route(operationCtx, t.SenderID.String())
					if currentErr != nil {
						return
					}
					if routeErr = s.completeSource(operationCtx, currentSource, t); routeErr == nil {
						_ = s.setTransferKeyStatus(operationCtx, t.IdempotencyKey, TransferStatusSuccess)
					}
				}
			}()
		}
	}
	if err := s.recoverCancelledCreditReservations(ctx, limit); err != nil {
		shardErrors = append(shardErrors, err)
	}
	return errors.Join(shardErrors...)
}

func (s *TransferService) releaseCreditReservation(ctx context.Context, t *Transfer) error {
	destination, err := s.router.Route(ctx, t.RecipientID.String())
	if err != nil {
		return err
	}
	tx, err := destination.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	account, err := lockAccount(ctx, tx, t.RecipientID)
	if errors.Is(err, ErrAccountNotFound) {
		return tx.Commit(ctx)
	}
	if err != nil {
		return err
	}
	if err = guardWrite(ctx, tx, destination); err != nil {
		return err
	}
	var state string
	err = tx.QueryRow(ctx, `SELECT status FROM transfer_credits WHERE transfer_id=$1 FOR UPDATE`, t.ID).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return tx.Commit(ctx)
	}
	if err != nil {
		return err
	}
	if state != "PREPARED" {
		return tx.Commit(ctx)
	}
	reserved := account.ReservedCredit.Value
	if reserved == "" {
		reserved = "0"
	}
	reserved, err = SubtractAmounts(reserved, t.Amount.Value)
	if err != nil {
		return err
	}
	account.ReservedCredit.Value = reserved
	if err = updateAccount(ctx, tx, &account); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE transfer_credits SET status='CANCELLED' WHERE transfer_id=$1 AND status='PREPARED'`, t.ID)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *TransferService) recoverCancelledCreditReservations(ctx context.Context, limit int) error {
	var shardErrors []error
	for _, shard := range s.router.Shards() {
		scanCtx, scanCancel := context.WithTimeout(ctx, 3*time.Second)
		rows, err := shard.Pool.Query(scanCtx, `SELECT transfer_id,sender_id,recipient_id,amount_value::text,amount_currency_code FROM transfer_credits WHERE status='PREPARED' LIMIT $1`, limit)
		if err != nil {
			scanCancel()
			shardErrors = append(shardErrors, fmt.Errorf("scan prepared credits on shard %s: %w", shard.ID, err))
			continue
		}
		type pendingCredit struct {
			id, sender, recipient uuid.UUID
			amount, currency      string
		}
		batch := []pendingCredit{}
		for rows.Next() {
			var item pendingCredit
			if err = rows.Scan(&item.id, &item.sender, &item.recipient, &item.amount, &item.currency); err != nil {
				rows.Close()
				break
			}
			batch = append(batch, item)
		}
		rows.Close()
		if err == nil {
			err = rows.Err()
		}
		scanCancel()
		if err != nil {
			shardErrors = append(shardErrors, fmt.Errorf("read prepared credits on shard %s: %w", shard.ID, err))
			continue
		}
		for _, item := range batch {
			func() {
				itemCtx, itemCancel := context.WithTimeout(ctx, 3*time.Second)
				defer itemCancel()
				source, routeErr := s.router.Route(itemCtx, item.sender.String())
				if routeErr != nil {
					return
				}
				var state, key string
				routeErr = source.Pool.QueryRow(itemCtx, `SELECT status,idempotency_key FROM transfers WHERE id=$1`, item.id).Scan(&state, &key)
				if routeErr != nil || state != "FAILED" {
					return
				}
				t := &Transfer{ID: item.id, SenderID: item.sender, RecipientID: item.recipient, Amount: Amount{Value: item.amount, CurrencyCode: item.currency}, IdempotencyKey: key}
				_ = s.releaseCreditReservation(itemCtx, t)
			}()
		}
	}
	return errors.Join(shardErrors...)
}
