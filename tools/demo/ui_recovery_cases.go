package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// prepareRecoveryCase establishes the common starting point for the standalone
// recovery demonstrations. I1 begins with empty accounts; I2 has one 100 RUB
// card top-up on A so the transfer can debit exactly 100 RUB.
func (l *consoleLab) prepareRecoveryCase(ctx context.Context) error {
	switch l.mode {
	case "I1":
		return l.verifyBaseline(ctx, "0.00", "0.00", 0, 0)
	case "I2":
		if l.state.topupID == "" {
			if _, err := l.c.run(ctx, "exec", "-T", "payment-provider", "touch", "/tmp/wallet-demo-provider.release"); err != nil {
				return err
			}
			id, err := l.api.TopUp(ctx, l.state.accountA, l.topupKey, "100.00")
			if err != nil {
				return fmt.Errorf("seed I2 sender with 100 RUB: %w", err)
			}
			l.state.topupID = id
		}
		return l.verifySingleTopup(ctx)
	default:
		return fmt.Errorf("recovery case is not active in mode %s", l.mode)
	}
}

// recoveryCaseStep runs the explicitly separated actions for I1 and I2. The
// first action in each case ends at the durable-but-unacknowledged checkpoint,
// leaving the UI ready for the presenter to explain the evidence before retry.
func (l *consoleLab) recoveryCaseStep(ctx context.Context, id string) (string, error) {
	if l.closed || !l.prepared {
		return "", fmt.Errorf("demo lab is not prepared")
	}
	switch id {
	case "i1-charge":
		if l.mode != "I1" {
			return "", fmt.Errorf("I1 action is not active in mode %s", l.mode)
		}
		if err := l.beginI1ChargeCheckpoint(ctx); err != nil {
			return "", err
		}
		return "Провайдер списал 100 ₽. Адаптер остановлен до зачисления, на счёте А пока 0 ₽.", nil
	case "i1-recover":
		if l.mode != "I1" {
			return "", fmt.Errorf("I1 action is not active in mode %s", l.mode)
		}
		return l.finishI1Recovery(ctx)
	case "i2-send":
		if l.mode != "I2" {
			return "", fmt.Errorf("I2 action is not active in mode %s", l.mode)
		}
		return l.sendI2ToInsertCheckpoint(ctx)
	case "i2-recover":
		if l.mode != "I2" {
			return "", fmt.Errorf("I2 action is not active in mode %s", l.mode)
		}
		return l.finishI2Recovery(ctx)
	default:
		return "", fmt.Errorf("unknown recovery action %q", id)
	}
}

func (l *consoleLab) beginI1ChargeCheckpoint(ctx context.Context) error {
	if l.topupKey == "" {
		return errors.New("top-up idempotency key is missing")
	}
	card, err := inspectCard(ctx, l.provider)
	if err != nil {
		return err
	}
	if card.ChargeCount == 0 {
		if card.InitialAmount != "1000.00" || card.RemainingAmount != "1000.00" {
			return fmt.Errorf("I1 card is not fresh: %+v", card)
		}
		client := NewAPI(l.api.BaseURL)
		client.Client.Timeout = 30 * time.Second
		done := make(chan struct{})
		attempt := topUpAttempt{}
		go func() {
			attempt.id, attempt.err = client.TopUp(ctx, l.state.accountA, l.topupKey, "100.00")
			close(done)
		}()
		if err := waitCardChargeOrRequest(ctx, l.provider, 1, 60*time.Second, done, &attempt); err != nil {
			return err
		}
		select {
		case <-done:
			return errors.New("I1 top-up request ended before the visible recovery checkpoint")
		default:
		}
		card, err = inspectCard(ctx, l.provider)
		if err != nil {
			return err
		}
	}
	if card.InitialAmount != "1000.00" || card.RemainingAmount != "900.00" || card.ChargeCount != 1 {
		return fmt.Errorf("I1 durable card debit evidence %+v, want one 100.00 RUB charge", card)
	}
	account, err := l.api.Account(ctx, l.state.accountA)
	if err != nil {
		return err
	}
	if !sameAmount(account.Balance.Value, "0.00") {
		return fmt.Errorf("I1 charge checkpoint balance A=%s, want 0.00 before recovery", account.Balance.Value)
	}
	if err = l.c.stream(ctx, "stop", "-t", "0", "bank-card-adapter"); err != nil {
		return err
	}
	if _, err = l.c.run(ctx, "exec", "-T", "payment-provider", "touch", "/tmp/wallet-demo-provider.release"); err != nil {
		return fmt.Errorf("release provider response after stopping adapter: %w", err)
	}
	if err = waitAccount(ctx, l.api, l.state.accountA, "0.00"); err != nil {
		return fmt.Errorf("I1 checkpoint should still show no credit: %w", err)
	}
	return nil
}

func (l *consoleLab) finishI1Recovery(ctx context.Context) (string, error) {
	if l.state.topupID == "" {
		card, err := inspectCard(ctx, l.provider)
		if err != nil {
			return "", err
		}
		if card.InitialAmount != "1000.00" || card.RemainingAmount != "900.00" || card.ChargeCount != 1 {
			return "", fmt.Errorf("I1 recovery requires the confirmed debit checkpoint, card=%+v", card)
		}
		if err = l.c.stream(ctx, "start", "bank-card-adapter"); err != nil {
			return "", err
		}
		id, err := retryTopup(ctx, l.api, l.state.accountA, l.topupKey)
		if err != nil {
			return "", fmt.Errorf("adapter did not recover the confirmed debit: %w", err)
		}
		l.state.topupID = id
	}
	if err := l.verifySingleTopup(ctx); err != nil {
		return "", err
	}
	return fmt.Sprintf("BankCardAdapter восстановил зачисление 100 ₽. На карте одно списание, баланс А 100 ₽, в истории одна операция %s.", l.state.topupID), nil
}

func verifyRecoveryTopupEvidence(state demoState, card cardEvidence, history []Operation) error {
	if state.topupID == "" {
		return errors.New("recovered top-up operation ID is missing")
	}
	if card.InitialAmount != "1000.00" || card.RemainingAmount != "900.00" || card.ChargeCount != 1 {
		return fmt.Errorf("card evidence %+v, want exactly one 100.00 RUB debit", card)
	}
	want := []Operation{{ID: state.topupID, Type: "Topup", Direction: "CREDIT", Amount: Amount{"100.00", "RUB"}}}
	return verifyHistory(history, want)
}

func retryTopup(ctx context.Context, api *API, accountID, key string) (string, error) {
	var id string
	err := poll(ctx, 30*time.Second, 100*time.Millisecond, func() (bool, error) {
		attemptCtx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
		defer cancel()
		var err error
		id, err = api.TopUp(attemptCtx, accountID, key, "100.00")
		return id != "", err
	})
	return id, err
}

func (l *consoleLab) verifyTopupRecord(ctx context.Context, operationID string) error {
	if operationID == "" || strings.ContainsAny(operationID, "'\\\n\r") {
		return errors.New("invalid top-up operation ID")
	}
	query := fmt.Sprintf("SELECT count(*) || ':' || COALESCE(string_agg(id::text, ','), '') FROM topups WHERE account_id='%s' AND amount_value=100 AND amount_currency_code='RUB'", l.state.accountA)
	got, err := l.c.SQL(ctx, "shard-a-router", query)
	if err != nil {
		return err
	}
	return verifyTopupRecordSummary(got, operationID)
}

func verifyTopupRecordSummary(summary, operationID string) error {
	want := "1:" + operationID
	if summary != want {
		return fmt.Errorf("Bank top-up ledger is %q, want exactly one 100 RUB operation %s", summary, operationID)
	}
	return nil
}

// The recovered I1 state is also the starting checkpoint for I2.
func (l *consoleLab) verifySingleTopup(ctx context.Context) error {
	if err := waitHistoryID(ctx, l.api, l.state.accountA, l.state.topupID); err != nil {
		return err
	}
	if err := assertBalance(ctx, l.api, l.state.accountA, "100.00"); err != nil {
		return err
	}
	if err := assertBalance(ctx, l.api, l.state.accountB, "0.00"); err != nil {
		return err
	}
	card, err := inspectCard(ctx, l.provider)
	if err != nil {
		return err
	}
	history, err := l.api.History(ctx, l.state.accountA)
	if err != nil {
		return err
	}
	if err := verifyRecoveryTopupEvidence(l.state, card, history); err != nil {
		return err
	}
	history, err = l.api.History(ctx, l.state.accountB)
	if err != nil {
		return err
	}
	if len(history) != 0 {
		return fmt.Errorf("история Б содержит %d записей до перевода", len(history))
	}
	return l.verifyTopupRecord(ctx, l.state.topupID)
}

func (l *consoleLab) sendI2ToInsertCheckpoint(ctx context.Context) (string, error) {
	account, err := l.api.Account(ctx, l.state.accountA)
	if err != nil {
		return "", err
	}
	id := l.state.operationIDs[0]
	if id == "" {
		if sameAmount(account.Balance.Value, "100.00") {
			id, err = l.api.Transfer(ctx, l.state.accountA, l.state.accountB, l.state.transferIDs[0])
			if err != nil {
				return "", err
			}
		} else if sameAmount(account.Balance.Value, "0.00") {
			// The previous invocation may have committed the debit but lost its
			// HTTP response or failed while collecting the Analytics checkpoint.
			id, err = l.findTransferID(ctx, 0)
			if err != nil {
				return "", err
			}
		} else {
			return "", fmt.Errorf("I2 sender balance is %s; expected 100.00 before transfer or 0.00 after commit", account.Balance.Value)
		}
	}
	l.state.operationIDs[0] = id
	if err = waitOutboxPublished(ctx, l.c, l.state.transferIDs[:1]); err != nil {
		return "", err
	}
	if err = waitAnalyticsFailpoint(ctx, l.c, id); err != nil {
		return "", err
	}
	if err = l.c.waitContainerStatus(ctx, "analytics-service", "exited", 10*time.Second); err != nil {
		return "", fmt.Errorf("Analytics did not stop after insert and before ACK: %w", err)
	}
	if err = l.verifyAnalyticsTransferProjections(ctx, id); err != nil {
		return "", err
	}
	if err = assertBalance(ctx, l.api, l.state.accountA, "0.00"); err != nil {
		return "", err
	}
	if err = assertBalance(ctx, l.api, l.state.accountB, "100.00"); err != nil {
		return "", err
	}
	return fmt.Sprintf("Bank завершил перевод %s: А — 0 ₽, Б — 100 ₽. Analytics уже вставил обе проекции, но остановился до ACK; следующим шагом проверим повторную доставку.", id), nil
}

func (l *consoleLab) finishI2Recovery(ctx context.Context) (string, error) {
	id := l.state.operationIDs[0]
	if id == "" {
		return "", errors.New("I2 transfer must be inserted before Analytics recovery")
	}
	if err := l.c.stream(ctx, "restart", "analytics-service"); err != nil {
		return "", err
	}
	if err := poll(ctx, 10*time.Second, 200*time.Millisecond, func() (bool, error) {
		logs, err := l.c.Logs(ctx, "analytics-service")
		return err == nil && hasCorrelatedRedelivery(logs, id), err
	}); err != nil {
		return "", fmt.Errorf("wait for correlated I2 redelivery: %w", err)
	}
	if err := waitHistoryID(ctx, l.api, l.state.accountA, id); err != nil {
		return "", err
	}
	if err := waitHistoryID(ctx, l.api, l.state.accountB, id); err != nil {
		return "", err
	}
	a, err := l.api.History(ctx, l.state.accountA)
	if err != nil {
		return "", err
	}
	b, err := l.api.History(ctx, l.state.accountB)
	if err != nil {
		return "", err
	}
	if err = verifyRecoveryTransferEvidence(l.state, a, b); err != nil {
		return "", err
	}
	if err = l.verifyAnalyticsTransferProjections(ctx, id); err != nil {
		return "", err
	}
	accountA, err := l.api.Account(ctx, l.state.accountA)
	if err != nil {
		return "", err
	}
	accountB, err := l.api.Account(ctx, l.state.accountB)
	if err != nil {
		return "", err
	}
	if !sameAmount(accountA.Balance.Value, "0.00") || !sameAmount(accountB.Balance.Value, "100.00") {
		return "", fmt.Errorf("I2 recovered balances A=%s B=%s, want 0.00/100.00", accountA.Balance.Value, accountB.Balance.Value)
	}
	return fmt.Sprintf("Analytics подтвердил повторную доставку %s. В истории А одно списание, в истории Б одно зачисление.", id), nil
}

func verifyRecoveryTransferEvidence(state demoState, historyA, historyB []Operation) error {
	if state.topupID == "" || state.operationIDs[0] == "" {
		return errors.New("I2 top-up and transfer operation IDs are required")
	}
	wantA := []Operation{
		{ID: state.topupID, Type: "Topup", Direction: "CREDIT", Amount: Amount{"100.00", "RUB"}},
		{ID: state.operationIDs[0], SenderID: state.accountA, RecipientID: state.accountB, Type: "Transfer", Direction: "DEBIT", Amount: Amount{"100.00", "RUB"}},
	}
	wantB := []Operation{{ID: state.operationIDs[0], SenderID: state.accountA, RecipientID: state.accountB, Type: "Transfer", Direction: "CREDIT", Amount: Amount{"100.00", "RUB"}}}
	if err := verifyHistory(historyA, wantA); err != nil {
		return fmt.Errorf("I2 sender history: %w", err)
	}
	if err := verifyHistory(historyB, wantB); err != nil {
		return fmt.Errorf("I2 recipient history: %w", err)
	}
	return nil
}

func (l *consoleLab) verifyAnalyticsTransferProjections(ctx context.Context, operationID string) error {
	for _, value := range []string{operationID, l.state.accountA, l.state.accountB} {
		if value == "" || strings.ContainsAny(value, "'\\\n\r") {
			return errors.New("invalid Analytics transfer identity")
		}
	}
	query := fmt.Sprintf("SELECT countIf(account_id='%s'), countIf(account_id='%s') FROM operation_events FINAL WHERE operation_id='%s'", l.state.accountA, l.state.accountB, operationID)
	// clickhouse-client reads CLICKHOUSE_PASSWORD from the container environment.
	const readProjections = `exec clickhouse-client --user "$CLICKHOUSE_USER" --database "$CLICKHOUSE_DB" --query "$1"`
	out, err := l.c.run(ctx, "exec", "-T", "clickhouse", "sh", "-c", readProjections, "sh", query)
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(out)) != "1\t1" {
		return fmt.Errorf("Analytics projections for operation %s are %q, want one for each account", operationID, strings.TrimSpace(string(out)))
	}
	return nil
}
