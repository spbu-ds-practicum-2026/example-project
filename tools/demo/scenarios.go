package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

func scenarioOne(ctx context.Context, api *API, s *demoState) error {
	before, err := api.Account(ctx, s.accountA)
	if err != nil {
		return err
	}
	if !sameAmount(before.Balance.Value, "1000.00") {
		return fmt.Errorf("before T1 sender balance=%s, want 1000.00", before.Balance.Value)
	}
	proxy, err := StartDropResponseProxy(fmt.Sprintf("127.0.0.1:%d", apiPort(api)), s.transferIDs[0], 1500*time.Millisecond)
	if err != nil {
		return err
	}
	defer proxy.Close()
	client := NewAPI(proxy.URL())
	client.Client = &http.Client{Timeout: 350 * time.Millisecond, Transport: &http.Transport{DisableKeepAlives: true}}
	_, firstErr := client.Transfer(ctx, s.accountA, s.accountB, s.transferIDs[0])
	if firstErr == nil {
		return fmt.Errorf("T1 response was not lost")
	}
	if err = proxy.WaitDropped(3 * time.Second); err != nil {
		return err
	}
	committedOperationID := proxy.OperationID()
	if committedOperationID == "" {
		return fmt.Errorf("T1 proxy dropped successful response without capturing its operationId")
	}
	if !strings.Contains(strings.ToLower(firstErr.Error()), "timeout") && !strings.Contains(strings.ToLower(firstErr.Error()), "deadline") {
		return fmt.Errorf("T1 client did not time out: %w", firstErr)
	}
	op, err := api.Transfer(ctx, s.accountA, s.accountB, s.transferIDs[0])
	if err != nil {
		return err
	}
	if op != committedOperationID {
		return fmt.Errorf("T1 retry operationId=%s, committed response operationId=%s", op, committedOperationID)
	}
	s.operationIDs[0] = op
	if err = waitAccount(ctx, api, s.accountA, "900.00"); err != nil {
		return err
	}
	if err = waitAccount(ctx, api, s.accountB, "100.00"); err != nil {
		return err
	}
	if err = waitHistoryID(ctx, api, s.accountA, op); err != nil {
		return err
	}
	if err = waitHistoryID(ctx, api, s.accountB, op); err != nil {
		return err
	}
	fmt.Printf("[T1] client timeout after commit; repeated transferId returned operation=%s; balances A=900 B=100\n", op)
	return nil
}

func scenarioTwo(ctx context.Context, c Compose, api *API, s *demoState) error {
	started := time.Now()
	if err := c.stream(ctx, "stop", "-t", "0", "rabbitmq"); err != nil {
		return err
	}
	for i := 1; i <= 2; i++ {
		op, err := api.Transfer(ctx, s.accountA, s.accountB, s.transferIDs[i])
		if err != nil {
			return fmt.Errorf("transfer T%d while RabbitMQ is stopped: %w", i+1, err)
		}
		s.operationIDs[i] = op
	}
	if err := assertBalance(ctx, api, s.accountA, "700.00"); err != nil {
		return err
	}
	if err := assertBalance(ctx, api, s.accountB, "300.00"); err != nil {
		return err
	}
	for _, i := range []int{1, 2} {
		for _, account := range []string{s.accountA, s.accountB} {
			ops, err := api.History(ctx, account)
			if err != nil {
				return err
			}
			if containsOperation(ops, s.operationIDs[i]) {
				return fmt.Errorf("T%d appeared in Analytics while the broker was stopped", i+1)
			}
		}
	}
	query := fmt.Sprintf("SELECT count(*) FROM bank_outbox WHERE payload->>'idempotencyKey' IN ('%s','%s') AND published_at IS NULL", s.transferIDs[1], s.transferIDs[2])
	out, err := c.SQL(ctx, "shard-a-router", query)
	if err != nil {
		return err
	}
	if out != "2" {
		return fmt.Errorf("outbox has %s pending T2/T3 records; want 2", out)
	}
	if err = c.stream(ctx, "start", "rabbitmq"); err != nil {
		return err
	}
	if err = waitOutboxPublished(ctx, c, s.transferIDs[1:3]); err != nil {
		return err
	}
	if err = waitAnalyticsFailpoint(ctx, c, s.operationIDs[1]); err != nil {
		return err
	}
	if err = c.waitContainerStatus(ctx, "analytics-service", "exited", 10*time.Second); err != nil {
		return fmt.Errorf("analytics did not stop after durable insert before ACK: %w", err)
	}
	if err = c.stream(ctx, "restart", "analytics-service"); err != nil {
		return err
	}
	for i := 1; i <= 2; i++ {
		for _, account := range []string{s.accountA, s.accountB} {
			if err = waitHistoryID(ctx, api, account, s.operationIDs[i]); err != nil {
				return fmt.Errorf("wait history T%d account %s: %w", i+1, account, err)
			}
		}
	}
	if err = poll(ctx, 10*time.Second, 200*time.Millisecond, func() (bool, error) {
		logs, err := c.Logs(ctx, "analytics-service")
		return hasCorrelatedRedelivery(logs, s.operationIDs[1]), err
	}); err != nil {
		return fmt.Errorf("wait for ACK of redelivered T2 operation %s: %w", s.operationIDs[1], err)
	}
	fmt.Printf("[T2/T3] broker outage held two outbox events for %.1fs; Analytics replayed T2 once and converged\n", time.Since(started).Seconds())
	return nil
}

func hasCorrelatedRedelivery(logs, operationID string) bool {
	for _, line := range strings.Split(logs, "\n") {
		if strings.Contains(line, "ACK operationId="+operationID+" ") && strings.Contains(line, "redelivered=true") {
			return true
		}
	}
	return false
}

func scenarioThree(ctx context.Context, c Compose, api *API, s *demoState) error {
	old, err := currentPrimary(ctx, c, "shard-a")
	if err != nil {
		return err
	}
	started := time.Now()
	if err = c.stream(ctx, "stop", "-t", "0", old); err != nil {
		return err
	}
	var op string
	var succeededAt time.Time
	failures := 0
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		attemptCtx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
		var status int
		var requestErr error
		op, status, requestErr = api.TransferAttempt(attemptCtx, s.accountA, s.accountB, s.transferIDs[3])
		cancel()
		if status >= 200 && status < 300 && requestErr == nil {
			succeededAt = time.Now()
			break
		}
		failures++
		if status != 0 && status < 500 && status != http.StatusTooManyRequests {
			return fmt.Errorf("T4 returned non-retryable status %d: %w", status, requestErr)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	if op == "" {
		return fmt.Errorf("T4 did not succeed after failover; attempted %d times", failures)
	}
	s.operationIDs[3] = op
	if err = c.stream(ctx, "start", old); err != nil {
		return err
	}
	newLeader, err := waitPrimaryDifferent(ctx, c, "shard-a", old, 20*time.Second)
	if err != nil {
		return err
	}
	if err = waitMemberStreaming(ctx, c, "shard-a", old, 30*time.Second); err != nil {
		return err
	}
	if err = waitExactlyOnePrimary(ctx, c, "shard-a", 20*time.Second); err != nil {
		return err
	}
	rejoinDuration := time.Since(started)
	if err = assertOldPrimaryFenced(ctx, c, old, s.accountA); err != nil {
		return err
	}
	if err = waitAccount(ctx, api, s.accountA, "600.00"); err != nil {
		return err
	}
	if err = waitAccount(ctx, api, s.accountB, "400.00"); err != nil {
		return err
	}
	if err = waitHistoryID(ctx, api, s.accountA, op); err != nil {
		return err
	}
	if err = waitHistoryID(ctx, api, s.accountB, op); err != nil {
		return err
	}
	fmt.Printf("[T4] stopped leader %s; %d retryable attempts; first success after %.2fs on new leader %s; old member rejoined streaming after %.2fs and is fenced\n", old, failures, succeededAt.Sub(started).Seconds(), newLeader, rejoinDuration.Seconds())
	return nil
}

func scenarioFour(ctx context.Context, c Compose, api *API, s *demoState) error {
	if err := c.stream(ctx, "--profile", "third", "up", "-d", "shard-c-1", "shard-c-2", "shard-c-3", "shard-c-router", "bank-shard-init-third"); err != nil {
		return fmt.Errorf("start shard-c: %w", err)
	}
	if err := poll(ctx, 2*time.Minute, 500*time.Millisecond, func() (bool, error) {
		out, err := c.SQL(ctx, "shard-c-router", "SELECT to_regclass('shard_control') IS NOT NULL")
		return out == "t", err
	}); err != nil {
		return fmt.Errorf("wait shard-c schema: %w", err)
	}
	begin := time.Now()
	type commandResult struct {
		out      []byte
		err      error
		finished time.Time
	}
	done := make(chan commandResult, 1)
	go func() {
		out, err := c.run(ctx, "exec", "-T", "--index", "1", "bank-service", "wallet-shardctl", "rebalance", "--add", "shard-c", "--pause-after-started=3s")
		done <- commandResult{out, err, time.Now()}
	}()
	if err := poll(ctx, 15*time.Second, 30*time.Millisecond, func() (bool, error) {
		phase, err := c.SQL(ctx, "shard-a-router", fmt.Sprintf("SELECT phase FROM shard_moves WHERE account_id='%s'", s.accountB))
		return phase == "STARTED", err
	}); err != nil {
		return fmt.Errorf("rebalance never exposed B's STARTED checkpoint: %w", err)
	}
	sentAt := time.Now()
	fmt.Printf("[T5] migration started at %s; sending transfer during STARTED at %s\n", begin.UTC().Format(time.RFC3339Nano), sentAt.UTC().Format(time.RFC3339Nano))
	firstID, status, moveErr := api.TransferAttempt(ctx, s.accountA, s.accountB, s.transferIDs[4])
	if moveErr == nil && status >= 200 && status < 300 {
		fmt.Printf("[T5] transfer succeeded during B move checkpoint (HTTP %d) after %.2fs\n", status, time.Since(begin).Seconds())
	} else if status == 0 || status >= 500 || status == http.StatusTooManyRequests {
		fmt.Printf("[T5] transfer got transient HTTP %d during B move checkpoint after %.2fs; will retry after migration\n", status, time.Since(begin).Seconds())
	} else {
		return fmt.Errorf("T5 during account move was rejected permanently with HTTP %d: %w", status, moveErr)
	}
	var result commandResult
	select {
	case result = <-done:
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(90 * time.Second):
		return fmt.Errorf("rebalance CLI did not finish")
	}
	if result.err != nil {
		return fmt.Errorf("rebalance CLI: %w: %s", result.err, result.out)
	}
	if !sentAt.Before(result.finished) {
		return fmt.Errorf("T5 was sent after the rebalance completed")
	}
	op := ""
	var err error
	if moveErr == nil && status >= 200 && status < 300 {
		op, err = api.Transfer(ctx, s.accountA, s.accountB, s.transferIDs[4])
	} else {
		op, err = retryTransfer(ctx, api, s.accountA, s.accountB, s.transferIDs[4], 30*time.Second)
	}
	if err != nil {
		return err
	}
	if firstID != "" && op != firstID {
		return fmt.Errorf("T5 retry returned %s, first successful attempt returned %s", op, firstID)
	}
	s.operationIDs[4] = op
	ownerA, err := physicalOwner(ctx, c, s.accountA, []string{"shard-a-router", "shard-b-router", "shard-c-router"})
	if err != nil {
		return err
	}
	ownerB, err := physicalOwner(ctx, c, s.accountB, []string{"shard-a-router", "shard-b-router", "shard-c-router"})
	if err != nil {
		return err
	}
	if ownerA != "shard-a" || ownerB != "shard-c" {
		return fmt.Errorf("actual post-rebalance placement A=%s B=%s, want shard-a/shard-c", ownerA, ownerB)
	}
	move, err := c.SQL(ctx, "shard-a-router", fmt.Sprintf("SELECT destination_shard||':'||phase FROM shard_moves WHERE account_id='%s'", s.accountB))
	if err != nil {
		return err
	}
	if move != "shard-c:CLEANED" {
		return fmt.Errorf("B move journal=%q, want shard-c:CLEANED", move)
	}
	if err = waitAccount(ctx, api, s.accountA, "500.00"); err != nil {
		return err
	}
	if err = waitAccount(ctx, api, s.accountB, "500.00"); err != nil {
		return err
	}
	if err = waitHistoryID(ctx, api, s.accountA, op); err != nil {
		return err
	}
	if err = waitHistoryID(ctx, api, s.accountB, op); err != nil {
		return err
	}
	fmt.Printf("[T5] rebalance finished at %s in %.2fs; actual placement A=%s B=%s; operation=%s\n", result.finished.UTC().Format(time.RFC3339Nano), result.finished.Sub(begin).Seconds(), ownerA, ownerB, op)
	return nil
}

func verifyFinal(ctx context.Context, c Compose, api *API, provider string, s demoState) error {
	if err := assertBalance(ctx, api, s.accountA, "500.00"); err != nil {
		return err
	}
	if err := assertBalance(ctx, api, s.accountB, "500.00"); err != nil {
		return err
	}
	wantA := []Operation{{ID: s.topupID, Type: "Topup", Direction: "CREDIT", Amount: Amount{Value: "1000.00", CurrencyCode: "RUB"}}}
	wantB := []Operation{}
	for i := 0; i < 5; i++ {
		if s.operationIDs[i] == "" {
			return fmt.Errorf("T%d operation ID is missing", i+1)
		}
		wantA = append(wantA, Operation{ID: s.operationIDs[i], SenderID: s.accountA, RecipientID: s.accountB, Type: "Transfer", Direction: "DEBIT", Amount: Amount{Value: "100.00", CurrencyCode: "RUB"}})
		wantB = append(wantB, Operation{ID: s.operationIDs[i], SenderID: s.accountA, RecipientID: s.accountB, Type: "Transfer", Direction: "CREDIT", Amount: Amount{Value: "100.00", CurrencyCode: "RUB"}})
	}
	for _, tc := range []struct {
		id   string
		want []Operation
	}{{s.accountA, wantA}, {s.accountB, wantB}} {
		ops, err := api.History(ctx, tc.id)
		if err != nil {
			return err
		}
		if err = verifyHistory(ops, tc.want); err != nil {
			return fmt.Errorf("history account %s: %w", tc.id, err)
		}
	}
	card, err := inspectCard(ctx, provider)
	if err != nil {
		return err
	}
	if card.InitialAmount != "1000.00" || card.RemainingAmount != "0.00" || card.ChargeCount != 1 {
		return fmt.Errorf("provider ledger evidence %+v, want one 1000.00 charge and zero balance", card)
	}
	key, err := newUUID()
	if err != nil {
		return err
	}
	status, err := providerCharge(ctx, provider, key, "0.01")
	if err != nil {
		return err
	}
	if status != http.StatusPaymentRequired {
		return fmt.Errorf("provider overspend HTTP %d, want 402", status)
	}
	after, err := inspectCard(ctx, provider)
	if err != nil {
		return err
	}
	if after != card {
		return fmt.Errorf("declined overspend changed card evidence: before=%+v after=%+v", card, after)
	}
	query := fmt.Sprintf(`SELECT COALESCE(json_object_agg(idempotency_key, id), '{}'::json)
		FROM transfers WHERE sender_id='%s' AND recipient_id='%s'
		AND amount_value=100 AND amount_currency_code='RUB' AND status='SUCCESS'`, s.accountA, s.accountB)
	result, err := c.SQL(ctx, "shard-a-router", query)
	if err != nil {
		return err
	}
	var ledger map[string]string
	if err := json.Unmarshal([]byte(result), &ledger); err != nil {
		return fmt.Errorf("decode Bank ledger: %w", err)
	}
	if len(ledger) != len(s.transferIDs) {
		return fmt.Errorf("Bank recorded %d successful transfers for the pair, want five", len(ledger))
	}
	for i, key := range s.transferIDs {
		if ledger[key] != s.operationIDs[i] {
			return fmt.Errorf("T%d with key %s: Bank operation %q, API operation %q", i+1, key, ledger[key], s.operationIDs[i])
		}
	}
	topup, err := c.SQL(ctx, "shard-a-router", fmt.Sprintf(`SELECT id FROM topups
		WHERE account_id='%s' AND amount_value=1000 AND amount_currency_code='RUB'`, s.accountA))
	if err != nil {
		return err
	}
	if topup != s.topupID {
		return fmt.Errorf("Bank recorded top-up %q, API returned %q", topup, s.topupID)
	}
	fmt.Printf("[final] A=500.00 (1 top-up CREDIT, T1–T5 DEBIT); B=500.00 (T1–T5 CREDIT); card 1000.00->0.00, chargeCount=1, overspend=402\n")
	return nil
}

func assertBalance(ctx context.Context, a *API, id, want string) error {
	got, err := a.Account(ctx, id)
	if err != nil {
		return err
	}
	if !sameAmount(got.Balance.Value, want) {
		return fmt.Errorf("account %s balance=%s, want %s", id, got.Balance.Value, want)
	}
	return nil
}
func containsOperation(ops []Operation, id string) bool {
	for _, op := range ops {
		if op.ID == id {
			return true
		}
	}
	return false
}
func apiPort(a *API) int {
	u, _ := url.Parse(a.BaseURL)
	var p int
	_, _ = fmt.Sscanf(u.Port(), "%d", &p)
	return p
}
func waitOutboxPublished(ctx context.Context, c Compose, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	list := make([]string, 0, len(keys))
	for _, key := range keys {
		list = append(list, "'"+key+"'")
	}
	query := fmt.Sprintf("SELECT count(*) FROM bank_outbox WHERE payload->>'idempotencyKey' IN (%s) AND published_at IS NOT NULL", strings.Join(list, ","))
	return poll(ctx, 60*time.Second, 250*time.Millisecond, func() (bool, error) {
		out, err := c.SQL(ctx, "shard-a-router", query)
		return out == fmt.Sprint(len(keys)), err
	})
}
func waitAnalyticsFailpoint(ctx context.Context, c Compose, operationID string) error {
	return poll(ctx, 45*time.Second, 100*time.Millisecond, func() (bool, error) {
		logs, err := c.Logs(ctx, "analytics-service")
		return strings.Contains(logs, "Demo failpoint fired for operation "+operationID+" "), err
	})
}
func retryTransfer(ctx context.Context, a *API, sender, recipient, key string, timeout time.Duration) (string, error) {
	deadline := time.Now().Add(timeout)
	attempts := 0
	for time.Now().Before(deadline) {
		attempts++
		attemptCtx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
		id, status, err := a.TransferAttempt(attemptCtx, sender, recipient, key)
		cancel()
		if err == nil && status >= 200 && status < 300 {
			return id, nil
		}
		if status != 0 && status < 500 && status != http.StatusTooManyRequests {
			return "", fmt.Errorf("transfer key %s permanently rejected with HTTP %d after %d attempts: %w", key, status, attempts, err)
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	return "", fmt.Errorf("transfer key %s did not succeed after %d attempts in %s", key, attempts, timeout)
}

func currentPrimary(ctx context.Context, c Compose, shard string) (string, error) {
	members, err := c.PatroniCluster(ctx, shard)
	if err != nil {
		return "", err
	}
	for _, member := range members {
		if member.Role == "leader" && member.State == "running" {
			return member.Name, nil
		}
	}
	return "", fmt.Errorf("no Patroni leader found for %s", shard)
}
func waitPrimaryDifferent(ctx context.Context, c Compose, shard, old string, timeout time.Duration) (string, error) {
	var leader string
	err := poll(ctx, timeout, 250*time.Millisecond, func() (bool, error) {
		p, e := currentPrimary(ctx, c, shard)
		if e != nil {
			return false, e
		}
		if p == old {
			return false, nil
		}
		leader = p
		return true, nil
	})
	return leader, err
}
func waitExactlyOnePrimary(ctx context.Context, c Compose, shard string, timeout time.Duration) error {
	return poll(ctx, timeout, 250*time.Millisecond, func() (bool, error) {
		members, err := c.PatroniCluster(ctx, shard)
		if err != nil {
			return false, err
		}
		n := 0
		for _, member := range members {
			if member.Role == "leader" && member.State == "running" {
				n++
			}
		}
		return n == 1, nil
	})
}

func waitMemberStreaming(ctx context.Context, c Compose, shard, name string, timeout time.Duration) error {
	return poll(ctx, timeout, 250*time.Millisecond, func() (bool, error) {
		members, err := c.PatroniCluster(ctx, shard)
		if err != nil {
			return false, err
		}
		for _, member := range members {
			if member.Name == name {
				return member.State == "streaming" && member.Role != "leader", nil
			}
		}
		return false, nil
	})
}
func assertOldPrimaryFenced(ctx context.Context, c Compose, service, account string) error {
	_, err := c.run(ctx, "exec", "-T", "-u", "postgres", service, "psql", "-h", "/var/run/postgresql", "-U", "postgres", "-d", "bank_db", "-v", "ON_ERROR_STOP=1", "-c", fmt.Sprintf("UPDATE accounts SET balance_value=balance_value WHERE id='%s'", account))
	if err == nil {
		return fmt.Errorf("old primary %s accepted a direct write after rejoining", service)
	}
	text := strings.ToLower(err.Error())
	if !strings.Contains(text, "read-only") && !strings.Contains(text, "cannot execute update") {
		return fmt.Errorf("old primary write failed for an unexpected reason: %w", err)
	}
	return nil
}
func providerCharge(ctx context.Context, base, key, amount string) (int, error) {
	body := map[string]any{"paymentToken": "tok_test_4242", "amount": amount, "currencyCode": "RUB", "idempotencyKey": key}
	raw, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/charges", strings.NewReader(string(raw)))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
	if err != nil {
		return 0, err
	}
	resp.Body.Close()
	return resp.StatusCode, nil
}
