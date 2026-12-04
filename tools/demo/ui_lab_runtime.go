package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"time"
)

// consoleLab owns one isolated Compose project and the immutable identities used
// throughout its lifetime. Calls that mutate state are serialized by the UI.
type consoleLab struct {
	c        Compose
	api      *API
	state    demoState
	provider string
	apiPort  int
	topupKey string
	life     context.Context
	shards   consoleShards
	mode     string
	mu       sync.Mutex
	owned    bool
	prepared bool
	closed   bool
	proxy    *DropResponseProxy
}

func newConsoleLab(life context.Context, s settings, mode string) (*consoleLab, error) {
	mode = strings.ToUpper(strings.TrimSpace(mode))
	switch mode {
	case "FULL", "T1", "T2", "T3", "T4", "T5", "E2E2", "I1", "I2", "I3", "I4":
	default:
		return nil, fmt.Errorf("unknown demo mode %q", mode)
	}
	if s.project == "" {
		return nil, fmt.Errorf("demo project name is required")
	}
	if strings.ContainsAny(s.project, " _/\\") {
		return nil, fmt.Errorf("invalid Compose project name %q", s.project)
	}
	state, err := newDemoState()
	if err != nil {
		return nil, err
	}
	if mode == "I3" || mode == "I4" {
		if err := configureBankCase(&state, mode); err != nil {
			return nil, err
		}
	}
	topupKey, err := newUUID()
	if err != nil {
		return nil, err
	}
	c := Compose{Root: s.root, Project: s.project, Env: []string{
		fmt.Sprintf("WALLET_PORT=%d", s.gatewayPort),
		fmt.Sprintf("WALLET_PROVIDER_PORT=%d", s.providerPort),
	}}
	if mode == "FULL" || mode == "T3" {
		c.Env = append(c.Env, fmt.Sprintf("ANALYTICS_STOP_AFTER_INSERT_EVENT_ID=%s", state.transferIDs[1]))
	}
	if mode == "I2" {
		c.Env = append(c.Env, fmt.Sprintf("ANALYTICS_STOP_AFTER_INSERT_EVENT_ID=%s", state.transferIDs[0]))
	}
	api := NewAPI(fmt.Sprintf("http://127.0.0.1:%d", s.gatewayPort))
	return &consoleLab{c: c, api: api, state: state, provider: fmt.Sprintf("http://127.0.0.1:%d", s.providerPort), apiPort: s.gatewayPort, topupKey: topupKey, life: life, mode: mode}, nil
}

// Prepare resets only resources previously claimed by this lab instance. This
// makes a failed preparation safely retryable with the same IDs and empty data.
func (l *consoleLab) Prepare(ctx context.Context, report func(string)) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return fmt.Errorf("demo lab is closed")
	}
	if l.prepared {
		return nil
	}
	if l.owned {
		if err := l.removeOwned(ctx); err != nil {
			return fmt.Errorf("reset failed preparation: %w", err)
		}
	}
	progress := func(s string) {
		if report != nil {
			report(s)
		}
	}
	if err := l.c.AssertUnused(ctx); err != nil {
		return err
	}
	// Claim ownership before `up`: Compose can create some resources and then
	// fail, and Close must still remove precisely this project.
	l.owned = true
	progress("Запускаем сервисы кошелька в отдельном проекте Docker Compose…")
	if err := l.c.stream(ctx, "up", "-d", "--build"); err != nil {
		return fmt.Errorf("ошибка запуска стенда кошелька: %w", err)
	}
	if err := waitHealth(ctx, l.api, l.provider); err != nil {
		return err
	}
	if err := l.prepareAccounts(ctx, progress); err != nil {
		return err
	}
	l.prepared = true
	progress("Проверены исходные балансы, история и состояние сервисов.")
	return nil
}

func (l *consoleLab) prepareAccounts(ctx context.Context, progress func(string)) error {
	if l.mode == "I3" || l.mode == "I4" {
		return l.prepareBankCase(ctx)
	}
	if err := seedAccounts(ctx, l.c, l.state); err != nil {
		return err
	}
	if err := verifyInitialPlacement(ctx, l.c, l.api, &l.state); err != nil {
		return err
	}
	if l.mode == "I1" || l.mode == "I2" {
		return l.prepareRecoveryCase(ctx)
	}
	if l.mode != "FULL" && l.mode != "T1" {
		progress("Выполняется пополнение и проверяется одно списание с карты")
		if err := l.topUpNormally(ctx); err != nil {
			return fmt.Errorf("подготовка пополнения: %w", err)
		}
	} else {
		card, err := inspectCard(ctx, l.provider)
		if err != nil {
			return err
		}
		if card.InitialAmount != "1000.00" || card.RemainingAmount != "1000.00" || card.ChargeCount != 0 {
			return fmt.Errorf("исходное состояние карты %+v, ожидается 1 000 ₽ и ноль списаний", card)
		}
	}
	return l.prepareEntry(ctx, progress)
}

func (l *consoleLab) prepareEntry(ctx context.Context, progress func(string)) error {
	if l.mode == "T1" || l.mode == "FULL" {
		return l.verifyBaseline(ctx, "0.00", "0.00", 0, 0)
	}
	progress("Проводим предыдущие переводы через Gateway и сверяем обе истории…")
	if err := l.sendTransfer(ctx, 0, "900.00", "100.00"); err != nil {
		return fmt.Errorf("подготовка истории T1: %w", err)
	}
	if l.mode == "T2" || l.mode == "E2E2" {
		return l.verifyBaseline(ctx, "900.00", "100.00", 2, 1)
	}
	if l.mode == "T3" {
		if err := l.c.stream(ctx, "stop", "-t", "0", "rabbitmq"); err != nil {
			return err
		}
		if err := l.sendPendingTransfer(ctx, 1, "800.00", "200.00"); err != nil {
			return fmt.Errorf("подготовка T2: %w", err)
		}
		if err := l.verifyPending(ctx, 1); err != nil {
			return err
		}
		return l.verifyBaseline(ctx, "800.00", "200.00", 2, 1)
	}
	if err := l.sendTransfer(ctx, 1, "800.00", "200.00"); err != nil {
		return fmt.Errorf("подготовка T2: %w", err)
	}
	if err := l.sendTransfer(ctx, 2, "700.00", "300.00"); err != nil {
		return fmt.Errorf("подготовка T3: %w", err)
	}
	if err := l.verifyConverged(ctx, 1, 2); err != nil {
		return err
	}
	if err := l.prepareFailoverAndReshardBaseline(ctx); err != nil {
		return err
	}
	if l.mode == "T5" {
		if err := l.sendTransfer(ctx, 3, "600.00", "400.00"); err != nil {
			return fmt.Errorf("подготовка истории T4: %w", err)
		}
		return l.verifyBaseline(ctx, "600.00", "400.00", 5, 4)
	}
	return nil
}

func (l *consoleLab) verifyBaseline(ctx context.Context, a, b string, historyA, historyB int) error {
	accountA, err := l.api.Account(ctx, l.state.accountA)
	if err != nil {
		return err
	}
	accountB, err := l.api.Account(ctx, l.state.accountB)
	if err != nil {
		return err
	}
	historyAActual, err := l.api.History(ctx, l.state.accountA)
	if err != nil {
		return err
	}
	historyBActual, err := l.api.History(ctx, l.state.accountB)
	if err != nil {
		return err
	}
	return checkConsoleBaseline(l.state, accountA.Balance.Value, accountB.Balance.Value, historyAActual, historyBActual, a, b, historyA, historyB)
}

func checkConsoleBaseline(state demoState, actualA, actualB string, historyAActual, historyBActual []Operation, expectedA, expectedB string, historyA, historyB int) error {
	if !sameAmount(actualA, expectedA) {
		return fmt.Errorf("account A balance is %s, want %s", actualA, expectedA)
	}
	if !sameAmount(actualB, expectedB) {
		return fmt.Errorf("account B balance is %s, want %s", actualB, expectedB)
	}
	var wantA, wantB []Operation
	if state.topupID != "" {
		wantA = append(wantA, Operation{ID: state.topupID, Type: "Topup", Direction: "CREDIT", Amount: Amount{"1000.00", "RUB"}})
	}
	for i := 0; i < historyB; i++ {
		id := state.operationIDs[i]
		if id == "" {
			return fmt.Errorf("неизвестен ID операции T%d", i+1)
		}
		op := Operation{ID: id, SenderID: state.accountA, RecipientID: state.accountB, Type: "Transfer", Direction: "DEBIT", Amount: Amount{"100.00", "RUB"}}
		wantA = append(wantA, op)
		op.Direction = "CREDIT"
		wantB = append(wantB, op)
	}
	if len(wantA) != historyA {
		return fmt.Errorf("ожидалось %d записей в истории счёта А", historyA)
	}
	if err := verifyHistory(historyAActual, wantA); err != nil {
		return fmt.Errorf("история счёта А: %w", err)
	}
	if err := verifyHistory(historyBActual, wantB); err != nil {
		return fmt.Errorf("история счёта Б: %w", err)
	}
	return nil
}

func (l *consoleLab) verifyPending(ctx context.Context, indexes ...int) error {
	for _, i := range indexes {
		if l.state.operationIDs[i] == "" {
			return fmt.Errorf("T%d operation ID is missing", i+1)
		}
		query := fmt.Sprintf("SELECT count(*) FROM bank_outbox WHERE payload->>'idempotencyKey'='%s' AND published_at IS NULL", l.state.transferIDs[i])
		out, err := l.c.SQL(ctx, "shard-a-router", query)
		if err != nil {
			return err
		}
		if out != "1" {
			return fmt.Errorf("T%d has %s unpublished outbox rows, want 1", i+1, out)
		}
		for _, account := range []string{l.state.accountA, l.state.accountB} {
			ops, err := l.api.History(ctx, account)
			if err != nil {
				return err
			}
			if containsOperation(ops, l.state.operationIDs[i]) {
				return fmt.Errorf("T%d is visible in Analytics while RabbitMQ is stopped", i+1)
			}
		}
	}
	return nil
}

func (l *consoleLab) sendTransfer(ctx context.Context, index int, a, b string) error {
	if err := l.ensureTransferResult(ctx, index, a, b); err != nil {
		return err
	}
	return l.verifyBalancesAndHistories(ctx, index+1, a, b)
}

func (l *consoleLab) sendPendingTransfer(ctx context.Context, index int, a, b string) error {
	if err := l.ensureTransferResult(ctx, index, a, b); err != nil {
		return err
	}
	if err := waitAccount(ctx, l.api, l.state.accountA, a); err != nil {
		return err
	}
	return waitAccount(ctx, l.api, l.state.accountB, b)
}

func (l *consoleLab) topUpNormally(ctx context.Context) error {
	if l.state.topupID != "" {
		return nil
	}
	if _, err := l.c.run(ctx, "exec", "-T", "payment-provider", "touch", "/tmp/wallet-demo-provider.release"); err != nil {
		return err
	}
	id, err := l.api.TopUp(ctx, l.state.accountA, l.topupKey, "1000.00")
	if err != nil {
		return err
	}
	if id == "" {
		return fmt.Errorf("top-up returned an empty operation ID")
	}
	if err := waitAccount(ctx, l.api, l.state.accountA, "1000.00"); err != nil {
		return err
	}
	if err := waitHistoryID(ctx, l.api, l.state.accountA, id); err != nil {
		return err
	}
	card, err := inspectCard(ctx, l.provider)
	if err != nil {
		return err
	}
	if card.InitialAmount != "1000.00" || card.RemainingAmount != "0.00" || card.ChargeCount != 1 {
		return fmt.Errorf("card evidence %+v, want one 1000.00 charge", card)
	}
	l.state.topupID = id
	return nil
}

func (l *consoleLab) ensureTransferResult(ctx context.Context, i int, afterA, afterB string) error {
	ba, err := l.api.Account(ctx, l.state.accountA)
	if err != nil {
		return err
	}
	bb, err := l.api.Account(ctx, l.state.accountB)
	if err != nil {
		return err
	}
	if sameAmount(ba.Balance.Value, afterA) && sameAmount(bb.Balance.Value, afterB) {
		id, err := l.findTransferID(ctx, i)
		if err != nil {
			return err
		}
		l.state.operationIDs[i] = id
		return nil
	}
	wantBeforeA, wantBeforeB := fmt.Sprintf("%d.00", 1000-(i*100)), fmt.Sprintf("%d.00", i*100)
	if !sameAmount(ba.Balance.Value, wantBeforeA) || !sameAmount(bb.Balance.Value, wantBeforeB) {
		return fmt.Errorf("T%d balances are %s/%s; expected %s/%s before action", i+1, ba.Balance.Value, bb.Balance.Value, wantBeforeA, wantBeforeB)
	}
	id, err := l.api.Transfer(ctx, l.state.accountA, l.state.accountB, l.state.transferIDs[i])
	if err != nil {
		return err
	}
	l.state.operationIDs[i] = id
	return nil
}

func (l *consoleLab) findTransferID(ctx context.Context, i int) (string, error) {
	query := fmt.Sprintf("SELECT transfer_id FROM bank_outbox WHERE payload->>'idempotencyKey'='%s' ORDER BY created_at LIMIT 1", l.state.transferIDs[i])
	out, err := l.c.SQL(ctx, "shard-a-router", query)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(out) == "" {
		return "", fmt.Errorf("T%d balance is complete but its operation is absent from outbox", i+1)
	}
	return strings.TrimSpace(out), nil
}

func (l *consoleLab) verifyBalancesAndHistories(ctx context.Context, count int, a, b string) error {
	if err := assertBalance(ctx, l.api, l.state.accountA, a); err != nil {
		return err
	}
	if err := assertBalance(ctx, l.api, l.state.accountB, b); err != nil {
		return err
	}
	for i := 0; i < count; i++ {
		if err := waitHistoryID(ctx, l.api, l.state.accountA, l.state.operationIDs[i]); err != nil {
			return err
		}
		if err := waitHistoryID(ctx, l.api, l.state.accountB, l.state.operationIDs[i]); err != nil {
			return err
		}
	}
	return nil
}

func (l *consoleLab) verifyConverged(ctx context.Context, indexes ...int) error {
	for _, i := range indexes {
		for _, account := range []string{l.state.accountA, l.state.accountB} {
			if err := waitHistoryID(ctx, l.api, account, l.state.operationIDs[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (l *consoleLab) prepareFailoverAndReshardBaseline(ctx context.Context) error {
	// These are prerequisites for T4/T5; the interactive failure actions are
	// kept for the shard controller to run on demand after preparation.
	if err := l.verifyBaseline(ctx, "700.00", "300.00", 4, 3); err != nil {
		return err
	}
	for _, shard := range []string{"shard-a", "shard-b"} {
		err := poll(ctx, 30*time.Second, 400*time.Millisecond, func() (bool, error) {
			members, err := l.c.PatroniCluster(ctx, shard)
			roles := shardEvidence(members)
			return roles.Primary != "" && len(roles.Synchronous) > 0, err
		})
		if err != nil {
			return fmt.Errorf("проверка мастера и синхронной реплики %s: %w", shard, err)
		}
	}
	return nil
}

func (l *consoleLab) Step(ctx context.Context, id string) (string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || !l.prepared {
		return "", fmt.Errorf("demo lab is not prepared")
	}
	switch l.mode {
	case "I1", "I2":
		return l.recoveryCaseStep(ctx, id)
	case "I3", "I4":
		return l.bankCaseStep(ctx, id)
	}
	switch id {
	case "restore-broker":
		if err := l.c.stream(ctx, "start", "rabbitmq"); err != nil {
			return "", err
		}
		if err := waitOutboxPublished(ctx, l.c, l.state.transferIDs[1:3]); err != nil {
			return "", err
		}
		if err := l.verifyConverged(ctx, 1, 2); err != nil {
			return "", err
		}
		if err := l.verifyBaseline(ctx, "700.00", "300.00", 4, 3); err != nil {
			return "", err
		}
		return "После восстановления RabbitMQ оба события опубликованы. T2 и T3 видны ровно по одному разу в каждой истории. Балансы А и Б — 700 ₽ и 300 ₽.", nil
	case "topup":
		if l.state.topupID == "" {
			if err := runAdapterRecoveryWithKey(ctx, l.c, l.api, l.provider, &l.state, l.topupKey); err != nil {
				return "", err
			}
		}
		if err := waitHistoryID(ctx, l.api, l.state.accountA, l.state.topupID); err != nil {
			return "", err
		}
		return fmt.Sprintf("После восстановления адаптера на карте одно списание. На счёте А 1 000 ₽. Операция %s.", l.state.topupID), nil
	case "lose-t1":
		if l.mode != "T1" && l.mode != "FULL" {
			return "", fmt.Errorf("T1 is not active in mode %s", l.mode)
		}
		if l.proxy != nil && l.proxy.Dropped() {
			return fmt.Sprintf("Bank зафиксировал T1 (%s), ответ клиенту потерян.", l.proxy.OperationID()), nil
		}
		if l.proxy != nil {
			_ = l.proxy.Close()
		}
		p, err := StartDropResponseProxy(fmt.Sprintf("127.0.0.1:%d", l.apiPort), l.state.transferIDs[0], 1500*time.Millisecond)
		if err != nil {
			return "", err
		}
		l.proxy = p
		client := NewAPI(p.URL())
		client.Client = &http.Client{Timeout: 350 * time.Millisecond, Transport: &http.Transport{DisableKeepAlives: true}}
		_, err = client.Transfer(ctx, l.state.accountA, l.state.accountB, l.state.transferIDs[0])
		if !errors.Is(err, context.DeadlineExceeded) {
			return "", fmt.Errorf("ожидался таймаут T1, результат запроса: %v", err)
		}
		if err := p.WaitDropped(3 * time.Second); err != nil {
			return "", err
		}
		if p.OperationID() == "" {
			return "", fmt.Errorf("lost response did not contain committed operation ID")
		}
		return fmt.Sprintf("T1 зафиксирован; ответ потерян, клиент получил таймаут. ID операции: %s", p.OperationID()), nil
	case "retry-t1":
		if l.mode != "T1" && l.mode != "FULL" {
			return "", fmt.Errorf("T1 is not active in mode %s", l.mode)
		}
		if l.proxy == nil || !l.proxy.Dropped() {
			return "", fmt.Errorf("lose the committed T1 response first")
		}
		op, err := l.api.Transfer(ctx, l.state.accountA, l.state.accountB, l.state.transferIDs[0])
		if err != nil {
			return "", err
		}
		if op != l.proxy.OperationID() {
			return "", fmt.Errorf("retry operation ID differs from committed operation")
		}
		l.state.operationIDs[0] = op
		if err = l.verifyBalancesAndHistories(ctx, 1, "900.00", "100.00"); err != nil {
			return "", err
		}
		return fmt.Sprintf("Повтор вернул ту же операцию %s. У А 900 ₽, у Б 100 ₽.", op), nil
	case "stop-broker":
		if l.mode != "T2" && l.mode != "FULL" && l.mode != "E2E2" {
			return "", fmt.Errorf("broker-stop action is only available in T2")
		}
		return "RabbitMQ остановлен. Счета доступны через Gateway.", l.c.stream(ctx, "stop", "-t", "0", "rabbitmq")
	case "send-t2":
		if l.mode != "T2" && l.mode != "FULL" && l.mode != "E2E2" {
			return "", fmt.Errorf("T2 is not active in mode %s", l.mode)
		}
		if err := l.sendPendingTransfer(ctx, 1, "800.00", "200.00"); err != nil {
			return "", err
		}
		if err := l.verifyPending(ctx, 1); err != nil {
			return "", err
		}
		return "Bank провёл T2. У А 800 ₽, у Б 200 ₽. Событие T2 ожидает публикации в outbox.", nil
	case "send-t3":
		if l.mode != "T3" && l.mode != "FULL" && l.mode != "E2E2" {
			return "", fmt.Errorf("T3 is not active in mode %s", l.mode)
		}
		if err := l.sendPendingTransfer(ctx, 2, "700.00", "300.00"); err != nil {
			return "", err
		}
		if err := l.verifyPending(ctx, 1, 2); err != nil {
			return "", err
		}
		return "Bank провёл T3. У А 700 ₽, у Б 300 ₽. В outbox ожидают T2 и T3.", nil
	case "start-broker":
		if l.mode != "T3" && l.mode != "FULL" {
			return "", fmt.Errorf("broker recovery action is only available in T3")
		}
		if err := l.c.stream(ctx, "start", "rabbitmq"); err != nil {
			return "", err
		}
		if err := waitOutboxPublished(ctx, l.c, l.state.transferIDs[1:3]); err != nil {
			return "", err
		}
		if err := waitAnalyticsFailpoint(ctx, l.c, l.state.operationIDs[1]); err != nil {
			return "", err
		}
		if err := l.c.waitContainerStatus(ctx, "analytics-service", "exited", 10*time.Second); err != nil {
			return "", err
		}
		return "RabbitMQ подтвердил публикацию T2 и T3. Analytics записал T2 в ClickHouse и остановился до ACK.", nil
	case "start-analytics":
		if l.mode != "T3" && l.mode != "FULL" {
			return "", fmt.Errorf("Analytics recovery action is only available in T3")
		}
		if err := l.c.stream(ctx, "restart", "analytics-service"); err != nil {
			return "", err
		}
		if err := l.verifyConverged(ctx, 1, 2); err != nil {
			return "", err
		}
		if err := poll(ctx, 10*time.Second, 200*time.Millisecond, func() (bool, error) {
			logs, e := l.c.Logs(ctx, "analytics-service")
			return e == nil && hasCorrelatedRedelivery(logs, l.state.operationIDs[1]), e
		}); err != nil {
			return "", err
		}
		if err := l.verifyBaseline(ctx, "700.00", "300.00", 4, 3); err != nil {
			return "", err
		}
		return "Analytics подтвердил повторную доставку T2. В каждой истории T2 и T3 видны по одному разу.", nil
	default:
		return l.shardStep(ctx, id)
	}
}

func (l *consoleLab) Close(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	if l.proxy != nil {
		_ = l.proxy.Close()
		l.proxy = nil
	}
	if err := l.waitShardJobs(ctx); err != nil {
		return err
	}
	if !l.owned {
		l.closed = true
		return nil
	}
	if err := l.removeOwned(ctx); err != nil {
		return err
	}
	l.closed = true
	return nil
}

func (l *consoleLab) removeOwned(ctx context.Context) error {
	if err := l.c.stream(ctx, "--profile", "third", "down", "-v", "--remove-orphans"); err != nil {
		return err
	}
	// Compose can also untag the explicitly named Patroni image with --rmi
	// local. On a shared daemon remove only the default tags of this session.
	listed, err := exec.CommandContext(ctx, "docker", "image", "ls", "--filter", "reference="+l.c.Project+"-*:latest", "--format", "{{.Repository}}:{{.Tag}}").CombinedOutput()
	if err != nil {
		return fmt.Errorf("получить образы показа: %w: %s", err, listed)
	}
	if tags := sessionImageTags(l.c.Project, string(listed)); len(tags) > 0 {
		args := append([]string{"image", "rm"}, tags...)
		if out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput(); err != nil {
			return fmt.Errorf("снять теги образов показа: %w: %s", err, out)
		}
	}
	l.owned, l.prepared = false, false
	return nil
}

func sessionImageTags(project, output string) []string {
	var tags []string
	for _, tag := range strings.Fields(output) {
		if strings.HasPrefix(tag, project+"-") && strings.HasSuffix(tag, ":latest") {
			tags = append(tags, tag)
		}
	}
	return tags
}
