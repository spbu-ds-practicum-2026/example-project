package main

import (
	"context"
	"fmt"
	"sync"
)

// configureBankCase chooses deterministic placements before the observer takes
// its initial snapshot. I3 crosses the two existing shards. I4 uses two
// stationary controls and a third account that moves to shard-c.
func configureBankCase(s *demoState, mode string) error {
	oldRing := []string{"shard-a", "shard-b"}
	newRing := []string{"shard-a", "shard-b", "shard-c"}
	// newDemoState already picked a stationary A and a B moving from A to C.
	// Keep the latter as the third account in I4 and select the displayed B.
	for tries := 0; tries < 100000; tries++ {
		b, err := newUUID()
		if err != nil {
			return err
		}
		if ownerFor(b, oldRing, 128) != "shard-b" {
			continue
		}
		if mode == "I4" {
			if ownerFor(b, newRing, 128) != "shard-b" {
				continue
			}
			s.movingAccount = s.accountB
		}
		s.accountB, s.initialOwnerB = b, "shard-b"
		return nil
	}
	return fmt.Errorf("не удалось выбрать счёт Б для %s", mode)
}

func (l *consoleLab) prepareBankCase(ctx context.Context) error {
	if l.mode != "I3" && l.mode != "I4" {
		return fmt.Errorf("подготовка Bank доступна только для I3/I4")
	}
	accounts := []struct{ id, owner, balance string }{{l.state.accountA, l.state.initialOwnerA, "10"}, {l.state.accountB, l.state.initialOwnerB, "0"}}
	if l.mode == "I4" {
		accounts[0].balance = "100"
		accounts = append(accounts, struct{ id, owner, balance string }{l.state.movingAccount, ownerFor(l.state.movingAccount, []string{"shard-a", "shard-b"}, 128), "0"})
	}
	for _, account := range accounts {
		router := account.owner + "-router"
		query := fmt.Sprintf("INSERT INTO accounts(id,balance_value,balance_currency_code) VALUES('%s',%s,'RUB') ON CONFLICT(id) DO NOTHING", account.id, account.balance)
		if _, err := l.c.SQL(ctx, router, query); err != nil {
			return fmt.Errorf("создать счёт %s: %w", account.id, err)
		}
		owner, err := physicalOwner(ctx, l.c, account.id, []string{"shard-a-router", "shard-b-router"})
		if err != nil {
			return err
		}
		if owner != account.owner {
			return fmt.Errorf("счёт %s размещён на %s, ожидался %s", account.id, owner, account.owner)
		}
		if err := assertBalance(ctx, l.api, account.id, account.balance+".00"); err != nil {
			return err
		}
		history, err := l.api.History(ctx, account.id)
		if err != nil {
			return err
		}
		if len(history) != 0 {
			return fmt.Errorf("история нового счёта %s не пуста", account.id)
		}
	}
	return nil
}

func (l *consoleLab) bankCaseStep(ctx context.Context, id string) (string, error) {
	switch id {
	case "i3-repeat":
		return l.bankI3(ctx)
	case "i4-pause":
		return l.beginShardMove(ctx)
	case "i4-transfer":
		return l.bankI4Transfer(ctx)
	case "i4-resume":
		return l.bankI4Resume(ctx)
	default:
		return "", fmt.Errorf("неизвестный шаг Bank %q", id)
	}
}

func (l *consoleLab) bankI3(ctx context.Context) (string, error) {
	key := l.state.transferIDs[0]
	const n = 8
	type result struct {
		id  string
		err error
	}
	start := make(chan struct{})
	results := make(chan result, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			op, err := l.api.TransferAmount(ctx, l.state.accountA, l.state.accountB, key, "1.00")
			results <- result{op, err}
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	var op string
	for got := range results {
		if got.err != nil {
			return "", got.err
		}
		if got.id == "" {
			return "", fmt.Errorf("параллельный перевод вернул пустой operationId")
		}
		if op == "" {
			op = got.id
		} else if op != got.id {
			return "", fmt.Errorf("параллельные повторы вернули разные operationId: %s и %s", op, got.id)
		}
	}
	l.state.operationIDs[0] = op
	if err := waitAccount(ctx, l.api, l.state.accountA, "9.00"); err != nil {
		return "", err
	}
	if err := waitAccount(ctx, l.api, l.state.accountB, "1.00"); err != nil {
		return "", err
	}
	for _, pair := range []struct{ id, direction string }{{l.state.accountA, "DEBIT"}, {l.state.accountB, "CREDIT"}} {
		if err := waitHistoryID(ctx, l.api, pair.id, op); err != nil {
			return "", err
		}
		h, err := l.api.History(ctx, pair.id)
		if err != nil {
			return "", err
		}
		if err = verifyHistory(h, []Operation{{ID: op, SenderID: l.state.accountA, RecipientID: l.state.accountB, Type: "Transfer", Direction: pair.direction, Amount: Amount{"1.00", "RUB"}}}); err != nil {
			return "", fmt.Errorf("история счёта %s: %w", pair.id, err)
		}
	}
	return fmt.Sprintf("Восемь одновременных запросов к Bank с одним transferId вернули operationId %s; балансы 9 ₽ и 1 ₽, в обеих историях по одной записи.", op), nil
}

func (l *consoleLab) bankI4Transfer(ctx context.Context) (string, error) {
	phase, err := l.movePhase(ctx)
	if err != nil {
		return "", err
	}
	if phase != "STARTED" {
		return "", fmt.Errorf("перенос должен быть приостановлен в STARTED, текущая фаза %q", phase)
	}
	key := l.state.transferIDs[0]
	op, err := l.api.TransferAmount(ctx, l.state.accountA, l.state.accountB, key, "30.00")
	if err != nil {
		return "", err
	}
	l.state.operationIDs[0] = op
	if err = waitAccount(ctx, l.api, l.state.accountA, "70.00"); err != nil {
		return "", err
	}
	if err = waitAccount(ctx, l.api, l.state.accountB, "30.00"); err != nil {
		return "", err
	}
	for _, pair := range []struct{ id, direction string }{{l.state.accountA, "DEBIT"}, {l.state.accountB, "CREDIT"}} {
		if err = waitHistoryID(ctx, l.api, pair.id, op); err != nil {
			return "", err
		}
		h, historyErr := l.api.History(ctx, pair.id)
		if historyErr != nil {
			return "", historyErr
		}
		if historyErr = verifyHistory(h, []Operation{{ID: op, SenderID: l.state.accountA, RecipientID: l.state.accountB, Type: "Transfer", Direction: pair.direction, Amount: Amount{"30.00", "RUB"}}}); historyErr != nil {
			return "", fmt.Errorf("история контрольного счёта %s: %w", pair.id, historyErr)
		}
	}
	return fmt.Sprintf("Пока перенос счёта %s удерживался в STARTED, Bank завершил перевод контрольных счетов; operationId %s, балансы 70 ₽ и 30 ₽.", l.state.movingAccount, op), nil
}

func (l *consoleLab) bankI4Resume(ctx context.Context) (string, error) {
	if l.state.operationIDs[0] == "" {
		return "", fmt.Errorf("сначала проведите перевод между контрольными счетами")
	}
	if _, err := l.releaseShardMove(ctx); err != nil {
		return "", err
	}
	phase, err := l.movePhase(ctx)
	if err != nil {
		return "", err
	}
	if phase != "CLEANED" {
		return "", fmt.Errorf("после переноса фаза %q, ожидается CLEANED", phase)
	}
	owner, err := physicalOwner(ctx, l.c, l.state.movingAccount, []string{"shard-a-router", "shard-b-router", "shard-c-router"})
	if err != nil {
		return "", err
	}
	if owner != "shard-c" {
		return "", fmt.Errorf("перемещаемый счёт принадлежит %s, ожидался shard-c", owner)
	}
	for _, account := range []struct{ id, want string }{{l.state.accountA, "shard-a"}, {l.state.accountB, "shard-b"}} {
		controlOwner, ownerErr := physicalOwner(ctx, l.c, account.id, []string{"shard-a-router", "shard-b-router", "shard-c-router"})
		if ownerErr != nil {
			return "", ownerErr
		}
		if controlOwner != account.want {
			return "", fmt.Errorf("контрольный счёт %s переместился на %s, ожидался %s", account.id, controlOwner, account.want)
		}
	}
	op, err := l.api.TransferAmount(ctx, l.state.accountA, l.state.accountB, l.state.transferIDs[0], "30.00")
	if err != nil {
		return "", err
	}
	if op != l.state.operationIDs[0] {
		return "", fmt.Errorf("повтор вернул operationId %s, первый ответ %s", op, l.state.operationIDs[0])
	}
	if err = waitAccount(ctx, l.api, l.state.accountA, "70.00"); err != nil {
		return "", err
	}
	if err = waitAccount(ctx, l.api, l.state.accountB, "30.00"); err != nil {
		return "", err
	}
	return fmt.Sprintf("Перенос завершён, счёт %s теперь на shard-c. Повтор transferId вернул тот же operationId %s; балансы остались 70 ₽ и 30 ₽.", l.state.movingAccount, op), nil
}
