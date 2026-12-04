package main

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

// consoleShards holds only the state needed to stop between lecturer actions.
// The rebalance command remains alive while the durable STARTED marker is shown.
type consoleShards struct {
	mu               sync.Mutex
	master           string
	masterStoppedAt  time.Time
	failoverStarted  time.Time
	failures         int
	t4SucceededAt    time.Time
	moveStarted      time.Time
	moveReleaseFile  string
	moveDone         chan struct{}
	moveResult       shardJobResult
	t5FirstOperation string
	t5SentAt         time.Time
}

type shardJobResult struct {
	output   []byte
	err      error
	finished time.Time
}

// shardStep executes exactly one named lecturer action. It deliberately keeps
// the migration command running between begin-move, send-t5, and finish-move.
func (l *consoleLab) shardStep(ctx context.Context, id string) (string, error) {
	switch id {
	case "stop-master":
		l.shards.mu.Lock()
		primary, started := l.shards.master, l.shards.failoverStarted
		l.shards.mu.Unlock()
		if primary == "" {
			var err error
			primary, err = currentPrimary(ctx, l.c, "shard-a")
			if err != nil {
				return "", err
			}
			started = time.Now()
			l.shards.mu.Lock()
			l.shards.master, l.shards.failoverStarted = primary, started
			l.shards.mu.Unlock()
		}
		state, inspectErr := l.containerState(ctx, primary)
		if inspectErr != nil {
			return "", inspectErr
		}
		if state != "exited" {
			err := l.c.stream(ctx, "stop", "-t", "0", primary)
			if err != nil {
				state, inspectErr = l.containerState(ctx, primary)
				if inspectErr != nil || !stopCommandCompleted(err, state) {
					return "", fmt.Errorf("остановить закреплённый мастер %s: %w", primary, err)
				}
			}
			state, inspectErr = l.containerState(ctx, primary)
			if inspectErr != nil {
				return "", inspectErr
			}
			if state != "exited" {
				return "", fmt.Errorf("узел %s после stop имеет состояние %s", primary, state)
			}
		}
		l.shards.mu.Lock()
		if l.shards.masterStoppedAt.IsZero() {
			l.shards.masterStoppedAt = time.Now()
		}
		stoppedAt := l.shards.masterStoppedAt
		l.shards.mu.Unlock()
		return fmt.Sprintf("Мастер %s остановлен в %s; время от начала остановки — %.2f с. Баланс не менялся; следующий шаг повторяет T4 с тем же ключом.", primary, stoppedAt.Format(time.RFC3339), time.Since(started).Seconds()), nil
	case "send-t4":
		return l.sendShardT4(ctx)
	case "return-master":
		return l.returnShardMaster(ctx)
	case "begin-move":
		return l.beginShardMove(ctx)
	case "send-t5":
		return l.sendShardT5(ctx)
	case "finish-move":
		return l.finishShardMove(ctx)
	case "verify-final":
		if err := verifyFinal(ctx, l.c, l.api, l.provider, l.state); err != nil {
			return "", err
		}
		return "Финальная сверка пройдена: А и Б по 500 ₽; ровно одно пополнение только у А, пять списаний у А и пять соответствующих зачислений у Б. Реестр Bank и карта сверены.", nil
	default:
		return "", fmt.Errorf("неизвестный шаг управления шардами %q", id)
	}
}

func (l *consoleLab) sendShardT4(ctx context.Context) (string, error) {
	sendStarted := time.Now()
	l.shards.mu.Lock()
	old, started := l.shards.master, l.shards.masterStoppedAt
	l.shards.mu.Unlock()
	if old == "" {
		return "", fmt.Errorf("сначала выполните остановку мастера")
	}
	attempts := 0
	for {
		attempts++
		attemptCtx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
		op, status, err := l.api.TransferAttempt(attemptCtx, l.state.accountA, l.state.accountB, l.state.transferIDs[3])
		cancel()
		if err == nil && status >= 200 && status < 300 {
			succeededAt := time.Now()
			newMaster, leaderErr := currentPrimary(ctx, l.c, "shard-a")
			if leaderErr != nil {
				return "", leaderErr
			}
			if newMaster == old {
				return "", fmt.Errorf("T4 получил успешный ответ, хотя остановленный мастер %s всё ещё числится ведущим", old)
			}
			l.shards.mu.Lock()
			l.shards.failures, l.shards.t4SucceededAt = attempts-1, succeededAt
			l.shards.mu.Unlock()
			l.state.operationIDs[3] = op
			if err = waitAccount(ctx, l.api, l.state.accountA, "600.00"); err != nil {
				return "", err
			}
			if err = waitAccount(ctx, l.api, l.state.accountB, "400.00"); err != nil {
				return "", err
			}
			if err = waitHistoryID(ctx, l.api, l.state.accountA, op); err != nil {
				return "", err
			}
			if err = waitHistoryID(ctx, l.api, l.state.accountB, op); err != nil {
				return "", err
			}
			return fmt.Sprintf("Запись T4 принял новый мастер %s после %d попыток с одним ключом. HTTP %d, операция %s; до успешного ответа прошло %.2f с после нажатия, пауза ведущего после остановки %s — %.2f с. Балансы А=600 ₽, Б=400 ₽.", newMaster, attempts, status, op, succeededAt.Sub(sendStarted).Seconds(), old, sendStarted.Sub(started).Seconds()), nil
		}
		if status != 0 && status < 500 && status != http.StatusTooManyRequests {
			return "", fmt.Errorf("T4 отклонён без возможности повтора: HTTP %d: %w", status, err)
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (l *consoleLab) returnShardMaster(ctx context.Context) (string, error) {
	returnStarted := time.Now()
	l.shards.mu.Lock()
	old, stoppedAt, succeeded := l.shards.master, l.shards.masterStoppedAt, l.shards.t4SucceededAt
	l.shards.mu.Unlock()
	if old == "" || succeeded.IsZero() {
		return "", fmt.Errorf("сначала выполните T4")
	}
	if err := l.c.stream(ctx, "start", old); err != nil {
		return "", err
	}
	newLeader, err := waitPrimaryDifferent(ctx, l.c, "shard-a", old, 20*time.Second)
	if err != nil {
		return "", err
	}
	if err = waitMemberStreaming(ctx, l.c, "shard-a", old, 30*time.Second); err != nil {
		return "", err
	}
	if err = waitExactlyOnePrimary(ctx, l.c, "shard-a", 20*time.Second); err != nil {
		return "", err
	}
	if err = assertOldPrimaryFenced(ctx, l.c, old, l.state.accountA); err != nil {
		return "", err
	}
	l.shards.mu.Lock()
	failures := l.shards.failures
	l.shards.mu.Unlock()
	return fmt.Sprintf("Старый узел %s вернулся потоковой репликой; единственный мастер — %s. T4: %d повторных попыток, запись принял новый мастер %s через %.2f с после остановки прежнего. Восстановление узла заняло %.2f с после нажатия; мастер был остановлен %.2f с, включая паузы ведущего.", old, newLeader, failures, newLeader, succeeded.Sub(stoppedAt).Seconds(), time.Since(returnStarted).Seconds(), time.Since(stoppedAt).Seconds()), nil
}

func stopCommandCompleted(commandErr error, observedState string) bool {
	return commandErr == nil || observedState == "exited"
}

func (l *consoleLab) containerState(ctx context.Context, service string) (string, error) {
	id, err := l.c.ServiceContainer(ctx, service)
	if err != nil {
		return "", err
	}
	if id == "" {
		return "", fmt.Errorf("контейнер %s не найден", service)
	}
	return l.c.ContainerInspect(ctx, id, "{{.State.Status}}")
}

func (l *consoleLab) beginShardMove(ctx context.Context) (string, error) {
	movingAccount := l.state.movingAccount
	if movingAccount == "" {
		movingAccount = l.state.accountB
	}
	l.shards.mu.Lock()
	previousDone, previousFile := l.shards.moveDone, l.shards.moveReleaseFile
	l.shards.mu.Unlock()
	if previousDone != nil {
		phase, err := l.movePhase(ctx)
		if err != nil {
			return "", err
		}
		switch phase {
		case "STARTED":
			// A stopped process also leaves a durable route fence. Starting
			// another mover here would skip its first-entry hook and release B
			// before the lecturer sends T5. Resume it only in finish-move.
			return fmt.Sprintf("Для счёта %s сохранена фаза STARTED. Можно отправить перевод между контрольными счетами.", movingAccount), nil
		case "":
			select {
			case <-previousDone:
				l.startShardMoveJob(previousFile)
			default:
			}
			if err := l.waitMoveStarted(ctx); err != nil {
				return "", err
			}
			return fmt.Sprintf("Перенос счёта %s достиг фазы STARTED.", movingAccount), nil
		default:
			return "", fmt.Errorf("перенос уже в фазе %s. Чтобы отправить T5 в фазе STARTED, запустите сценарий заново", phase)
		}
	}
	if err := l.c.stream(ctx, "--profile", "third", "up", "-d", "shard-c-1", "shard-c-2", "shard-c-3", "shard-c-router", "bank-shard-init-third"); err != nil {
		return "", fmt.Errorf("запустить shard-c: %w", err)
	}
	if err := poll(ctx, 2*time.Minute, 500*time.Millisecond, func() (bool, error) {
		out, e := l.c.SQL(ctx, "shard-c-router", "SELECT to_regclass('shard_control') IS NOT NULL")
		return out == "t", e
	}); err != nil {
		return "", fmt.Errorf("ожидание схемы shard-c: %w", err)
	}
	file := "/tmp/wallet-shardctl-release-" + strings.ReplaceAll(movingAccount, "-", "")
	if _, err := l.c.run(ctx, "exec", "-T", "--index", "1", "bank-service", "rm", "-f", file); err != nil {
		return "", err
	}
	l.shards.mu.Lock()
	if l.shards.moveDone != nil {
		l.shards.mu.Unlock()
		return "", fmt.Errorf("перенос уже запущен")
	}
	l.shards.moveStarted, l.shards.moveReleaseFile = time.Now(), file
	l.shards.mu.Unlock()
	l.startShardMoveJob(file)
	if err := l.waitMoveStarted(ctx); err != nil {
		return "", fmt.Errorf("перенос не достиг сохранённой фазы STARTED: %w", err)
	}
	return fmt.Sprintf("Счёт %s закреплён в фазе STARTED с %s. Команда ждёт отдельного шага; можно обсуждать состояние без ограничения по времени.", movingAccount, time.Now().Format(time.RFC3339)), nil
}

func (l *consoleLab) startShardMoveJob(file string) {
	done := make(chan struct{})
	l.shards.mu.Lock()
	l.shards.moveDone, l.shards.moveResult = done, shardJobResult{}
	accountB := l.state.movingAccount
	if accountB == "" {
		accountB = l.state.accountB
	}
	l.shards.mu.Unlock()
	go func() {
		out, err := l.c.run(l.life, "exec", "-T", "--index", "1", "bank-service", "wallet-shardctl", "rebalance", "--add", "shard-c", "--hold-after-started-file="+file, "--hold-after-started-account="+accountB)
		l.shards.mu.Lock()
		l.shards.moveResult = shardJobResult{out, err, time.Now()}
		close(done)
		l.shards.mu.Unlock()
	}()
}

func canResumeMove(phase string, commandErr error) bool {
	return commandErr != nil && (phase == "STARTED" || phase == "COPIED" || phase == "ROUTED")
}

func (l *consoleLab) movePhase(ctx context.Context) (string, error) {
	account := l.state.movingAccount
	if account == "" {
		account = l.state.accountB
	}
	return l.c.SQL(ctx, "shard-a-router", fmt.Sprintf("SELECT phase FROM shard_moves WHERE account_id='%s'", account))
}

func (l *consoleLab) waitMoveStarted(ctx context.Context) error {
	return poll(ctx, 15*time.Second, 30*time.Millisecond, func() (bool, error) {
		phase, err := l.movePhase(ctx)
		return phase == "STARTED", err
	})
}

func (l *consoleLab) sendShardT5(ctx context.Context) (string, error) {
	l.shards.mu.Lock()
	done := l.shards.moveDone
	started := l.shards.moveStarted
	l.shards.mu.Unlock()
	if done == nil {
		return "", fmt.Errorf("сначала начните перенос и дождитесь STARTED")
	}
	phase, err := l.c.SQL(ctx, "shard-a-router", fmt.Sprintf("SELECT phase FROM shard_moves WHERE account_id='%s'", l.state.accountB))
	if err != nil {
		return "", err
	}
	if phase != "STARTED" {
		return "", fmt.Errorf("фаза переноса сейчас %q, ожидается STARTED", phase)
	}
	op, status, requestErr := l.api.TransferAttempt(ctx, l.state.accountA, l.state.accountB, l.state.transferIDs[4])
	l.shards.mu.Lock()
	l.shards.t5FirstOperation, l.shards.t5SentAt = op, time.Now()
	l.shards.mu.Unlock()
	if requestErr == nil && status >= 200 && status < 300 {
		l.state.operationIDs[4] = op
		return fmt.Sprintf("T5 отправлен во время STARTED (%.2f с от начала переноса), HTTP %d, операция %s. Перенос всё ещё удерживается; следующим шагом его можно разрешить.", time.Since(started).Seconds(), status, op), nil
	}
	if status == 0 || status >= 500 || status == http.StatusTooManyRequests {
		return fmt.Sprintf("T5 действительно отправлен во время STARTED (%.2f с); получен временный результат HTTP %d (%v). Ключ сохранён для повтора после переноса.", time.Since(started).Seconds(), status, requestErr), nil
	}
	return "", fmt.Errorf("T5 отклонён постоянно во время переноса: HTTP %d: %w", status, requestErr)
}

func (l *consoleLab) releaseShardMove(ctx context.Context) (shardJobResult, error) {
	l.shards.mu.Lock()
	done, file := l.shards.moveDone, l.shards.moveReleaseFile
	l.shards.mu.Unlock()
	if done == nil {
		return shardJobResult{}, fmt.Errorf("сначала приостановите перенос")
	}
	if _, err := l.c.run(ctx, "exec", "-T", "--index", "1", "bank-service", "touch", file); err != nil {
		return shardJobResult{}, fmt.Errorf("разрешить продолжение переноса: %w", err)
	}
	var result shardJobResult
	select {
	case <-done:
		l.shards.mu.Lock()
		result = l.shards.moveResult
		l.shards.mu.Unlock()
	case <-ctx.Done():
		return shardJobResult{}, ctx.Err()
	}
	for retries := 0; result.err != nil && retries < 3; retries++ {
		phase, phaseErr := l.movePhase(ctx)
		if phaseErr != nil {
			return shardJobResult{}, phaseErr
		}
		if phase == "CLEANED" {
			// The exec client can lose its final reply after the commit.
			// Verify ownership, routing, ledger and balances below.
			result.err = nil
			break
		}
		if !canResumeMove(phase, result.err) {
			return shardJobResult{}, fmt.Errorf("команда переноса: %w: %s", result.err, result.output)
		}
		l.startShardMoveJob(file)
		l.shards.mu.Lock()
		done = l.shards.moveDone
		l.shards.mu.Unlock()
		select {
		case <-done:
			l.shards.mu.Lock()
			result = l.shards.moveResult
			l.shards.mu.Unlock()
		case <-ctx.Done():
			return shardJobResult{}, ctx.Err()
		}
	}
	if result.err != nil {
		return shardJobResult{}, fmt.Errorf("команда переноса после повторов: %w: %s", result.err, result.output)
	}
	return result, nil
}

func (l *consoleLab) finishShardMove(ctx context.Context) (string, error) {
	l.shards.mu.Lock()
	started, sent := l.shards.moveStarted, l.shards.t5SentAt
	firstOp := l.shards.t5FirstOperation
	l.shards.mu.Unlock()
	if sent.IsZero() {
		return "", fmt.Errorf("сначала отправьте T5 во время STARTED")
	}
	result, err := l.releaseShardMove(ctx)
	if err != nil {
		return "", err
	}
	if !sent.Before(result.finished) {
		return "", fmt.Errorf("T5 отправлен после завершения переноса")
	}
	op := firstOp
	if op == "" {
		var err error
		op, err = retryTransfer(ctx, l.api, l.state.accountA, l.state.accountB, l.state.transferIDs[4], 60*time.Second)
		if err != nil {
			return "", err
		}
	}
	if firstOp != "" {
		again, err := l.api.Transfer(ctx, l.state.accountA, l.state.accountB, l.state.transferIDs[4])
		if err != nil {
			return "", err
		}
		if again != firstOp {
			return "", fmt.Errorf("повтор T5 вернул %s, первый ответ %s", again, firstOp)
		}
		op = again
	}
	l.state.operationIDs[4] = op
	ownerA, err := physicalOwner(ctx, l.c, l.state.accountA, []string{"shard-a-router", "shard-b-router", "shard-c-router"})
	if err != nil {
		return "", err
	}
	ownerB, err := physicalOwner(ctx, l.c, l.state.accountB, []string{"shard-a-router", "shard-b-router", "shard-c-router"})
	if err != nil {
		return "", err
	}
	if ownerA != "shard-a" || ownerB != "shard-c" {
		return "", fmt.Errorf("фактические владельцы A=%s Б=%s, ожидались shard-a/shard-c", ownerA, ownerB)
	}
	move, err := l.c.SQL(ctx, "shard-a-router", fmt.Sprintf("SELECT destination_shard||':'||phase FROM shard_moves WHERE account_id='%s'", l.state.accountB))
	if err != nil {
		return "", err
	}
	if move != "shard-c:CLEANED" {
		return "", fmt.Errorf("журнал переноса %q, ожидался shard-c:CLEANED", move)
	}
	if err = waitAccount(ctx, l.api, l.state.accountA, "500.00"); err != nil {
		return "", err
	}
	if err = waitAccount(ctx, l.api, l.state.accountB, "500.00"); err != nil {
		return "", err
	}
	for _, a := range []string{l.state.accountA, l.state.accountB} {
		if err = waitHistoryID(ctx, l.api, a, op); err != nil {
			return "", err
		}
	}
	l.shards.mu.Lock()
	l.shards.moveDone = nil
	l.shards.moveResult = shardJobResult{}
	l.shards.mu.Unlock()
	return fmt.Sprintf("Перенос завершён за %.2f с: А принадлежит shard-a, Б — shard-c; T5=%s, операция одна, повтор с тем же ключом подтверждён. Балансы А=500 ₽, Б=500 ₽.", result.finished.Sub(started).Seconds(), op), nil
}

// waitShardJobs drains the background exec during run teardown. Its context is
// expected to be cancelled before teardown reaches this method.
func (l *consoleLab) waitShardJobs(ctx context.Context) error {
	l.shards.mu.Lock()
	done := l.shards.moveDone
	l.shards.mu.Unlock()
	if done == nil {
		return nil
	}
	select {
	case <-done:
		l.shards.mu.Lock()
		result := l.shards.moveResult
		l.shards.mu.Unlock()
		if result.err != nil && l.life.Err() == nil {
			return result.err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
