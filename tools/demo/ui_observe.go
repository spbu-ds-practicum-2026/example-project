package main

import (
	"context"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type uiShardEvidence struct {
	Primary     string   `json:"primary"`
	Synchronous []string `json:"synchronous"`
	Error       string   `json:"error,omitempty"`
}

func shardEvidence(members []PatroniMember) uiShardEvidence {
	var state uiShardEvidence
	for _, m := range members {
		switch {
		case m.Role == "leader" && m.State == "running":
			if state.Primary != "" {
				return uiShardEvidence{Error: "Patroni сообщает о двух мастерах."}
			}
			state.Primary = m.Name
		case (m.Role == "sync_standby" || m.Role == "quorum_standby") && m.State == "streaming":
			state.Synchronous = append(state.Synchronous, m.Name)
		}
	}
	return state
}

type uiEvidence struct {
	ShardA      uiShardEvidence    `json:"shardA"`
	Wallets     []uiWalletEvidence `json:"wallets"`
	Outbox      []uiOutboxEvidence `json:"outbox"`
	OutboxAt    time.Time          `json:"outboxAt,omitempty"`
	OutboxError string             `json:"outboxError,omitempty"`
	Logs        []uiLogEvidence    `json:"logs"`
	LogsAt      time.Time          `json:"logsAt,omitempty"`
	LogsError   string             `json:"logsError,omitempty"`
	Card        *cardEvidence      `json:"card,omitempty"`
	CardError   string             `json:"cardError,omitempty"`
}
type uiWalletEvidence struct {
	ID           string              `json:"id"`
	Balance      string              `json:"balance,omitempty"`
	BalanceAt    time.Time           `json:"balanceAt,omitempty"`
	HistoryAt    time.Time           `json:"historyAt,omitempty"`
	BalanceError string              `json:"balanceError,omitempty"`
	HistoryError string              `json:"historyError,omitempty"`
	History      []uiHistoryEvidence `json:"history"`
}
type uiHistoryEvidence struct {
	Operation
	Label string `json:"label,omitempty"`
}
type uiOutboxEvidence struct {
	ID          string `json:"id"`
	EventID     string `json:"eventId"`
	OperationID string `json:"operationId"`
	Scenario    string `json:"scenario,omitempty"`
	Shard       string `json:"shard"`
	CreatedAt   string `json:"createdAt"`
	Attempts    int    `json:"attempts"`
	PublishedAt string `json:"publishedAt,omitempty"`
}
type uiLogEvidence struct {
	Time     string `json:"time,omitempty"`
	Service  string `json:"service"`
	Instance string `json:"instance"`
	Text     string `json:"text"`
}
type uiObserveTarget struct {
	Compose                               Compose
	Gateway, Provider, AccountA, AccountB string
	Keys                                  [5]string
	TopupKey                              string
	Since                                 time.Time
}

const observeTimeout = 3 * time.Second

func observeConsole(ctx context.Context, t uiObserveTarget, prev uiEvidence) uiEvidence {
	out := prev
	out.Wallets = make([]uiWalletEvidence, 2)
	api := NewAPI(t.Gateway)
	api.Client = &http.Client{Timeout: observeTimeout}
	var readers sync.WaitGroup
	for i, id := range []string{t.AccountA, t.AccountB} {
		readers.Add(1)
		go func() {
			defer readers.Done()
			w := uiWalletEvidence{ID: id}
			if i < len(prev.Wallets) && prev.Wallets[i].ID == id {
				w = prev.Wallets[i]
			}
			out.Wallets[i] = observeWallet(ctx, api, w)
		}()
	}
	readers.Add(4)
	go func() {
		defer readers.Done()
		read, cancel := context.WithTimeout(ctx, observeTimeout)
		defer cancel()
		members, err := t.Compose.PatroniCluster(read, "shard-a")
		if err != nil {
			out.ShardA.Error = "Patroni временно недоступен."
			return
		}
		out.ShardA = shardEvidence(members)
	}()
	go func() { defer readers.Done(); out.Outbox, out.OutboxAt, out.OutboxError = observeOutbox(ctx, t, prev) }()
	go func() {
		defer readers.Done()
		read, cancel := context.WithTimeout(ctx, observeTimeout)
		defer cancel()
		raw, err := t.Compose.run(read, "--profile", "third", "logs", "--no-color", "--timestamps", "--tail=80")
		if err != nil {
			out.LogsError = "Не удалось обновить журналы Compose."
			return
		}
		// Compose usually prints service-N, but can include the project prefix.
		labelled := strings.ReplaceAll(string(raw), "\n"+t.Compose.Project+"-", "\n")
		labelled = strings.TrimPrefix(labelled, t.Compose.Project+"-")
		out.Logs = mergeConsoleLogs(prev.Logs, parseUILogs(labelled, "", t.Since))
		out.LogsAt = time.Now().UTC()
		out.LogsError = ""
	}()
	go func() {
		defer readers.Done()
		card, err := inspectCard(ctx, t.Provider)
		if err != nil {
			out.CardError = "Провайдер карты временно недоступен."
			return
		}
		out.Card = &card
		out.CardError = ""
	}()
	readers.Wait()
	names := map[string]string{}
	for _, r := range out.Outbox {
		if r.Scenario != "" {
			names[r.OperationID] = r.Scenario
		}
	}
	for _, w := range out.Wallets {
		for i := range w.History {
			op := &w.History[i]
			switch {
			case op.Type == "Topup":
				op.Label = "Пополнение"
			case names[op.ID] != "":
				op.Label = names[op.ID]
			default:
				op.Label = "Перевод"
			}
		}
	}
	return out
}

func observeWallet(ctx context.Context, api *API, w uiWalletEvidence) uiWalletEvidence {
	w.History = append([]uiHistoryEvidence(nil), w.History...)
	var reads sync.WaitGroup
	reads.Add(2)
	go func() {
		defer reads.Done()
		result, err := api.Account(ctx, w.ID)
		if err != nil {
			w.BalanceError = "Баланс временно недоступен."
			return
		}
		w.Balance = result.Balance.Value
		w.BalanceAt = time.Now().UTC()
		w.BalanceError = ""
	}()
	go func() {
		defer reads.Done()
		result, err := api.History(ctx, w.ID)
		if err != nil {
			w.HistoryError = "История временно недоступна."
			return
		}
		w.History = make([]uiHistoryEvidence, 0, len(result))
		for _, op := range result {
			w.History = append(w.History, uiHistoryEvidence{Operation: op})
		}
		w.HistoryAt = time.Now().UTC()
		w.HistoryError = ""
	}()
	reads.Wait()
	return w
}

func observeOutbox(ctx context.Context, t uiObserveTarget, prev uiEvidence) ([]uiOutboxEvidence, time.Time, string) {
	type shardRead struct {
		shard string
		rows  []uiOutboxEvidence
		err   error
	}
	shards := []string{"a", "b"}
	read, cancel := context.WithTimeout(ctx, observeTimeout)
	b, err := t.Compose.run(read, "--profile", "third", "ps", "-q", "shard-c-router")
	cancel()
	if err == nil && strings.TrimSpace(string(b)) != "" {
		shards = append(shards, "c")
	}
	const query = `SELECT id,transfer_id,to_char(created_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),attempts,COALESCE(to_char(published_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),''),COALESCE(payload->>'idempotencyKey','') FROM bank_outbox ORDER BY created_at DESC LIMIT 200`
	ch := make(chan shardRead, len(shards))
	for _, s := range shards {
		go func() {
			read, cancel := context.WithTimeout(ctx, observeTimeout)
			defer cancel()
			name := "shard-" + s
			raw, err := t.Compose.SQL(read, name+"-router", query)
			result := shardRead{shard: name, err: err}
			if err == nil {
				result.rows, result.err = parseUIOutbox(raw, name, t.Keys, t.TopupKey)
			}
			ch <- result
		}()
	}
	var rows []uiOutboxEvidence
	var failed []string
	for range shards {
		r := <-ch
		if r.err == nil {
			rows = append(rows, r.rows...)
			continue
		}
		failed = append(failed, r.shard)
		for _, old := range prev.Outbox {
			if old.Shard == r.shard {
				rows = append(rows, old)
			}
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].CreatedAt > rows[j].CreatedAt })
	at := time.Now().UTC()
	if len(failed) == 0 {
		return rows, at, ""
	}
	if len(failed) == len(shards) {
		at = prev.OutboxAt
	}
	sort.Strings(failed)
	return rows, at, "Outbox временно недоступен: " + strings.Join(failed, ", ") + "."
}

func parseUIOutbox(raw, shard string, keys [5]string, topupKey string) ([]uiOutboxEvidence, error) {
	var rows []uiOutboxEvidence
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		if line == "" {
			continue
		}
		p := strings.Split(line, "|")
		if len(p) != 6 {
			return nil, fmt.Errorf("decode outbox row")
		}
		n, err := strconv.Atoi(p[3])
		if err != nil {
			return nil, err
		}
		name := ""
		if topupKey != "" && p[5] == topupKey {
			name = "Пополнение"
		}
		for i, k := range keys {
			if k != "" && k == p[5] {
				name = fmt.Sprintf("T%d", i+1)
			}
		}
		rows = append(rows, uiOutboxEvidence{ID: p[0], EventID: p[0], OperationID: p[1], Scenario: name, Shard: shard, CreatedAt: p[2], Attempts: n, PublishedAt: p[4]})
	}
	return rows, nil
}

var secretPatterns = []*regexp.Regexp{regexp.MustCompile(`(?i)(authorization\s*[:=]\s*(?:bearer\s+)?)[^\s,;]+`), regexp.MustCompile(`(?i)((?:password|passwd|secret|token|api[_-]?key)\s*[:=]\s*)[^\s,;"']+`), regexp.MustCompile(`(://[^:@/\s]+:)[^@/\s]+@`)}

func redactUILog(s string) string {
	for _, re := range secretPatterns {
		s = re.ReplaceAllString(s, "$1[REDACTED]")
	}
	return s
}

func parseUILogs(raw, service string, since time.Time) []uiLogEvidence {
	var rows []uiLogEvidence
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		instance, body, ok := strings.Cut(line, "|")
		if !ok {
			continue
		}
		instance = strings.TrimSpace(instance)
		body = strings.TrimSpace(body)
		timestamp, rest, _ := strings.Cut(body, " ")
		at, err := time.Parse(time.RFC3339Nano, timestamp)
		if err == nil {
			if at.Before(since) {
				continue
			}
			body = rest
			timestamp = at.UTC().Format("2006-01-02T15:04:05.000000000Z")
		} else {
			timestamp = ""
		}
		label := service
		if label == "" {
			label = instance
			if pos := strings.LastIndexByte(instance, '-'); pos > 0 {
				if _, err := strconv.Atoi(instance[pos+1:]); err == nil {
					label = instance[:pos]
				}
			}
		}
		rows = append(rows, uiLogEvidence{Time: timestamp, Service: label, Instance: instance, Text: redactUILog(body)})
	}
	return rows
}

// Keep history across poll boundaries and container restarts. Bound each instance
// separately so a noisy database cannot evict the Bank/Analytics explanation.
func mergeConsoleLogs(old, fresh []uiLogEvidence) []uiLogEvidence {
	seen := make(map[uiLogEvidence]bool, len(old)+len(fresh))
	byInstance := map[string][]uiLogEvidence{}
	for _, batch := range [][]uiLogEvidence{old, fresh} {
		for _, l := range batch {
			if seen[l] {
				continue
			}
			seen[l] = true
			byInstance[l.Instance] = append(byInstance[l.Instance], l)
		}
	}
	var logs []uiLogEvidence
	for _, lines := range byInstance {
		sort.SliceStable(lines, func(i, j int) bool { return lines[i].Time < lines[j].Time })
		// A lecturer can pause for several minutes. Retain the delivery
		// evidence even when routine health checks fill the recent tail.
		tail := max(0, len(lines)-100)
		older := lines[:tail]
		var delivery []uiLogEvidence
		for _, l := range older {
			if (l.Service == "analytics-service" && (strings.Contains(l.Text, "operationId=") || strings.Contains(l.Text, "Demo failpoint fired"))) ||
				(l.Service == "bank-service" && strings.Contains(l.Text, "broker confirmed publication")) {
				delivery = append(delivery, l)
			}
		}
		logs = append(logs, delivery[max(0, len(delivery)-40):]...)
		logs = append(logs, lines[tail:]...)
	}
	sort.SliceStable(logs, func(i, j int) bool {
		if logs[i].Time == logs[j].Time {
			return logs[i].Instance < logs[j].Instance
		}
		return logs[i].Time < logs[j].Time
	})
	return logs
}
