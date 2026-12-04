package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

type settings struct {
	root, project             string
	gatewayPort, providerPort int
	keep                      bool
	timeout                   time.Duration
}
type demoState struct {
	movingAccount                string
	accountA, accountB, topupID  string
	transferIDs                  [5]string
	operationIDs                 [5]string
	initialOwnerA, initialOwnerB string
}
type cardEvidence struct {
	InitialAmount   string `json:"initialAmount"`
	RemainingAmount string `json:"remainingAmount"`
	ChargeCount     int    `json:"chargeCount"`
}
type topUpAttempt struct {
	id  string
	err error
}

func main() {
	var s settings
	console := flag.Bool("ui", false, "serve the local interactive demonstration console")
	consolePort := flag.Int("ui-port", 18100, "loopback port for the presentation console")
	flag.StringVar(&s.root, "repo-root", repoRoot(), "wallet repository root")
	flag.StringVar(&s.project, "project", "", "isolated Docker Compose project name (generated when empty)")
	flag.IntVar(&s.gatewayPort, "port", 18080, "host port for the API Gateway")
	flag.IntVar(&s.providerPort, "provider-port", 18054, "host port for the local provider evidence endpoint")
	flag.BoolVar(&s.keep, "keep", false, "keep the isolated containers and volumes after a successful run")
	flag.DurationVar(&s.timeout, "timeout", 7*time.Minute, "maximum wait for the full demonstration")
	flag.Parse()
	if *console {
		if err := runConsole(s, *consolePort); err != nil {
			fatalf("demo console: %v", err)
		}
		return
	}
	if s.project == "" {
		s.project = fmt.Sprintf("wallet-demo-%x", time.Now().UnixNano())
	}
	if strings.ContainsAny(s.project, " _/\\") {
		fatalf("invalid Compose project name %q", s.project)
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	if err := runDemo(ctx, s); err != nil {
		fatalf("demo failed (stack %s is preserved for inspection): %v", s.project, err)
	}
}

func runDemo(ctx context.Context, s settings) error {
	if _, err := os.Stat(s.root + "/docker-compose.yml"); err != nil {
		return fmt.Errorf("repository root: %w", err)
	}
	state, err := newDemoState()
	if err != nil {
		return err
	}
	compose := Compose{Root: s.root, Project: s.project, Env: []string{
		fmt.Sprintf("WALLET_PORT=%d", s.gatewayPort), fmt.Sprintf("WALLET_PROVIDER_PORT=%d", s.providerPort),
		fmt.Sprintf("ANALYTICS_STOP_AFTER_INSERT_EVENT_ID=%s", state.transferIDs[1]),
	}}
	fmt.Printf("[setup] isolated project=%s gateway=http://127.0.0.1:%d accounts A=%s B=%s\n", s.project, s.gatewayPort, state.accountA, state.accountB)
	if err := compose.AssertUnused(ctx); err != nil {
		return err
	}
	if err := compose.stream(ctx, "up", "-d", "--build"); err != nil {
		return fmt.Errorf("start two-shard stack: %w", err)
	}
	completed := false
	defer func() {
		if completed && !s.keep {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := compose.stream(cleanupCtx, "--profile", "third", "down", "-v", "--remove-orphans"); err != nil {
				fmt.Fprintf(os.Stderr, "warning: demo cleanup: %v\n", err)
			}
		}
	}()
	api := NewAPI(fmt.Sprintf("http://127.0.0.1:%d", s.gatewayPort))
	providerURL := fmt.Sprintf("http://127.0.0.1:%d", s.providerPort)
	if err := waitHealth(ctx, api, providerURL); err != nil {
		return err
	}
	if err := seedAccounts(ctx, compose, state); err != nil {
		return err
	}
	if err := verifyInitialPlacement(ctx, compose, api, &state); err != nil {
		return err
	}
	if err := runAdapterRecovery(ctx, compose, api, providerURL, &state); err != nil {
		return fmt.Errorf("top-up adapter recovery: %w", err)
	}
	if err := scenarioOne(ctx, api, &state); err != nil {
		return fmt.Errorf("scenario T1: %w", err)
	}
	if err := scenarioTwo(ctx, compose, api, &state); err != nil {
		return fmt.Errorf("scenario T2/T3: %w", err)
	}
	if err := scenarioThree(ctx, compose, api, &state); err != nil {
		return fmt.Errorf("scenario T4: %w", err)
	}
	if err := scenarioFour(ctx, compose, api, &state); err != nil {
		return fmt.Errorf("scenario T5: %w", err)
	}
	if err := verifyFinal(ctx, compose, api, providerURL, state); err != nil {
		return fmt.Errorf("final acceptance: %w", err)
	}
	fmt.Println("[demo] PASS: T1–T5, exact per-account history, card ledger, failover, and shard migration")
	completed = true
	return nil
}

func newDemoState() (demoState, error) {
	var s demoState
	ids := make([]string, 5)
	for i := range ids {
		id, err := newUUID()
		if err != nil {
			return s, err
		}
		ids[i] = id
	}
	copy(s.transferIDs[:], ids)
	for tries := 0; tries < 100000; tries++ {
		a, err := newUUID()
		if err != nil {
			return s, err
		}
		if ownerFor(a, []string{"shard-a", "shard-b"}, 128) != "shard-a" || ownerFor(a, []string{"shard-a", "shard-b", "shard-c"}, 128) != "shard-a" {
			continue
		}
		b, err := newUUID()
		if err != nil {
			return s, err
		}
		if a == b || ownerFor(b, []string{"shard-a", "shard-b"}, 128) != "shard-a" || ownerFor(b, []string{"shard-a", "shard-b", "shard-c"}, 128) != "shard-c" {
			continue
		}
		s.accountA, s.accountB = a, b
		s.initialOwnerA, s.initialOwnerB = "shard-a", "shard-a"
		return s, nil
	}
	return s, errors.New("unable to choose account IDs that move B to shard-c while A stays on shard-a")
}
func newUUID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	h := hex.EncodeToString(b[:])
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:], nil
}

func waitHealth(ctx context.Context, api *API, provider string) error {
	deadline := time.Now().Add(4 * time.Minute)
	client := &http.Client{Timeout: 2 * time.Second}
	for time.Now().Before(deadline) {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, provider+"/health", nil)
		resp, err := client.Do(req)
		providerReady := false
		if err == nil {
			resp.Body.Close()
			providerReady = resp.StatusCode == http.StatusNoContent
		}
		_, gatewayErr := api.Account(ctx, "00000000-0000-4000-8000-000000000001")
		gatewayReady := gatewayErr == nil || strings.Contains(fmt.Sprint(gatewayErr), "HTTP 404")
		if providerReady && gatewayReady {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(1 * time.Second):
		}
	}
	return errors.New("provider and gateway did not become ready before timeout")
}

func seedAccounts(ctx context.Context, c Compose, s demoState) error {
	query := fmt.Sprintf("INSERT INTO accounts(id,balance_value,balance_currency_code) VALUES('%s',0,'RUB'),('%s',0,'RUB') ON CONFLICT(id) DO NOTHING", s.accountA, s.accountB)
	if _, err := c.SQL(ctx, "shard-a-router", query); err != nil {
		return fmt.Errorf("seed wallet accounts: %w", err)
	}
	for _, pair := range [][2]string{{"shard-a-router", s.accountA}, {"shard-a-router", s.accountB}} {
		got, err := c.SQL(ctx, pair[0], fmt.Sprintf("SELECT balance_value::text FROM accounts WHERE id='%s'", pair[1]))
		if err != nil {
			return err
		}
		if got == "" {
			return fmt.Errorf("account %s was not seeded on expected initial shard", pair[1])
		}
	}
	return nil
}
func verifyInitialPlacement(ctx context.Context, c Compose, api *API, s *demoState) error {
	for _, a := range []string{s.accountA, s.accountB} {
		owner, err := physicalOwner(ctx, c, a, []string{"shard-a-router", "shard-b-router"})
		if err != nil {
			return err
		}
		if owner != "shard-a" {
			return fmt.Errorf("expected initial owner shard-a for %s, got %s", a, owner)
		}
		if err := assertBalance(ctx, api, a, "0.00"); err != nil {
			return fmt.Errorf("initial account balance: %w", err)
		}
		history, err := api.History(ctx, a)
		if err != nil {
			return fmt.Errorf("initial account history: %w", err)
		}
		if len(history) != 0 {
			return fmt.Errorf("initial history for %s contains %d operations", a, len(history))
		}
	}
	fmt.Printf("[setup] actual placements A=%s B=%s, both balances 0.00, both histories empty\n", s.initialOwnerA, s.initialOwnerB)
	return nil
}
func physicalOwner(ctx context.Context, c Compose, id string, routers []string) (string, error) {
	var owner string
	for _, router := range routers {
		v, err := c.SQL(ctx, router, fmt.Sprintf("SELECT EXISTS(SELECT 1 FROM accounts WHERE id='%s')", id))
		if err != nil {
			return "", err
		}
		if v == "t" {
			if owner != "" {
				return "", fmt.Errorf("account %s exists on both %s and %s", id, owner, router)
			}
			owner = strings.TrimSuffix(router, "-router")
		}
	}
	if owner == "" {
		return "", fmt.Errorf("account %s is absent from every inspected shard", id)
	}
	return owner, nil
}

func runAdapterRecovery(ctx context.Context, c Compose, api *API, provider string, state *demoState) error {
	key, err := newUUID()
	if err != nil {
		return err
	}
	return runAdapterRecoveryWithKey(ctx, c, api, provider, state, key)
}

func runAdapterRecoveryWithKey(ctx context.Context, c Compose, api *API, provider string, state *demoState, key string) error {
	if key == "" {
		return errors.New("top-up idempotency key is required")
	}
	cardBefore, err := inspectCard(ctx, provider)
	if err != nil {
		return fmt.Errorf("inspect card before top-up recovery: %w", err)
	}
	if cardBefore.ChargeCount == 1 {
		// A prior attempt may have completed the charge before the controller
		// lost its response. Reuse its stable key and resume the existing debit.
		if _, err = c.run(ctx, "exec", "-T", "payment-provider", "touch", "/tmp/wallet-demo-provider.release"); err != nil {
			return err
		}
		if err = c.stream(ctx, "start", "bank-service", "bank-card-adapter"); err != nil {
			return err
		}
		if err = waitAccount(ctx, api, state.accountA, "1000.00"); err != nil {
			return fmt.Errorf("resume charged top-up: %w", err)
		}
		id, retryErr := api.TopUp(ctx, state.accountA, key, "1000.00")
		if retryErr != nil {
			return fmt.Errorf("resume idempotent top-up: %w", retryErr)
		}
		cardAfter, inspectErr := inspectCard(ctx, provider)
		if inspectErr != nil {
			return inspectErr
		}
		if cardAfter.ChargeCount != 1 || cardAfter.RemainingAmount != "0.00" {
			return fmt.Errorf("resumed card evidence %+v, want exactly one charge", cardAfter)
		}
		state.topupID = id
		return nil
	}
	if cardBefore.InitialAmount != "1000.00" || cardBefore.ChargeCount != 0 || cardBefore.RemainingAmount != "1000.00" {
		return fmt.Errorf("card is not fresh before top-up: %+v", cardBefore)
	}
	// The demo-only provider gate makes the charge durable but withholds its
	// response until Bank is stopped, so the adapter must recover it after restart.
	api.Client = &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	done := make(chan struct{})
	var attempt topUpAttempt
	go func() {
		attempt.id, attempt.err = api.TopUp(ctx, state.accountA, key, "1000.00")
		close(done)
	}()
	if err = waitCardChargeOrRequest(ctx, provider, 1, 60*time.Second, done, &attempt); err != nil {
		return err
	}
	chargeEvidence, err := inspectCard(ctx, provider)
	if err != nil {
		return fmt.Errorf("inspect committed provider charge: %w", err)
	}
	if chargeEvidence.ChargeCount != 1 || chargeEvidence.RemainingAmount != "0.00" {
		return fmt.Errorf("provider charge checkpoint evidence %+v, want exactly one charge and zero remaining", chargeEvidence)
	}
	fmt.Printf("[recovery] provider durably charged card (remaining=%s, charges=%d); stopping Bank before release\n", chargeEvidence.RemainingAmount, chargeEvidence.ChargeCount)
	if err = c.stream(ctx, "stop", "-t", "0", "bank-service"); err != nil {
		return err
	}
	if _, err = c.run(ctx, "exec", "-T", "payment-provider", "touch", "/tmp/wallet-demo-provider.release"); err != nil {
		return fmt.Errorf("release provider response after stopping Bank: %w", err)
	}
	select {
	case <-done:
		if attempt.err == nil {
			return errors.New("top-up unexpectedly completed while Bank was stopped")
		}
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(25 * time.Second):
		return errors.New("top-up request did not return after provider charge")
	}
	if err = c.stream(ctx, "stop", "-t", "0", "bank-card-adapter"); err != nil {
		return err
	}
	if _, err = inspectCard(ctx, provider); err != nil {
		return err
	}
	if err = c.stream(ctx, "start", "bank-service"); err != nil {
		return err
	}
	if err = waitAccount(ctx, api, state.accountA, "0.00"); err != nil {
		return err
	}
	if err = c.stream(ctx, "start", "bank-card-adapter"); err != nil {
		return err
	}
	if err = waitAccount(ctx, api, state.accountA, "1000.00"); err != nil {
		return fmt.Errorf("adapter did not recover pending charge after restart: %w", err)
	}
	api.Client = &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	id, err := api.TopUp(ctx, state.accountA, key, "1000.00")
	if err != nil {
		return fmt.Errorf("idempotent top-up retry: %w", err)
	}
	if id == "" {
		return errors.New("top-up retry returned empty operation ID")
	}
	card, err := inspectCard(ctx, provider)
	if err != nil {
		return err
	}
	if card.InitialAmount != "1000.00" || card.RemainingAmount != "0.00" || card.ChargeCount != 1 {
		return fmt.Errorf("adapter retry changed card evidence: %+v", card)
	}
	state.topupID = id
	fmt.Printf("[recovery] adapter restarted; top-up operation=%s card=%s/%s charges=%d\n", id, card.RemainingAmount, card.InitialAmount, card.ChargeCount)
	return nil
}
func waitAccount(ctx context.Context, a *API, id, want string) error {
	last := "—"
	err := poll(ctx, 30*time.Second, 100*time.Millisecond, func() (bool, error) {
		out, err := a.Account(ctx, id)
		if err != nil {
			return false, err
		}
		last = out.Balance.Value
		return sameAmount(last, want), nil
	})
	if err != nil {
		return fmt.Errorf("счёт %s: ожидался баланс %s ₽, последнее чтение %s ₽: %w", id, want, last, err)
	}
	return nil
}
func waitHistoryID(ctx context.Context, a *API, id, operationID string) error {
	err := poll(ctx, 30*time.Second, 100*time.Millisecond, func() (bool, error) {
		ops, err := a.History(ctx, id)
		return containsOperation(ops, operationID), err
	})
	if err != nil {
		return fmt.Errorf("операция %s не появилась в истории счёта %s: %w", operationID, id, err)
	}
	return nil
}
func poll(ctx context.Context, timeout, interval time.Duration, fn func() (bool, error)) error {
	deadline := time.Now().Add(timeout)
	var last error
	for time.Now().Before(deadline) {
		ok, err := fn()
		if ok && err == nil {
			return nil
		}
		if err != nil {
			last = err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}
	if last != nil {
		return last
	}
	return fmt.Errorf("condition did not become true in %s", timeout)
}

func inspectCard(ctx context.Context, base string) (cardEvidence, error) {
	var out cardEvidence
	client := &http.Client{Timeout: 2 * time.Second}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/cards/tok_test_4242", nil)
	if err != nil {
		return out, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return out, fmt.Errorf("provider inspection HTTP %d: %s", resp.StatusCode, b)
	}
	err = json.NewDecoder(resp.Body).Decode(&out)
	return out, err
}
func waitCardChargeOrRequest(ctx context.Context, provider string, count int, timeout time.Duration, requestDone <-chan struct{}, result *topUpAttempt) error {
	deadline := time.Now().Add(timeout)
	var lastInspectionErr error
	for time.Now().Before(deadline) {
		select {
		case <-requestDone:
			evidence, err := inspectCard(ctx, provider)
			if err == nil && evidence.ChargeCount >= count {
				return nil
			}
			return fmt.Errorf("top-up returned before provider charge checkpoint (id=%q err=%v; card=%+v inspectErr=%v)", result.id, result.err, evidence, err)
		default:
		}
		evidence, err := inspectCard(ctx, provider)
		if err == nil && evidence.ChargeCount >= count {
			return nil
		}
		if err != nil {
			lastInspectionErr = err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	select {
	case <-requestDone:
		return fmt.Errorf("provider charge not confirmed within %s (top-up id=%q err=%v; last provider inspection error=%v)", timeout, result.id, result.err, lastInspectionErr)
	default:
		return fmt.Errorf("provider charge not confirmed within %s; top-up request remains pending; last provider inspection error=%v", timeout, lastInspectionErr)
	}
}
func fatalf(format string, args ...any) { fmt.Fprintf(os.Stderr, format+"\n", args...); os.Exit(1) }
