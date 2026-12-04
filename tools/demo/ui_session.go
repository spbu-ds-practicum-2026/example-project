package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

type uiLabDriver interface {
	Prepare(context.Context, func(string)) error
	Step(context.Context, string) (string, error)
	Close(context.Context) error
	observationTarget() uiObserveTarget
}

func (l *consoleLab) observationTarget() uiObserveTarget {
	labels := map[string]string{l.topupKey: "Пополнение"}
	switch l.mode {
	case "I2", "I3", "I4":
		labels[l.state.transferIDs[0]] = l.mode
	default:
		for i, key := range l.state.transferIDs {
			labels[key] = fmt.Sprintf("T%d", i+1)
		}
	}
	return uiObserveTarget{Compose: l.c, Gateway: l.api.BaseURL, Provider: l.provider,
		AccountA: l.state.accountA, AccountB: l.state.accountB, Labels: labels}
}

type labFactory func(context.Context, settings, string) (uiLabDriver, error)
type observationFunc func(context.Context, uiObserveTarget, uiEvidence) uiEvidence

type uiCommand struct {
	Mode    string `json:"mode"`
	Session string `json:"session"`
	Version uint64 `json:"version"`
	Confirm bool   `json:"confirm"`
	Action  string `json:"action"`
}

type uiEvent struct {
	Time     time.Time `json:"time"`
	Scenario string    `json:"scenario"`
	Text     string    `json:"text"`
	Expected string    `json:"expected"`
}

type uiScreen struct {
	Session  string     `json:"session"`
	Version  uint64     `json:"version"`
	Mode     string     `json:"mode"`
	Status   string     `json:"status"`
	Step     *uiStep    `json:"step"`
	Detail   string     `json:"detail"`
	Error    string     `json:"error"`
	Warning  string     `json:"warning"`
	Gateway  string     `json:"gateway"`
	ReadyAt  *time.Time `json:"readyAt,omitempty"`
	Evidence uiEvidence `json:"evidence"`
	Events   []uiEvent  `json:"events"`
}

type uiRun struct {
	ctx        context.Context
	cancel     context.CancelFunc
	screen     uiScreen
	steps      []uiStep
	index      int
	checkpoint uiCheckpoint
	checkedAt  time.Time
}

// mu guards displayed state. work serializes Docker ownership and mutations;
// HTTP readers can inspect the last observation throughout a failover.
type presenter struct {
	cfg             settings
	create          labFactory
	observe         observationFunc
	mu              sync.Mutex
	run             *uiRun
	closed          bool
	work            sync.Mutex
	driver          uiLabDriver
	stopDriver      context.CancelFunc
	observationDone chan struct{}
	refresh         chan chan struct{}
}

var errUIConflict = errors.New("экран изменился, обновите его состояние")

func newPresenter(cfg settings, create labFactory, observe observationFunc) *presenter {
	return &presenter{cfg: cfg, create: create, observe: observe}
}

func (p *presenter) snapshot() uiScreen {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.run == nil {
		return uiScreen{Status: "idle", Gateway: fmt.Sprintf("http://127.0.0.1:%d", p.cfg.gatewayPort)}
	}
	s := p.run.screen
	s.Events = append([]uiEvent(nil), s.Events...)
	return s
}

func (p *presenter) start(cmd uiCommand) error {
	steps := stepsFor(cmd.Mode)
	if len(steps) == 0 {
		return errors.New("неизвестный сценарий")
	}
	id, err := newUUID()
	if err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return errUIConflict
	}
	if p.run == nil {
		if cmd.Session != "" || cmd.Version != 0 {
			return errUIConflict
		}
	} else {
		if !cmd.Confirm || !p.matches(cmd) {
			return errUIConflict
		}
		p.run.cancel()
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &uiRun{ctx: ctx, cancel: cancel, steps: steps, checkpoint: initialCheckpoint(cmd.Mode),
		screen: uiScreen{Session: id, Version: 1, Mode: cmd.Mode, Status: "preparing", Gateway: fmt.Sprintf("http://127.0.0.1:%d", p.cfg.gatewayPort),
			Detail: "Подготавливаем отдельный стенд…"}}
	p.run = r
	go p.execute(r, "prepare")
	return nil
}

func (p *presenter) matches(cmd uiCommand) bool {
	return p.run != nil && p.run.screen.Session == cmd.Session && p.run.screen.Version == cmd.Version
}

func (p *presenter) step(cmd uiCommand) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || !p.matches(cmd) {
		return errUIConflict
	}
	r := p.run
	if (r.screen.Status != "ready" && r.screen.Status != "failed") || r.screen.Step == nil || cmd.Action != r.screen.Step.ID {
		return errUIConflict
	}
	r.screen.Status = "busy"
	r.screen.Detail = r.screen.Step.Label
	if cmd.Action == "prepare" {
		r.screen.Status = "preparing"
	}
	r.screen.Error = ""
	r.screen.Warning = ""
	r.screen.Version++
	go p.execute(r, cmd.Action)
	return nil
}

func (p *presenter) report(r *uiRun, message string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.run == r && r.ctx.Err() == nil {
		r.screen.Detail = message
	}
}

func (p *presenter) execute(r *uiRun, action string) {
	p.work.Lock()
	defer p.work.Unlock()
	if r.ctx.Err() != nil {
		return
	}
	var detail string
	var err error
	timeout := 5 * time.Minute
	if action == "prepare" {
		timeout = 15 * time.Minute
	}
	ctx, cancel := context.WithTimeout(r.ctx, timeout)
	defer cancel()
	if action == "prepare" {
		err = p.prepare(ctx, r)
		detail = "Исходные балансы и история проверены."
	} else {
		detail, err = p.driver.Step(ctx, action)
	}
	checkedAt := time.Now().UTC()
	if err == nil && p.refresh != nil {
		// Publish observations of this checkpoint before enabling the next
		// button. Otherwise a fast click can skip the evidence on screen.
		observed := make(chan struct{})
		select {
		case p.refresh <- observed:
			select {
			case <-observed:
			case <-ctx.Done():
				err = ctx.Err()
			}
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.run != r || r.ctx.Err() != nil {
		return
	}
	s := &r.screen
	s.Version++
	if err != nil {
		s.Status = "failed"
		s.Error = err.Error()
		if action == "prepare" {
			s.Step = &uiStep{"prepare", r.screen.Mode, "Повторить подготовку", "Создать чистый стенд и сверить исходное состояние."}
		}
		return
	}
	now := time.Now().UTC()
	scenario := "Подготовка"
	expected := "Балансы, история и компоненты соответствуют началу выбранного сценария."
	if action == "prepare" {
		s.ReadyAt = &now
	} else {
		scenario = r.steps[r.index].Scenario
		expected = r.steps[r.index].Expected
		r.checkpoint = afterStep(action, r.checkpoint)
		r.index++
	}
	r.checkedAt = checkedAt
	s.Detail = detail
	s.Events = append(s.Events, uiEvent{now, scenario, detail, expected})
	s.Status = "ready"
	if r.index < len(r.steps) {
		s.Step = &r.steps[r.index]
	} else {
		s.Status = "complete"
		s.Step = nil
	}
	s.Warning = driftWarning(r, s.Evidence)
}

func (p *presenter) prepare(ctx context.Context, r *uiRun) error {
	cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), 2*time.Minute)
	err := p.release(cleanupCtx)
	cancelCleanup()
	if err != nil {
		return fmt.Errorf("завершение прежнего стенда: %w", err)
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	life, cancel := context.WithCancel(r.ctx)
	cfg := p.cfg
	cfg.project = "wallet-ui-" + r.screen.Session
	driver, err := p.create(life, cfg, r.screen.Mode)
	if err != nil {
		cancel()
		return err
	}
	p.driver = driver
	p.stopDriver = cancel
	t := driver.observationTarget()
	t.Since = time.Now().UTC()
	p.mu.Lock()
	r.screen.Evidence = uiEvidence{Wallets: []uiWalletEvidence{{ID: t.AccountA}, {ID: t.AccountB}}}
	p.mu.Unlock()
	if p.observe != nil {
		p.observationDone = make(chan struct{})
		p.refresh = make(chan chan struct{})
		go p.observationLoop(life, r, t, p.refresh, p.observationDone)
	}
	return driver.Prepare(ctx, func(msg string) { p.report(r, msg) })
}

func (p *presenter) observationLoop(ctx context.Context, r *uiRun, t uiObserveTarget, refresh <-chan chan struct{}, done chan<- struct{}) {
	defer close(done)
	var previous uiEvidence
	var pending chan struct{}
	for ctx.Err() == nil {
		next := p.observe(ctx, t, previous)
		if ctx.Err() != nil {
			return
		}
		previous = next
		p.mu.Lock()
		if p.run == r {
			r.screen.Evidence = next
			r.screen.Warning = driftWarning(r, next)
		}
		p.mu.Unlock()
		if pending != nil {
			close(pending)
			pending = nil
		}
		timer := time.NewTimer(1500 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case pending = <-refresh:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func driftWarning(r *uiRun, e uiEvidence) string {
	if (r.screen.Status != "ready" && r.screen.Status != "complete") || len(e.Wallets) != 2 {
		return ""
	}
	cp := r.checkpoint
	var warnings []string
	for i, w := range e.Wallets {
		name := []string{"А", "Б"}[i]
		want := []int{cp.a, cp.b}[i]
		if want >= 0 && w.BalanceError == "" && w.BalanceAt.After(r.checkedAt) && !sameAmount(w.Balance, fmt.Sprint(want)) {
			warnings = append(warnings, fmt.Sprintf("счёт %s: ожидалось %d ₽, получено %s ₽", name, want, w.Balance))
		}
		count := []int{cp.historyA, cp.historyB}[i]
		if count >= 0 && w.HistoryError == "" && w.HistoryAt.After(r.checkedAt) && len(w.History) != count {
			warnings = append(warnings, fmt.Sprintf("история %s: ожидалось %d записей, получено %d", name, count, len(w.History)))
		}
	}
	return strings.Join(warnings, " · ")
}

// Called with work held, after cancellation of any in-flight action.
func (p *presenter) release(ctx context.Context) error {
	if p.driver == nil {
		return nil
	}
	p.stopDriver()
	if p.observationDone != nil {
		select {
		case <-p.observationDone:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := p.driver.Close(ctx); err != nil {
		return err
	}
	p.driver = nil
	p.stopDriver = nil
	p.observationDone = nil
	p.refresh = nil
	return nil
}

func (p *presenter) close(ctx context.Context) error {
	p.mu.Lock()
	p.closed = true
	if p.run != nil {
		p.run.cancel()
	}
	p.mu.Unlock()
	p.work.Lock()
	defer p.work.Unlock()
	return p.release(ctx)
}
