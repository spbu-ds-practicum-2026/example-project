package main

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type testConsoleLab struct {
	calls       atomic.Int32
	closed      atomic.Bool
	stepStarted chan struct{}
}

func (*testConsoleLab) Prepare(context.Context, func(string)) error { return nil }
func (l *testConsoleLab) Step(ctx context.Context, id string) (string, error) {
	l.calls.Add(1)
	close(l.stepStarted)
	<-ctx.Done()
	return "", ctx.Err()
}
func (l *testConsoleLab) Close(context.Context) error      { l.closed.Store(true); return nil }
func (*testConsoleLab) observationTarget() uiObserveTarget { return uiObserveTarget{} }

func waitScreen(t *testing.T, p *presenter, status string) uiScreen {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); {
		s := p.snapshot()
		if s.Status == status {
			return s
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("wanted %s, got %+v", status, p.snapshot())
	return uiScreen{}
}

func TestPresenterSwitchClosesOldRunAndRejectsLateActions(t *testing.T) {
	first := &testConsoleLab{stepStarted: make(chan struct{})}
	next := &testConsoleLab{}
	var count atomic.Int32
	p := newPresenter(settings{}, func(context.Context, settings, string) (uiLabDriver, error) {
		if count.Add(1) == 1 {
			return first, nil
		}
		if !first.closed.Load() {
			return nil, errors.New("old run still owns resources")
		}
		return next, nil
	}, nil)
	t.Cleanup(func() { _ = p.close(context.Background()) })
	if err := p.start(uiCommand{Mode: "full"}); err != nil {
		t.Fatal(err)
	}
	s := waitScreen(t, p, "ready")
	click := uiCommand{Session: s.Session, Version: s.Version, Action: s.Step.ID}
	if err := p.step(click); err != nil {
		t.Fatal(err)
	}
	<-first.stepStarted
	_ = p.step(click)
	if first.calls.Load() != 1 {
		t.Fatal("duplicate ran twice")
	}
	now := p.snapshot()
	change := uiCommand{Session: now.Session, Version: now.Version, Mode: "T4"}
	if err := p.start(change); err == nil {
		t.Fatal("unconfirmed switch accepted")
	}
	change.Confirm = true
	if err := p.start(change); err != nil {
		t.Fatal(err)
	}
	s = waitScreen(t, p, "ready")
	if s.Mode != "T4" || s.Session == now.Session || s.Step.ID != "stop-master" {
		t.Fatalf("new run %+v", s)
	}
	if err := p.step(click); err == nil {
		t.Fatal("old run accepted")
	}
}

type retryingLab struct{ testConsoleLab }

func (l *retryingLab) Step(_ context.Context, id string) (string, error) {
	if l.calls.Add(1) == 1 {
		return "", errors.New("проверка временно недоступна")
	}
	return "RabbitMQ остановлен", nil
}

func TestPresenterRetriesFailedActionInSameLabAndPairsItsEvidence(t *testing.T) {
	lab := &retryingLab{}
	var runs atomic.Int32
	p := newPresenter(settings{}, func(context.Context, settings, string) (uiLabDriver, error) {
		runs.Add(1)
		return lab, nil
	}, nil)
	t.Cleanup(func() { _ = p.close(context.Background()) })
	if err := p.start(uiCommand{Mode: "T2"}); err != nil {
		t.Fatal(err)
	}
	s := waitScreen(t, p, "ready")
	click := func(s uiScreen) {
		t.Helper()
		if err := p.step(uiCommand{Session: s.Session, Version: s.Version, Action: s.Step.ID}); err != nil {
			t.Fatal(err)
		}
	}
	click(s)
	failed := waitScreen(t, p, "failed")
	if failed.Step.ID != "stop-broker" || failed.Error == "" {
		t.Fatalf("lost failed action: %+v", failed)
	}
	click(failed)
	ready := waitScreen(t, p, "ready")
	last := ready.Events[len(ready.Events)-1]
	if runs.Load() != 1 || lab.closed.Load() || ready.Session != s.Session || ready.Step.ID != "send-t2" || ready.Error != "" || last.Text != "RabbitMQ остановлен" || last.Expected != s.Step.Expected {
		t.Fatalf("unexpected state after retry: %+v", ready)
	}
}

func TestDriftWarningRequiresFreshSuccessfulReadAtCheckpoint(t *testing.T) {
	at := time.Now()
	r := &uiRun{screen: uiScreen{Status: "ready"}, checkpoint: initialCheckpoint("T4"), checkedAt: at}
	e := uiEvidence{Wallets: []uiWalletEvidence{{Balance: "699.00", BalanceAt: at.Add(time.Second)}, {Balance: "300.00", BalanceAt: at.Add(time.Second)}}}
	if driftWarning(r, e) == "" {
		t.Fatal("manual balance change was missed")
	}
	e.Wallets[0].BalanceError = "временно недоступен"
	if driftWarning(r, e) != "" {
		t.Fatal("read failure reported as a balance change")
	}
	e.Wallets[0].BalanceError = ""
	e.Wallets[0].BalanceAt = at.Add(-time.Second)
	if driftWarning(r, e) != "" {
		t.Fatal("stale balance from prior checkpoint reported as a change")
	}
}
