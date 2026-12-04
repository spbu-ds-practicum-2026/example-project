package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestWaitForReleaseFileHasNoFixedPauseLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "release")
	done := make(chan error, 1)
	go func() { done <- waitForReleaseFile(context.Background(), path) }()
	select {
	case err := <-done:
		t.Fatalf("wait returned before release file existed: %v", err)
	case <-time.After(250 * time.Millisecond):
	}
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("wait did not finish after release file was created")
	}
}

func TestWaitForReleaseFileCanBeCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := waitForReleaseFile(ctx, filepath.Join(t.TempDir(), "missing"))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context cancellation", err)
	}
}

func TestHoldTargetIsRequiredAndScopedToOneAccount(t *testing.T) {
	if err := validateHoldTarget("/tmp/release", ""); err == nil {
		t.Fatal("hold file without target accepted")
	}
	if err := validateHoldTarget("", "account-b"); err == nil {
		t.Fatal("target without hold file accepted")
	}
	if err := validateHoldTarget("/tmp/release", "account-b"); err != nil {
		t.Fatalf("valid target rejected: %v", err)
	}
	if !holdAfterStartedFor("account-b", "account-b") {
		t.Fatal("target account was not held")
	}
	if holdAfterStartedFor("account-a", "account-b") {
		t.Fatal("unrelated account would be held")
	}
}
