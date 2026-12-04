package main

import (
	"context"
	"strings"
	"testing"
)

func TestShardStepsRequireTheirPreconditions(t *testing.T) {
	l := &consoleLab{}
	for _, tc := range []struct{ id, want string }{
		{"send-t4", "остановку мастера"},
		{"return-master", "T4"},
		{"send-t5", "перенос"},
		{"finish-move", "T5"},
	} {
		t.Run(tc.id, func(t *testing.T) {
			_, err := l.shardStep(context.Background(), tc.id)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want text %q", err, tc.want)
			}
		})
	}
}

func TestShardStepRejectsUnknownAction(t *testing.T) {
	_, err := (&consoleLab{}).shardStep(context.Background(), "rebalance-now")
	if err == nil || !strings.Contains(err.Error(), "неизвестный шаг") {
		t.Fatalf("error = %v, want unknown action error", err)
	}
}

func TestWaitShardJobsReturnsWhenNoMoveIsRunning(t *testing.T) {
	if err := (&consoleLab{}).waitShardJobs(context.Background()); err != nil {
		t.Fatalf("waitShardJobs without a job: %v", err)
	}
}

func TestStopCommandCanBeRetriedWhenContainerIsAlreadyStopped(t *testing.T) {
	if !stopCommandCompleted(context.DeadlineExceeded, "exited") {
		t.Fatal("observed exited container should confirm a lost stop response")
	}
	if stopCommandCompleted(context.DeadlineExceeded, "running") {
		t.Fatal("running container must not confirm failed stop")
	}
	if !stopCommandCompleted(nil, "running") {
		t.Fatal("successful stop command should be accepted for postcondition check")
	}
}

func TestMoveResumeRequiresDurableActivePhaseAndCommandError(t *testing.T) {
	for _, phase := range []string{"STARTED", "COPIED", "ROUTED"} {
		if !canResumeMove(phase, context.DeadlineExceeded) {
			t.Fatalf("phase %s should resume", phase)
		}
	}
	for _, phase := range []string{"", "CLEANED", "UNKNOWN"} {
		if canResumeMove(phase, context.DeadlineExceeded) {
			t.Fatalf("phase %s must not resume", phase)
		}
	}
	if canResumeMove("STARTED", nil) {
		t.Fatal("successful command must not be resumed")
	}
}
