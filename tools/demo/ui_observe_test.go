package main

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestParseUIOutboxCorrelatesScenarioAndShard(t *testing.T) {
	labels := map[string]string{"transfer-key-t2": "T2"}
	rows, err := parseUIOutbox("event-1|operation-1|2026-12-04 10:11:12+00|3|2026-12-04 10:11:20+00|transfer-key-t2\n", "shard-B", labels)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("rows=%d", len(rows))
	}
	r := rows[0]
	if r.ID != "event-1" || r.EventID != "event-1" || r.OperationID != "operation-1" || r.Scenario != "T2" || r.Shard != "shard-B" || r.Attempts != 3 {
		t.Fatalf("unexpected outbox evidence: %+v", r)
	}
}

func TestParseUILogsPreservesInstanceTimeAndRedactsSecrets(t *testing.T) {
	logs := parseUILogs("wallet-demo-bank-service-2 | 2026-12-04T10:11:12.123456789Z [Bank] event_id=abc ACK token=abc123\n", "bank-service", time.Time{})
	if len(logs) != 1 {
		t.Fatalf("logs=%d", len(logs))
	}
	if logs[0].Instance != "wallet-demo-bank-service-2" || logs[0].Service != "bank-service" || logs[0].Time != "2026-12-04T10:11:12.123456789Z" {
		t.Fatalf("unexpected parsed log: %+v", logs[0])
	}
	if strings.Contains(logs[0].Text, "abc123") || !strings.Contains(logs[0].Text, "[REDACTED]") {
		t.Fatalf("secret was not redacted: %q", logs[0].Text)
	}
}

func TestParseUILogsFiltersOlderTimestampAndBounds(t *testing.T) {
	since := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	got := parseUILogs("svc-1 | 2026-12-04T09:59:59Z old\nsvc-1 | 2026-12-04T10:00:01Z current\n", "analytics-service", since)
	if len(got) != 1 || !strings.Contains(got[0].Text, "current") {
		t.Fatalf("unexpected filtered logs: %+v", got)
	}
	if len(parseUILogs("svc-1 | not-a-time free text\n", "analytics-service", since)) != 1 {
		t.Fatal("untimestamped lines should remain observable")
	}
}

func TestComposePrefixesAreServiceNames(t *testing.T) {
	logs := parseUILogs("bank-service-2 | 2026-12-04T10:00:01Z published\netcd-3-1 | 2026-12-04T10:00:01Z election\n", "", time.Time{})
	if len(logs) != 2 || logs[0].Service != "bank-service" || logs[1].Service != "etcd-3" {
		t.Fatalf("unfilterable services: %+v", logs)
	}
}

func TestPatroniDisplaysOnlySynchronousStreamingReplicas(t *testing.T) {
	members := []PatroniMember{{"shard-a-1", "leader", "running"}, {"shard-a-2", "sync_standby", "streaming"}, {"shard-a-3", "replica", "streaming"}}
	state := shardEvidence(members)
	if state.Primary != "shard-a-1" || len(state.Synchronous) != 1 || state.Synchronous[0] != "shard-a-2" {
		t.Fatalf("unexpected roles: %+v", state)
	}
}

func TestOutboxConfirmationAndRedeliveryRemainVisibleDuringLecturePause(t *testing.T) {
	ack := uiLogEvidence{Time: "000", Instance: "analytics-service-1", Service: "analytics-service", Text: "[Analytics] ACK operationId=T2 redelivered=true"}
	fresh := make([]uiLogEvidence, 130)
	for i := range fresh {
		fresh[i] = uiLogEvidence{Time: fmt.Sprintf("%03d", i+1), Instance: ack.Instance, Service: ack.Service, Text: "health check"}
	}
	logs := mergeConsoleLogs([]uiLogEvidence{ack}, fresh)
	if len(logs) != 101 || logs[0] != ack {
		t.Fatalf("lost redelivery evidence after %d lines of traffic", len(fresh))
	}
}
