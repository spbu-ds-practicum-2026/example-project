package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewConsoleLabAcceptsPresetModesAndCreatesStableRunIDs(t *testing.T) {
	for _, mode := range []string{"full", "T1", "T2", "T3", "T4", "T5"} {
		lab, err := newConsoleLab(context.Background(), settings{project: "wallet-ui-test", gatewayPort: 18080, providerPort: 18054}, mode)
		if err != nil {
			t.Fatalf("newConsoleLab(%q): %v", mode, err)
		}
		if lab.state.accountA == lab.state.accountB || lab.state.transferIDs[0] == lab.state.transferIDs[1] {
			t.Fatalf("run IDs are not unique for %s", mode)
		}
		if lab.state.accountA == "" || lab.state.transferIDs[4] == "" {
			t.Fatalf("run IDs are incomplete for %s", mode)
		}
		if lab.topupKey == "" || lab.topupKey == lab.state.transferIDs[0] {
			t.Fatal("top-up needs an independent key")
		}
	}
}

func TestNewConsoleLabRejectsUnknownModeAndUnsafeProject(t *testing.T) {
	if _, err := newConsoleLab(context.Background(), settings{project: "wallet-ui-test"}, "T6"); err == nil {
		t.Fatal("unknown preset accepted")
	}
	if _, err := newConsoleLab(context.Background(), settings{project: "wallet ui"}, "T1"); err == nil {
		t.Fatal("unsafe Compose project accepted")
	}
}

func TestCheckConsoleBaselineChecksBothBalancesAndExactKnownHistory(t *testing.T) {
	const accountA, accountB = "account-a", "account-b"
	const topup, transfer = "topup-1", "transfer-1"
	state := demoState{accountA: accountA, accountB: accountB, topupID: topup, operationIDs: [5]string{transfer}}
	a := []Operation{{ID: topup, Type: "Topup", Direction: "CREDIT", Amount: Amount{"1000.00", "RUB"}}, {ID: transfer, SenderID: accountA, RecipientID: accountB, Type: "Transfer", Direction: "DEBIT", Amount: Amount{"100.00", "RUB"}}}
	b := []Operation{{ID: transfer, SenderID: accountA, RecipientID: accountB, Type: "Transfer", Direction: "CREDIT", Amount: Amount{"100.00", "RUB"}}}
	if err := checkConsoleBaseline(state, "900.00", "100.00", a, b, "900.00", "100.00", 2, 1); err != nil {
		t.Fatalf("valid baseline rejected: %v", err)
	}
	if err := checkConsoleBaseline(state, "800.00", "100.00", a, b, "900.00", "100.00", 2, 1); err == nil {
		t.Fatal("incorrect balance accepted")
	}
	b[0].Direction = "DEBIT"
	if err := checkConsoleBaseline(state, "900", "100", a, b, "900", "100", 2, 1); err == nil {
		t.Fatal("incorrect transfer direction accepted")
	}
	b[0].Direction = "CREDIT"
	state.topupID = "missing-topup"
	if err := checkConsoleBaseline(state, "900.00", "100.00", a, b, "900.00", "100.00", 2, 1); err == nil {
		t.Fatal("history missing expected top-up accepted")
	}
}

type inMemoryGateway struct{ http.Handler }

func (g inMemoryGateway) RoundTrip(req *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	g.ServeHTTP(w, req)
	return w.Result(), nil
}

func TestPendingTransferFinishesWhileAnalyticsLags(t *testing.T) {
	var committed atomic.Bool
	var historyReads atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST /accounts/A/transfers", func(w http.ResponseWriter, r *http.Request) {
		committed.Store(true)
		_ = json.NewEncoder(w).Encode(OperationResponse{OperationID: "t2"})
	})
	mux.HandleFunc("GET /accounts/{id}/balance", func(w http.ResponseWriter, r *http.Request) {
		a, b := "900.00", "100.00"
		if committed.Load() {
			a, b = "800.00", "200.00"
		}
		balance := a
		if r.PathValue("id") == "B" {
			balance = b
		}
		_ = json.NewEncoder(w).Encode(AccountResponse{AccountID: r.PathValue("id"), Balance: Amount{balance, "RUB"}})
	})
	mux.HandleFunc("GET /accounts/{id}/operations", func(w http.ResponseWriter, r *http.Request) {
		historyReads.Add(1)
		_ = json.NewEncoder(w).Encode(HistoryResponse{})
	})
	api := NewAPI("http://gateway.test")
	api.Client.Transport = inMemoryGateway{mux}
	l := consoleLab{api: api, state: demoState{accountA: "A", accountB: "B", transferIDs: [5]string{"k1", "k2"}}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := l.sendPendingTransfer(ctx, 1, "800.00", "200.00"); err != nil {
		t.Fatal(err)
	}
	if historyReads.Load() != 0 || l.state.operationIDs[1] != "t2" {
		t.Fatalf("pending T2 waited for history or lost the Bank operation")
	}
}

func TestOnlySessionImageTagsAreRemoved(t *testing.T) {
	const project = "wallet-ui-123"
	output := "wallet-course-patroni:pg17-4.0.6\npostgres:17-alpine\nwallet-ui-123-bank-service:latest\nwallet-ui-1234-bank-service:latest\nwallet-ui-123-bank-service:backup\n"
	tags := sessionImageTags(project, output)
	if len(tags) != 1 || tags[0] != "wallet-ui-123-bank-service:latest" {
		t.Fatalf("unexpected owned tags: %v", tags)
	}
}
