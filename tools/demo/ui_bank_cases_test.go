package main

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestConfigureBankCasesSelectsRequiredPlacements(t *testing.T) {
	for _, mode := range []string{"I3", "I4"} {
		t.Run(mode, func(t *testing.T) {
			s, err := newDemoState()
			if err != nil {
				t.Fatal(err)
			}
			if err = configureBankCase(&s, mode); err != nil {
				t.Fatal(err)
			}
			nodes := []string{"shard-a", "shard-b"}
			if ownerFor(s.accountA, nodes, 128) != s.initialOwnerA || ownerFor(s.accountB, nodes, 128) != s.initialOwnerB {
				t.Fatal("control account owners do not match configured owners")
			}
			if mode == "I3" {
				if s.initialOwnerA == s.initialOwnerB || s.movingAccount != "" {
					t.Fatalf("unexpected I3 setup: %+v", s)
				}
				return
			}
			if s.movingAccount == "" || ownerFor(s.movingAccount, nodes, 128) == "shard-c" || ownerFor(s.movingAccount, []string{"shard-a", "shard-b", "shard-c"}, 128) != "shard-c" {
				t.Fatalf("moving account placement is invalid: %+v", s)
			}
			if ownerFor(s.accountA, []string{"shard-a", "shard-b", "shard-c"}, 128) != "shard-a" || ownerFor(s.accountB, []string{"shard-a", "shard-b", "shard-c"}, 128) != "shard-b" {
				t.Fatal("I4 control account would move")
			}
		})
	}
}

func TestTransferAmountUsesBankTransferPayloadAmount(t *testing.T) {
	var got map[string]any
	api := NewAPI("http://gateway.test")
	api.Client.Transport = inMemoryGateway{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/accounts/from/transfers" {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Error(err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"operationId":"op-30"}`))
	})}
	op, err := api.TransferAmount(context.Background(), "from", "to", "same-key", "30.00")
	if err != nil {
		t.Fatal(err)
	}
	if op != "op-30" {
		t.Fatalf("operation ID = %q", op)
	}
	if got["transferId"] != "same-key" || got["recipientId"] != "to" {
		t.Fatalf("request body = %#v", got)
	}
	amount, ok := got["amount"].(map[string]any)
	if !ok || amount["value"] != "30.00" || amount["currencyCode"] != "RUB" {
		t.Fatalf("request amount = %#v", got["amount"])
	}
}

func TestI3RequiresEightConcurrentIdenticalRequestsAndMatchingResponses(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	api := NewAPI("http://gateway.test")
	var calls atomic.Int32
	allStarted := make(chan struct{})
	api.Client.Transport = inMemoryGateway{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Key       string `json:"transferId"`
			Recipient string `json:"recipientId"`
			Amount    Amount `json:"amount"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Key != "K" || body.Recipient != "B" || body.Amount != (Amount{"1.00", "RUB"}) || r.URL.Path != "/accounts/A/transfers" {
			t.Errorf("unexpected parallel request: %+v, %v", body, err)
		}
		n := calls.Add(1)
		if n == 8 {
			close(allStarted)
		}
		select {
		case <-ctx.Done():
			http.Error(w, "timed out waiting for all eight requests", 500)
			return
		case <-allStarted:
		}
		id := "shared"
		if n == 8 {
			id = "different"
		}
		_ = json.NewEncoder(w).Encode(OperationResponse{OperationID: id})
	})}
	l := consoleLab{api: api, state: demoState{accountA: "A", accountB: "B", transferIDs: [5]string{"K"}}}
	_, err := l.bankI3(ctx)
	if calls.Load() != 8 || err == nil || !strings.Contains(err.Error(), "разные operationId") {
		t.Fatalf("requests=%d, error=%v", calls.Load(), err)
	}
}
