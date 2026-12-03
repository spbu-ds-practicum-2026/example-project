package service

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/spbu-ds-practicum-2026/example-project/services/bank-card-adapter/internal/provider"
	cardadapterv1 "github.com/spbu-ds-practicum-2026/example-project/services/bank-card-adapter/proto/cardadapter.v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func serveCharges(t *testing.T, store *provider.Store, dropReply bool) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request provider.ChargeRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			return
		}
		charge, err := store.Charge(request)
		if err != nil {
			t.Error(err)
			return
		}
		if dropReply {
			http.Error(w, "lost upstream response", http.StatusBadGateway)
			return
		}
		_ = json.NewEncoder(w).Encode(charge)
	}))
	t.Cleanup(server.Close)
	return server
}

func TestLostProviderReplySurvivesAdapterAndProviderRestart(t *testing.T) {
	dir := t.TempDir()
	providerPath := filepath.Join(dir, "provider.json")
	adapterPath := filepath.Join(dir, "adapter.json")
	store, err := provider.Open(providerPath)
	if err != nil {
		t.Fatal(err)
	}
	server := serveCharges(t, store, true)

	request := &cardadapterv1.TopUpRequest{AccountId: "wallet", Amount: "1000.00", CurrencyCode: "RUB", PaymentToken: "tok_test_4242", IdempotencyKey: "card-topup"}
	credits := 0
	deps := Dependencies{
		CheckAccount: func(context.Context, string) error { return nil },
		Charge:       HTTPCharger(server.URL),
		Credit: func(_ context.Context, r CreditRequest) (string, error) {
			if r.ChargeID == "" || r.Amount != request.Amount || r.IdempotencyKey != request.IdempotencyKey {
				t.Fatalf("unexpected credit %+v", r)
			}
			credits++
			return "bank-operation", nil
		},
	}
	adapter, err := Open(adapterPath, deps)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := adapter.TopUp(ctx, request); status.Code(err) != codes.Unavailable || credits != 0 {
		t.Fatalf("after lost provider reply: credits=%d, error=%v", credits, err)
	}

	server.Close()
	store, err = provider.Open(providerPath)
	if err != nil {
		t.Fatal(err)
	}
	deps.Charge = HTTPCharger(serveCharges(t, store, false).URL)
	adapter, err = Open(adapterPath, deps)
	if err != nil {
		t.Fatal(err)
	}
	if err := adapter.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	result, err := adapter.TopUp(ctx, request)
	if err != nil || result.GetOperationId() != "bank-operation" || credits != 1 {
		t.Fatalf("after recovery: reply=%v credits=%d error=%v", result, credits, err)
	}
	if card := store.InspectCard(request.PaymentToken); card.RemainingAmount != "0.00" || card.ChargeCount != 1 {
		t.Fatalf("after replay: card=%+v", card)
	}
}
