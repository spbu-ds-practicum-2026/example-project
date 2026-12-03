package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spbu-ds-practicum-2026/example-project/services/bank-card-adapter/internal/provider"
)

func TestDemoReleaseGateKeepsCardInspectionAvailable(t *testing.T) {
	store, err := provider.Open(filepath.Join(t.TempDir(), "provider.json"))
	if err != nil {
		t.Fatal(err)
	}
	releaseFile := filepath.Join(t.TempDir(), "release")
	server := httptest.NewServer(newMux(store, releaseFile))
	defer server.Close()

	chargeResult := make(chan *http.Response, 1)
	chargeErr := make(chan error, 1)
	go func() {
		resp, err := http.Post(server.URL+"/charges", "application/json", strings.NewReader(`{"paymentToken":"tok_test_4242","amount":"1000.00","currencyCode":"RUB","idempotencyKey":"gate-test"}`))
		if err != nil {
			chargeErr <- err
			return
		}
		chargeResult <- resp
	}()

	deadline := time.Now().Add(time.Second)
	for store.ChargeCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if store.ChargeCount() != 1 {
		t.Fatal("charge was not durably recorded")
	}
	inspectResp, err := http.Get(server.URL + "/cards/tok_test_4242")
	if err != nil {
		t.Fatalf("GET /cards while charge response is gated: %v", err)
	}
	var evidence provider.CardInspection
	if err = json.NewDecoder(inspectResp.Body).Decode(&evidence); err != nil {
		inspectResp.Body.Close()
		t.Fatal(err)
	}
	inspectResp.Body.Close()
	if inspectResp.StatusCode != http.StatusOK || evidence.ChargeCount != 1 || evidence.RemainingAmount != "0.00" {
		t.Fatalf("unexpected card evidence during gate: HTTP %d %+v", inspectResp.StatusCode, evidence)
	}
	select {
	case resp := <-chargeResult:
		resp.Body.Close()
		t.Fatal("charge response escaped before release")
	case err := <-chargeErr:
		t.Fatalf("charge request failed before release: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	if err := os.WriteFile(releaseFile, []byte("release"), 0o600); err != nil {
		t.Fatal(err)
	}
	select {
	case resp := <-chargeResult:
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("released charge returned HTTP %d", resp.StatusCode)
		}
	case err := <-chargeErr:
		t.Fatalf("released charge request failed: %v", err)
	case <-time.After(time.Second):
		t.Fatal("charge response did not resume after release")
	}
}

func TestDemoReleaseGateHonorsRequestCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	released, err := waitForRelease(ctx, filepath.Join(t.TempDir(), "absent"))
	if err != nil || released {
		t.Fatalf("waitForRelease = %v, %v; want false,nil", released, err)
	}
}
