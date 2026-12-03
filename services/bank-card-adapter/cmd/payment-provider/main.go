package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/spbu-ds-practicum-2026/example-project/services/bank-card-adapter/internal/provider"
)

func main() {
	path := env("PAYMENT_PROVIDER_DB", "./data/provider.json")
	store, err := provider.Open(path)
	if err != nil {
		log.Fatal(err)
	}
	releaseFile := os.Getenv("PAYMENT_PROVIDER_RELEASE_FILE")
	handler := newMux(store, releaseFile)
	addr := ":" + env("PORT", "50054")
	log.Printf("local payment provider listening on %s", addr)
	log.Fatal(http.ListenAndServe(addr, handler))
}

func newMux(store *provider.Store, releaseFile string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /charges", func(w http.ResponseWriter, r *http.Request) {
		var req provider.ChargeRequest
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil {
			http.Error(w, "invalid JSON charge", http.StatusBadRequest)
			return
		}
		resp, err := store.Charge(req)
		if errors.Is(err, provider.ErrPaymentDeclined) {
			http.Error(w, "payment declined", http.StatusPaymentRequired)
			return
		}
		if errors.Is(err, provider.ErrInsufficientFunds) {
			http.Error(w, "insufficient card balance", http.StatusPaymentRequired)
			return
		}
		if errors.Is(err, provider.ErrInvalidRequest) {
			http.Error(w, "invalid charge request", http.StatusBadRequest)
			return
		}
		if errors.Is(err, provider.ErrConflict) {
			http.Error(w, "idempotency conflict", http.StatusConflict)
			return
		}
		if err != nil {
			http.Error(w, "provider unavailable", http.StatusInternalServerError)
			return
		}
		released, err := waitForRelease(r.Context(), releaseFile)
		if err != nil {
			http.Error(w, "provider release gate: "+err.Error(), http.StatusInternalServerError)
			return
		}
		if !released {
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	})
	mux.HandleFunc("GET /cards/{token}", func(w http.ResponseWriter, r *http.Request) {
		inspection := store.InspectCard(r.PathValue("token"))
		if inspection.ChargeCount == 0 && inspection.InitialAmount == "" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(inspection)
	})
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	return mux
}

// waitForRelease is configured only by the demo Compose overlay. Charge is
// already durable before this wait; card inspection remains independently
// available so the runner can verify commit, stop Bank, then release the reply.
func waitForRelease(ctx context.Context, path string) (bool, error) {
	if path == "" {
		return true, nil
	}
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		_, err := os.Stat(path)
		if err == nil {
			return true, nil
		}
		if !os.IsNotExist(err) {
			return false, fmt.Errorf("stat release file: %w", err)
		}
		select {
		case <-ctx.Done():
			return false, nil
		case <-ticker.C:
		}
	}
}
func env(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}
