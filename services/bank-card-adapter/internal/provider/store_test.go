package provider

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"
)

func TestChargeIsDurableAndIdempotent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "charges.json")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	request := ChargeRequest{PaymentToken: "tok_test_4242", Amount: "10.00", CurrencyCode: "RUB", IdempotencyKey: "topup-1"}
	first, err := s.Charge(request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = Open(path); err != nil {
		t.Fatal(err)
	}
	reopened, _ := Open(path)
	second, err := reopened.Charge(request)
	if err != nil {
		t.Fatal(err)
	}
	if first.ChargeID != second.ChargeID {
		t.Fatalf("duplicate charge: %q != %q", first.ChargeID, second.ChargeID)
	}
	if reopened.ChargeCount() != 1 {
		t.Fatalf("want one durable charge, got %d", reopened.ChargeCount())
	}
}

func TestChargeRejectsReusedKeyWithDifferentRequest(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "charges.json"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Charge(ChargeRequest{PaymentToken: "tok_test_4242", Amount: "10.00", CurrencyCode: "RUB", IdempotencyKey: "same"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Charge(ChargeRequest{PaymentToken: "tok_test_4242", Amount: "11.00", CurrencyCode: "RUB", IdempotencyKey: "same"})
	if err == nil {
		t.Fatal("expected idempotency conflict")
	}
}

func TestSeededCardBalancePreventsOverspendAcrossKeysAndSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "charges.json")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	request := func(key, amount string) ChargeRequest {
		return ChargeRequest{PaymentToken: "tok_test_4242", Amount: amount, CurrencyCode: "RUB", IdempotencyKey: key}
	}
	first, err := s.Charge(request("one", "600.00"))
	if err != nil {
		t.Fatal(err)
	}
	dup, err := s.Charge(request("one", "600.00"))
	if err != nil {
		t.Fatal(err)
	}
	if dup.ChargeID != first.ChargeID {
		t.Fatal("same-key retry did not return original charge")
	}
	if _, err = s.Charge(request("two", "500.00")); err != ErrInsufficientFunds {
		t.Fatalf("want insufficient funds, got %v", err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = reopened.Charge(request("two", "400.00")); err != nil {
		t.Fatalf("remaining balance should be 400.00: %v", err)
	}
	if b := reopened.InspectCard("tok_test_4242"); b.RemainingAmount != "0.00" || b.ChargeCount != 2 {
		t.Fatalf("unexpected card evidence %+v", b)
	}
}

func TestChargeRejectsNonCanonicalOrOverflowingAmountsWithoutDebit(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "charges.json"))
	if err != nil {
		t.Fatal(err)
	}
	for i, amount := range []string{"00.00", "0001.00", "999999999999999999999999.00", "0.00"} {
		_, err = s.Charge(ChargeRequest{PaymentToken: "tok_test_4242", Amount: amount, CurrencyCode: "RUB", IdempotencyKey: fmt.Sprintf("bad-%d", i)})
		if !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("amount %q should be invalid, got %v", amount, err)
		}
	}
	if got := s.InspectCard("tok_test_4242").RemainingAmount; got != "1000.00" {
		t.Fatalf("invalid amounts changed balance to %s", got)
	}
}
