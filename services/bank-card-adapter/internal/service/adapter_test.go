package service

import (
	"context"
	"errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"path/filepath"
	"testing"

	cardadapterv1 "github.com/spbu-ds-practicum-2026/example-project/services/bank-card-adapter/proto/cardadapter.v1"
)

func TestTopUpResumesAfterBankFailureWithoutRecharging(t *testing.T) {
	var charges, credits int
	bankErr := true
	deps := Dependencies{
		CheckAccount: func(context.Context, string) error { return nil },
		Charge: func(_ context.Context, req ChargeRequest) (ChargeResult, error) {
			charges++
			return ChargeResult{ChargeID: "charge-1"}, nil
		},
		Credit: func(_ context.Context, req CreditRequest) (string, error) {
			credits++
			if bankErr {
				return "", errors.New("bank unavailable")
			}
			return "operation-1", nil
		},
	}
	path := filepath.Join(t.TempDir(), "adapter.json")
	a, err := Open(path, deps)
	if err != nil {
		t.Fatal(err)
	}
	req := &cardadapterv1.TopUpRequest{AccountId: "acct", Amount: "12.00", CurrencyCode: "RUB", IdempotencyKey: "key-1", PaymentToken: "tok_test_4242"}
	if _, err := a.TopUp(context.Background(), req); err == nil {
		t.Fatal("expected bank failure")
	}
	if charges != 1 || credits != 1 {
		t.Fatalf("calls charge=%d credit=%d", charges, credits)
	}
	bankErr = false
	b, err := Open(path, deps)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if charges != 1 || credits != 2 {
		t.Fatalf("recovery should not charge again: charge=%d credit=%d", charges, credits)
	}
	resp, err := b.TopUp(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.OperationId != "operation-1" {
		t.Fatalf("unexpected operation id %q", resp.OperationId)
	}
	if charges != 1 || credits != 2 {
		t.Fatalf("completed retry repeated work: charge=%d credit=%d", charges, credits)
	}
}

func TestDeclinedPaymentIsTerminalAcrossRestart(t *testing.T) {
	charges := 0
	deps := Dependencies{
		CheckAccount: func(context.Context, string) error { return nil },
		Charge: func(context.Context, ChargeRequest) (ChargeResult, error) {
			charges++
			return ChargeResult{}, ErrPaymentDeclined
		},
		Credit: func(context.Context, CreditRequest) (string, error) {
			t.Fatal("declined card credited the wallet")
			return "", nil
		},
	}
	path := filepath.Join(t.TempDir(), "adapter.json")
	request := &cardadapterv1.TopUpRequest{AccountId: "acct", Amount: "1.00", CurrencyCode: "RUB", IdempotencyKey: "key", PaymentToken: "declined"}
	a, err := Open(path, deps)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.TopUp(context.Background(), request); err == nil {
		t.Fatal("expected decline")
	}
	a, err = Open(path, deps)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := a.TopUp(context.Background(), request); err == nil {
		t.Fatal("expected same decline")
	}
	if charges != 1 {
		t.Fatalf("card provider received %d attempts, want 1", charges)
	}
}

func TestUnknownAccountNeverCharges(t *testing.T) {
	deps := Dependencies{CheckAccount: func(context.Context, string) error { return status.Error(codes.NotFound, "missing") }, Charge: func(context.Context, ChargeRequest) (ChargeResult, error) {
		t.Fatal("charged a card for an unknown account")
		return ChargeResult{}, nil
	}}
	a, err := Open(filepath.Join(t.TempDir(), "state.json"), deps)
	if err != nil {
		t.Fatal(err)
	}
	_, err = a.TopUp(context.Background(), &cardadapterv1.TopUpRequest{AccountId: "acct", Amount: "1.00", CurrencyCode: "RUB", IdempotencyKey: "key", PaymentToken: "token"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("got %v", err)
	}
}
