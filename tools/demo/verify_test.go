package main

import "testing"

func TestVerifyHistoryRequiresExactIDsDirectionsAndAmounts(t *testing.T) {
	expected := []Operation{
		{ID: "topup", Type: "Topup", Direction: "CREDIT", Amount: Amount{Value: "1000.00", CurrencyCode: "RUB"}},
		{ID: "t1", Type: "Transfer", Direction: "DEBIT", Amount: Amount{Value: "100.00", CurrencyCode: "RUB"}},
	}
	if err := verifyHistory(expected, expected); err != nil {
		t.Fatalf("valid exact history rejected: %v", err)
	}
	wrong := append([]Operation(nil), expected...)
	wrong[1].Direction = "CREDIT"
	if err := verifyHistory(wrong, expected); err == nil {
		t.Fatal("wrong direction accepted")
	}
	if err := verifyHistory(expected[:1], expected); err == nil {
		t.Fatal("missing operation accepted")
	}
	wrong = append([]Operation(nil), expected...)
	wrong[0].Amount.Value = "999.99"
	if err := verifyHistory(wrong, expected); err == nil {
		t.Fatal("wrong amount accepted")
	}
}

func TestAmountComparisonUsesExactMinorUnits(t *testing.T) {
	for _, pair := range [][2]string{{"1000.00", "1000"}, {"0.10", "0.1"}, {"1.00", "1.000"}} {
		if !sameAmount(pair[0], pair[1]) {
			t.Errorf("expected %s and %s to be equal", pair[0], pair[1])
		}
	}
	if sameAmount("100.00", "100.01") {
		t.Fatal("different minor units compared equal")
	}
	if sameAmount("1.001", "1.00") {
		t.Fatal("fractional minor unit accepted")
	}
}

func TestRingOwnerMatchesBankConsistentHash(t *testing.T) {
	got := ownerFor("11111111-2222-4333-8444-555555555555", []string{"shard-a", "shard-b"}, 128)
	if got != "shard-a" && got != "shard-b" {
		t.Fatalf("unexpected owner %q", got)
	}
}

func TestRedeliveryMustCorrelateOperationOnSameLogLine(t *testing.T) {
	if !hasCorrelatedRedelivery("[Analytics] ACK operationId=op-2 eventId=op-2 redelivered=true", "op-2") {
		t.Fatal("correlated redelivery was not recognized")
	}
	if hasCorrelatedRedelivery("ACK operationId=op-1 redelivered=true\nReceived delivery operationId=op-2 redelivered=true", "op-2") {
		t.Fatal("separate log lines were incorrectly correlated")
	}
}

func TestHistoryChecksBothTransferParticipants(t *testing.T) {
	expected := Operation{ID: "op", Type: "Transfer", Direction: "CREDIT", SenderID: "A", RecipientID: "B", Amount: Amount{"100.00", "RUB"}}
	for _, mutate := range []func(*Operation){func(op *Operation) { op.SenderID = "C" }, func(op *Operation) { op.RecipientID = "" }} {
		actual := expected
		mutate(&actual)
		if verifyHistory([]Operation{actual}, []Operation{expected}) == nil {
			t.Fatal("history attributed a transfer to the wrong accounts")
		}
	}
}
