package main

import "testing"

func TestRecoveryTopupEvidenceRequiresOneHundredRubleCreditAndSingleCharge(t *testing.T) {
	state := demoState{topupID: "topup-1"}
	card := cardEvidence{InitialAmount: "1000.00", RemainingAmount: "900.00", ChargeCount: 1}
	history := []Operation{{ID: "topup-1", Type: "Topup", Direction: "CREDIT", Amount: Amount{"100.00", "RUB"}}}
	if err := verifyRecoveryTopupEvidence(state, card, history); err != nil {
		t.Fatalf("valid recovery evidence rejected: %v", err)
	}

	cases := []struct {
		name    string
		card    cardEvidence
		history []Operation
	}{
		{"duplicate charge", cardEvidence{"1000.00", "800.00", 2}, history},
		{"missing credit", card, nil},
		{"wrong direction", card, []Operation{{ID: "topup-1", Type: "Topup", Direction: "DEBIT", Amount: Amount{"100.00", "RUB"}}}},
		{"wrong amount", card, []Operation{{ID: "topup-1", Type: "Topup", Direction: "CREDIT", Amount: Amount{"1000.00", "RUB"}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := verifyRecoveryTopupEvidence(state, tc.card, tc.history); err == nil {
				t.Fatal("invalid recovery evidence accepted")
			}
		})
	}
}

func TestTopupRecordSummaryRequiresOneBankLedgerEntryForAccount(t *testing.T) {
	if err := verifyTopupRecordSummary("1:topup-1", "topup-1"); err != nil {
		t.Fatalf("valid top-up ledger summary rejected: %v", err)
	}
	for _, summary := range []string{"2:topup-1,topup-2", "1:other", "0:"} {
		if err := verifyTopupRecordSummary(summary, "topup-1"); err == nil {
			t.Errorf("ledger summary %q accepted", summary)
		}
	}
}

func TestRecoveryTransferEvidenceRequiresExactlyOneProjectionPerSide(t *testing.T) {
	state := demoState{topupID: "topup-1", operationIDs: [5]string{"transfer-1"}, accountA: "A", accountB: "B"}
	a := []Operation{
		{ID: "topup-1", Type: "Topup", Direction: "CREDIT", Amount: Amount{"100.00", "RUB"}},
		{ID: "transfer-1", SenderID: "A", RecipientID: "B", Type: "Transfer", Direction: "DEBIT", Amount: Amount{"100.00", "RUB"}},
	}
	b := []Operation{{ID: "transfer-1", SenderID: "A", RecipientID: "B", Type: "Transfer", Direction: "CREDIT", Amount: Amount{"100.00", "RUB"}}}
	if err := verifyRecoveryTransferEvidence(state, a, b); err != nil {
		t.Fatalf("valid transfer evidence rejected: %v", err)
	}

	if err := verifyRecoveryTransferEvidence(state, append(a, a[1]), b); err == nil {
		t.Fatal("duplicate sender projection accepted")
	}
	if err := verifyRecoveryTransferEvidence(state, a, nil); err == nil {
		t.Fatal("missing recipient credit accepted")
	}
	b[0].Direction = "DEBIT"
	if err := verifyRecoveryTransferEvidence(state, a, b); err == nil {
		t.Fatal("incorrect recipient direction accepted")
	}
}
