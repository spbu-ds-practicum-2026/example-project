package domain

import "testing"

func TestMinorUnitArithmetic(t *testing.T) {
	cases := []struct{ input, want string }{{"1", "1.00"}, {"0.1", "0.10"}, {"0002.05", "2.05"}, {"999999.99", "999999.99"}}
	for _, tc := range cases {
		got, err := ParseMinorUnits(tc.input)
		if err != nil {
			t.Fatalf("ParseMinorUnits(%q): %v", tc.input, err)
		}
		if FormatMinorUnits(got) != tc.want {
			t.Errorf("ParseMinorUnits(%q) = %s, want %s", tc.input, FormatMinorUnits(got), tc.want)
		}
	}
	if got, err := SubtractAmounts("100.00", "0.01"); err != nil || got != "99.99" {
		t.Fatalf("subtract: got %q, err %v", got, err)
	}
	if got, err := AddAmounts("0.10", "0.20"); err != nil || got != "0.30" {
		t.Fatalf("add: got %q, err %v", got, err)
	}
}

func TestInvalidMinorUnitAmounts(t *testing.T) {
	for _, input := range []string{"", "0", "0.00", "-1.00", "1.001", "NaN", "1e3", "999999999999999999999999"} {
		if _, err := ParseMinorUnits(input); err == nil {
			t.Errorf("ParseMinorUnits(%q) unexpectedly succeeded", input)
		}
	}
}

func TestNumeric15Scale2OverflowIsRejectedBeforeCredit(t *testing.T) {
	if got, err := ParseMinorUnits("9999999999999.99"); err != nil || got != MaxMoneyMinorUnits {
		t.Fatalf("maximum money value got=%d err=%v", got, err)
	}
	if _, err := AddAmounts("9999999999999.99", "0.01"); err != ErrAmountOverflow {
		t.Fatalf("overflow error=%v", err)
	}
	a := Account{Balance: Amount{Value: "9999999999999.99", CurrencyCode: "RUB"}, ReservedCredit: Amount{Value: "0.00", CurrencyCode: "RUB"}}
	if err := a.CanCredit(Amount{Value: "0.01", CurrencyCode: "RUB"}); err != ErrAmountOverflow {
		t.Fatalf("CanCredit overflow error=%v", err)
	}
}
