package repository

import "testing"

func TestFormatAmountKeepsTwoFractionalDigitsWithoutFloatConversion(t *testing.T) {
	for input, expected := range map[string]string{
		"12":      "12.00",
		"12.5":    "12.50",
		"12.50":   "12.50",
		"0.01":    "0.01",
		"1000000": "1000000.00",
	} {
		got, err := formatAmount(input)
		if err != nil {
			t.Errorf("formatAmount(%q) error = %v", input, err)
			continue
		}
		if got != expected {
			t.Errorf("formatAmount(%q) = %q, want %q", input, got, expected)
		}
	}
}

func TestFormatAmountRejectsInvalidClickHouseValue(t *testing.T) {
	for _, value := range []string{"", ".50", "12.345", "12.a0", "-12.00"} {
		if got, err := formatAmount(value); err == nil {
			t.Errorf("formatAmount(%q) = %q, want error", value, got)
		}
	}
}
