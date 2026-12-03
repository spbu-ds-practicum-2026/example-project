package domain

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

var amountPattern = regexp.MustCompile(`^[0-9]+(?:\.[0-9]{1,2})?$`)

const MaxMoneyMinorUnits int64 = 999_999_999_999_999

var ErrAmountOverflow = errors.New("amount exceeds NUMERIC(15,2) balance limit")

// ParseMinorUnits parses an API decimal string without floating point. It also
// rejects values that cannot fit in PostgreSQL NUMERIC(15,2).
func ParseMinorUnits(value string) (int64, error) {
	if !amountPattern.MatchString(value) {
		return 0, ErrInvalidAmount
	}
	parts := strings.SplitN(value, ".", 2)
	whole, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || whole > MaxMoneyMinorUnits/100 {
		return 0, ErrInvalidAmount
	}
	minor := whole * 100
	if len(parts) == 2 {
		fraction := parts[1]
		if len(fraction) == 1 {
			fraction += "0"
		}
		cents, parseErr := strconv.ParseInt(fraction, 10, 64)
		if parseErr != nil || minor > MaxMoneyMinorUnits-cents {
			return 0, ErrInvalidAmount
		}
		minor += cents
	}
	if minor <= 0 {
		return 0, ErrInvalidAmount
	}
	return minor, nil
}

func FormatMinorUnits(minor int64) string {
	if minor < 0 {
		return fmt.Sprintf("-%d.%02d", -(minor / 100), -(minor % 100))
	}
	return fmt.Sprintf("%d.%02d", minor/100, minor%100)
}

func ValidateAmount(value string) error { _, err := ParseMinorUnits(value); return err }

func CompareAmounts(a, b string) (int, error) {
	x, err := ParseMinorUnitsAllowZero(a)
	if err != nil {
		return 0, err
	}
	y, err := ParseMinorUnitsAllowZero(b)
	if err != nil {
		return 0, err
	}
	if x < y {
		return -1, nil
	}
	if x > y {
		return 1, nil
	}
	return 0, nil
}

func ParseMinorUnitsAllowZero(value string) (int64, error) {
	if value == "0" || value == "0.0" || value == "0.00" {
		return 0, nil
	}
	return ParseMinorUnits(value)
}

func SubtractAmounts(a, b string) (string, error) {
	x, err := ParseMinorUnitsAllowZero(a)
	if err != nil {
		return "", err
	}
	y, err := ParseMinorUnitsAllowZero(b)
	if err != nil {
		return "", err
	}
	if y > x {
		return "", ErrInsufficientFunds
	}
	return FormatMinorUnits(x - y), nil
}

func AddAmounts(a, b string) (string, error) {
	x, err := ParseMinorUnitsAllowZero(a)
	if err != nil {
		return "", err
	}
	y, err := ParseMinorUnitsAllowZero(b)
	if err != nil {
		return "", err
	}
	if x > MaxMoneyMinorUnits || y > MaxMoneyMinorUnits-x {
		return "", ErrAmountOverflow
	}
	return FormatMinorUnits(x + y), nil
}

func ValidateCurrencyCode(code string) error {
	if len(code) != 3 {
		return fmt.Errorf("currency code must be 3 uppercase letters")
	}
	for _, r := range code {
		if r < 'A' || r > 'Z' {
			return fmt.Errorf("currency code must be 3 uppercase letters")
		}
	}
	return nil
}
