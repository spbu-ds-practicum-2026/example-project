package main

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strings"
)

type Amount struct {
	Value        string `json:"value"`
	CurrencyCode string `json:"currencyCode"`
}
type Operation struct {
	SenderID    string `json:"senderId,omitempty"`
	RecipientID string `json:"recipientId,omitempty"`
	ID          string `json:"id"`
	Type        string `json:"type"`
	Direction   string `json:"direction"`
	Timestamp   string `json:"timestamp"`
	Amount      Amount `json:"amount"`
}

func verifyHistory(actual, expected []Operation) error {
	if len(actual) != len(expected) {
		return fmt.Errorf("history count %d, want exact count %d", len(actual), len(expected))
	}
	want := make(map[string]Operation, len(expected))
	for _, op := range expected {
		if _, exists := want[op.ID]; exists {
			return fmt.Errorf("test expects duplicate ID %q", op.ID)
		}
		want[op.ID] = op
	}
	seen := make(map[string]struct{}, len(actual))
	for _, got := range actual {
		if _, exists := seen[got.ID]; exists {
			return fmt.Errorf("history repeats operation %s", got.ID)
		}
		seen[got.ID] = struct{}{}
		wantOp, exists := want[got.ID]
		if !exists {
			return fmt.Errorf("unexpected operation %s in history", got.ID)
		}
		if got.Type != wantOp.Type || got.Direction != wantOp.Direction {
			return fmt.Errorf("operation %s type/direction %s/%s, want %s/%s", got.ID, got.Type, got.Direction, wantOp.Type, wantOp.Direction)
		}
		if (wantOp.SenderID != "" && got.SenderID != wantOp.SenderID) || (wantOp.RecipientID != "" && got.RecipientID != wantOp.RecipientID) {
			return fmt.Errorf("operation %s participants %s → %s, expected %s → %s", got.ID, got.SenderID, got.RecipientID, wantOp.SenderID, wantOp.RecipientID)
		}
		if got.Amount.CurrencyCode != wantOp.Amount.CurrencyCode || !sameAmount(got.Amount.Value, wantOp.Amount.Value) {
			return fmt.Errorf("operation %s amount %s %s, want %s %s", got.ID, got.Amount.Value, got.Amount.CurrencyCode, wantOp.Amount.Value, wantOp.Amount.CurrencyCode)
		}
	}
	return nil
}

func sameAmount(left, right string) bool {
	l, e1 := parseCents(left)
	r, e2 := parseCents(right)
	return e1 == nil && e2 == nil && l.Cmp(r) == 0
}
func parseCents(s string) (*big.Int, error) {
	parts := strings.Split(s, ".")
	if len(parts) > 2 || len(parts) == 0 || parts[0] == "" {
		return nil, errors.New("invalid decimal")
	}
	for _, c := range parts[0] {
		if c < '0' || c > '9' {
			return nil, errors.New("invalid decimal")
		}
	}
	whole, ok := new(big.Int).SetString(parts[0], 10)
	if !ok {
		return nil, errors.New("invalid decimal")
	}
	cents := new(big.Int).Mul(whole, big.NewInt(100))
	if len(parts) == 2 {
		frac := parts[1]
		for _, c := range frac {
			if c < '0' || c > '9' {
				return nil, errors.New("invalid decimal")
			}
		}
		if len(frac) > 2 {
			if strings.Trim(frac[2:], "0") != "" {
				return nil, errors.New("fraction smaller than one kopeck")
			}
			frac = frac[:2]
		}
		if len(frac) == 1 {
			frac += "0"
		}
		if frac != "" {
			v, _ := new(big.Int).SetString(frac, 10)
			cents.Add(cents, v)
		}
	}
	return cents, nil
}

type ringPoint struct {
	hash uint64
	node string
}

func ownerFor(key string, nodes []string, vnodes int) string {
	if len(nodes) == 0 || vnodes <= 0 {
		return ""
	}
	points := make([]ringPoint, 0, len(nodes)*vnodes)
	for _, node := range nodes {
		for i := 0; i < vnodes; i++ {
			points = append(points, ringPoint{hash: hash64(fmt.Sprintf("%s#%d", node, i)), node: node})
		}
	}
	sort.Slice(points, func(i, j int) bool {
		if points[i].hash == points[j].hash {
			return points[i].node < points[j].node
		}
		return points[i].hash < points[j].hash
	})
	h := hash64(key)
	i := sort.Search(len(points), func(i int) bool { return points[i].hash >= h })
	if i == len(points) {
		i = 0
	}
	return points[i].node
}
func hash64(s string) uint64 {
	sum := sha256.Sum256([]byte(s))
	return binary.BigEndian.Uint64(sum[:8])
}
