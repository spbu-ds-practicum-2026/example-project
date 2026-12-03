package provider

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
)

var ErrConflict = errors.New("idempotency key already used for a different charge")
var ErrPaymentDeclined = errors.New("payment token was declined")
var ErrInsufficientFunds = errors.New("insufficient card balance")
var ErrInvalidRequest = errors.New("invalid charge request")
var amountPattern = regexp.MustCompile(`^(0|[1-9][0-9]{0,12})\.[0-9]{2}$`)

const seededBalanceCents int64 = 100000

type ChargeRequest struct {
	PaymentToken   string `json:"paymentToken"`
	Amount         string `json:"amount"`
	CurrencyCode   string `json:"currencyCode"`
	IdempotencyKey string `json:"idempotencyKey"`
}
type ChargeResponse struct {
	ChargeID string `json:"chargeId"`
	Status   string `json:"status"`
}
type storedCharge struct {
	Request  ChargeRequest  `json:"request"`
	Response ChargeResponse `json:"response"`
}
type diskState struct {
	Charges               map[string]storedCharge `json:"charges"`
	InitialBalanceCents   int64                   `json:"initialBalanceCents,omitempty"`
	RemainingBalanceCents int64                   `json:"remainingBalanceCents,omitempty"`
}

// Store is an intentionally small durable local payment provider. Charge keys
// are persisted atomically before a success response is returned.
type Store struct {
	mu                    sync.Mutex
	path                  string
	charges               map[string]storedCharge
	initialBalanceCents   int64
	remainingBalanceCents int64
}

type CardInspection struct {
	InitialAmount   string `json:"initialAmount"`
	RemainingAmount string `json:"remainingAmount"`
	ChargeCount     int    `json:"chargeCount"`
}

func Open(path string) (*Store, error) {
	if path == "" {
		return nil, errors.New("provider database path is required")
	}
	s := &Store{path: path, charges: map[string]storedCharge{}, initialBalanceCents: seededBalanceCents, remainingBalanceCents: seededBalanceCents}
	b, err := os.ReadFile(path)
	if err == nil {
		var d diskState
		if e := json.Unmarshal(b, &d); e != nil {
			return nil, fmt.Errorf("decode provider state: %w", e)
		}
		if d.Charges != nil {
			s.charges = d.Charges
		}
		if d.InitialBalanceCents != 0 {
			s.initialBalanceCents = d.InitialBalanceCents
			s.remainingBalanceCents = d.RemainingBalanceCents
		} else {
			// Upgrade state written by the earlier unmetered provider prototype.
			for _, charge := range s.charges {
				if cents, e := amountCents(charge.Request.Amount); e == nil {
					s.remainingBalanceCents -= cents
				}
			}
			if s.remainingBalanceCents < 0 {
				s.remainingBalanceCents = 0
			}
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	return s, nil
}

func (s *Store) Charge(r ChargeRequest) (ChargeResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cents, err := amountCents(r.Amount)
	if err != nil || cents <= 0 || r.CurrencyCode != "RUB" || r.IdempotencyKey == "" {
		return ChargeResponse{}, ErrInvalidRequest
	}
	if r.PaymentToken != "tok_test_4242" {
		return ChargeResponse{}, ErrPaymentDeclined
	}
	if prior, ok := s.charges[r.IdempotencyKey]; ok {
		if prior.Request != r {
			return ChargeResponse{}, ErrConflict
		}
		return prior.Response, nil
	}
	if cents > s.remainingBalanceCents {
		return ChargeResponse{}, ErrInsufficientFunds
	}
	h := sha256.Sum256([]byte(r.IdempotencyKey))
	entry := storedCharge{Request: r, Response: ChargeResponse{ChargeID: hex.EncodeToString(h[:16]), Status: "succeeded"}}
	s.charges[r.IdempotencyKey] = entry
	s.remainingBalanceCents -= cents
	if err := s.persist(); err != nil {
		delete(s.charges, r.IdempotencyKey)
		s.remainingBalanceCents += cents
		return ChargeResponse{}, err
	}
	return entry.Response, nil
}

func (s *Store) ChargeCount() int { s.mu.Lock(); defer s.mu.Unlock(); return len(s.charges) }
func (s *Store) InspectCard(token string) CardInspection {
	s.mu.Lock()
	defer s.mu.Unlock()
	if token != "tok_test_4242" {
		return CardInspection{}
	}
	return CardInspection{InitialAmount: formatCents(s.initialBalanceCents), RemainingAmount: formatCents(s.remainingBalanceCents), ChargeCount: len(s.charges)}
}
func (s *Store) persist() error {
	if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil {
		return err
	}
	b, err := json.Marshal(diskState{Charges: s.charges, InitialBalanceCents: s.initialBalanceCents, RemainingBalanceCents: s.remainingBalanceCents})
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err = f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp, s.path); err != nil {
		return err
	}
	if dir, e := os.Open(filepath.Dir(s.path)); e == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	return nil
}

func amountCents(amount string) (int64, error) {
	if !amountPattern.MatchString(amount) {
		return 0, ErrInvalidRequest
	}
	parts := strings.SplitN(amount, ".", 2)
	whole, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return 0, err
	}
	frac, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return 0, err
	}
	return whole*100 + frac, nil
}
func formatCents(cents int64) string { return fmt.Sprintf("%d.%02d", cents/100, cents%100) }
