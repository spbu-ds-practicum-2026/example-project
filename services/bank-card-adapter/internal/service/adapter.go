package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	bankv1 "github.com/spbu-ds-practicum-2026/example-project/services/bank-card-adapter/proto/bank.v1"
	cardadapterv1 "github.com/spbu-ds-practicum-2026/example-project/services/bank-card-adapter/proto/cardadapter.v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ChargeRequest struct {
	PaymentToken   string `json:"paymentToken"`
	Amount         string `json:"amount"`
	CurrencyCode   string `json:"currencyCode"`
	IdempotencyKey string `json:"idempotencyKey"`
}
type ChargeResult struct {
	ChargeID string `json:"chargeId"`
	Status   string `json:"status"`
}
type CreditRequest struct{ AccountID, Amount, CurrencyCode, IdempotencyKey, ChargeID string }
type Dependencies struct {
	CheckAccount func(context.Context, string) error
	Charge       func(context.Context, ChargeRequest) (ChargeResult, error)
	Credit       func(context.Context, CreditRequest) (string, error)
}

var ErrPaymentDeclined = errors.New("payment declined")

type job struct {
	Request     ChargeRequest `json:"request"`
	AccountID   string        `json:"accountId"`
	ChargeID    string        `json:"chargeId,omitempty"`
	OperationID string        `json:"operationId,omitempty"`
	Failed      string        `json:"failed,omitempty"`
	FailureCode codes.Code    `json:"failureCode,omitempty"`
}
type diskState struct {
	Jobs map[string]job `json:"jobs"`
}
type Adapter struct {
	cardadapterv1.UnimplementedCardAdapterServiceServer
	mu   sync.Mutex
	path string
	jobs map[string]job
	deps Dependencies
}

func Open(path string, deps Dependencies) (*Adapter, error) {
	if path == "" {
		return nil, errors.New("adapter database path is required")
	}
	a := &Adapter{path: path, jobs: map[string]job{}, deps: deps}
	b, err := os.ReadFile(path)
	if err == nil {
		var d diskState
		if e := json.Unmarshal(b, &d); e != nil {
			return nil, e
		}
		if d.Jobs != nil {
			a.jobs = d.Jobs
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	return a, nil
}

func (a *Adapter) TopUp(ctx context.Context, req *cardadapterv1.TopUpRequest) (*cardadapterv1.TopUpResponse, error) {
	if req == nil || req.AccountId == "" || req.IdempotencyKey == "" || req.PaymentToken == "" || req.CurrencyCode != "RUB" || !positiveAmount(req.Amount) {
		return nil, status.Error(codes.InvalidArgument, "account, positive RUB amount, payment token and idempotency key are required")
	}
	a.mu.Lock()
	if prior, ok := a.jobs[req.IdempotencyKey]; ok {
		if prior.AccountID != req.AccountId || prior.Request.Amount != req.Amount || prior.Request.CurrencyCode != req.CurrencyCode || prior.Request.PaymentToken != req.PaymentToken {
			a.mu.Unlock()
			return nil, status.Error(codes.AlreadyExists, "idempotency key reused with different request")
		}
		if prior.OperationID != "" {
			a.mu.Unlock()
			return &cardadapterv1.TopUpResponse{OperationId: prior.OperationID, Status: "succeeded"}, nil
		}
		if prior.Failed != "" {
			a.mu.Unlock()
			return nil, status.Error(prior.FailureCode, prior.Failed)
		}
	} else {
		intent := job{AccountID: req.AccountId, Request: ChargeRequest{PaymentToken: req.PaymentToken, Amount: req.Amount, CurrencyCode: req.CurrencyCode, IdempotencyKey: req.IdempotencyKey}}
		if err := a.saveLocked(req.IdempotencyKey, intent); err != nil {
			a.mu.Unlock()
			return nil, status.Error(codes.Internal, err.Error())
		}
	}
	a.mu.Unlock()
	if err := a.process(ctx, req.IdempotencyKey); err != nil {
		return nil, err
	}
	a.mu.Lock()
	done := a.jobs[req.IdempotencyKey]
	a.mu.Unlock()
	return &cardadapterv1.TopUpResponse{OperationId: done.OperationID, Status: "succeeded"}, nil
}

func (a *Adapter) Recover(ctx context.Context) error {
	a.mu.Lock()
	keys := make([]string, 0, len(a.jobs))
	for k, j := range a.jobs {
		if j.OperationID == "" && j.Failed == "" {
			keys = append(keys, k)
		}
	}
	a.mu.Unlock()
	var first error
	for _, k := range keys {
		if err := a.process(ctx, k); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (a *Adapter) process(ctx context.Context, key string) error {
	a.mu.Lock()
	j, ok := a.jobs[key]
	a.mu.Unlock()
	if !ok {
		return status.Error(codes.NotFound, "top-up job not found")
	}
	if j.OperationID != "" {
		return nil
	}
	if j.Failed != "" {
		return status.Error(j.FailureCode, j.Failed)
	}
	if j.ChargeID == "" {
		if err := a.deps.CheckAccount(ctx, j.AccountID); err != nil {
			if status.Code(err) == codes.NotFound {
				return a.reject(key, codes.NotFound, "account does not exist")
			}
			return status.Errorf(codes.Unavailable, "check account: %v", err)
		}
		result, err := a.deps.Charge(ctx, j.Request)
		if err != nil {
			if errors.Is(err, ErrPaymentDeclined) {
				return a.reject(key, codes.PermissionDenied, "payment declined")
			}
			return status.Errorf(codes.Unavailable, "payment provider: %v", err)
		}
		a.mu.Lock()
		j = a.jobs[key]
		j.ChargeID = result.ChargeID
		if err := a.saveLocked(key, j); err != nil {
			a.mu.Unlock()
			return status.Errorf(codes.Internal, "persist charge: %v", err)
		}
		a.mu.Unlock()
	}
	op, err := a.deps.Credit(ctx, CreditRequest{AccountID: j.AccountID, Amount: j.Request.Amount, CurrencyCode: j.Request.CurrencyCode, IdempotencyKey: key, ChargeID: j.ChargeID})
	if err != nil {
		return status.Errorf(codes.Unavailable, "bank credit: %v", err)
	}
	a.mu.Lock()
	j = a.jobs[key]
	j.OperationID = op
	err = a.saveLocked(key, j)
	a.mu.Unlock()
	if err != nil {
		return status.Errorf(codes.Internal, "persist completion: %v", err)
	}
	return nil
}

func (a *Adapter) reject(key string, code codes.Code, reason string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	j := a.jobs[key]
	j.Failed, j.FailureCode = reason, code
	if err := a.saveLocked(key, j); err != nil {
		return status.Errorf(codes.Internal, "persist decline: %v", err)
	}
	return status.Error(code, reason)
}

// Publish a state transition to callers only when the replacement file is durable.
func (a *Adapter) saveLocked(key string, updated job) error {
	old, exists := a.jobs[key]
	a.jobs[key] = updated
	if err := a.persistLocked(); err != nil {
		if exists {
			a.jobs[key] = old
		} else {
			delete(a.jobs, key)
		}
		return err
	}
	return nil
}

func (a *Adapter) persistLocked() error {
	if err := os.MkdirAll(filepath.Dir(a.path), 0o700); err != nil {
		return err
	}
	b, err := json.Marshal(diskState{Jobs: a.jobs})
	if err != nil {
		return err
	}
	tmp := a.path + ".tmp"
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
	if err = os.Rename(tmp, a.path); err != nil {
		return err
	}
	if d, e := os.Open(filepath.Dir(a.path)); e == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

func HTTPCharger(endpoint string) func(context.Context, ChargeRequest) (ChargeResult, error) {
	client := &http.Client{Timeout: 5 * time.Second}
	endpoint = strings.TrimRight(endpoint, "/")
	return func(ctx context.Context, req ChargeRequest) (ChargeResult, error) {
		b, _ := json.Marshal(req)
		r, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/charges", bytes.NewReader(b))
		if err != nil {
			return ChargeResult{}, err
		}
		r.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(r)
		if err != nil {
			return ChargeResult{}, err
		}
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusPaymentRequired {
			return ChargeResult{}, ErrPaymentDeclined
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return ChargeResult{}, fmt.Errorf("provider returned %s", resp.Status)
		}
		var out ChargeResult
		if err = json.NewDecoder(resp.Body).Decode(&out); err != nil {
			return out, err
		}
		if out.ChargeID == "" || out.Status != "succeeded" {
			return ChargeResult{}, errors.New("provider did not confirm the charge")
		}
		return out, nil
	}
}

func BankCreditor(client bankv1.BankServiceClient) func(context.Context, CreditRequest) (string, error) {
	return func(ctx context.Context, r CreditRequest) (string, error) {
		out, err := client.TopUp(ctx, &bankv1.TopUpRequest{AccountId: r.AccountID, Amount: &bankv1.Amount{Value: r.Amount, CurrencyCode: r.CurrencyCode}, IdempotencyKey: r.IdempotencyKey, Source: "bank_card", ExternalTransactionId: r.ChargeID})
		if err != nil {
			return "", err
		}
		return out.OperationId, nil
	}
}

var rubles = regexp.MustCompile(`^(0|[1-9][0-9]{0,12})\.[0-9]{2}$`)

func positiveAmount(v string) bool { return rubles.MatchString(v) && v != "0.00" }
