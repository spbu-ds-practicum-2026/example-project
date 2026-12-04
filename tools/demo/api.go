package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type API struct {
	BaseURL string
	Client  *http.Client
}
type AccountResponse struct {
	AccountID string `json:"accountId"`
	Balance   Amount `json:"balance"`
}
type HistoryResponse struct {
	Content []Operation `json:"content"`
	AfterID string      `json:"afterId"`
}
type OperationResponse struct {
	OperationID string `json:"operationId"`
}
type errorResponse struct {
	Code        string `json:"code"`
	Description string `json:"description"`
}

func NewAPI(base string) *API {
	return &API{BaseURL: strings.TrimRight(base, "/"), Client: &http.Client{Timeout: 10 * time.Second}}
}
func (a *API) request(ctx context.Context, method, path string, headers map[string]string, body any, out any) (int, error) {
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, a.BaseURL+path, reader)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Connection", "close")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := a.Client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return resp.StatusCode, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var apiErr errorResponse
		_ = json.Unmarshal(data, &apiErr)
		return resp.StatusCode, fmt.Errorf("HTTP %d %s: %s %s", resp.StatusCode, path, apiErr.Code, strings.TrimSpace(string(data)))
	}
	if out != nil {
		if err := json.Unmarshal(data, out); err != nil {
			return resp.StatusCode, fmt.Errorf("decode %s response: %w (body %q)", path, err, data)
		}
	}
	return resp.StatusCode, nil
}
func (a *API) Account(ctx context.Context, id string) (AccountResponse, error) {
	var out AccountResponse
	_, err := a.request(ctx, http.MethodGet, "/accounts/"+url.PathEscape(id)+"/balance", nil, nil, &out)
	return out, err
}
func (a *API) History(ctx context.Context, id string) ([]Operation, error) {
	var out HistoryResponse
	_, err := a.request(ctx, http.MethodGet, "/accounts/"+url.PathEscape(id)+"/operations?limit=100", nil, nil, &out)
	return out.Content, err
}
func (a *API) TopUp(ctx context.Context, id, key string, amount string) (string, error) {
	var out OperationResponse
	_, err := a.request(ctx, http.MethodPost, "/accounts/"+url.PathEscape(id)+"/topup", map[string]string{"Idempotency-Key": key}, map[string]any{"amount": Amount{Value: amount, CurrencyCode: "RUB"}, "paymentToken": "tok_test_4242"}, &out)
	return out.OperationID, err
}
func (a *API) Transfer(ctx context.Context, sender, recipient, key string) (string, error) {
	id, _, err := a.TransferAttempt(ctx, sender, recipient, key)
	return id, err
}
func (a *API) TransferAttempt(ctx context.Context, sender, recipient, key string) (string, int, error) {
	return a.TransferAmountAttempt(ctx, sender, recipient, key, "100.00")
}
func (a *API) TransferAmount(ctx context.Context, sender, recipient, key, amount string) (string, error) {
	id, _, err := a.TransferAmountAttempt(ctx, sender, recipient, key, amount)
	return id, err
}
func (a *API) TransferAmountAttempt(ctx context.Context, sender, recipient, key, amount string) (string, int, error) {
	var out OperationResponse
	code, err := a.request(ctx, http.MethodPost, "/accounts/"+url.PathEscape(sender)+"/transfers", nil, map[string]any{"transferId": key, "recipientId": recipient, "amount": Amount{Value: amount, CurrencyCode: "RUB"}}, &out)
	return out.OperationID, code, err
}
