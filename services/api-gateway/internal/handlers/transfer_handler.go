package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/spbu-ds-practicum-2026/example-project/services/api-gateway/internal/clients"
	"github.com/spbu-ds-practicum-2026/example-project/services/api-gateway/internal/models"
	analytics_v1 "github.com/spbu-ds-practicum-2026/example-project/services/api-gateway/proto/analytics.v1"
	bank_v1 "github.com/spbu-ds-practicum-2026/example-project/services/api-gateway/proto/bank.v1"
	cardadapterv1 "github.com/spbu-ds-practicum-2026/example-project/services/api-gateway/proto/cardadapter.v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Handler implements the server.ServerInterface
type Handler struct {
	bankClient      *clients.BankClient
	analyticsClient *clients.AnalyticsClient
	cardAdapter     interface {
		TopUp(context.Context, *cardadapterv1.TopUpRequest) (*cardadapterv1.TopUpResponse, error)
	}
}

// NewHandler creates a new Handler with the given bank and analytics clients
func NewHandler(bankClient *clients.BankClient, analyticsClient *clients.AnalyticsClient, cardAdapter ...interface {
	TopUp(context.Context, *cardadapterv1.TopUpRequest) (*cardadapterv1.TopUpResponse, error)
}) *Handler {
	h := &Handler{
		bankClient:      bankClient,
		analyticsClient: analyticsClient,
	}
	if len(cardAdapter) > 0 {
		h.cardAdapter = cardAdapter[0]
	}
	return h
}

// TransferBetweenAccounts handles money transfer requests
func (h *Handler) TransferBetweenAccounts(w http.ResponseWriter, r *http.Request, accountId models.AccountIdParam, params models.TransferBetweenAccountsParams) {
	// Parse request body
	var transferReq models.TransferRequest
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16*1024))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&transferReq); err != nil {
		log.Printf("[API-Gateway] TransferBetweenAccounts failed to parse request body: %v", err)
		sendErrorResponse(w, http.StatusBadRequest, "INVALID_REQUEST", "Failed to parse request body", err.Error())
		return
	}
	if transferReq.RecipientId == uuid.Nil || transferReq.RecipientId == accountId || !validRUBAmount(transferReq.Amount) {
		sendErrorResponse(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid recipient or amount", "A transfer requires a different recipient and a positive RUB amount")
		return
	}
	key := uuid.Nil
	if transferReq.TransferId != nil {
		key = *transferReq.TransferId
	}
	if key == uuid.Nil && params.XIdempotencyKey != nil {
		key = *params.XIdempotencyKey
	}
	if key == uuid.Nil {
		sendErrorResponse(w, http.StatusBadRequest, "INVALID_ARGUMENT", "transferId is required", "Provide transferId in the JSON body")
		return
	}
	if params.XIdempotencyKey != nil && transferReq.TransferId != nil && *transferReq.TransferId != uuid.Nil && *params.XIdempotencyKey != *transferReq.TransferId {
		sendErrorResponse(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Conflicting idempotency keys", "transferId and X-Idempotency-Key must match")
		return
	}
	log.Printf("[API-Gateway] Starting TransferBetweenAccounts: accountId=%s, transferId=%s", accountId.String(), key.String())

	// Build gRPC request
	grpcReq := &bank_v1.TransferMoneyRequest{
		SenderId:    accountId.String(),
		RecipientId: transferReq.RecipientId.String(),
		Amount: &bank_v1.Amount{
			Value:        transferReq.Amount.Value,
			CurrencyCode: transferReq.Amount.CurrencyCode,
		},
		IdempotencyKey: key.String(),
	}

	log.Printf("[API-Gateway] Calling Bank Service TransferMoney: sender=%s, recipient=%s, amount=%s %s",
		accountId.String(), transferReq.RecipientId.String(), transferReq.Amount.Value, transferReq.Amount.CurrencyCode)

	// Call bank service
	grpcResp, err := h.bankClient.TransferMoney(r.Context(), grpcReq)
	if err != nil {
		log.Printf("[API-Gateway] Bank Service TransferMoney failed: %v", err)
		handleGrpcError(w, err)
		return
	}

	// Build response
	operationID, err := uuid.Parse(grpcResp.OperationId)
	if err != nil {
		sendErrorResponse(w, http.StatusInternalServerError, "INVALID_RESPONSE", "Invalid operation ID in response", err.Error())
		return
	}

	resp := models.TransferResponse{
		OperationId: operationID,
	}

	log.Printf("[API-Gateway] TransferBetweenAccounts completed successfully: operationId=%s", operationID.String())

	// Send response
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(resp)
}

// GetAccount retrieves account details from the bank service
func (h *Handler) GetAccount(w http.ResponseWriter, r *http.Request, accountId models.AccountIdParam) {
	log.Printf("[API-Gateway] Starting GetAccount: accountId=%s", accountId.String())

	// Build gRPC request
	grpcReq := &bank_v1.GetAccountRequest{
		AccountId: accountId.String(),
	}

	log.Printf("[API-Gateway] Calling Bank Service GetAccount: accountId=%s", accountId.String())

	// Call bank service
	grpcResp, err := h.bankClient.GetAccount(r.Context(), grpcReq)
	if err != nil {
		log.Printf("[API-Gateway] Bank Service GetAccount failed: %v", err)
		handleGrpcError(w, err)
		return
	}

	// Parse account ID from response
	respAccountID, err := uuid.Parse(grpcResp.AccountId)
	if err != nil {
		sendErrorResponse(w, http.StatusInternalServerError, "INVALID_RESPONSE", "Invalid account ID in response", err.Error())
		return
	}

	// Build response
	resp := models.Account{
		AccountId: respAccountID,
		Balance: models.Amount{
			Value:        grpcResp.Balance.Value,
			CurrencyCode: grpcResp.Balance.CurrencyCode,
		},
	}

	log.Printf("[API-Gateway] GetAccount completed successfully: accountId=%s, balance=%s %s",
		respAccountID.String(), grpcResp.Balance.Value, grpcResp.Balance.CurrencyCode)

	// Send response
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(resp)
}

// GetAccountOperations retrieves the list of operations for a given account
func (h *Handler) GetAccountOperations(w http.ResponseWriter, r *http.Request, accountId models.AccountIdParam, params models.GetAccountOperationsParams) {
	log.Printf("[API-Gateway] Starting GetAccountOperations: accountId=%s, limit=%v, afterId=%v",
		accountId.String(), params.Limit, params.AfterId)

	// Build gRPC request
	grpcReq := &analytics_v1.ListAccountOperationsRequest{
		AccountId: accountId.String(),
	}

	// Add optional limit parameter
	if params.Limit != nil {
		grpcReq.Limit = int32(*params.Limit)
	}

	// Add optional afterId parameter
	if params.AfterId != nil {
		grpcReq.AfterId = params.AfterId.String()
	}

	log.Printf("[API-Gateway] Calling Analytics Service ListAccountOperations: accountId=%s", accountId.String())

	// Call analytics service
	grpcResp, err := h.analyticsClient.ListAccountOperations(r.Context(), grpcReq)
	if err != nil {
		log.Printf("[API-Gateway] Analytics Service ListAccountOperations failed: %v", err)
		handleGrpcError(w, err)
		return
	}

	// Convert gRPC response to API response
	operations := make([]models.Operation, 0, len(grpcResp.Content))
	for _, grpcOp := range grpcResp.Content {
		if grpcOp.Amount == nil {
			sendErrorResponse(w, http.StatusInternalServerError, "INVALID_RESPONSE", "Missing operation amount", "")
			return
		}
		// Parse operation ID
		opID, err := uuid.Parse(grpcOp.Id)
		if err != nil {
			sendErrorResponse(w, http.StatusInternalServerError, "INVALID_RESPONSE", "Invalid operation ID in response", err.Error())
			return
		}

		// Parse timestamp
		timestamp, err := time.Parse(time.RFC3339, grpcOp.Timestamp)
		if err != nil {
			sendErrorResponse(w, http.StatusInternalServerError, "INVALID_RESPONSE", "Invalid timestamp in response", err.Error())
			return
		}

		// Convert operation type
		var opType models.OperationType
		direction := models.OperationDirectionCREDIT
		var transferDetails *analytics_v1.TransferOperation
		switch grpcOp.Type {
		case analytics_v1.OperationType_TOPUP:
			opType = models.Topup
		case analytics_v1.OperationType_TRANSFER:
			opType = models.Transfer
			details := grpcOp.GetTransfer()
			if details == nil || details.SenderId == "" || details.RecipientId == "" {
				sendErrorResponse(w, http.StatusInternalServerError, "INVALID_RESPONSE", "Missing transfer participants in analytics response", "")
				return
			}
			transferDetails = details
			switch accountId.String() {
			case details.SenderId:
				direction = models.OperationDirectionDEBIT
			case details.RecipientId:
				direction = models.OperationDirectionCREDIT
			default:
				sendErrorResponse(w, http.StatusInternalServerError, "INVALID_RESPONSE", "Transfer does not involve requested account", "")
				return
			}
		default:
			sendErrorResponse(w, http.StatusInternalServerError, "INVALID_RESPONSE", "Unknown operation type in response", "")
			return
		}

		// Build operation
		operation := models.Operation{
			Id:        opID,
			Type:      opType,
			Direction: direction,
			Timestamp: timestamp,
			Amount: models.Amount{
				Value:        grpcOp.Amount.Value,
				CurrencyCode: grpcOp.Amount.CurrencyCode,
			},
		}
		if transferDetails != nil {
			senderID, err := uuid.Parse(transferDetails.SenderId)
			if err != nil {
				sendErrorResponse(w, http.StatusInternalServerError, "INVALID_RESPONSE", "Invalid sender account ID in analytics response", err.Error())
				return
			}
			recipientID, err := uuid.Parse(transferDetails.RecipientId)
			if err != nil {
				sendErrorResponse(w, http.StatusInternalServerError, "INVALID_RESPONSE", "Invalid recipient account ID in analytics response", err.Error())
				return
			}
			if err := operation.FromTransferOperation(models.TransferOperation{
				Amount: models.Amount{
					Value:        grpcOp.Amount.Value,
					CurrencyCode: grpcOp.Amount.CurrencyCode,
				},
				Direction:   models.TransferOperationDirection(direction),
				Id:          opID,
				RecipientId: recipientID,
				SenderId:    senderID,
				Timestamp:   timestamp,
				Type:        opType,
			}); err != nil {
				sendErrorResponse(w, http.StatusInternalServerError, "INVALID_RESPONSE", "Failed to encode transfer operation", err.Error())
				return
			}
			// The union helper sets its discriminator to TransferOperation; keep the
			// public history type value consistent with the existing API (Transfer).
			operation.Type = opType
		}

		operations = append(operations, operation)
	}

	// Build response
	resp := models.GetOperationsResponse{
		Content: operations,
	}

	// Add optional afterId in response
	if grpcResp.AfterId != "" {
		afterID, err := uuid.Parse(grpcResp.AfterId)
		if err != nil {
			sendErrorResponse(w, http.StatusInternalServerError, "INVALID_RESPONSE", "Invalid after ID in response", err.Error())
			return
		}
		resp.AfterId = &afterID
	}

	log.Printf("[API-Gateway] GetAccountOperations completed successfully: accountId=%s, returned %d operations",
		accountId.String(), len(operations))

	// Send response
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(resp)
}

// GetAccountBalance aliases the account read API and returns its current balance.
func (h *Handler) GetAccountBalance(w http.ResponseWriter, r *http.Request, accountId models.AccountIdParam) {
	h.GetAccount(w, r, accountId)
}

func (h *Handler) TopUpAccountWithCard(w http.ResponseWriter, r *http.Request, accountId models.AccountIdParam, params models.TopUpAccountWithCardParams) {
	var body models.CardTopUpRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16*1024))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil {
		sendErrorResponse(w, http.StatusBadRequest, "INVALID_REQUEST", "Invalid top-up request", err.Error())
		return
	}
	h.topUp(w, r, accountId, params.IdempotencyKey, body)
}

// TopUpAccount preserves the original /topups route. It accepts a payment token,
// never raw card details; legacy cardDetails payloads are rejected by decoding.
func (h *Handler) TopUpAccount(w http.ResponseWriter, r *http.Request, accountId models.AccountIdParam, params models.TopUpAccountParams) {
	var body struct {
		AccountID    *uuid.UUID    `json:"accountId"`
		Amount       models.Amount `json:"amount"`
		PaymentToken string        `json:"paymentToken"`
		Method       struct {
			TopUpMethod  string `json:"topUpMethod"`
			PaymentToken string `json:"paymentToken"`
		} `json:"method"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16*1024))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil {
		sendErrorResponse(w, http.StatusBadRequest, "INVALID_REQUEST", "Invalid top-up request", err.Error())
		return
	}
	if body.AccountID != nil && *body.AccountID != accountId {
		sendErrorResponse(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Account identifier mismatch", "")
		return
	}
	token := body.PaymentToken
	if token == "" {
		token = body.Method.PaymentToken
	}
	if body.Method.TopUpMethod != "" && body.Method.TopUpMethod != "BankCard" {
		sendErrorResponse(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Unsupported top-up method", "")
		return
	}
	h.topUp(w, r, accountId, params.XIdempotencyKey, models.CardTopUpRequest{Amount: body.Amount, PaymentToken: token})
}

func (h *Handler) topUp(w http.ResponseWriter, r *http.Request, accountID uuid.UUID, key uuid.UUID, body models.CardTopUpRequest) {
	if key == uuid.Nil {
		sendErrorResponse(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Idempotency-Key is required", "Provide a stable UUID key for retries")
		return
	}
	if body.PaymentToken == "" || !validRUBAmount(body.Amount) {
		sendErrorResponse(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid top-up amount or payment token", "Only positive RUB amounts are supported")
		return
	}
	if h.cardAdapter == nil {
		sendErrorResponse(w, http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE", "Card payment service unavailable", "")
		return
	}
	resp, err := h.cardAdapter.TopUp(r.Context(), &cardadapterv1.TopUpRequest{AccountId: accountID.String(), Amount: body.Amount.Value, CurrencyCode: body.Amount.CurrencyCode, IdempotencyKey: key.String(), PaymentToken: body.PaymentToken})
	if err != nil {
		handleGrpcError(w, err)
		return
	}
	opID, err := uuid.Parse(resp.OperationId)
	if err != nil {
		sendErrorResponse(w, http.StatusInternalServerError, "INVALID_RESPONSE", "Invalid operation ID in response", err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(models.TopUpResponse{OperationId: opID})
}

func validRUBAmount(a models.Amount) bool {
	if a.CurrencyCode != "RUB" || a.Value == "" {
		return false
	}
	var n float64
	if _, err := fmt.Sscan(a.Value, &n); err != nil || n <= 0 {
		return false
	}
	return fmt.Sprintf("%.2f", n) == a.Value
}

// handleGrpcError converts gRPC errors to HTTP responses
func handleGrpcError(w http.ResponseWriter, err error) {
	st, ok := status.FromError(err)
	if !ok {
		sendErrorResponse(w, http.StatusInternalServerError, "INTERNAL_ERROR", "An internal error occurred", err.Error())
		return
	}

	switch st.Code() {
	case codes.NotFound:
		sendErrorResponse(w, http.StatusNotFound, "NOT_FOUND", "Resource not found", st.Message())
	case codes.InvalidArgument:
		sendErrorResponse(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Invalid request parameters", st.Message())
	case codes.FailedPrecondition:
		sendErrorResponse(w, http.StatusBadRequest, "FAILED_PRECONDITION", "Operation cannot be performed", st.Message())
	case codes.AlreadyExists:
		sendErrorResponse(w, http.StatusConflict, "ALREADY_EXISTS", "Resource already exists", st.Message())
	case codes.PermissionDenied:
		sendErrorResponse(w, http.StatusPaymentRequired, "PAYMENT_DECLINED", "Payment was declined", st.Message())
	case codes.Unavailable, codes.DeadlineExceeded:
		sendErrorResponse(w, http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE", "A dependent service is unavailable", st.Message())
	default:
		sendErrorResponse(w, http.StatusInternalServerError, "INTERNAL_ERROR", "An internal error occurred", st.Message())
	}
}

// sendErrorResponse sends an error response in the expected format
func sendErrorResponse(w http.ResponseWriter, statusCode int, code, description, details string) {
	errorResp := models.BaseError{
		Code:        code,
		Description: &details,
		Id:          uuid.New(),
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	json.NewEncoder(w).Encode(errorResp)
}
