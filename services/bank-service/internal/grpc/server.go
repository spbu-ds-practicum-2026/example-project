package grpc

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/spbu-ds-practicum-2026/example-project/services/bank-service/internal/domain"
	pb "github.com/spbu-ds-practicum-2026/example-project/services/bank-service/proto/bank.v1"
)

// BankServiceServer implements the BankService gRPC service.
type BankServiceServer struct {
	pb.UnimplementedBankServiceServer
	transferService *domain.TransferService
}

// NewBankServiceServer creates a new BankServiceServer.
func NewBankServiceServer(transferService *domain.TransferService) *BankServiceServer {
	return &BankServiceServer{
		transferService: transferService,
	}
}

// TransferMoney executes a money transfer between two accounts atomically.
// This operation is idempotent when called with the same idempotency key.
func (s *BankServiceServer) TransferMoney(ctx context.Context, req *pb.TransferMoneyRequest) (*pb.TransferMoneyResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	// Validate request
	if err := validateTransferMoneyRequest(req); err != nil {
		log.Printf("[Bank-Service] TransferMoney validation failed: %v", err)
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	log.Printf("[Bank-Service] Starting TransferMoney: sender=%s, recipient=%s, amount=%s %s, idempotencyKey=%s",
		req.SenderId, req.RecipientId, req.Amount.Value, req.Amount.CurrencyCode, req.IdempotencyKey)

	// Parse UUIDs
	senderID, err := uuid.Parse(req.SenderId)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid sender_id: %v", err)
	}

	recipientID, err := uuid.Parse(req.RecipientId)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid recipient_id: %v", err)
	}

	// Convert proto Amount to domain Amount
	amount := domain.Amount{
		Value:        req.Amount.Value,
		CurrencyCode: req.Amount.CurrencyCode,
	}

	// Execute transfer using domain service
	transfer, err := s.transferService.ExecuteTransfer(
		ctx,
		senderID,
		recipientID,
		amount,
		req.IdempotencyKey,
	)

	if err != nil {
		log.Printf("[Bank-Service] TransferMoney failed: %v", err)
		// Map domain errors to gRPC status codes
		return nil, mapDomainErrorToGRPC(err)
	}
	if transfer.Status != domain.TransferStatusSuccess {
		return nil, status.Error(codes.Unavailable, "transfer has not reached a committed success state")
	}

	// Build response
	response := &pb.TransferMoneyResponse{
		OperationId: transfer.ID.String(),
		Status:      mapDomainStatusToProto(transfer.Status),
		Message:     transfer.Message,
		Timestamp:   formatTimestamp(transfer.CreatedAt),
	}

	// If transfer was completed, use completion timestamp
	if transfer.CompletedAt != nil {
		response.Timestamp = formatTimestamp(*transfer.CompletedAt)
	}

	log.Printf("[Bank-Service] TransferMoney completed successfully: operationId=%s, status=%s",
		transfer.ID.String(), transfer.Status)

	return response, nil
}

// GetAccount retrieves complete account information including balance.
func (s *BankServiceServer) GetAccount(ctx context.Context, req *pb.GetAccountRequest) (*pb.GetAccountResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	log.Printf("[Bank-Service] Starting GetAccount: accountId=%s", req.AccountId)

	// Validate request
	if req.AccountId == "" {
		return nil, status.Error(codes.InvalidArgument, "account_id is required")
	}

	// Parse UUID
	accountID, err := uuid.Parse(req.AccountId)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid account_id: %v", err)
	}

	// Get account from service
	account, err := s.transferService.GetAccountBalance(ctx, accountID)
	if err != nil {
		log.Printf("[Bank-Service] GetAccount failed: %v", err)
		return nil, mapDomainErrorToGRPC(err)
	}

	// Build response
	response := &pb.GetAccountResponse{
		AccountId: account.ID.String(),
		Balance: &pb.Amount{
			Value:        account.Balance.Value,
			CurrencyCode: account.Balance.CurrencyCode,
		},
		Timestamp: formatTimestamp(time.Now()),
	}

	log.Printf("[Bank-Service] GetAccount completed successfully: accountId=%s, balance=%s %s",
		account.ID.String(), account.Balance.Value, account.Balance.CurrencyCode)

	return response, nil
}

// TopUp adds funds to a specific account.
// This operation is idempotent when called with the same idempotency key.
func (s *BankServiceServer) TopUp(ctx context.Context, req *pb.TopUpRequest) (*pb.TopUpResponse, error) {
	if req == nil || req.AccountId == "" {
		return nil, status.Error(codes.InvalidArgument, "account_id is required")
	}
	if req.Amount == nil {
		return nil, status.Error(codes.InvalidArgument, "amount is required")
	}
	if req.IdempotencyKey == "" {
		return nil, status.Error(codes.InvalidArgument, "idempotency_key is required")
	}
	accountID, err := uuid.Parse(req.AccountId)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid account_id: %v", err)
	}
	if err = domain.ValidateAmount(req.Amount.Value); err != nil {
		return nil, status.Error(codes.InvalidArgument, domain.ErrInvalidAmount.Error())
	}
	result, err := s.transferService.TopUp(ctx, accountID, domain.Amount{Value: req.Amount.Value, CurrencyCode: req.Amount.CurrencyCode}, req.IdempotencyKey, req.Source, req.ExternalTransactionId)
	if err != nil {
		return nil, mapDomainErrorToGRPC(err)
	}
	return &pb.TopUpResponse{OperationId: result.ID.String(), Status: pb.TopUpStatus_TOP_UP_STATUS_SUCCESS, Message: "Account topped up successfully", Timestamp: formatTimestamp(result.CreatedAt), NewBalance: &pb.Amount{Value: result.Balance.Value, CurrencyCode: result.Balance.CurrencyCode}}, nil
}

// validateTransferMoneyRequest validates the TransferMoneyRequest.
func validateTransferMoneyRequest(req *pb.TransferMoneyRequest) error {
	if req.SenderId == "" {
		return fmt.Errorf("sender_id is required")
	}
	if req.RecipientId == "" {
		return fmt.Errorf("recipient_id is required")
	}
	if req.Amount == nil {
		return fmt.Errorf("amount is required")
	}
	if req.Amount.Value == "" {
		return fmt.Errorf("amount.value is required")
	}
	if req.Amount.CurrencyCode == "" {
		return fmt.Errorf("amount.currency_code is required")
	}
	if req.IdempotencyKey == "" {
		return fmt.Errorf("idempotency_key is required")
	}
	return nil
}

// mapDomainErrorToGRPC maps domain errors to gRPC status codes.
func mapDomainErrorToGRPC(err error) error {
	if err == nil {
		return nil
	}

	// Map specific domain errors to gRPC codes
	switch {
	case errors.Is(err, domain.ErrAccountNotFound):
		return status.Error(codes.NotFound, "account not found")
	case errors.Is(err, domain.ErrInsufficientFunds):
		return status.Error(codes.FailedPrecondition, "insufficient funds")
	case errors.Is(err, domain.ErrAmountOverflow):
		return status.Error(codes.FailedPrecondition, "account balance limit exceeded")
	case errors.Is(err, domain.ErrInvalidAmount):
		return status.Error(codes.InvalidArgument, "invalid amount")
	case errors.Is(err, domain.ErrInvalidIdempotencyKey):
		return status.Error(codes.InvalidArgument, "idempotency_key must be 1..255 characters")
	case errors.Is(err, domain.ErrSameAccount):
		return status.Error(codes.InvalidArgument, "sender and recipient must be different")
	case errors.Is(err, domain.ErrCurrencyMismatch):
		return status.Error(codes.InvalidArgument, "currency mismatch")
	case errors.Is(err, domain.ErrIdempotencyConflict):
		return status.Error(codes.AlreadyExists, "idempotency key conflicts with an earlier request")
	case errors.Is(err, domain.ErrShardFenced):
		return status.Error(codes.Unavailable, "shard is not writable at this epoch")
	case errors.Is(err, domain.ErrAccountMoving), errors.Is(err, domain.ErrShardUnavailable):
		return status.Error(codes.Unavailable, "shard is temporarily unavailable")
	case errors.Is(err, domain.ErrTransferAborted):
		return status.Error(codes.FailedPrecondition, "transfer was compensated before recipient credit")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "operation deadline exceeded")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "operation canceled")
	case isDatabaseUnavailable(err):
		return status.Error(codes.Unavailable, "database or shard is temporarily unavailable")
	default:
		// Generic internal error
		return status.Errorf(codes.Internal, "internal error: %v", err)
	}
}

func isDatabaseUnavailable(err error) bool {
	var connectErr *pgconn.ConnectError
	if errors.As(err, &connectErr) {
		return true
	}
	var netErr *net.OpError
	if errors.As(err, &netErr) {
		return true
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return strings.HasPrefix(pgErr.Code, "08") || pgErr.Code == "25006" || pgErr.Code == "57P01" || pgErr.Code == "57P02" || pgErr.Code == "57P03"
	}
	return false
}

// mapDomainStatusToProto maps domain transfer status to proto status.
func mapDomainStatusToProto(domainStatus domain.TransferStatus) pb.TransferStatus {
	switch domainStatus {
	case domain.TransferStatusSuccess:
		return pb.TransferStatus_TRANSFER_STATUS_SUCCESS
	case domain.TransferStatusFailed:
		return pb.TransferStatus_TRANSFER_STATUS_UNSPECIFIED // Failed maps to unspecified in proto
	case domain.TransferStatusPending:
		return pb.TransferStatus_TRANSFER_STATUS_UNSPECIFIED // Pending maps to unspecified in proto
	default:
		return pb.TransferStatus_TRANSFER_STATUS_UNSPECIFIED
	}
}

// formatTimestamp formats a time.Time to ISO 8601 format.
func formatTimestamp(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}
