package server

import "github.com/spbu-ds-practicum-2026/example-project/services/api-gateway/internal/models"

// Type aliases to make generated server code work with models package
type (
	AccountIdParam                = models.AccountIdParam
	GetAccountOperationsParams    = models.GetAccountOperationsParams
	TopUpAccountParams            = models.TopUpAccountParams
	TopUpAccountWithCardParams    = models.TopUpAccountWithCardParams
	TransferBetweenAccountsParams = models.TransferBetweenAccountsParams
	IdempotencyKeyHeader          = models.IdempotencyKeyHeader
	IdempotencyKey                = models.IdempotencyKey
)
