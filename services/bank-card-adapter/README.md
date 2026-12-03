# Bank card adapter and local payment provider

The gateway calls the adapter over gRPC (`CARD_ADAPTER_ADDR`, default `localhost:50053`). The adapter calls Bank's `TopUp` RPC only after the local provider confirms a charge. The provider is a separate Go process (`cmd/payment-provider`) exposing `POST /charges` on port 50054.

## Public top-up request

`POST /accounts/{accountId}/topup` requires an `Idempotency-Key` UUID header and a JSON body shaped like:

```json
{
  "amount": { "value": "100.00", "currencyCode": "RUB" },
  "paymentToken": "tok_test_4242"
}
```

The provider-issued token stands in for card entry in this local demo. The wallet rejects PAN, expiry, and CVV fields and never stores them. The original `/accounts/{accountId}/topups` path remains available; it accepts the same token (top-level or under `method.paymentToken`) and the legacy `X-Idempotency-Key` header.

## Durability and recovery

The adapter records each request before it calls the provider, records the provider charge ID before it credits Bank, and records the Bank operation ID when complete. On restart it retries unfinished jobs. Both external effects use the same idempotency key on retry: the provider returns the original charge, and Bank returns the original top-up operation. Adapter state is stored in `ADAPTER_DB` (default `./data/adapter.json`).

The local provider atomically persists successful idempotency keys, charge IDs, and balance changes in `PAYMENT_PROVIDER_DB` (default `./data/provider.json`). It accepts the seeded test token `tok_test_4242`, with a 1,000.00 RUB balance; other tokens are declined and overspending is rejected even with a new key. `GET /cards/tok_test_4242` on the provider returns read-only evidence (`initialAmount`, `remainingAmount`, and successful `chargeCount`) without exposing card credentials. The file is the full durable charge evidence. To reset a demo, stop the services and remove both state files or their mounted volumes, then restart them. Do not remove only one store while keeping the other, since that discards one side of the idempotency record.
