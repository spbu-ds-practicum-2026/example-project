package handlers_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/spbu-ds-practicum-2026/example-project/services/api-gateway/internal/clients"
	"github.com/spbu-ds-practicum-2026/example-project/services/api-gateway/internal/handlers"
	"github.com/spbu-ds-practicum-2026/example-project/services/api-gateway/internal/models"
	cardadapterv1 "github.com/spbu-ds-practicum-2026/example-project/services/api-gateway/proto/cardadapter.v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type cardAdapterMock struct {
	cardadapterv1.UnimplementedCardAdapterServiceServer
	got *cardadapterv1.TopUpRequest
}

func (m *cardAdapterMock) TopUp(_ context.Context, r *cardadapterv1.TopUpRequest) (*cardadapterv1.TopUpResponse, error) {
	m.got = r
	return &cardadapterv1.TopUpResponse{OperationId: uuid.NewString(), Status: "succeeded"}, nil
}

func TestTopUpAccountWithCardForwardsTokenAndKey(t *testing.T) {
	mock := &cardAdapterMock{}
	lis := bufconn.Listen(bufSize)
	server := grpc.NewServer()
	cardadapterv1.RegisterCardAdapterServiceServer(server, mock)
	go server.Serve(lis)
	defer server.Stop()
	conn, err := grpc.DialContext(context.Background(), "bufnet", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	h := handlers.NewHandler(nil, nil, clients.NewCardAdapterClientFromConn(conn))
	accountID, key := uuid.New(), uuid.New()
	req := httptest.NewRequest(http.MethodPost, "/accounts/"+accountID.String()+"/topup", strings.NewReader(`{"amount":{"value":"25.00","currencyCode":"RUB"},"paymentToken":"tok_test_4242"}`))
	req.Header.Set("Idempotency-Key", key.String())
	w := httptest.NewRecorder()
	h.TopUpAccountWithCard(w, req, accountID, models.TopUpAccountWithCardParams{IdempotencyKey: key})
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	if mock.got == nil {
		t.Fatal("adapter was not called")
	}
	if mock.got.AccountId != accountID.String() || mock.got.IdempotencyKey != key.String() || mock.got.PaymentToken != "tok_test_4242" || mock.got.Amount != "25.00" {
		t.Fatalf("unexpected adapter request: %+v", mock.got)
	}
}

func TestTopUpRejectsRawCardFields(t *testing.T) {
	h := handlers.NewHandler(nil, nil)
	req := httptest.NewRequest(http.MethodPost, "/accounts/"+uuid.NewString()+"/topup", strings.NewReader(`{"amount":{"value":"25.00","currencyCode":"RUB"},"paymentToken":"tok_test_4242","cardNumber":"4111111111111111"}`))
	req.Header.Set("Idempotency-Key", uuid.NewString())
	w := httptest.NewRecorder()
	h.TopUpAccountWithCard(w, req, uuid.New(), models.TopUpAccountWithCardParams{IdempotencyKey: uuid.New()})
	if w.Code != http.StatusBadRequest {
		t.Fatalf("raw card field accepted: status=%d body=%s", w.Code, w.Body.String())
	}
}
