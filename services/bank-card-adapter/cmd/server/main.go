package main

import (
	"context"
	"log"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/spbu-ds-practicum-2026/example-project/services/bank-card-adapter/internal/service"
	bankv1 "github.com/spbu-ds-practicum-2026/example-project/services/bank-card-adapter/proto/bank.v1"
	cardadapterv1 "github.com/spbu-ds-practicum-2026/example-project/services/bank-card-adapter/proto/cardadapter.v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	bankAddr := env("BANK_SERVICE_ADDR", "localhost:50051")
	providerAddr := env("PAYMENT_PROVIDER_ADDR", "http://localhost:50054")
	conn, err := grpc.NewClient(bankAddr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableServiceConfig(),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	conn.Connect()
	bank := bankv1.NewBankServiceClient(conn)
	a, err := service.Open(env("ADAPTER_DB", "./data/adapter.json"), service.Dependencies{CheckAccount: func(ctx context.Context, id string) error {
		_, err := bank.GetAccount(ctx, &bankv1.GetAccountRequest{AccountId: id})
		return err
	}, Charge: service.HTTPCharger(providerAddr), Credit: service.BankCreditor(bank)})
	if err != nil {
		log.Fatal(err)
	}
	go func() {
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			if err := a.Recover(ctx); err != nil {
				log.Printf("top-up recovery: %v", err)
			}
			cancel()
			time.Sleep(2 * time.Second)
		}
	}()
	go func() {
		_ = http.ListenAndServe(":"+env("HEALTH_PORT", "8081"), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	}()
	lis, err := net.Listen("tcp", ":"+env("PORT", "50053"))
	if err != nil {
		log.Fatal(err)
	}
	s := grpc.NewServer()
	cardadapterv1.RegisterCardAdapterServiceServer(s, a)
	log.Printf("bank-card-adapter gRPC listening on %s; bank=%s provider=%s", lis.Addr(), bankAddr, providerAddr)
	if err := s.Serve(lis); err != nil {
		log.Fatal(err)
	}
}
func env(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}
