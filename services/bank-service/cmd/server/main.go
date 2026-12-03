package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	"github.com/spbu-ds-practicum-2026/example-project/services/bank-service/internal/domain"
	"github.com/spbu-ds-practicum-2026/example-project/services/bank-service/internal/events"
	grpcserver "github.com/spbu-ds-practicum-2026/example-project/services/bank-service/internal/grpc"
	"github.com/spbu-ds-practicum-2026/example-project/services/bank-service/internal/sharding"
	pb "github.com/spbu-ds-practicum-2026/example-project/services/bank-service/proto/bank.v1"
)

func main() {
	// Get database URL from environment or use default
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://postgres:postgres@localhost:5432/bank_db?sslmode=disable"
		log.Printf("DATABASE_URL not set, using default: %s", dbURL)
	}

	// Get server port from environment or use default
	port := os.Getenv("PORT")
	if port == "" {
		port = "50051"
	}

	ctx := context.Background()

	// Each process builds the same consistent-hash ring from SHARD_NODES.
	// DATABASE_URL remains a convenient one-node local configuration.
	if os.Getenv("SHARD_NODES") == "" {
		os.Setenv("SHARD_NODES", "shard-a="+dbURL)
	}
	router, err := sharding.FromEnv(ctx)
	if err != nil {
		log.Fatalf("failed to initialize shard router: %v", err)
	}
	defer router.Close()
	for _, shard := range router.Shards() {
		if _, err := shard.Pool.Exec(ctx, `INSERT INTO shard_control(shard_id,epoch,writable) VALUES($1,$2,TRUE) ON CONFLICT(shard_id) DO NOTHING`, shard.ID, shard.Epoch); err != nil {
			log.Fatalf("failed to initialize shard control for %s (apply migrations first): %v", shard.ID, err)
		}
	}
	log.Printf("shard router initialized with %d shard(s)", len(router.Shards()))

	failoverCtx, cancelFailover := context.WithCancel(ctx)
	defer cancelFailover()
	patroniClusters, err := sharding.ParsePatroniShards(os.Getenv("PATRONI_SHARDS"))
	if err != nil {
		log.Fatalf("failed to parse Patroni configuration: %v", err)
	}
	var failoverDone []chan struct{}
	for shardID, nodes := range patroniClusters {
		if len(nodes) < 2 {
			continue
		}
		if _, err := router.CandidateNodes([]string{shardID}); err != nil {
			log.Fatalf("Patroni configuration: %v", err)
		}
		done := make(chan struct{})
		failoverDone = append(failoverDone, done)
		go func() {
			defer close(done)
			monitorShard(failoverCtx, router, shardID, nodes)
		}()
	}

	// The publisher connects lazily and retries delivery from the durable outbox.
	rabbitURL := os.Getenv("RABBITMQ_URL")
	if rabbitURL == "" {
		rabbitURL = "amqp://guest:guest@localhost:5672/"
		log.Printf("RABBITMQ_URL not set, using default: %s", rabbitURL)
	}

	// Exchange and routing key from asyncapi spec
	exchange := "bank.operations"
	routingKey := "bank.operations.transfer.completed"

	var publisher domain.EventPublisher
	rabbitPub, err := events.NewRabbitMQPublisher(rabbitURL, exchange, routingKey)
	if err != nil {
		log.Printf("warning: publisher configuration: %v; outbox will remain pending", err)
		rabbitPub = nil
	} else {
		publisher = rabbitPub
		// ensure we close the publisher on shutdown
		defer func() {
			if err := rabbitPub.Close(); err != nil {
				log.Printf("warning: failed to close rabbitmq publisher: %v", err)
			}
		}()
	}

	// Create domain service
	transferService := domain.NewBankService(router, publisher)
	if err := transferService.BackfillLegacyTransferKeys(ctx); err != nil {
		log.Fatalf("failed to restore existing transfer keys: %v", err)
	}
	log.Println("domain services initialized")

	workerCtx, cancelWorker := context.WithCancel(ctx)
	workerDone := make(chan struct{})
	go func() { defer close(workerDone); transferService.RunOutboxPublisher(workerCtx, 300*time.Millisecond) }()

	// Create gRPC server
	grpcServer := grpc.NewServer()

	// Register BankService
	bankServiceServer := grpcserver.NewBankServiceServer(transferService)
	pb.RegisterBankServiceServer(grpcServer, bankServiceServer)

	// Register reflection service (useful for tools like grpcurl)
	reflection.Register(grpcServer)
	log.Println("gRPC services registered")

	// Start listening
	lis, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Fatalf("failed to listen on port %s: %v", port, err)
	}

	// Start server in a goroutine
	go func() {
		log.Printf("bank-service gRPC server starting on :%s", port)
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("gRPC server failed: %v", err)
		}
	}()

	// Wait for interrupt signal to gracefully shutdown the server
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("shutting down gRPC server...")
	grpcServer.GracefulStop()
	cancelWorker()
	<-workerDone
	cancelFailover()
	for _, done := range failoverDone {
		<-done
	}
	log.Println("gRPC server stopped")
}

// A candidate can be configured before its containers exist. Start its monitor
// when this Bank instance obtains its pool from the shared topology.
func monitorShard(ctx context.Context, router *sharding.PoolRouter, shardID string, nodes []sharding.PatroniNode) {
	const interval = 2 * time.Second
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		for _, shard := range router.Shards() {
			if shard.ID == shardID {
				monitor := sharding.FailoverController{
					PollInterval: interval,
					OnError:      func(err error) { log.Printf("shard %s failover monitor: %v", shardID, err) },
					OnPromoted: func(ctx context.Context, oldLeader, newLeader string) error {
						return fencePromotedShard(ctx, shard.Pool, shardID, oldLeader, newLeader)
					},
				}
				_ = monitor.Run(ctx, nodes)
				return
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func fencePromotedShard(parent context.Context, pool *pgxpool.Pool, id, oldLeader, newLeader string) error {
	ctx, cancel := context.WithTimeout(parent, 20*time.Second)
	defer cancel()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		result, err := pool.Exec(ctx, `UPDATE shard_control SET epoch=epoch+1,writable=TRUE,updated_at=NOW() WHERE shard_id=$1`, id)
		if err == nil && result.RowsAffected() == 1 {
			log.Printf("shard %s fenced epoch after failover %s -> %s", id, oldLeader, newLeader)
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("fencing shard %s after promotion: %w", id, ctx.Err())
		case <-ticker.C:
		}
	}
}
