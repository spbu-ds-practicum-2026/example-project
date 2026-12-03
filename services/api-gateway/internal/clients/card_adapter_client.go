package clients

import (
	"context"
	"fmt"

	cardadapterv1 "github.com/spbu-ds-practicum-2026/example-project/services/api-gateway/proto/cardadapter.v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type CardAdapterClient struct {
	client cardadapterv1.CardAdapterServiceClient
	conn   *grpc.ClientConn
}

func NewCardAdapterClient(addr string) (*CardAdapterClient, error) {
	c, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableServiceConfig())
	if err != nil {
		return nil, fmt.Errorf("create card adapter client: %w", err)
	}
	c.Connect()
	return &CardAdapterClient{client: cardadapterv1.NewCardAdapterServiceClient(c), conn: c}, nil
}
func NewCardAdapterClientFromConn(c *grpc.ClientConn) *CardAdapterClient {
	return &CardAdapterClient{client: cardadapterv1.NewCardAdapterServiceClient(c), conn: c}
}
func (c *CardAdapterClient) TopUp(ctx context.Context, r *cardadapterv1.TopUpRequest) (*cardadapterv1.TopUpResponse, error) {
	return c.client.TopUp(ctx, r)
}
func (c *CardAdapterClient) Close() error { return c.conn.Close() }
