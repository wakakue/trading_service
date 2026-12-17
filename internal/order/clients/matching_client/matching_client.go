package matchingclient

import (
	"context"
	"errors"

	"exchange/internal/order/models"
	matchingpb "exchange/internal/pb/matching_api"
)

var errNotImplemented = errors.New("not implemented")

// Client: адаптер между доменной моделью Order Service и gRPC-API Matching Service.
type Client struct {
	grpc matchingpb.MatchingServiceClient
}

func NewClient(grpcClient matchingpb.MatchingServiceClient) *Client {
	return &Client{grpc: grpcClient}
}

// TODO: собрать matchingpb.PlaceOrderRequest из order, вызвать c.grpc.PlaceOrder,
// перевести ответ (matchingpb.PlaceOrderResponse.Status) в models.OrderStatus.
// Поставьте таймаут через context.WithTimeout.
func (c *Client) PlaceOrder(ctx context.Context, order *models.Order) (models.OrderStatus, error) {
	_ = c.grpc
	return "", errNotImplemented
}

// TODO: c.grpc.CancelOrder(ctx, &matchingpb.CancelOrderRequest{OrderId: ..., Symbol: ...})
func (c *Client) CancelOrder(ctx context.Context, orderID int64, symbol string) error {
	return errNotImplemented
}
