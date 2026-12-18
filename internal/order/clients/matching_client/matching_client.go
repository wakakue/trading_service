package matchingclient

import (
	"context"
	"fmt"
	"time"

	"exchange/internal/order/models"
	matchingpb "exchange/internal/pb/matching_api"
	modelspb "exchange/internal/pb/models"
)

const callTimeout = 10 * time.Second

// Client: адаптер между доменной моделью Order Service и gRPC-API Matching Service.
type Client struct {
	grpc matchingpb.MatchingServiceClient
}

func NewClient(grpcClient matchingpb.MatchingServiceClient) *Client {
	return &Client{grpc: grpcClient}
}

func sideToProto(side models.Side) modelspb.Side {
	switch side {
	case models.SideBuy:
		return modelspb.Side_SIDE_BUY
	case models.SideSell:
		return modelspb.Side_SIDE_SELL
	default:
		return modelspb.Side_SIDE_UNSPECIFIED
	}
}

func orderTypeToProto(t models.OrderType) modelspb.OrderType {
	switch t {
	case models.OrderTypeLimit:
		return modelspb.OrderType_ORDER_TYPE_LIMIT
	case models.OrderTypeMarket:
		return modelspb.OrderType_ORDER_TYPE_MARKET
	default:
		return modelspb.OrderType_ORDER_TYPE_UNSPECIFIED
	}
}

func statusFromProto(s modelspb.OrderStatus) models.OrderStatus {
	switch s {
	case modelspb.OrderStatus_ORDER_STATUS_NEW:
		return models.StatusNew
	case modelspb.OrderStatus_ORDER_STATUS_OPEN:
		return models.StatusOpen
	case modelspb.OrderStatus_ORDER_STATUS_PARTIALLY_FILLED:
		return models.StatusPartiallyFilled
	case modelspb.OrderStatus_ORDER_STATUS_FILLED:
		return models.StatusFilled
	case modelspb.OrderStatus_ORDER_STATUS_CANCELLED:
		return models.StatusCancelled
	case modelspb.OrderStatus_ORDER_STATUS_REJECTED:
		return models.StatusRejected
	default:
		return models.StatusNew
	}
}

// PlaceOrder передаёт заявку в Matching Service и возвращает её статус
// и исполненный объём после матчинга.
func (c *Client) PlaceOrder(ctx context.Context, order *models.Order) (models.OrderStatus, string, error) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()

	resp, err := c.grpc.PlaceOrder(ctx, &matchingpb.PlaceOrderRequest{
		OrderId:  order.ID,
		UserId:   order.UserID,
		Symbol:   order.Symbol,
		Side:     sideToProto(order.Side),
		Type:     orderTypeToProto(order.Type),
		Price:    order.Price,
		Quantity: order.Quantity,
	})
	if err != nil {
		return "", "", fmt.Errorf("matching PlaceOrder: %w", err)
	}
	return statusFromProto(resp.GetStatus()), resp.GetFilledQuantity(), nil
}

func (c *Client) CancelOrder(ctx context.Context, orderID int64, symbol string) error {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()

	if _, err := c.grpc.CancelOrder(ctx, &matchingpb.CancelOrderRequest{
		OrderId: orderID,
		Symbol:  symbol,
	}); err != nil {
		return fmt.Errorf("matching CancelOrder: %w", err)
	}
	return nil
}
