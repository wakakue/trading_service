package order_service_api

import (
	"context"

	"exchange/internal/order/models"
	orderpb "exchange/internal/pb/order_api"
)

type orderService interface {
	CreateUser(ctx context.Context, email, password string) (*models.User, error)
	PlaceOrder(ctx context.Context, order *models.Order) (*models.Order, error)
	CancelOrder(ctx context.Context, userID string, orderID int64) error
	GetOrder(ctx context.Context, orderID int64) (*models.Order, error)
	GetBalances(ctx context.Context, userID string) ([]*models.Account, error)
	Deposit(ctx context.Context, userID, asset, amount string) (*models.Account, error)
}

// OrderServiceAPI реализует grpc OrderServiceServer.
type OrderServiceAPI struct {
	orderpb.UnimplementedOrderServiceServer
	orderService orderService
}

func NewOrderServiceAPI(orderService orderService) *OrderServiceAPI {
	return &OrderServiceAPI{orderService: orderService}
}
