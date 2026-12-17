package order_service_api

import (
	"context"

	orderpb "exchange/internal/pb/order_api"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TODO: смаппить req -> models.Order, вызвать s.orderService.PlaceOrder,
// смаппить результат в orderpb.OrderModel (как mapStudentInfo в примере преподавателя).
func (s *OrderServiceAPI) PlaceOrder(ctx context.Context, req *orderpb.PlaceOrderRequest) (*orderpb.PlaceOrderResponse, error) {
	return nil, status.Error(codes.Unimplemented, "PlaceOrder: TODO")
}

// TODO: s.orderService.CancelOrder
func (s *OrderServiceAPI) CancelOrder(ctx context.Context, req *orderpb.CancelOrderRequest) (*orderpb.CancelOrderResponse, error) {
	return nil, status.Error(codes.Unimplemented, "CancelOrder: TODO")
}

// TODO: s.orderService.GetOrder
func (s *OrderServiceAPI) GetOrder(ctx context.Context, req *orderpb.GetOrderRequest) (*orderpb.GetOrderResponse, error) {
	return nil, status.Error(codes.Unimplemented, "GetOrder: TODO")
}

// TODO: s.orderService.Deposit
func (s *OrderServiceAPI) Deposit(ctx context.Context, req *orderpb.DepositRequest) (*orderpb.DepositResponse, error) {
	return nil, status.Error(codes.Unimplemented, "Deposit: TODO")
}
