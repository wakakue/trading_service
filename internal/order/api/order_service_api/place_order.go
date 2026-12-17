package order_service_api

import (
	"context"
	"errors"

	"exchange/internal/order/storage/pgstorage"
	orderpb "exchange/internal/pb/order_api"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// PlaceOrder принимает заявку, проверяет её и сохраняет с резервированием средств.
func (s *OrderServiceAPI) PlaceOrder(ctx context.Context, req *orderpb.PlaceOrderRequest) (*orderpb.PlaceOrderResponse, error) {
	order, err := s.orderService.PlaceOrder(ctx, protoOrderToModel(req))
	if err != nil {
		return nil, mapServiceError(err)
	}
	return &orderpb.PlaceOrderResponse{Order: orderModelToProto(order)}, nil
}

func (s *OrderServiceAPI) GetOrder(ctx context.Context, req *orderpb.GetOrderRequest) (*orderpb.GetOrderResponse, error) {
	order, err := s.orderService.GetOrder(ctx, req.GetOrderId())
	if err != nil {
		return nil, mapServiceError(err)
	}
	return &orderpb.GetOrderResponse{Order: orderModelToProto(order)}, nil
}

func (s *OrderServiceAPI) Deposit(ctx context.Context, req *orderpb.DepositRequest) (*orderpb.DepositResponse, error) {
	account, err := s.orderService.Deposit(ctx, req.GetUserId(), req.GetAsset(), req.GetAmount())
	if err != nil {
		return nil, mapServiceError(err)
	}
	return &orderpb.DepositResponse{
		Asset:     account.Asset,
		Available: account.Available,
		Locked:    account.Locked,
	}, nil
}

func (s *OrderServiceAPI) GetBalances(ctx context.Context, req *orderpb.GetBalancesRequest) (*orderpb.GetBalancesResponse, error) {
	accounts, err := s.orderService.GetBalances(ctx, req.GetUserId())
	if err != nil {
		return nil, mapServiceError(err)
	}

	balances := make([]*orderpb.Balance, 0, len(accounts))
	for _, account := range accounts {
		balances = append(balances, &orderpb.Balance{
			Asset:     account.Asset,
			Available: account.Available,
			Locked:    account.Locked,
		})
	}
	return &orderpb.GetBalancesResponse{Balances: balances}, nil
}

func mapServiceError(err error) error {
	switch {
	case errors.Is(err, pgstorage.ErrUserNotFound),
		errors.Is(err, pgstorage.ErrOrderNotFound),
		errors.Is(err, pgstorage.ErrInstrumentNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, pgstorage.ErrInsufficientFunds):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, pgstorage.ErrDuplicateOrder):
		return status.Error(codes.AlreadyExists, err.Error())
	default:
		return status.Error(codes.InvalidArgument, err.Error())
	}
}
