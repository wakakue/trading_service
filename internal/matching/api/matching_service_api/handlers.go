package matching_service_api

import (
	"context"

	matchingpb "exchange/internal/pb/matching_api"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TODO: req -> models.Order (decimal.NewFromString), s.engine.Submit, результат -> PlaceOrderResponse.
// Некорректные данные возвращайте как codes.InvalidArgument.
func (s *MatchingServiceAPI) PlaceOrder(ctx context.Context, req *matchingpb.PlaceOrderRequest) (*matchingpb.PlaceOrderResponse, error) {
	return nil, status.Error(codes.Unimplemented, "PlaceOrder: TODO")
}

// TODO: s.engine.Cancel
func (s *MatchingServiceAPI) CancelOrder(ctx context.Context, req *matchingpb.CancelOrderRequest) (*matchingpb.CancelOrderResponse, error) {
	return nil, status.Error(codes.Unimplemented, "CancelOrder: TODO")
}

// TODO: s.engine.Depth -> GetOrderBookResponse
func (s *MatchingServiceAPI) GetOrderBook(ctx context.Context, req *matchingpb.GetOrderBookRequest) (*matchingpb.GetOrderBookResponse, error) {
	return nil, status.Error(codes.Unimplemented, "GetOrderBook: TODO")
}
