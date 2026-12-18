package order_service_api

import (
	"context"

	orderpb "exchange/internal/pb/order_api"
)

// CancelOrder отменяет заявку: Release резерва и обновление статуса
// происходят в Order Service, удаление из книги — в Matching Service.
func (s *OrderServiceAPI) CancelOrder(ctx context.Context, req *orderpb.CancelOrderRequest) (*orderpb.CancelOrderResponse, error) {
	if err := s.orderService.CancelOrder(ctx, req.GetUserId(), req.GetOrderId()); err != nil {
		return nil, mapServiceError(err)
	}
	order, err := s.orderService.GetOrder(ctx, req.GetOrderId())
	if err != nil {
		return nil, mapServiceError(err)
	}
	return &orderpb.CancelOrderResponse{Order: orderModelToProto(order)}, nil
}
