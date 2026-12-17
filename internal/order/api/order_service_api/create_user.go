package order_service_api

import (
	"context"

	orderpb "exchange/internal/pb/order_api"
)

func (s *OrderServiceAPI) CreateUser(ctx context.Context, req *orderpb.CreateUserRequest) (*orderpb.CreateUserResponse, error) {
	user, err := s.orderService.CreateUser(ctx, req.GetEmail(), req.GetPassword())
	if err != nil {
		return nil, err
	}
	return &orderpb.CreateUserResponse{
		Id:    user.ID,
		Email: user.Email,
	}, nil
}
