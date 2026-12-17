package orderService

import (
	"context"

	"exchange/internal/order/models"
)

func (s *OrderService) GetOrder(ctx context.Context, orderID string) (*models.Order, error) {
	return s.storage.GetOrder(ctx, orderID)
}

func (s *OrderService) Deposit(ctx context.Context, userID, asset, amount string) (*models.Account, error) {
	// TODO: валидация (amount > 0, asset из справочника) перед записью
	return s.storage.Deposit(ctx, userID, asset, amount)
}
