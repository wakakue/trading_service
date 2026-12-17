package orderService

import (
	"context"
	"errors"
	"strings"

	"exchange/internal/order/models"

	"github.com/shopspring/decimal"
)

func (s *OrderService) GetOrder(ctx context.Context, orderID string) (*models.Order, error) {
	return s.storage.GetOrder(ctx, orderID)
}

func (s *OrderService) GetBalances(ctx context.Context, userID string) ([]*models.Account, error) {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return nil, errors.New("user_id is required")
	}
	return s.storage.GetBalances(ctx, userID)
}

func (s *OrderService) Deposit(ctx context.Context, userID, asset, amount string) (*models.Account, error) {
	if strings.TrimSpace(userID) == "" {
		return nil, errors.New("user_id is required")
	}
	if strings.TrimSpace(asset) == "" {
		return nil, errors.New("asset is required")
	}
	value, err := decimal.NewFromString(amount)
	if err != nil || !value.IsPositive() {
		return nil, errors.New("amount must be a positive number")
	}
	return s.storage.Deposit(ctx, userID, asset, value.String())
}
