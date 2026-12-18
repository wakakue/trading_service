package orderService

import (
	"context"
	"errors"
	"fmt"

	"exchange/internal/order/models"
)

// CancelOrder отменяет заявку пользователя:
//  1. проверяет владельца и что заявка не исполнена полностью;
//  2. s.matching.CancelOrder(...): убрать из книги (идемпотентно);
//  3. CancelOrderWithRelease: locked -> available и статус cancelled одной транзакцией.
func (s *OrderService) CancelOrder(ctx context.Context, userID string, orderID int64) error {
	order, err := s.storage.GetOrder(ctx, orderID)
	if err != nil {
		return err
	}
	if order.UserID != userID {
		return errors.New("order belongs to another user")
	}
	switch order.Status {
	case models.StatusNew, models.StatusOpen, models.StatusPartiallyFilled:
	default:
		return fmt.Errorf("order %d cannot be cancelled (status %s)", orderID, order.Status)
	}

	if err := s.matching.CancelOrder(ctx, orderID, order.Symbol); err != nil {
		return fmt.Errorf("matching cancel order: %w", err)
	}
	return s.storage.CancelOrderWithRelease(ctx, orderID)
}
