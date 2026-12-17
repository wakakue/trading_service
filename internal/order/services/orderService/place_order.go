package orderService

import (
	"context"

	"exchange/internal/order/models"
)

// PlaceOrder: основной сценарий.
//
// TODO (по шагам):
//  1. validateOrder(order)
//  2. s.idempotency.Acquire(ctx, "idem:<user>:<client_order_id>", ttl); если false, вернуть уже созданную заявку
//  3. s.storage.CreateOrderWithReserve(...): резерв средств + вставка заявки в одной транзакции
//  4. s.matching.PlaceOrder(...): передать заявку в движок по gRPC
//  5. при ошибке gRPC: снять резерв / пометить заявку rejected, s.idempotency.Release(...)
func (s *OrderService) PlaceOrder(ctx context.Context, order *models.Order) (*models.Order, error) {
	if err := validateOrder(order); err != nil {
		return nil, err
	}
	return nil, ErrNotImplemented
}
