package pgstorage

import (
	"context"
	"errors"

	"exchange/internal/order/models"
)

var errNotImplemented = errors.New("not implemented")

// TODO: GetOrder: SELECT по id (squirrel, как в примере преподавателя).
func (s *PGstorage) GetOrder(ctx context.Context, orderID string) (*models.Order, error) {
	return nil, errNotImplemented
}

// TODO: CreateOrderWithReserve: одна транзакция (pgx Begin/Commit):
//  1. UPDATE accounts SET available = available - $x, locked = locked + $x
//     WHERE user_id = $1 AND asset = $2 AND available >= $x   (0 строк = недостаточно средств)
//  2. INSERT INTO orders ...
//     buy: резервируем quote_asset (price * quantity), sell: base_asset (quantity)
func (s *PGstorage) CreateOrderWithReserve(ctx context.Context, order *models.Order) error {
	return errNotImplemented
}

// TODO: UPDATE orders SET status = $2, updated_at = now() WHERE id = $1
func (s *PGstorage) UpdateOrderStatus(ctx context.Context, orderID string, status models.OrderStatus) error {
	return errNotImplemented
}
