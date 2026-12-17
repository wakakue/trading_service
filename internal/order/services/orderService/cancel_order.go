package orderService

import "context"

// CancelOrder TODO:
//  1. проверить, что заявка принадлежит userID и ещё не исполнена полностью
//  2. s.matching.CancelOrder(...): убрать из книги
//  3. вернуть locked -> available и поставить статус cancelled (в одной транзакции)
func (s *OrderService) CancelOrder(ctx context.Context, userID string, orderID int64) error {
	return ErrNotImplemented
}
