package orderService

import (
	"context"

	"exchange/internal/events"
	"exchange/internal/order/models"
)

// SettleTrade вызывается консьюмером Kafka для каждой сделки. Расчёты живут здесь,
// отдельного Settlement Service нет. Вся обработка — одна транзакция Postgres
// (RecordTradeSettlement): идемпотентность по processed_events, движение средств,
// filled_quantity и статус заявок.
func (s *OrderService) SettleTrade(ctx context.Context, trade *events.TradeExecuted) error {
	_, err := s.storage.RecordTradeSettlement(ctx, trade)
	return err
}

// HandleOrderEvent обрабатывает события order-events из Matching Service.
// Статусы filled/partially_filled уже проставляет SettleTrade по сделкам,
// поэтому здесь обновляем только accepted / cancelled / expired / rejected.
// Переходы guarded текущим статусом: дублированная доставка Kafka
// (at-least-once) не должна откатывать более поздний статус.
func (s *OrderService) HandleOrderEvent(ctx context.Context, ev *events.OrderEvent) error {
	order, err := s.storage.GetOrder(ctx, ev.OrderID)
	if err != nil {
		return err
	}

	var allowed bool
	var status models.OrderStatus
	releaseFunds := false
	switch ev.Type {
	case "accepted":
		// new -> open (только если заявка ещё не получила финальный статус)
		allowed = order.Status == models.StatusNew
		status = models.StatusOpen
	case "cancelled", "expired":
		allowed = order.Status == models.StatusNew ||
			order.Status == models.StatusOpen ||
			order.Status == models.StatusPartiallyFilled
		status = models.StatusCancelled
		releaseFunds = true // вернуть неисполненный остаток резерва (locked -> available)
	case "rejected":
		allowed = order.Status == models.StatusNew || order.Status == models.StatusOpen
		status = models.StatusRejected
	default:
		return nil // partially_filled / filled обрабатывает SettleTrade
	}
	if !allowed {
		return nil
	}
	if releaseFunds {
		return s.storage.CancelOrderWithRelease(ctx, ev.OrderID)
	}
	return s.storage.UpdateOrderStatus(ctx, ev.OrderID, status)
}
