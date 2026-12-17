package orderService

import (
	"context"

	"exchange/internal/events"
)

const consumerName = "order-service"

// SettleTrade вызывается консьюмером Kafka для каждой сделки. Расчёты живут здесь,
// отдельного Settlement Service нет.
//
// TODO (всё в одной транзакции Postgres):
//  1. s.storage.MarkEventProcessed(ctx, consumerName, trade.EventID): если дубликат, выйти без ошибки
//  2. покупатель: списать quote из locked, зачислить base в available
//  3. продавец: списать base из locked, зачислить quote в available
//  4. увеличить filled_quantity у обеих заявок, выставить статус partially_filled / filled
//  5. если цена сделки лучше лимитной цены покупателя, вернуть разницу из locked в available
func (s *OrderService) SettleTrade(ctx context.Context, trade *events.TradeExecuted) error {
	_ = consumerName
	return ErrNotImplemented
}
