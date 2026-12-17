package tradesprocessor

import (
	"context"

	"exchange/internal/events"
)

func (p *TradesProcessor) Handle(ctx context.Context, trade *events.TradeExecuted) error {
	return p.orderService.SettleTrade(ctx, trade)
}
