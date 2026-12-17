package tradesprocessor

import (
	"context"

	"exchange/internal/events"
)

type orderService interface {
	SettleTrade(ctx context.Context, trade *events.TradeExecuted) error
}

type TradesProcessor struct {
	orderService orderService
}

func NewTradesProcessor(orderService orderService) *TradesProcessor {
	return &TradesProcessor{orderService: orderService}
}
