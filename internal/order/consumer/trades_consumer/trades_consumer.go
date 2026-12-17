package tradesconsumer

import (
	"context"

	"exchange/internal/events"
)

type tradesProcessor interface {
	Handle(ctx context.Context, trade *events.TradeExecuted) error
}

type TradesConsumer struct {
	processor tradesProcessor
	brokers   []string
	topic     string
	groupID   string
}

func NewTradesConsumer(processor tradesProcessor, brokers []string, topic, groupID string) *TradesConsumer {
	return &TradesConsumer{
		processor: processor,
		brokers:   brokers,
		topic:     topic,
		groupID:   groupID,
	}
}
