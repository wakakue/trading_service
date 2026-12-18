package bootstrap

import (
	"exchange/config"
	ordereventsconsumer "exchange/internal/order/consumer/order_events_consumer"
	tradesconsumer "exchange/internal/order/consumer/trades_consumer"
	ordereventsprocessor "exchange/internal/order/services/processors/order_events_processor"
	tradesprocessor "exchange/internal/order/services/processors/trades_processor"
)

func InitTradesConsumer(cfg *config.Config, processor *tradesprocessor.TradesProcessor) *tradesconsumer.TradesConsumer {
	return tradesconsumer.NewTradesConsumer(processor, cfg.Kafka.Brokers(), cfg.Kafka.TradesTopic, cfg.Kafka.ConsumerGroup)
}

func InitOrderEventsConsumer(cfg *config.Config, processor *ordereventsprocessor.OrderEventsProcessor) *ordereventsconsumer.OrderEventsConsumer {
	return ordereventsconsumer.NewOrderEventsConsumer(processor, cfg.Kafka.Brokers(), cfg.Kafka.OrderEventsTopic, cfg.Kafka.ConsumerGroup)
}
