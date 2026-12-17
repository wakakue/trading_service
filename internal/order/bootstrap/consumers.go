package bootstrap

import (
	"exchange/config"
	tradesconsumer "exchange/internal/order/consumer/trades_consumer"
	tradesprocessor "exchange/internal/order/services/processors/trades_processor"
)

func InitTradesConsumer(cfg *config.Config, processor *tradesprocessor.TradesProcessor) *tradesconsumer.TradesConsumer {
	return tradesconsumer.NewTradesConsumer(processor, cfg.Kafka.Brokers(), cfg.Kafka.TradesTopic, cfg.Kafka.ConsumerGroup)
}
