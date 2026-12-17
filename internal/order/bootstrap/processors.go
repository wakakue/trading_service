package bootstrap

import (
	"exchange/internal/order/services/orderService"
	tradesprocessor "exchange/internal/order/services/processors/trades_processor"
)

func InitTradesProcessor(svc *orderService.OrderService) *tradesprocessor.TradesProcessor {
	return tradesprocessor.NewTradesProcessor(svc)
}
