package bootstrap

import (
	"exchange/internal/order/services/orderService"
	ordereventsprocessor "exchange/internal/order/services/processors/order_events_processor"
	tradesprocessor "exchange/internal/order/services/processors/trades_processor"
)

func InitTradesProcessor(svc *orderService.OrderService) *tradesprocessor.TradesProcessor {
	return tradesprocessor.NewTradesProcessor(svc)
}

func InitOrderEventsProcessor(svc *orderService.OrderService) *ordereventsprocessor.OrderEventsProcessor {
	return ordereventsprocessor.NewOrderEventsProcessor(svc)
}
