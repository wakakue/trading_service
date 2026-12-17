package bootstrap

import (
	server "exchange/internal/order/api/order_service_api"
	"exchange/internal/order/services/orderService"
)

func InitOrderServiceAPI(svc *orderService.OrderService) *server.OrderServiceAPI {
	return server.NewOrderServiceAPI(svc)
}
