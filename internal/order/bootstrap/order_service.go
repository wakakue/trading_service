package bootstrap

import (
	"time"

	"exchange/config"
	matchingclient "exchange/internal/order/clients/matching_client"
	"exchange/internal/order/services/orderService"
	"exchange/internal/order/storage/pgstorage"
	"exchange/internal/order/storage/redisstorage"
)

func InitOrderService(
	pg *pgstorage.PGstorage,
	rds *redisstorage.RedisStorage,
	matching *matchingclient.Client,
	cfg *config.Config,
) *orderService.OrderService {
	ttl := time.Duration(cfg.Order.IdempotencyTTLSeconds) * time.Second
	return orderService.NewOrderService(pg, rds, matching, ttl)
}
