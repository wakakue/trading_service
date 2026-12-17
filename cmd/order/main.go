package main

import (
	"fmt"
	"os"

	"exchange/config"
	"exchange/internal/order/bootstrap"
)

func main() {
	cfg, err := config.LoadConfig(os.Getenv("configPath"))
	if err != nil {
		panic(fmt.Sprintf("ошибка парсинга конфига, %v", err))
	}

	pgStorage := bootstrap.InitPGStorage(cfg)
	redisStorage := bootstrap.InitRedisStorage(cfg)
	matchingClient := bootstrap.InitMatchingClient(cfg)

	orderService := bootstrap.InitOrderService(pgStorage, redisStorage, matchingClient, cfg)
	tradesProcessor := bootstrap.InitTradesProcessor(orderService)
	tradesConsumer := bootstrap.InitTradesConsumer(cfg, tradesProcessor)
	orderAPI := bootstrap.InitOrderServiceAPI(orderService)

	bootstrap.AppRun(cfg, orderAPI, tradesConsumer)
}
