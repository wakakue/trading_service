package main

import (
	"fmt"
	"os"

	"exchange/config"
	"exchange/internal/order/bootstrap"
)

func main() {
	configPath := os.Getenv("configPath")
	if configPath == "" {
		configPath = "./configs/order-service.yaml"
	}

	cfg, err := config.LoadConfig(configPath)
	if err != nil {
		panic(fmt.Sprintf("ошибка парсинга конфига, %v", err))
	}

	pgStorage := bootstrap.InitPGStorage(cfg)
	redisStorage := bootstrap.InitRedisStorage(cfg)
	matchingClient := bootstrap.InitMatchingClient(cfg)

	orderService := bootstrap.InitOrderService(pgStorage, redisStorage, matchingClient, cfg)
	tradesProcessor := bootstrap.InitTradesProcessor(orderService)
	tradesConsumer := bootstrap.InitTradesConsumer(cfg, tradesProcessor)
	orderEventsProcessor := bootstrap.InitOrderEventsProcessor(orderService)
	orderEventsConsumer := bootstrap.InitOrderEventsConsumer(cfg, orderEventsProcessor)
	orderAPI := bootstrap.InitOrderServiceAPI(orderService)

	bootstrap.AppRun(cfg, orderAPI, tradesConsumer, orderEventsConsumer)
}
