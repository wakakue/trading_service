package main

import (
	"fmt"
	"os"

	"exchange/config"
	"exchange/internal/matching/bootstrap"
)

func main() {
	configPath := os.Getenv("configPath")
	if configPath == "" {
		configPath = "./configs/matching-service.yaml"
	}

	cfg, err := config.LoadConfig(configPath)
	if err != nil {
		panic(fmt.Sprintf("ошибка парсинга конфига, %v", err))
	}

	pgStorage := bootstrap.InitPGStorage(cfg)
	orderBook := bootstrap.InitOrderBook(cfg)
	matchingEngine := bootstrap.InitEngine(orderBook, pgStorage)
	kafkaPublisher := bootstrap.InitPublisher(cfg)
	outboxRelay := bootstrap.InitOutboxRelay(cfg, pgStorage, kafkaPublisher)
	matchingAPI := bootstrap.InitMatchingServiceAPI(matchingEngine)

	bootstrap.AppRun(cfg, matchingEngine, matchingAPI, outboxRelay)
}
