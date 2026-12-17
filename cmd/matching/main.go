package main

import (
	"fmt"
	"os"

	"exchange/config"
	"exchange/internal/matching/bootstrap"
)

func main() {
	cfg, err := config.LoadConfig(os.Getenv("configPath"))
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
