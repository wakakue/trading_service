package bootstrap

import (
	"fmt"
	"log"

	"exchange/config"
	"exchange/internal/matching/storage/redisstorage"
)

func InitOrderBook(cfg *config.Config) *redisstorage.OrderBook {
	book, err := redisstorage.NewOrderBook(cfg.Redis.Addr(), cfg.Redis.Password, cfg.Redis.DB)
	if err != nil {
		log.Panic(fmt.Sprintf("ошибка подключения к Redis, %v", err))
	}
	return book
}
