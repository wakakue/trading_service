package bootstrap

import (
	"fmt"
	"log"

	"exchange/config"
	"exchange/internal/order/storage/redisstorage"
)

func InitRedisStorage(cfg *config.Config) *redisstorage.RedisStorage {
	storage, err := redisstorage.NewRedisStorage(cfg.Redis.Addr(), cfg.Redis.Password, cfg.Redis.DB)
	if err != nil {
		log.Panic(fmt.Sprintf("ошибка подключения к Redis, %v", err))
	}
	return storage
}
