package bootstrap

import (
	"log"

	"exchange/config"
	"exchange/internal/matching/storage/pgstorage"
)

func InitPGStorage(cfg *config.Config) *pgstorage.PGstorage {
	storage, err := pgstorage.NewPGStorage(
		cfg.Database.PostgresDSN(), cfg.Kafka.TradesTopic, cfg.Kafka.OrderEventsTopic)
	if err != nil {
		log.Panicf("ошибка инициализации БД, %v", err)
	}
	return storage
}
