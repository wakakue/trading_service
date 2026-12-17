package bootstrap

import (
	"fmt"
	"log"

	"exchange/config"
	"exchange/internal/matching/storage/pgstorage"
)

func InitPGStorage(cfg *config.Config) *pgstorage.PGstorage {
	storage, err := pgstorage.NewPGStorage(cfg.Database.PostgresDSN())
	if err != nil {
		log.Panic(fmt.Sprintf("ошибка инициализации БД, %v", err))
	}
	return storage
}
