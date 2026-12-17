package bootstrap

import (
	"exchange/internal/matching/engine"
	"exchange/internal/matching/storage/pgstorage"
	"exchange/internal/matching/storage/redisstorage"
)

func InitEngine(book *redisstorage.OrderBook, store *pgstorage.PGstorage) *engine.Engine {
	return engine.NewEngine(book, store)
}
