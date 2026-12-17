package bootstrap

import (
	"time"

	"exchange/config"
	"exchange/internal/matching/outbox"
	"exchange/internal/matching/publisher"
	"exchange/internal/matching/storage/pgstorage"
)

func InitOutboxRelay(cfg *config.Config, store *pgstorage.PGstorage, pub *publisher.Publisher) *outbox.Relay {
	interval := time.Duration(cfg.Matching.OutboxPollIntervalMs) * time.Millisecond
	if interval <= 0 {
		interval = 200 * time.Millisecond
	}
	batch := cfg.Matching.OutboxBatchSize
	if batch <= 0 {
		batch = 100
	}
	return outbox.NewRelay(store, pub, interval, batch)
}
