package bootstrap

import (
	"exchange/config"
	"exchange/internal/matching/publisher"
)

func InitPublisher(cfg *config.Config) *publisher.Publisher {
	return publisher.NewPublisher(cfg.Kafka.Brokers())
}
