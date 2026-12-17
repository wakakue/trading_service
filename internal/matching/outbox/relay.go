package outbox

import (
	"context"
	"log/slog"
	"time"

	"exchange/internal/matching/models"
)

type store interface {
	FetchUnpublished(ctx context.Context, limit int) ([]models.OutboxEvent, error)
	MarkPublished(ctx context.Context, ids []string) error
}

type publisher interface {
	PublishRaw(ctx context.Context, topic, key string, payload []byte) error
}

// Relay периодически забирает неотправленные события из outbox_events и публикует их в Kafka.
// Гарантия at-least-once: после сбоя событие может уйти повторно, консьюмер это переживает
// благодаря processed_events в Order Service.
type Relay struct {
	store     store
	publisher publisher
	interval  time.Duration
	batchSize int
}

func NewRelay(store store, publisher publisher, interval time.Duration, batchSize int) *Relay {
	return &Relay{store: store, publisher: publisher, interval: interval, batchSize: batchSize}
}

func (r *Relay) Run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.flush(ctx)
		}
	}
}

func (r *Relay) flush(ctx context.Context) {
	events, err := r.store.FetchUnpublished(ctx, r.batchSize)
	if err != nil {
		slog.Error("outbox: fetch", "error", err)
		return
	}

	published := make([]string, 0, len(events))
	for _, e := range events {
		if err := r.publisher.PublishRaw(ctx, e.Topic, e.Key, e.Payload); err != nil {
			slog.Error("outbox: publish", "error", err, "event_id", e.ID)
			break // сохраняем порядок: следующие события отправим на следующем тике
		}
		published = append(published, e.ID)
	}

	if len(published) > 0 {
		if err := r.store.MarkPublished(ctx, published); err != nil {
			slog.Error("outbox: mark published", "error", err)
		}
	}
}
