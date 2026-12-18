package ordereventsconsumer

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"exchange/internal/events"

	"github.com/segmentio/kafka-go"
)

type orderEventsProcessor interface {
	Handle(ctx context.Context, ev *events.OrderEvent) error
}

// OrderEventsConsumer читает события order-events из Kafka (at-least-once).
// Обработка идемпотентна: processor обновляет статус заявки, повтор не вредит.
type OrderEventsConsumer struct {
	processor orderEventsProcessor
	brokers   []string
	topic     string
	groupID   string
}

func NewOrderEventsConsumer(processor orderEventsProcessor, brokers []string, topic, groupID string) *OrderEventsConsumer {
	return &OrderEventsConsumer{
		processor: processor,
		brokers:   brokers,
		topic:     topic,
		groupID:   groupID + "-order-events",
	}
}

func (c *OrderEventsConsumer) Consume(ctx context.Context) {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:           c.brokers,
		GroupID:           c.groupID,
		Topic:             c.topic,
		HeartbeatInterval: 3 * time.Second,
		SessionTimeout:    30 * time.Second,
	})
	defer r.Close()

	for {
		msg, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return // штатная остановка
			}
			slog.Error("OrderEventsConsumer.fetch", "error", err)
			time.Sleep(time.Second)
			continue
		}

		var ev events.OrderEvent
		if err := json.Unmarshal(msg.Value, &ev); err != nil {
			// "ядовитое" сообщение: пропускаем, чтобы не застрять.
			slog.Error("OrderEventsConsumer.parse", "error", err, "offset", msg.Offset)
			_ = r.CommitMessages(ctx, msg)
			continue
		}

		if err := c.processor.Handle(ctx, &ev); err != nil {
			// не коммитим: после рестарта сообщение придёт снова
			slog.Error("OrderEventsConsumer.handle", "error", err, "order_id", ev.OrderID)
			continue
		}

		if err := r.CommitMessages(ctx, msg); err != nil {
			slog.Error("OrderEventsConsumer.commit", "error", err)
		}
	}
}
