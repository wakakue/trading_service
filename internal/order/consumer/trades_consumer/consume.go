package tradesconsumer

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"exchange/internal/events"

	"github.com/segmentio/kafka-go"
)

// Consume читает сделки из Kafka. Offset коммитится только ПОСЛЕ успешной обработки
// (at-least-once), поэтому повторная доставка возможна: защита от дублей живёт в
// SettleTrade через таблицу processed_events.
func (c *TradesConsumer) Consume(ctx context.Context) {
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
			slog.Error("TradesConsumer.fetch", "error", err)
			time.Sleep(time.Second)
			continue
		}

		var trade events.TradeExecuted
		if err := json.Unmarshal(msg.Value, &trade); err != nil {
			// "ядовитое" сообщение: пропускаем, чтобы не застрять. TODO: отправлять в DLQ.
			slog.Error("TradesConsumer.parse", "error", err, "offset", msg.Offset)
			_ = r.CommitMessages(ctx, msg)
			continue
		}

		if err := c.processor.Handle(ctx, &trade); err != nil {
			// не коммитим: после рестарта сообщение придёт снова
			slog.Error("TradesConsumer.handle", "error", err, "trade_id", trade.TradeID)
			continue
		}

		if err := r.CommitMessages(ctx, msg); err != nil {
			slog.Error("TradesConsumer.commit", "error", err)
		}
	}
}
