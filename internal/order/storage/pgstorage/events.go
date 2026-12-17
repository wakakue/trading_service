package pgstorage

import (
	"context"
	"errors"
)

var errNotImplemented = errors.New("not implemented")

// TODO: MarkEventProcessed: INSERT INTO processed_events (consumer, event_id) VALUES ($1, $2)
// ON CONFLICT DO NOTHING; если RowsAffected() == 0, то это дубликат (вернуть false).
// Вызывать внутри той же транзакции, что и изменение балансов.
func (s *PGstorage) MarkEventProcessed(ctx context.Context, consumer, eventID string) (bool, error) {
	return false, errNotImplemented
}
