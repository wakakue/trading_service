package pgstorage

import (
	"context"

	"exchange/internal/matching/models"

	"github.com/pkg/errors"
)

func (s *PGstorage) FetchUnpublished(ctx context.Context, limit int) ([]models.OutboxEvent, error) {
	rows, err := s.db.Query(ctx, `
		SELECT id::text, topic, key, payload
		FROM outbox_events
		WHERE published_at IS NULL
		ORDER BY created_at
		LIMIT $1`, limit)
	if err != nil {
		return nil, errors.Wrap(err, "query outbox")
	}
	defer rows.Close()

	var result []models.OutboxEvent
	for rows.Next() {
		var e models.OutboxEvent
		if err := rows.Scan(&e.ID, &e.Topic, &e.Key, &e.Payload); err != nil {
			return nil, errors.Wrap(err, "scan outbox row")
		}
		result = append(result, e)
	}
	return result, rows.Err()
}

func (s *PGstorage) MarkPublished(ctx context.Context, ids []string) error {
	_, err := s.db.Exec(ctx,
		`UPDATE outbox_events SET published_at = now() WHERE id::text = ANY($1)`, ids)
	return errors.Wrap(err, "mark outbox published")
}
