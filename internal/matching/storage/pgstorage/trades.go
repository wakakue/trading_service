package pgstorage

import (
	"context"
	"errors"

	"exchange/internal/matching/models"
)

var errNotImplemented = errors.New("not implemented")

// TODO: SaveTrades. Одна транзакция (s.db.Begin):
//  1. INSERT INTO trades ...
//  2. для каждой сделки INSERT INTO outbox_events (topic='trades', key=symbol,
//     payload=json(events.TradeExecuted)), топик берите из конфига
//  3. обновить book_orders (уменьшить remaining / удалить исполненные)
func (s *PGstorage) SaveTrades(ctx context.Context, trades []*models.Trade) error {
	return errNotImplemented
}

// TODO: SELECT из book_orders, отсортировать по seq.
func (s *PGstorage) LoadOpenOrders(ctx context.Context) ([]*models.Order, error) {
	return nil, errNotImplemented
}
