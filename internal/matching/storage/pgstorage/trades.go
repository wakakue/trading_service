package pgstorage

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"exchange/internal/events"
	"exchange/internal/matching/models"

	"github.com/jackc/pgx/v5"
	"github.com/pkg/errors"
	"github.com/shopspring/decimal"
)

// newUUID генерирует UUID v4 без внешних зависимостей (для event_id в событиях Kafka).
func newUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// SaveTrades в ОДНОЙ транзакции:
//  1. вставляет сделки в trades (с порядковым sequence внутри инструмента)
//  2. для каждой сделки вставляет событие TradeExecuted в outbox_events (topic='trades')
//  3. обновляет book_orders: уменьшает remaining у встречных заявок, удаляет исполненные;
//     bookOrders — итоговое состояние всех затронутых заявок (upsert/delete по remaining)
//
// Outbox pattern: сделка и сообщение в Kafka не могут разойтись.
func (s *PGstorage) SaveTrades(ctx context.Context, trades []*models.Trade, bookOrders []*models.Order) error {
	if len(trades) == 0 && len(bookOrders) == 0 {
		return nil
	}

	tx, err := s.db.Begin(ctx)
	if err != nil {
		return errors.Wrap(err, "begin transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// sequence сделки внутри инструмента: MAX+1. Матчинг по символу
	// сериализован мьютексом в engine, поэтому гонок нет.
	seqBySymbol := make(map[string]int64)
	nextSeq := func(symbol string) (int64, error) {
		if v, ok := seqBySymbol[symbol]; ok {
			seqBySymbol[symbol] = v + 1
			return v + 1, nil
		}
		var max int64
		if err := tx.QueryRow(ctx,
			`SELECT COALESCE(MAX(sequence), 0) FROM trades WHERE symbol = $1`, symbol,
		).Scan(&max); err != nil {
			return 0, errors.Wrap(err, "next trade sequence")
		}
		seqBySymbol[symbol] = max + 1
		return max + 1, nil
	}

	for _, t := range trades {
		seq, err := nextSeq(t.Symbol)
		if err != nil {
			return err
		}
		t.Sequence = seq
		if t.ExecutedAt.IsZero() {
			t.ExecutedAt = time.Now().UTC()
		}

		const insertTrade = `
			INSERT INTO trades (symbol, sequence, buy_order_id, sell_order_id, buyer_id, seller_id, price, quantity, executed_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7::numeric, $8::numeric, $9)
			RETURNING id`
		if err := tx.QueryRow(ctx, insertTrade,
			t.Symbol, t.Sequence, t.BuyOrderID, t.SellOrderID,
			t.BuyerID, t.SellerID, t.Price.String(), t.Quantity.String(), t.ExecutedAt,
		).Scan(&t.ID); err != nil {
			return errors.Wrap(err, "insert trade")
		}

		ev := events.TradeExecuted{
			EventID:     newUUID(),
			TradeID:     t.ID,
			Sequence:    t.Sequence,
			Symbol:      t.Symbol,
			Price:       t.Price.String(),
			Quantity:    t.Quantity.String(),
			BuyOrderID:  t.BuyOrderID,
			SellOrderID: t.SellOrderID,
			BuyerID:     t.BuyerID,
			SellerID:    t.SellerID,
			ExecutedAt:  t.ExecutedAt,
		}
		payload, err := json.Marshal(ev)
		if err != nil {
			return errors.Wrap(err, "marshal trade event")
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO outbox_events (topic, key, payload) VALUES ($1, $2, $3::jsonb)`,
			s.tradesTopic, t.Symbol, payload,
		); err != nil {
			return errors.Wrap(err, "insert outbox trade event")
		}

		// Уменьшаем remaining встречных заявок в книге восстановления.
		// Для входящей заявки строки ещё нет — её итоговый остаток upsert'ится ниже.
		for _, orderID := range []int64{t.BuyOrderID, t.SellOrderID} {
			if _, err := tx.Exec(ctx, `
				UPDATE book_orders SET remaining = remaining - $2::numeric
				WHERE order_id = $1`, orderID, t.Quantity.String()); err != nil {
				return errors.Wrap(err, "update book_orders remaining")
			}
		}
	}

	if _, err := tx.Exec(ctx, `
		DELETE FROM book_orders WHERE remaining <= 0`); err != nil {
		return errors.Wrap(err, "delete filled book_orders")
	}

	// Итоговое состояние затронутых заявок: remaining > 0 -> upsert, иначе delete.
	for _, o := range bookOrders {
		if err := upsertBookOrder(ctx, tx, o); err != nil {
			return err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return errors.Wrap(err, "commit transaction")
	}
	return nil
}

func upsertBookOrder(ctx context.Context, tx pgx.Tx, o *models.Order) error {
	if !o.Remaining.IsPositive() {
		_, err := tx.Exec(ctx, `DELETE FROM book_orders WHERE order_id = $1`, o.ID)
		return errors.Wrap(err, "delete book_order")
	}
	userID, err := strconv.ParseInt(o.UserID, 10, 64)
	if err != nil {
		return fmt.Errorf("book order %d: invalid user_id %q", o.ID, o.UserID)
	}
	const q = `
		INSERT INTO book_orders (order_id, user_id, symbol, side, price, remaining, seq, created_at)
		VALUES ($1, $2, $3, $4, $5::numeric, $6::numeric, $7, $8)
		ON CONFLICT (order_id) DO UPDATE SET
			remaining = EXCLUDED.remaining,
			seq       = EXCLUDED.seq`
	_, err = tx.Exec(ctx, q,
		o.ID, userID, o.Symbol, string(o.Side), o.Price.String(),
		o.Remaining.String(), o.Seq, o.CreatedAt,
	)
	return errors.Wrap(err, "upsert book_order")
}

// SaveBookOrder сохраняет итоговый остаток заявки в book_orders (или удаляет,
// если остатка нет). Используется, когда сделок не было, но заявка встала в книгу.
func (s *PGstorage) SaveBookOrder(ctx context.Context, o *models.Order) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return errors.Wrap(err, "begin transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := upsertBookOrder(ctx, tx, o); err != nil {
		return err
	}
	return errors.Wrap(tx.Commit(ctx), "commit transaction")
}

// DeleteBookOrder убирает заявку из книги восстановления (отмена).
func (s *PGstorage) DeleteBookOrder(ctx context.Context, orderID int64) error {
	_, err := s.db.Exec(ctx, `DELETE FROM book_orders WHERE order_id = $1`, orderID)
	return errors.Wrap(err, "delete book_order")
}

// SaveOrderEvent пишет событие OrderEvent в outbox (топик order-events).
// Вызывается для смены статуса заявки, не связанной со сделкой (accepted, cancelled).
func (s *PGstorage) SaveOrderEvent(ctx context.Context, symbol string, orderID int64, eventType string) error {
	ev := events.OrderEvent{
		EventID:    newUUID(),
		OrderID:    orderID,
		Symbol:     symbol,
		Type:       eventType,
		OccurredAt: time.Now().UTC(),
	}
	payload, err := json.Marshal(ev)
	if err != nil {
		return errors.Wrap(err, "marshal order event")
	}
	_, err = s.db.Exec(ctx,
		`INSERT INTO outbox_events (topic, key, payload) VALUES ($1, $2, $3::jsonb)`,
		s.orderEventsTopic, symbol, payload)
	return errors.Wrap(err, "insert outbox order event")
}

// LoadOpenOrders читает открытые заявки из book_orders для восстановления Redis-книги.
// В book_orders хранятся только limit-заявки (market не остаются в книге),
// поэтому Type=limit, Quantity=Remaining.
func (s *PGstorage) LoadOpenOrders(ctx context.Context) ([]*models.Order, error) {
	rows, err := s.db.Query(ctx, `
		SELECT order_id, user_id, symbol, side, price::text, remaining::text, seq, created_at
		FROM book_orders
		WHERE remaining > 0
		ORDER BY seq`)
	if err != nil {
		return nil, errors.Wrap(err, "load open orders")
	}
	defer rows.Close()
	return scanBookOrders(rows)
}

// LoadExpiredBookOrders возвращает заявки, пролежавшие в книге дольше cutoff
// (remaining > 0): их снимает expiry-sweeper движка.
func (s *PGstorage) LoadExpiredBookOrders(ctx context.Context, cutoff time.Time) ([]*models.Order, error) {
	rows, err := s.db.Query(ctx, `
		SELECT order_id, user_id, symbol, side, price::text, remaining::text, seq, created_at
		FROM book_orders
		WHERE remaining > 0 AND created_at < $1
		ORDER BY seq`, cutoff)
	if err != nil {
		return nil, errors.Wrap(err, "load expired book orders")
	}
	defer rows.Close()
	return scanBookOrders(rows)
}

func scanBookOrders(rows pgx.Rows) ([]*models.Order, error) {
	var orders []*models.Order
	for rows.Next() {
		var o models.Order
		var userID int64
		var price, remaining string
		var side string
		if err := rows.Scan(&o.ID, &userID, &o.Symbol, &side, &price, &remaining, &o.Seq, &o.CreatedAt); err != nil {
			return nil, errors.Wrap(err, "scan book_order")
		}
		o.UserID = strconv.FormatInt(userID, 10)
		o.Side = models.Side(side)
		o.Type = models.OrderTypeLimit
		o.Price, _ = decimal.NewFromString(price)
		o.Quantity, _ = decimal.NewFromString(remaining)
		o.Remaining = o.Quantity
		orders = append(orders, &o)
	}
	return orders, rows.Err()
}
