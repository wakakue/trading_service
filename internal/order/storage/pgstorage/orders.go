package pgstorage

import (
	"context"
	"fmt"

	"exchange/internal/events"
	"exchange/internal/order/models"

	"github.com/jackc/pgx/v5"
	"github.com/pkg/errors"
	"github.com/shopspring/decimal"
)

const settlementConsumer = "order-service"

// MarkEventProcessed: INSERT ... ON CONFLICT DO NOTHING.
// Возвращает false, если событие уже обрабатывалось (дубликат из Kafka).
func (s *PGstorage) MarkEventProcessed(ctx context.Context, consumer, eventID string) (bool, error) {
	tag, err := s.db.Exec(ctx, `
		INSERT INTO processed_events (consumer, event_id)
		VALUES ($1, $2)
		ON CONFLICT DO NOTHING`, consumer, eventID)
	if err != nil {
		return false, fmt.Errorf("mark event processed: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// orderRow — строка orders, нужная для расчётов.
type orderRow struct {
	id       int64
	userID   int64
	symbol   string
	side     string
	price    *string // NULL для market
	quantity decimal.Decimal
	filled   decimal.Decimal
	status   string
}

func scanOrderRow(row pgx.Row) (*orderRow, error) {
	var o orderRow
	var price *string
	var qty, filled string
	err := row.Scan(&o.id, &o.userID, &o.symbol, &o.side, &price, &qty, &filled, &o.status)
	if err != nil {
		return nil, err
	}
	o.price = price
	o.quantity, _ = decimal.NewFromString(qty)
	o.filled, _ = decimal.NewFromString(filled)
	return &o, nil
}

const orderRowColumns = `id, user_id, symbol, side, price::text, quantity::text, filled_quantity::text, status`

func (s *PGstorage) lockOrder(ctx context.Context, tx pgx.Tx, orderID int64) (*orderRow, error) {
	q := `SELECT ` + orderRowColumns + ` FROM orders WHERE id = $1 FOR UPDATE`
	o, err := scanOrderRow(tx.QueryRow(ctx, q, orderID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: %d", ErrOrderNotFound, orderID)
		}
		return nil, fmt.Errorf("lock order: %w", err)
	}
	return o, nil
}

// adjustAccount в одной транзакции меняет available/locked счёта.
// dAvailable и dLocked — знаковые дельты (decimal).
// Счёт создаётся при отсутствии: продавцу может не хватать счёта под quote-актив,
// если он ни разу не депонировал USDT.
func adjustAccount(ctx context.Context, tx pgx.Tx, userID int64, asset string, dAvailable, dLocked decimal.Decimal) error {
	if _, err := tx.Exec(ctx, `
		INSERT INTO accounts (user_id, asset, available, locked)
		VALUES ($1, $2, 0, 0)
		ON CONFLICT (user_id, asset) DO NOTHING`, userID, asset); err != nil {
		return fmt.Errorf("ensure account %d/%s: %w", userID, asset, err)
	}
	const q = `
		UPDATE accounts
		SET available = available + $3::numeric,
		    locked    = locked    + $4::numeric,
		    updated_at = now()
		WHERE user_id = $1 AND asset = $2 AND available + $3::numeric >= 0 AND locked + $4::numeric >= 0`
	tag, err := tx.Exec(ctx, q, userID, asset, dAvailable.String(), dLocked.String())
	if err != nil {
		return fmt.Errorf("adjust account %d/%s: %w", userID, asset, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: user %d asset %s", ErrInsufficientFunds, userID, asset)
	}
	return nil
}

// settleOrder проводит расчёты по одной заявке в рамках сделки.
//
//	Покупатель (резервировал quote по лимитной цене L):
//	  locked[quote] -= L*qty; available[quote] += (L - execPrice)*qty (возврат улучшения цены);
//	  available[base] += qty.
//	Продавец (резервировал base):
//	  locked[base] -= qty; available[quote] += execPrice*qty.
//
// После исполнения locked полностью освобождается, когда заявка filled,
// поэтому остаток резерва возвращается автоматически.
func settleOrder(ctx context.Context, tx pgx.Tx, o *orderRow, isBuyer bool, trade *events.TradeExecuted, baseAsset, quoteAsset string) error {
	qty, err := decimal.NewFromString(trade.Quantity)
	if err != nil {
		return fmt.Errorf("bad trade quantity: %w", err)
	}
	execPrice, err := decimal.NewFromString(trade.Price)
	if err != nil {
		return fmt.Errorf("bad trade price: %w", err)
	}

	if isBuyer {
		limitPrice := execPrice
		if o.price != nil && *o.price != "" {
			if p, err := decimal.NewFromString(*o.price); err == nil {
				limitPrice = p
			}
		}
		// locked уменьшаем на L*qty; разницу (L-exec)*qty возвращаем в available.
		refund := limitPrice.Sub(execPrice).Mul(qty)
		if refund.IsNegative() {
			refund = decimal.Zero
		}
		costAtLimit := limitPrice.Mul(qty)
		if err := adjustAccount(ctx, tx, o.userID, quoteAsset,
			refund, costAtLimit.Neg()); err != nil {
			return err
		}
		if err := adjustAccount(ctx, tx, o.userID, baseAsset, qty, decimal.Zero); err != nil {
			return err
		}
	} else {
		// Продавец: base уходит из locked (продано), quote приходит в available.
		proceeds := execPrice.Mul(qty)
		if err := adjustAccount(ctx, tx, o.userID, baseAsset, decimal.Zero, qty.Neg()); err != nil {
			return err
		}
		if err := adjustAccount(ctx, tx, o.userID, quoteAsset, proceeds, decimal.Zero); err != nil {
			return err
		}
	}

	newFilled := o.filled.Add(qty)
	newStatus := models.StatusPartiallyFilled
	if newFilled.GreaterThanOrEqual(o.quantity) {
		newStatus = models.StatusFilled
	}
	_, err = tx.Exec(ctx, `
		UPDATE orders
		SET filled_quantity = $2::numeric, status = $3, updated_at = now()
		WHERE id = $1`, o.id, newFilled.String(), string(newStatus))
	return errors.Wrap(err, "update order fill")
}

// RecordTradeSettlement — расчёты по сделке из Kafka в ОДНОЙ транзакции:
//  1. processed_events: дубликат -> (false, nil) без ошибок;
//  2. покупатель и продавец: списание locked / зачисление available;
//  3. filled_quantity и статус (partially_filled / filled) у обеих заявок.
func (s *PGstorage) RecordTradeSettlement(ctx context.Context, trade *events.TradeExecuted) (bool, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// 1. Идемпотентность: дубликат события завершаем транзакцию без изменений.
	tag, err := tx.Exec(ctx, `
		INSERT INTO processed_events (consumer, event_id)
		VALUES ($1, $2)
		ON CONFLICT DO NOTHING`, settlementConsumer, trade.EventID)
	if err != nil {
		return false, fmt.Errorf("mark event processed: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil // дубликат
	}

	// 2. Заявки и инструмент.
	buyOrder, err := s.lockOrder(ctx, tx, trade.BuyOrderID)
	if err != nil {
		return false, err
	}
	sellOrder, err := s.lockOrder(ctx, tx, trade.SellOrderID)
	if err != nil {
		return false, err
	}

	var baseAsset, quoteAsset string
	err = tx.QueryRow(ctx,
		`SELECT base_asset, quote_asset FROM instruments WHERE symbol = $1`,
		trade.Symbol).Scan(&baseAsset, &quoteAsset)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, fmt.Errorf("%w: %s", ErrInstrumentNotFound, trade.Symbol)
		}
		return false, fmt.Errorf("get instrument: %w", err)
	}

	// 3. Расчёты по обеим сторонам.
	if err := settleOrder(ctx, tx, buyOrder, true, trade, baseAsset, quoteAsset); err != nil {
		return false, err
	}
	if err := settleOrder(ctx, tx, sellOrder, false, trade, baseAsset, quoteAsset); err != nil {
		return false, err
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit transaction: %w", err)
	}
	return true, nil
}

// CancelOrderWithRelease одной транзакцией освобождает неисполненный остаток
// резерва (locked -> available) и ставит статус cancelled.
func (s *PGstorage) CancelOrderWithRelease(ctx context.Context, orderID int64) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	o, err := s.lockOrder(ctx, tx, orderID)
	if err != nil {
		return err
	}
	if o.status == string(models.StatusCancelled) || o.status == string(models.StatusFilled) {
		return fmt.Errorf("order %d cannot be cancelled (status %s)", orderID, o.status)
	}

	var baseAsset, quoteAsset string
	err = tx.QueryRow(ctx,
		`SELECT base_asset, quote_asset FROM instruments WHERE symbol = $1`,
		o.symbol).Scan(&baseAsset, &quoteAsset)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: %s", ErrInstrumentNotFound, o.symbol)
		}
		return fmt.Errorf("get instrument: %w", err)
	}

	remaining := o.quantity.Sub(o.filled)
	if remaining.IsPositive() {
		if o.side == string(models.SideBuy) {
			// У покупателя в locked quote по лимитной цене; разница улучшения цены
			// уже возвращена при расчётах по сделкам.
			price := decimal.Zero
			if o.price != nil && *o.price != "" {
				price, _ = decimal.NewFromString(*o.price)
			}
			release := price.Mul(remaining)
			if err := adjustAccount(ctx, tx, o.userID, quoteAsset, release, release.Neg()); err != nil {
				return err
			}
		} else {
			release := remaining
			if err := adjustAccount(ctx, tx, o.userID, baseAsset, release, release.Neg()); err != nil {
				return err
			}
		}
	}

	if _, err := tx.Exec(ctx, `
		UPDATE orders SET status = $2, updated_at = now() WHERE id = $1`,
		orderID, string(models.StatusCancelled)); err != nil {
		return fmt.Errorf("cancel order: %w", err)
	}
	return errors.Wrap(tx.Commit(ctx), "commit transaction")
}

// UpdateOrderFill обновляет filled_quantity и статус после ответа Matching Service
// ( синхронный результат PlaceOrder: open / partially_filled / filled ).
func (s *PGstorage) UpdateOrderFill(ctx context.Context, orderID int64, filledQty string, status models.OrderStatus) error {
	_, err := s.db.Exec(ctx, `
		UPDATE orders
		SET filled_quantity = $2::numeric, status = $3, updated_at = now()
		WHERE id = $1`, orderID, filledQty, string(status))
	if err != nil {
		return fmt.Errorf("update order fill: %w", err)
	}
	return nil
}
