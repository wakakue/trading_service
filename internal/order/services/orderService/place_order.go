package orderService

import (
	"context"
	"errors"
	"fmt"

	"exchange/internal/order/models"

	"github.com/shopspring/decimal"
)

// PlaceOrder создаёт limit-заявку с резервированием средств и передаёт её
// в Matching Service по gRPC, сохраняя итоговый статус и исполненный объём.
func (s *OrderService) PlaceOrder(ctx context.Context, order *models.Order) (*models.Order, error) {
	if order == nil {
		return nil, errors.New("empty order")
	}
	if order.Type == models.OrderTypeMarket {
		return nil, errors.New("market orders are not supported")
	}
	order.FilledQty = "0"
	order.Status = models.StatusNew
	if err := validateOrder(order); err != nil {
		return nil, err
	}
	if order.Type != models.OrderTypeLimit {
		return nil, fmt.Errorf("unsupported order type: %q", order.Type)
	}

	instrument, err := s.storage.GetInstrument(ctx, order.Symbol)
	if err != nil {
		return nil, err
	}
	if err := validateInstrumentOrder(order, instrument); err != nil {
		return nil, err
	}

	key := "idem:" + order.UserID + ":" + order.ClientOrderID
	acquired, err := s.idempotency.Acquire(ctx, key, s.idempotencyTTL)
	if err != nil {
		return nil, err
	}
	if !acquired {
		return nil, errors.New("duplicate order request")
	}

	created, err := s.storage.CreateOrderWithReserve(ctx, order, instrument)
	if err != nil {
		if releaseErr := s.idempotency.Release(ctx, key); releaseErr != nil {
			return nil, fmt.Errorf("%w; release idempotency key: %v", err, releaseErr)
		}
		return nil, err
	}

	// Передаём заявку в Matching Service: он сматчит её и вернёт статус
	// (open / partially_filled / filled) и исполненный объём.
	status, filledQty, err := s.matching.PlaceOrder(ctx, created)
	if err != nil {
		// Матчинг недоступен: возвращаем резерв и помечаем заявку cancelled,
		// чтобы средства не зависли в locked.
		if rerr := s.storage.CancelOrderWithRelease(ctx, created.ID); rerr != nil {
			return nil, fmt.Errorf("matching place order: %w (rollback failed: %v)", err, rerr)
		}
		_ = s.idempotency.Release(ctx, key)
		return nil, fmt.Errorf("matching place order: %w", err)
	}
	if err := s.storage.UpdateOrderFill(ctx, created.ID, filledQty, status); err != nil {
		return nil, err
	}
	created.Status = status
	created.FilledQty = filledQty
	return created, nil
}

func validateInstrumentOrder(order *models.Order, instrument *models.Instrument) error {
	quantity, err := decimal.NewFromString(order.Quantity)
	if err != nil {
		return fmt.Errorf("invalid quantity: %w", err)
	}
	lotSize, err := decimal.NewFromString(instrument.LotSize)
	if err != nil || !lotSize.IsPositive() {
		return fmt.Errorf("invalid instrument lot size: %q", instrument.LotSize)
	}
	lots := quantity.Div(lotSize)
	if !lots.Equal(lots.Truncate(0)) {
		return fmt.Errorf("quantity %s is not aligned to lot size %s", order.Quantity, instrument.LotSize)
	}

	price, err := decimal.NewFromString(order.Price)
	if err != nil {
		return fmt.Errorf("invalid price: %w", err)
	}
	tickSize, err := decimal.NewFromString(instrument.TickSize)
	if err != nil || !tickSize.IsPositive() {
		return fmt.Errorf("invalid instrument tick size: %q", instrument.TickSize)
	}
	ticks := price.Div(tickSize)
	if !ticks.Equal(ticks.Truncate(0)) {
		return fmt.Errorf("price %s is not aligned to tick size %s", order.Price, instrument.TickSize)
	}
	return nil
}
