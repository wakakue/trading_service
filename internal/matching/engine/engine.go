package engine

import (
	"context"
	"errors"
	"sync"

	"exchange/internal/matching/models"
)

var ErrNotImplemented = errors.New("not implemented")

// OrderBook: книга заявок (в Redis: ZSET на bids и asks по каждому инструменту).
type OrderBook interface {
	Add(ctx context.Context, o *models.Order) error
	Remove(ctx context.Context, symbol string, orderID int64) error
	// BestOpposite возвращает лучшую встречную заявку (nil, если книга пуста).
	// Для buy это минимальный ask, для sell максимальный bid; внутри цены сначала старая (по Seq).
	BestOpposite(ctx context.Context, symbol string, side models.Side) (*models.Order, error)
	Depth(ctx context.Context, symbol string, levels int) (bids, asks []models.Level, err error)
}

// Store: Postgres.
type Store interface {
	// SaveTrades в ОДНОЙ транзакции пишет сделки в trades и события в outbox_events
	// (Outbox pattern), чтобы сделка и сообщение в Kafka не могли разойтись.
	SaveTrades(ctx context.Context, trades []*models.Trade) error
	// LoadOpenOrders нужен для восстановления книги после перезапуска.
	LoadOpenOrders(ctx context.Context) ([]*models.Order, error)
}

type Engine struct {
	book  OrderBook
	store Store

	mu    sync.Mutex
	locks map[string]*sync.Mutex // по одному мьютексу на инструмент
}

func NewEngine(book OrderBook, store Store) *Engine {
	return &Engine{
		book:  book,
		store: store,
		locks: make(map[string]*sync.Mutex),
	}
}

// lockFor: матчинг по одному инструменту выполняется строго последовательно (нет гонок),
// разные инструменты могут обрабатываться параллельно.
func (e *Engine) lockFor(symbol string) *sync.Mutex {
	e.mu.Lock()
	defer e.mu.Unlock()
	l, ok := e.locks[symbol]
	if !ok {
		l = &sync.Mutex{}
		e.locks[symbol] = l
	}
	return l
}

// Submit: ядро биржи.
//
// TODO (price-time priority):
//  1. l := e.lockFor(o.Symbol); l.Lock(); defer l.Unlock()
//  2. в цикле: best := book.BestOpposite(...)
//     - для limit: пересекаются ли цены (buy.price >= ask.price / sell.price <= bid.price)
//     - для market: пересекаемся с любой встречной заявкой
//     - qty := min(o.Remaining, best.Remaining); цена сделки = цена заявки из книги (best.Price)
//     - создать models.Trade, уменьшить Remaining у обеих; если best исполнена, book.Remove
//  3. остаток limit-заявки положить в книгу (book.Add); остаток market-заявки отменить
//  4. store.SaveTrades(ctx, trades): сделки + outbox одной транзакцией
func (e *Engine) Submit(ctx context.Context, o *models.Order) ([]*models.Trade, error) {
	return nil, ErrNotImplemented
}

// Cancel убирает заявку из книги (TODO: book.Remove + событие order-events "cancelled" в outbox).
func (e *Engine) Cancel(ctx context.Context, symbol string, orderID int64) error {
	l := e.lockFor(symbol)
	l.Lock()
	defer l.Unlock()
	return ErrNotImplemented
}

func (e *Engine) Depth(ctx context.Context, symbol string, levels int) ([]models.Level, []models.Level, error) {
	return e.book.Depth(ctx, symbol, levels)
}

// Recover вызывается при старте: перезаливает открытые заявки из Postgres в книгу.
// TODO: orders, err := e.store.LoadOpenOrders(ctx); для каждой book.Add(ctx, order)
func (e *Engine) Recover(ctx context.Context) error {
	return nil
}
