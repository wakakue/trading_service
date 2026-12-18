package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"exchange/internal/matching/models"

	"expvar"
	"github.com/shopspring/decimal"
)

var (
	ordersSubmitted = expvar.NewInt("matching_orders_submitted_total")
	tradesExecuted  = expvar.NewInt("matching_trades_executed_total")
)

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
	// SaveTrades в ОДНОЙ транзакции пишет сделки в trades и события TradeExecuted
	// в outbox_events (Outbox pattern), а также итоговое состояние bookOrders
	// (upsert при remaining > 0, delete иначе), чтобы сделка и сообщение в Kafka
	// не могли разойтись, а книга восстановления соответствовала книге в Redis.
	SaveTrades(ctx context.Context, trades []*models.Trade, bookOrders []*models.Order) error
	// SaveBookOrder сохраняет остаток заявки, которая встала в книгу без сделок.
	SaveBookOrder(ctx context.Context, o *models.Order) error
	// DeleteBookOrder убирает заявку из book_orders (отмена).
	DeleteBookOrder(ctx context.Context, orderID int64) error
	// SaveOrderEvent пишет событие OrderEvent (accepted/cancelled/...) в outbox.
	SaveOrderEvent(ctx context.Context, symbol string, orderID int64, eventType string) error
	// LoadOpenOrders нужен для восстановления книги после перезапуска.
	LoadOpenOrders(ctx context.Context) ([]*models.Order, error)
	// LoadExpiredBookOrders возвращает заявки старше cutoff: их снимает expiry-sweeper.
	LoadExpiredBookOrders(ctx context.Context, cutoff time.Time) ([]*models.Order, error)
}

type Engine struct {
	book  OrderBook
	store Store

	mu    sync.Mutex
	locks map[string]*sync.Mutex // по одному мьютексу на инструмент

	seq atomic.Int64 // глобально растущий номер заявки (приоритет по времени)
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

// crosses проверяет, пересекаются ли цены заявки с лучшей встречной.
// Market-заявка пересекается с любой встречной.
func crosses(o, best *models.Order) bool {
	if o.Type == models.OrderTypeMarket {
		return true
	}
	if o.Side == models.SideBuy {
		return !best.Price.GreaterThan(o.Price) // ask <= buy limit
	}
	return !best.Price.LessThan(o.Price) // bid >= sell limit
}

// Submit: ядро биржи — price-time priority matching.
//
// Под мьютексом символа:
//  1. в цикле берём лучшую встречную заявку (BestOpposite); для limit проверяем
//     пересечение цен, для market — с любой встречной;
//  2. qty = min(o.Remaining, best.Remaining), цена сделки = цена заявки из книги;
//  3. уменьшаем Remaining у обеих; исполненную best убираем из книги,
//     частично исполненную обновляем (Add перезаписывает remaining);
//  4. остаток limit-заявки кладём в книгу, остаток market-заявки отменяем;
//  5. SaveTrades: сделки + outbox + book_orders одной транзакцией.
func (e *Engine) Submit(ctx context.Context, o *models.Order) ([]*models.Trade, error) {
	if o == nil {
		return nil, errors.New("nil order")
	}
	if o.Remaining.IsZero() {
		o.Remaining = o.Quantity
	}
	if o.Seq == 0 {
		o.Seq = e.seq.Add(1)
	}
	if o.CreatedAt.IsZero() {
		o.CreatedAt = time.Now().UTC()
	}
	ordersSubmitted.Add(1)

	l := e.lockFor(o.Symbol)
	l.Lock()
	defer l.Unlock()

	var trades []*models.Trade
	touched := make(map[int64]*models.Order)

	for o.Remaining.IsPositive() {
		best, err := e.book.BestOpposite(ctx, o.Symbol, o.Side)
		if err != nil {
			return nil, err
		}
		if best == nil || !crosses(o, best) {
			break
		}

		qty := decimal.Min(o.Remaining, best.Remaining)
		trade := &models.Trade{
			Symbol:     o.Symbol,
			Price:      best.Price, // цена заявки из книги
			Quantity:   qty,
			ExecutedAt: time.Now().UTC(),
		}
		buy, sell := o, best
		if o.Side == models.SideSell {
			buy, sell = best, o
		}
		trade.BuyOrderID, trade.SellOrderID = buy.ID, sell.ID
		trade.BuyerID, trade.SellerID = buy.UserID, sell.UserID
		trades = append(trades, trade)
		tradesExecuted.Add(1)

		o.Remaining = o.Remaining.Sub(qty)
		best.Remaining = best.Remaining.Sub(qty)
		touched[best.ID] = best

		if best.Remaining.IsPositive() {
			if err := e.book.Add(ctx, best); err != nil {
				return nil, err
			}
		} else {
			if err := e.book.Remove(ctx, o.Symbol, best.ID); err != nil {
				return nil, err
			}
		}
	}

	// Книга восстановления: все заявки, у которых менялся remaining.
	bookOrders := make([]*models.Order, 0, len(touched)+1)
	for _, t := range touched {
		bookOrders = append(bookOrders, t)
	}

	rest := o.Remaining.IsPositive() && o.Type == models.OrderTypeLimit
	if rest {
		if err := e.book.Add(ctx, o); err != nil {
			return nil, err
		}
		// В книгу восстановления попадает только limit-остаток: market-заявка
		// никогда не resting, а исполненная заявка строки в book_orders не имеет.
		bookOrders = append(bookOrders, o)
	}

	if err := e.store.SaveTrades(ctx, trades, bookOrders); err != nil {
		return nil, err
	}

	// OrderEvent для консьюмера order-events в Order Service:
	// сообщает финальный статус заявки (accepted / partially_filled / filled).
	if len(trades) > 0 || rest {
		var eventType string
		switch {
		case o.Remaining.IsZero():
			eventType = "filled"
		case len(trades) > 0:
			eventType = "partially_filled"
		default:
			eventType = "accepted"
		}
		// Событие не критично: при ошибке только логируем, матчинг не откатываем.
		_ = e.store.SaveOrderEvent(ctx, o.Symbol, o.ID, eventType)
	}

	return trades, nil
}

// Cancel убирает заявку из книги (Redis + book_orders) и пишет order-events "cancelled".
func (e *Engine) Cancel(ctx context.Context, symbol string, orderID int64) error {
	return e.cancel(ctx, symbol, orderID, "cancelled")
}

// cancel общий код отмены: вызывается под мьютексом символа.
// eventType — "cancelled" (явная отмена) или "expired" (истёк TTL в книге).
func (e *Engine) cancel(ctx context.Context, symbol string, orderID int64, eventType string) error {
	l := e.lockFor(symbol)
	l.Lock()
	defer l.Unlock()

	if err := e.book.Remove(ctx, symbol, orderID); err != nil {
		return err
	}
	if err := e.store.DeleteBookOrder(ctx, orderID); err != nil {
		return err
	}
	return e.store.SaveOrderEvent(ctx, symbol, orderID, eventType)
}

// ExpireStale снимает с книги заявки, пролежавшие дольше ttl (по created_at
// в book_orders), и пишет order-events "expired". Возвращает число снятых заявок.
// Ошибки по отдельным заявкам не прерывают проход: заявка будет повторена
// на следующем тике, если всё ещё просрочена.
func (e *Engine) ExpireStale(ctx context.Context, ttl time.Duration) (int, error) {
	orders, err := e.store.LoadExpiredBookOrders(ctx, time.Now().Add(-ttl))
	if err != nil {
		return 0, err
	}
	var errs []error
	for _, o := range orders {
		if err := e.cancel(ctx, o.Symbol, o.ID, "expired"); err != nil {
			errs = append(errs, fmt.Errorf("expire order %d: %w", o.ID, err))
		}
	}
	return len(orders) - len(errs), errors.Join(errs...)
}

func (e *Engine) Depth(ctx context.Context, symbol string, levels int) ([]models.Level, []models.Level, error) {
	return e.book.Depth(ctx, symbol, levels)
}

// Recover вызывается при старте: перезаливает открытые заявки из Postgres в книгу
// и восстанавливает счётчик seq, чтобы новые заявки не обогнали старые по времени.
func (e *Engine) Recover(ctx context.Context) error {
	orders, err := e.store.LoadOpenOrders(ctx)
	if err != nil {
		return err
	}
	var maxSeq int64
	for _, o := range orders {
		if o.Seq > maxSeq {
			maxSeq = o.Seq
		}
		if err := e.book.Add(ctx, o); err != nil {
			return err
		}
	}
	for {
		cur := e.seq.Load()
		if cur >= maxSeq || e.seq.CompareAndSwap(cur, maxSeq) {
			break
		}
	}
	return nil
}
