package engine

import (
	"context"
	"testing"
	"time"

	"exchange/internal/matching/models"

	"github.com/shopspring/decimal"
)

// fakeBook — in-memory реализация OrderBook с той же семантикой
// (price-time priority), что и Redis-версия.
type fakeBook struct {
	orders map[int64]*models.Order // orderID -> order
}

func newFakeBook() *fakeBook { return &fakeBook{orders: map[int64]*models.Order{}} }

func (b *fakeBook) Add(_ context.Context, o *models.Order) error {
	cp := *o
	b.orders[o.ID] = &cp
	return nil
}

func (b *fakeBook) Remove(_ context.Context, _ string, orderID int64) error {
	delete(b.orders, orderID)
	return nil
}

func (b *fakeBook) BestOpposite(_ context.Context, symbol string, side models.Side) (*models.Order, error) {
	want := models.SideSell
	if side == models.SideSell {
		want = models.SideBuy
	}
	var best *models.Order
	for _, o := range b.orders {
		if o.Symbol != symbol || o.Side != want || !o.Remaining.IsPositive() {
			continue
		}
		if best == nil || better(o, best, side) {
			best = o
		}
	}
	if best == nil {
		return nil, nil
	}
	cp := *best
	return &cp, nil
}

// better: для buy-входящей заявки лучший ask — минимальная цена, затем min seq;
// для sell — максимальная цена bid, затем min seq.
func better(a, b *models.Order, incoming models.Side) bool {
	if !a.Price.Equal(b.Price) {
		if incoming == models.SideBuy {
			return a.Price.LessThan(b.Price)
		}
		return a.Price.GreaterThan(b.Price)
	}
	return a.Seq < b.Seq
}

func (b *fakeBook) Depth(_ context.Context, _ string, _ int) ([]models.Level, []models.Level, error) {
	return nil, nil, nil
}

// fakeStore запоминает все вызовы.
type fakeStore struct {
	trades     []*models.Trade
	bookOrders []*models.Order
	deleted    []int64
	events     []string
	openOrders []*models.Order
	expired    []*models.Order
	saveErr    error
}

func (s *fakeStore) SaveTrades(_ context.Context, trades []*models.Trade, bookOrders []*models.Order) error {
	if s.saveErr != nil {
		return s.saveErr
	}
	s.trades = append(s.trades, trades...)
	s.bookOrders = append(s.bookOrders, bookOrders...)
	return nil
}

func (s *fakeStore) SaveBookOrder(_ context.Context, o *models.Order) error { return nil }
func (s *fakeStore) DeleteBookOrder(_ context.Context, orderID int64) error {
	s.deleted = append(s.deleted, orderID)
	return nil
}
func (s *fakeStore) SaveOrderEvent(_ context.Context, _ string, _ int64, t string) error {
	s.events = append(s.events, t)
	return nil
}
func (s *fakeStore) LoadOpenOrders(_ context.Context) ([]*models.Order, error) {
	return s.openOrders, nil
}
func (s *fakeStore) LoadExpiredBookOrders(_ context.Context, _ time.Time) ([]*models.Order, error) {
	return s.expired, nil
}

func dec(s string) decimal.Decimal {
	d, err := decimal.NewFromString(s)
	if err != nil {
		panic(err)
	}
	return d
}

func limitOrder(id int64, side models.Side, price, qty string, seq int64) *models.Order {
	return &models.Order{
		ID: id, UserID: "1", Symbol: "BTCUSDT", Side: side,
		Type: models.OrderTypeLimit, Price: dec(price), Quantity: dec(qty),
		Remaining: dec(qty), Seq: seq, CreatedAt: time.Now(),
	}
}

func TestSubmitMatchesAtOppositePrice(t *testing.T) {
	book := newFakeBook()
	store := &fakeStore{}
	e := NewEngine(book, store)

	// В книге sell 1@100, sell 2@99 (лучше).
	book.Add(context.Background(), limitOrder(2, models.SideSell, "99", "5", 1))
	book.Add(context.Background(), limitOrder(1, models.SideSell, "100", "5", 2))

	buy := limitOrder(10, models.SideBuy, "101", "3", 0)
	trades, err := e.Submit(context.Background(), buy)
	if err != nil {
		t.Fatal(err)
	}
	if len(trades) != 1 {
		t.Fatalf("expected 1 trade, got %d", len(trades))
	}
	tr := trades[0]
	if !tr.Price.Equal(dec("99")) {
		t.Fatalf("trade price = %s, want 99 (цена из книги)", tr.Price)
	}
	if tr.BuyOrderID != 10 || tr.SellOrderID != 2 {
		t.Fatalf("trade ids = %d/%d", tr.BuyOrderID, tr.SellOrderID)
	}
	if !buy.Remaining.Equal(dec("0")) {
		t.Fatalf("buy remaining = %s", buy.Remaining)
	}
	// store получил сделку и состояние заявок
	if len(store.trades) != 1 || len(store.bookOrders) == 0 {
		t.Fatal("store was not called")
	}
}

func TestSubmitPriceTimePriority(t *testing.T) {
	book := newFakeBook()
	store := &fakeStore{}
	e := NewEngine(book, store)

	// Два ask по 100: seq=5 (новее) и seq=3 (старше). Должна исполниться seq=3.
	book.Add(context.Background(), limitOrder(5, models.SideSell, "100", "1", 5))
	book.Add(context.Background(), limitOrder(3, models.SideSell, "100", "1", 3))

	buy := limitOrder(10, models.SideBuy, "100", "1", 0)
	trades, err := e.Submit(context.Background(), buy)
	if err != nil {
		t.Fatal(err)
	}
	if len(trades) != 1 || trades[0].SellOrderID != 3 {
		t.Fatalf("expected fill against seq=3 order, got %+v", trades)
	}
}

func TestSubmitPartialFillRests(t *testing.T) {
	book := newFakeBook()
	store := &fakeStore{}
	e := NewEngine(book, store)

	book.Add(context.Background(), limitOrder(1, models.SideSell, "100", "2", 1))

	buy := limitOrder(10, models.SideBuy, "100", "5", 0)
	trades, err := e.Submit(context.Background(), buy)
	if err != nil {
		t.Fatal(err)
	}
	if len(trades) != 1 || !trades[0].Quantity.Equal(dec("2")) {
		t.Fatalf("expected one trade qty=2, got %+v", trades)
	}
	if !buy.Remaining.Equal(dec("3")) {
		t.Fatalf("buy remaining = %s, want 3", buy.Remaining)
	}
	// остаток должен лежать в книге
	if _, ok := book.orders[10]; !ok {
		t.Fatal("remainder order was not added to book")
	}
	// книга восстановления получила заявку
	found := false
	for _, o := range store.bookOrders {
		if o.ID == 10 {
			found = true
		}
	}
	if !found {
		t.Fatal("book_orders was not updated for resting order")
	}
}

func TestSubmitNoCrossRests(t *testing.T) {
	book := newFakeBook()
	store := &fakeStore{}
	e := NewEngine(book, store)

	book.Add(context.Background(), limitOrder(1, models.SideSell, "200", "1", 1))

	buy := limitOrder(10, models.SideBuy, "100", "1", 0)
	trades, err := e.Submit(context.Background(), buy)
	if err != nil {
		t.Fatal(err)
	}
	if len(trades) != 0 {
		t.Fatalf("expected no trades, got %d", len(trades))
	}
	if _, ok := book.orders[10]; !ok {
		t.Fatal("order should rest in book")
	}
}

func TestSubmitMarketOrder(t *testing.T) {
	book := newFakeBook()
	store := &fakeStore{}
	e := NewEngine(book, store)

	book.Add(context.Background(), limitOrder(1, models.SideSell, "500", "2", 1))

	mkt := limitOrder(10, models.SideBuy, "0", "1", 0)
	mkt.Type = models.OrderTypeMarket
	mkt.Price = decimal.Zero
	trades, err := e.Submit(context.Background(), mkt)
	if err != nil {
		t.Fatal(err)
	}
	if len(trades) != 1 || !trades[0].Price.Equal(dec("500")) {
		t.Fatalf("market order should take any price, got %+v", trades)
	}
}

func TestCancel(t *testing.T) {
	book := newFakeBook()
	store := &fakeStore{}
	e := NewEngine(book, store)

	ctx := context.Background()
	book.Add(ctx, limitOrder(1, models.SideSell, "100", "1", 1))
	if err := e.Cancel(ctx, "BTCUSDT", 1); err != nil {
		t.Fatal(err)
	}
	if _, ok := book.orders[1]; ok {
		t.Fatal("order still in book after cancel")
	}
	if len(store.deleted) != 1 || store.deleted[0] != 1 {
		t.Fatal("DeleteBookOrder was not called")
	}
	if len(store.events) != 1 || store.events[0] != "cancelled" {
		t.Fatalf("expected cancelled order event, got %v", store.events)
	}
}

func TestExpireStale(t *testing.T) {
	book := newFakeBook()
	store := &fakeStore{
		expired: []*models.Order{
			limitOrder(1, models.SideSell, "100", "1", 1),
			limitOrder(2, models.SideBuy, "90", "2", 2),
		},
	}
	e := NewEngine(book, store)
	ctx := context.Background()

	// Заявки есть в Postgres-книге восстановления и в Redis-книге.
	book.Add(ctx, limitOrder(1, models.SideSell, "100", "1", 1))
	book.Add(ctx, limitOrder(3, models.SideBuy, "80", "1", 3)) // свежая, не expired

	n, err := e.ExpireStale(ctx, 15*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("expired %d orders, want 2", n)
	}
	if _, ok := book.orders[1]; ok {
		t.Fatal("expired order still in book")
	}
	if _, ok := book.orders[2]; ok {
		t.Fatal("expired order 2 still in book")
	}
	if _, ok := book.orders[3]; !ok {
		t.Fatal("fresh order was removed")
	}
	if len(store.deleted) != 2 {
		t.Fatalf("DeleteBookOrder calls = %v", store.deleted)
	}
	for _, ev := range store.events {
		if ev != "expired" {
			t.Fatalf("expected expired event, got %v", store.events)
		}
	}
}

func TestRecover(t *testing.T) {
	book := newFakeBook()
	store := &fakeStore{
		openOrders: []*models.Order{
			limitOrder(1, models.SideSell, "100", "1", 7),
			limitOrder(2, models.SideBuy, "90", "2", 9),
		},
	}
	e := NewEngine(book, store)
	if err := e.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(book.orders) != 2 {
		t.Fatalf("book has %d orders after recover", len(book.orders))
	}
	if e.seq.Load() != 9 {
		t.Fatalf("seq counter = %d, want 9", e.seq.Load())
	}
	// Новая заявка должна получить seq > восстановленных.
	o := limitOrder(10, models.SideBuy, "80", "1", 0)
	if _, err := e.Submit(context.Background(), o); err != nil {
		t.Fatal(err)
	}
	if o.Seq <= 9 {
		t.Fatalf("new order seq = %d, should be > 9", o.Seq)
	}
}

func TestSubmitDeterministicAcrossSymbols(t *testing.T) {
	// sanity: сортировка в fakeBook не влияет на engine — engine сам не сортирует.
	book := newFakeBook()
	store := &fakeStore{}
	e := NewEngine(book, store)
	ctx := context.Background()

	// Много заявок для лёгкого нагрузочного прогона (benchmark ниже делает это серьёзнее).
	for i := int64(1); i <= 50; i++ {
		book.Add(ctx, limitOrder(i, models.SideSell, "100", "1", i))
	}
	for i := int64(100); i < 150; i++ {
		_, err := e.Submit(ctx, limitOrder(i, models.SideBuy, "100", "1", 0))
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(store.trades) != 50 {
		t.Fatalf("expected 50 trades, got %d", len(store.trades))
	}
	// price-time: первые 50 сделок должны идти против sell'ов в порядке seq.
	for i, tr := range store.trades {
		if tr.SellOrderID != int64(i+1) {
			t.Fatalf("trade %d: sell order %d, want %d (seq order)", i, tr.SellOrderID, i+1)
		}
	}
}

func BenchmarkSubmit(b *testing.B) {
	book := newFakeBook()
	store := &fakeStore{}
	e := NewEngine(book, store)
	ctx := context.Background()

	for i := int64(1); i <= 1000; i++ {
		book.Add(ctx, limitOrder(i, models.SideSell, "100", "1000000", i))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		o := limitOrder(int64(10000+i), models.SideBuy, "100", "1", 0)
		if _, err := e.Submit(ctx, o); err != nil {
			b.Fatal(err)
		}
	}
}
