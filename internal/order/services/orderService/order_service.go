package orderService

import (
	"context"
	"time"

	"exchange/internal/events"
	"exchange/internal/order/models"
)

// OrderStorage: Postgres (users, accounts, orders, instruments, processed_events).
type OrderStorage interface {
	CreateUser(ctx context.Context, email, passwordHash string) (*models.User, error)
	GetOrder(ctx context.Context, orderID int64) (*models.Order, error)
	GetInstrument(ctx context.Context, symbol string) (*models.Instrument, error)
	GetBalances(ctx context.Context, userID string) ([]*models.Account, error)
	// CreateOrderWithReserve в ОДНОЙ транзакции резервирует баланс (available -> locked)
	// и вставляет заявку. Если денег не хватает, возвращает ошибку.
	CreateOrderWithReserve(ctx context.Context, order *models.Order, instrument *models.Instrument) (*models.Order, error)
	UpdateOrderStatus(ctx context.Context, orderID int64, status models.OrderStatus) error
	// UpdateOrderFill обновляет filled_quantity и статус по ответу Matching Service.
	UpdateOrderFill(ctx context.Context, orderID int64, filledQty string, status models.OrderStatus) error
	Deposit(ctx context.Context, userID, asset, amount string) (*models.Account, error)
	// CancelOrderWithRelease освобождает неисполненный остаток резерва
	// (locked -> available) и ставит статус cancelled одной транзакцией.
	CancelOrderWithRelease(ctx context.Context, orderID int64) error
	// RecordTradeSettlement проводит расчёты по сделке из Kafka одной транзакцией.
	// Возвращает false, если событие уже обрабатывалось (дубликат).
	RecordTradeSettlement(ctx context.Context, trade *events.TradeExecuted) (bool, error)
}

// IdempotencyStore: Redis. SET NX по ключу client_order_id.
type IdempotencyStore interface {
	// Acquire возвращает false, если такой ключ уже есть (повторный запрос).
	Acquire(ctx context.Context, key string, ttl time.Duration) (bool, error)
	Release(ctx context.Context, key string) error
}

// MatchingClient: gRPC-клиент к Matching Service.
// PlaceOrder возвращает статус и исполненный объём после матчинга.
type MatchingClient interface {
	PlaceOrder(ctx context.Context, order *models.Order) (models.OrderStatus, string, error)
	CancelOrder(ctx context.Context, orderID int64, symbol string) error
}

type OrderService struct {
	storage        OrderStorage
	idempotency    IdempotencyStore
	matching       MatchingClient
	idempotencyTTL time.Duration
}

func NewOrderService(
	storage OrderStorage,
	idempotency IdempotencyStore,
	matching MatchingClient,
	idempotencyTTL time.Duration,
) *OrderService {
	return &OrderService{
		storage:        storage,
		idempotency:    idempotency,
		matching:       matching,
		idempotencyTTL: idempotencyTTL,
	}
}
