package orderService

import (
	"context"
	"errors"
	"time"

	"exchange/internal/order/models"
)

var ErrNotImplemented = errors.New("not implemented")

// OrderStorage: Postgres (users, accounts, orders, processed_events).
type OrderStorage interface {
	CreateUser(ctx context.Context, email, passwordHash string) (*models.User, error)
	GetOrder(ctx context.Context, orderID int64) (*models.Order, error)
	GetInstrument(ctx context.Context, symbol string) (*models.Instrument, error)
	GetBalances(ctx context.Context, userID string) ([]*models.Account, error)
	// CreateOrderWithReserve в ОДНОЙ транзакции резервирует баланс (available -> locked)
	// и вставляет заявку. Если денег не хватает, возвращает ошибку.
	CreateOrderWithReserve(ctx context.Context, order *models.Order, instrument *models.Instrument) (*models.Order, error)
	UpdateOrderStatus(ctx context.Context, orderID int64, status models.OrderStatus) error
	Deposit(ctx context.Context, userID, asset, amount string) (*models.Account, error)
	// MarkEventProcessed возвращает false, если событие уже обрабатывалось (дубликат из Kafka).
	MarkEventProcessed(ctx context.Context, consumer, eventID string) (bool, error)
}

// IdempotencyStore: Redis. SET NX по ключу client_order_id.
type IdempotencyStore interface {
	// Acquire возвращает false, если такой ключ уже есть (повторный запрос).
	Acquire(ctx context.Context, key string, ttl time.Duration) (bool, error)
	Release(ctx context.Context, key string) error
}

// MatchingClient: gRPC-клиент к Matching Service.
type MatchingClient interface {
	PlaceOrder(ctx context.Context, order *models.Order) (models.OrderStatus, error)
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
