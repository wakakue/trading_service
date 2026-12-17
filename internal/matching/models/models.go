package models

import (
	"time"

	"github.com/shopspring/decimal"
)

type Side string

const (
	SideBuy  Side = "buy"
	SideSell Side = "sell"
)

type OrderType string

const (
	OrderTypeLimit  OrderType = "limit"
	OrderTypeMarket OrderType = "market"
)

// Order: заявка внутри книги. Remaining уменьшается по мере исполнения.
// Seq (глобально растущий номер) нужен для приоритета по времени на одном уровне цены.
type Order struct {
	ID        string
	UserID    string
	Symbol    string
	Side      Side
	Type      OrderType
	Price     decimal.Decimal
	Quantity  decimal.Decimal
	Remaining decimal.Decimal
	Seq       int64
	CreatedAt time.Time
}

type Trade struct {
	ID          string
	Sequence    int64 // порядковый номер сделки внутри инструмента
	Symbol      string
	Price       decimal.Decimal
	Quantity    decimal.Decimal
	BuyOrderID  string
	SellOrderID string
	BuyerID     string
	SellerID    string
	ExecutedAt  time.Time
}

// Level: уровень цены в стакане.
type Level struct {
	Price    decimal.Decimal
	Quantity decimal.Decimal
}

// OutboxEvent: запись таблицы outbox_events, ожидающая отправки в Kafka.
type OutboxEvent struct {
	ID      string
	Topic   string
	Key     string
	Payload []byte
}
