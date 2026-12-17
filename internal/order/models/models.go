package models

import "time"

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

type OrderStatus string

const (
	StatusNew             OrderStatus = "new"
	StatusOpen            OrderStatus = "open"
	StatusPartiallyFilled OrderStatus = "partially_filled"
	StatusFilled          OrderStatus = "filled"
	StatusCancelled       OrderStatus = "cancelled"
	StatusRejected        OrderStatus = "rejected"
)

// Order: цена и количества хранятся строками-decimal (см. shopspring/decimal в сервисе).
type Order struct {
	ID            string
	ClientOrderID string
	UserID        string
	Symbol        string
	Side          Side
	Type          OrderType
	Price         string // пусто для market
	Quantity      string
	FilledQty     string
	Status        OrderStatus
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

type User struct {
	ID           string
	Email        string
	PasswordHash string
	CreatedAt    time.Time
}

type Account struct {
	UserID    string
	Asset     string
	Available string
	Locked    string
}

type Instrument struct {
	Symbol     string
	BaseAsset  string
	QuoteAsset string
	TickSize   string
	LotSize    string
	IsActive   bool
}
