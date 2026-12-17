// Package events описывает сообщения, которые Matching Service публикует в Kafka,
// а Order Service читает. Это контракт между сервисами: менять его нужно аккуратно.
package events

import "time"

// TradeExecuted публикуется в топик "trades" (ключ партиции = Symbol,
// чтобы порядок сделок по инструменту сохранялся).
type TradeExecuted struct {
	EventID     string    `json:"event_id"` // для идемпотентности консьюмера (processed_events)
	TradeID     string    `json:"trade_id"`
	Sequence    int64     `json:"sequence"` // порядковый номер сделки внутри инструмента
	Symbol      string    `json:"symbol"`
	Price       string    `json:"price"`    // decimal строкой
	Quantity    string    `json:"quantity"` // decimal строкой
	BuyOrderID  string    `json:"buy_order_id"`
	SellOrderID string    `json:"sell_order_id"`
	BuyerID     string    `json:"buyer_id"`
	SellerID    string    `json:"seller_id"`
	ExecutedAt  time.Time `json:"executed_at"`
}

// OrderEvent публикуется в топик "order-events" (ключ = Symbol).
type OrderEvent struct {
	EventID    string    `json:"event_id"`
	OrderID    string    `json:"order_id"`
	Symbol     string    `json:"symbol"`
	Type       string    `json:"type"` // accepted | partially_filled | filled | cancelled | rejected
	OccurredAt time.Time `json:"occurred_at"`
}
