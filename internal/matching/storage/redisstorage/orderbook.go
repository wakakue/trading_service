package redisstorage

import (
	"context"
	"errors"
	"fmt"

	"exchange/internal/matching/engine"
	"exchange/internal/matching/models"

	"github.com/redis/go-redis/v9"
)

var errNotImplemented = errors.New("not implemented")

// OrderBook реализует engine.OrderBook поверх Redis.
//
// Идея хранения (на каждый инструмент):
//
//	book:{symbol}:bids  ZSET  score = цена (лучший bid = максимальный score)
//	book:{symbol}:asks  ZSET  score = цена (лучший ask = минимальный score)
//	order:{orderID}     HASH  поля заявки (user_id, price, remaining, seq, ...)
//
// Приоритет по времени внутри цены: member = "<seq>:<orderID>" и ZRANGEBYLEX
// на одном score, либо составной score. Выберите вариант и опишите в README.
type OrderBook struct {
	client *redis.Client
}

var _ engine.OrderBook = (*OrderBook)(nil)

func NewOrderBook(addr, password string, db int) (*OrderBook, error) {
	client := redis.NewClient(&redis.Options{Addr: addr, Password: password, DB: db})
	if err := client.Ping(context.Background()).Err(); err != nil {
		return nil, err
	}
	return &OrderBook{client: client}, nil
}

func bidsKey(symbol string) string { return fmt.Sprintf("book:%s:bids", symbol) }
func asksKey(symbol string) string { return fmt.Sprintf("book:%s:asks", symbol) }

// TODO: ZADD в нужный ZSET + HSET order:{id}
func (b *OrderBook) Add(ctx context.Context, o *models.Order) error {
	_ = bidsKey
	_ = asksKey
	return errNotImplemented
}

// TODO: ZREM + DEL order:{id}
func (b *OrderBook) Remove(ctx context.Context, symbol string, orderID int64) error {
	return errNotImplemented
}

// TODO: для buy смотрим asks (ZRANGE 0 0), для sell смотрим bids (ZREVRANGE 0 0)
func (b *OrderBook) BestOpposite(ctx context.Context, symbol string, side models.Side) (*models.Order, error) {
	return nil, errNotImplemented
}

// TODO: топ-N уровней с суммарным объёмом (ZRANGE WITHSCORES + агрегация по цене)
func (b *OrderBook) Depth(ctx context.Context, symbol string, levels int) ([]models.Level, []models.Level, error) {
	return nil, nil, errNotImplemented
}
