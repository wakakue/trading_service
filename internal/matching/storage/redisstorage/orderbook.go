package redisstorage

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"exchange/internal/matching/engine"
	"exchange/internal/matching/models"

	"github.com/redis/go-redis/v9"
	"github.com/shopspring/decimal"
)

// OrderBook реализует engine.OrderBook поверх Redis.
//
// Идея хранения (на каждый инструмент):
//
//	book:{symbol}:bids  ZSET  score = цена (лучший bid = максимальный score)
//	book:{symbol}:asks  ZSET  score = цена (лучший ask = минимальный score)
//	order:{orderID}     HASH  поля заявки (user_id, price, remaining, seq, ...)
//
// Приоритет по времени внутри цены: member = "%020d:%d" (seq, orderID).
// Seq — глобально растущий номер, дополненный нулями до фиксированной ширины,
// поэтому лексикографический порядок member'ов совпадает с порядком по времени.
// ZSET упорядочивает по (score, member): для asks (ZRANGE) первой идёт самая
// старая заявка лучшей цены; для bids (ZREVRANGE) member'ы внутри цены идут
// в обратном порядке, поэтому BestOpposite для sell берёт минимальный seq
// среди member'ов лучшей цены через ZRANGEBYSCORE.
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
func orderKey(orderID int64) string {
	return fmt.Sprintf("order:%d", orderID)
}

// member: seq, дополненный нулями, чтобы лексикографический порядок = порядок по seq.
func member(seq, orderID int64) string {
	return fmt.Sprintf("%020d:%d", seq, orderID)
}

func zsetKey(symbol string, side models.Side) string {
	if side == models.SideBuy {
		return bidsKey(symbol)
	}
	return asksKey(symbol)
}

func orderFields(o *models.Order) map[string]any {
	return map[string]any{
		"user_id":    o.UserID,
		"symbol":     o.Symbol,
		"side":       string(o.Side),
		"type":       string(o.Type),
		"price":      o.Price.String(),
		"quantity":   o.Quantity.String(),
		"remaining":  o.Remaining.String(),
		"seq":        strconv.FormatInt(o.Seq, 10),
		"created_at": o.CreatedAt.UTC().Format(time.RFC3339Nano),
	}
}

func orderFromHash(orderID int64, h map[string]string) (*models.Order, error) {
	if len(h) == 0 {
		return nil, nil // stale member: хэш уже удалён
	}
	o := &models.Order{
		ID:     orderID,
		UserID: h["user_id"],
		Symbol: h["symbol"],
		Side:   models.Side(h["side"]),
		Type:   models.OrderType(h["type"]),
	}
	var err error
	if o.Price, err = decimal.NewFromString(h["price"]); err != nil {
		return nil, fmt.Errorf("order %d: bad price %q", orderID, h["price"])
	}
	if o.Quantity, err = decimal.NewFromString(h["quantity"]); err != nil {
		return nil, fmt.Errorf("order %d: bad quantity %q", orderID, h["quantity"])
	}
	if o.Remaining, err = decimal.NewFromString(h["remaining"]); err != nil {
		return nil, fmt.Errorf("order %d: bad remaining %q", orderID, h["remaining"])
	}
	if seq, err := strconv.ParseInt(h["seq"], 10, 64); err == nil {
		o.Seq = seq
	}
	if ts, err := time.Parse(time.RFC3339Nano, h["created_at"]); err == nil {
		o.CreatedAt = ts
	}
	return o, nil
}

// memberOrderID достаёт orderID из member'а вида "<seq>:<id>".
func memberOrderID(m string) (int64, error) {
	idx := strings.LastIndexByte(m, ':')
	if idx < 0 {
		return 0, fmt.Errorf("bad member %q", m)
	}
	return strconv.ParseInt(m[idx+1:], 10, 64)
}

func (b *OrderBook) loadOrder(ctx context.Context, orderID int64) (*models.Order, error) {
	h, err := b.client.HGetAll(ctx, orderKey(orderID)).Result()
	if err != nil {
		return nil, err
	}
	return orderFromHash(orderID, h)
}

// Add кладёт заявку в книгу (ZADD + HSET). Повторный Add с тем же seq обновляет
// remaining — так движок отражает частичные исполнения.
func (b *OrderBook) Add(ctx context.Context, o *models.Order) error {
	if !o.Remaining.IsPositive() {
		return b.Remove(ctx, o.Symbol, o.ID)
	}
	pipe := b.client.Pipeline()
	pipe.HSet(ctx, orderKey(o.ID), orderFields(o))
	pipe.ZAdd(ctx, zsetKey(o.Symbol, o.Side), redis.Z{
		Score:  o.Price.InexactFloat64(),
		Member: member(o.Seq, o.ID),
	})
	_, err := pipe.Exec(ctx)
	return err
}

// Remove убирает заявку из ZSET и удаляет её хэш.
func (b *OrderBook) Remove(ctx context.Context, symbol string, orderID int64) error {
	h, err := b.client.HGetAll(ctx, orderKey(orderID)).Result()
	if err != nil {
		return err
	}
	if len(h) == 0 {
		return nil // уже удалена
	}
	seq, _ := strconv.ParseInt(h["seq"], 10, 64)
	pipe := b.client.Pipeline()
	pipe.ZRem(ctx, zsetKey(symbol, models.Side(h["side"])), member(seq, orderID))
	pipe.Del(ctx, orderKey(orderID))
	_, err = pipe.Exec(ctx)
	return err
}

// BestOpposite возвращает лучшую встречную заявку (nil, если книга пуста).
// Для buy это минимальный ask, для sell максимальный bid; внутри цены сначала
// самая старая (наименьший seq).
func (b *OrderBook) BestOpposite(ctx context.Context, symbol string, side models.Side) (*models.Order, error) {
	// Встречная сторона: для buy смотрим asks (sell-заявки), для sell — bids.
	key := asksKey(symbol)
	rev := false // asks: лучшие (минимальные) цены идут первыми
	if side == models.SideSell {
		key = bidsKey(symbol)
		rev = true // bids: лучшие (максимальные) цены идут первыми
	}

	// Stale-члены (хэш удалён, например после частичного сбоя) пропускаем.
	for attempts := 0; attempts < 16; attempts++ {
		var best redis.Z
		var err error
		if rev {
			res, e := b.client.ZRevRangeWithScores(ctx, key, 0, 0).Result()
			err = e
			if len(res) > 0 {
				best = res[0]
			}
		} else {
			res, e := b.client.ZRangeWithScores(ctx, key, 0, 0).Result()
			err = e
			if len(res) > 0 {
				best = res[0]
			}
		}
		if err != nil {
			return nil, err
		}
		if best.Member == nil {
			return nil, nil // книга пуста
		}

		// Все member'ы лучшей цены, в порядке возрастания seq (member сортируется
		// лексикографически, а seq дополнен нулями).
		score := strconv.FormatFloat(best.Score, 'f', -1, 64)
		members, err := b.client.ZRangeByScore(ctx, key, &redis.ZRangeBy{
			Min: score,
			Max: score,
		}).Result()
		if err != nil {
			return nil, err
		}
		if len(members) == 0 {
			return nil, nil
		}

		m := members[0]
		orderID, err := memberOrderID(m)
		if err != nil {
			// Битый member — удаляем и пробуем следующий.
			_ = b.client.ZRem(ctx, key, m).Err()
			continue
		}
		o, err := b.loadOrder(ctx, orderID)
		if err != nil {
			return nil, err
		}
		if o == nil {
			_ = b.client.ZRem(ctx, key, m).Err()
			continue
		}
		return o, nil
	}
	return nil, errors.New("too many stale order book entries")
}

// Depth возвращает топ-N уровней стакана: bids по убыванию цены, asks по возрастанию.
// Внутри уровня количество суммируется по remaining всех заявок.
func (b *OrderBook) Depth(ctx context.Context, symbol string, levels int) ([]models.Level, []models.Level, error) {
	bids, err := b.depthSide(ctx, bidsKey(symbol), true, levels)
	if err != nil {
		return nil, nil, err
	}
	asks, err := b.depthSide(ctx, asksKey(symbol), false, levels)
	if err != nil {
		return nil, nil, err
	}
	return bids, asks, nil
}

func (b *OrderBook) depthSide(ctx context.Context, key string, rev bool, levels int) ([]models.Level, error) {
	if levels <= 0 {
		return nil, nil
	}
	var zs []redis.Z
	var err error
	if rev {
		zs, err = b.client.ZRevRangeWithScores(ctx, key, 0, -1).Result()
	} else {
		zs, err = b.client.ZRangeWithScores(ctx, key, 0, -1).Result()
	}
	if err != nil {
		return nil, err
	}
	if len(zs) == 0 {
		return nil, nil
	}

	// Собираем orderID'ы и одним pipeline забираем remaining/price.
	ids := make([]int64, 0, len(zs))
	for _, z := range zs {
		m, ok := z.Member.(string)
		if !ok {
			continue
		}
		id, err := memberOrderID(m)
		if err != nil {
			continue
		}
		ids = append(ids, id)
	}

	type orderInfo struct {
		remaining decimal.Decimal
		price     string
	}
	infos := make(map[int64]orderInfo, len(ids))
	if len(ids) > 0 {
		pipe := b.client.Pipeline()
		cmds := make([]*redis.SliceCmd, 0, len(ids))
		for _, id := range ids {
			// HMGET order:{id} remaining price
			cmds = append(cmds, pipe.HMGet(ctx, orderKey(id), "remaining", "price"))
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return nil, err
		}
		for i, id := range ids {
			vals, err := cmds[i].Result()
			if err != nil || len(vals) != 2 {
				continue
			}
			remStr, _ := vals[0].(string)
			priceStr, _ := vals[1].(string)
			rem, err := decimal.NewFromString(remStr)
			if err != nil {
				continue
			}
			infos[id] = orderInfo{remaining: rem, price: priceStr}
		}
	}

	// Агрегация по уровням цены. ZSET уже отсортирован: для rev — по убыванию score,
	// иначе по возрастанию; member'ы одной цены идут подряд.
	result := make([]models.Level, 0, levels)
	var curScore float64
	var cur *models.Level
	flush := func() {
		if cur != nil {
			result = append(result, *cur)
			cur = nil
		}
	}
	for _, z := range zs {
		m, ok := z.Member.(string)
		if !ok {
			continue
		}
		id, err := memberOrderID(m)
		if err != nil {
			continue
		}
		info, ok := infos[id]
		if !ok {
			continue // stale
		}
		if cur == nil || z.Score != curScore {
			// Уже собрано levels уровней (завершённые + текущий) — дальше не идём.
			if cur != nil && len(result) >= levels-1 {
				break
			}
			flush()
			cur = &models.Level{Quantity: decimal.Zero}
			curScore = z.Score
			if info.price != "" {
				if p, err := decimal.NewFromString(info.price); err == nil {
					cur.Price = p
				}
			}
			if cur.Price.IsZero() {
				cur.Price = decimal.NewFromFloat(z.Score)
			}
		}
		cur.Quantity = cur.Quantity.Add(info.remaining)
	}
	flush()
	return result, nil
}
