package pgstorage

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"exchange/internal/order/models"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/shopspring/decimal"
)

var (
	ErrUserNotFound       = errors.New("user not found")
	ErrInsufficientFunds  = errors.New("insufficient funds")
	ErrDuplicateOrder     = errors.New("duplicate order")
	ErrInstrumentNotFound = errors.New("instrument not found")
	ErrOrderNotFound      = errors.New("order not found")
)

func asUserNotFound(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23503" {
		return ErrUserNotFound
	}
	return nil
}

func asDuplicateOrder(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return ErrDuplicateOrder
	}
	return nil
}

// Deposit увеличивает available для пользователя и актива, создавая счёт при необходимости.
func (s *PGstorage) Deposit(ctx context.Context, userID, asset, amount string) (*models.Account, error) {
	userIDInt, err := strconv.ParseInt(userID, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid user id: %w", err)
	}

	const query = `
		INSERT INTO accounts (user_id, asset, available)
		VALUES ($1, $2, $3::numeric)
		ON CONFLICT (user_id, asset)
		DO UPDATE SET available = accounts.available + EXCLUDED.available, updated_at = now()
		RETURNING available::text, locked::text`

	account := &models.Account{UserID: userID, Asset: asset}
	err = s.db.QueryRow(ctx, query, userIDInt, asset, amount).Scan(&account.Available, &account.Locked)
	if err != nil {
		if mapped := asUserNotFound(err); mapped != nil {
			return nil, mapped
		}
		return nil, fmt.Errorf("deposit: %w", err)
	}
	return account, nil
}

// GetBalances возвращает все счета пользователя.
func (s *PGstorage) GetBalances(ctx context.Context, userID string) ([]*models.Account, error) {
	userIDInt, err := strconv.ParseInt(userID, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid user id: %w", err)
	}

	const query = `
		SELECT asset, available::text, locked::text
		FROM accounts
		WHERE user_id = $1
		ORDER BY asset`

	rows, err := s.db.Query(ctx, query, userIDInt)
	if err != nil {
		return nil, fmt.Errorf("get balances: %w", err)
	}
	defer rows.Close()

	accounts := make([]*models.Account, 0)
	for rows.Next() {
		account := &models.Account{UserID: userID}
		if err := rows.Scan(&account.Asset, &account.Available, &account.Locked); err != nil {
			return nil, fmt.Errorf("scan balance: %w", err)
		}
		accounts = append(accounts, account)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate balances: %w", err)
	}
	return accounts, nil
}

// GetInstrument возвращает активный инструмент по символу.
func (s *PGstorage) GetInstrument(ctx context.Context, symbol string) (*models.Instrument, error) {
	const query = `
		SELECT symbol, base_asset, quote_asset, tick_size::text, lot_size::text, is_active
		FROM instruments
		WHERE symbol = $1 AND is_active`

	instrument := &models.Instrument{}
	err := s.db.QueryRow(ctx, query, symbol).Scan(
		&instrument.Symbol,
		&instrument.BaseAsset,
		&instrument.QuoteAsset,
		&instrument.TickSize,
		&instrument.LotSize,
		&instrument.IsActive,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: %s", ErrInstrumentNotFound, symbol)
		}
		return nil, fmt.Errorf("get instrument: %w", err)
	}
	return instrument, nil
}

func nullablePrice(price string) any {
	if price == "" {
		return nil
	}
	return price
}

func orderValues(order *models.Order) []any {
	return []any{
		order.ClientOrderID,
		order.UserID,
		order.Symbol,
		order.Side,
		order.Type,
		nullablePrice(order.Price),
		order.Quantity,
		order.FilledQty,
		order.Status,
	}
}

func scanOrder(row pgx.Row) (*models.Order, error) {
	var userID int64
	var price *string
	order := &models.Order{}
	err := row.Scan(
		&order.ID,
		&order.ClientOrderID,
		&userID,
		&order.Symbol,
		&order.Side,
		&order.Type,
		&price,
		&order.Quantity,
		&order.FilledQty,
		&order.Status,
		&order.CreatedAt,
		&order.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	order.UserID = strconv.FormatInt(userID, 10)
	if price != nil {
		order.Price = *price
	}
	return order, nil
}

const orderColumns = `id, client_order_id, user_id, symbol, side, type, price::text,
	quantity::text, filled_quantity::text, status, created_at, updated_at`

// GetOrder возвращает заявку по её идентификатору.
func (s *PGstorage) GetOrder(ctx context.Context, orderID string) (*models.Order, error) {
	query := `SELECT ` + orderColumns + ` FROM orders WHERE id = $1::uuid`
	order, err := scanOrder(s.db.QueryRow(ctx, query, orderID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: %s", ErrOrderNotFound, orderID)
		}
		return nil, fmt.Errorf("get order: %w", err)
	}
	return order, nil
}

// CreateOrderWithReserve резервирует актив и создаёт заявку одной транзакцией.
func (s *PGstorage) CreateOrderWithReserve(ctx context.Context, order *models.Order, instrument *models.Instrument) (*models.Order, error) {
	price, err := decimal.NewFromString(order.Price)
	if err != nil {
		return nil, fmt.Errorf("invalid order price: %w", err)
	}
	quantity, err := decimal.NewFromString(order.Quantity)
	if err != nil {
		return nil, fmt.Errorf("invalid order quantity: %w", err)
	}

	asset := instrument.QuoteAsset
	reserveAmount := price.Mul(quantity)
	if order.Side == models.SideSell {
		asset = instrument.BaseAsset
		reserveAmount = quantity
	}

	userID, err := strconv.ParseInt(order.UserID, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid user id: %w", err)
	}

	tx, err := s.db.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	const reserveQuery = `
		UPDATE accounts
		SET available = available - $1::numeric, locked = locked + $1::numeric, updated_at = now()
		WHERE user_id = $2 AND asset = $3 AND available >= $1::numeric`

	tag, err := tx.Exec(ctx, reserveQuery, reserveAmount.String(), userID, asset)
	if err != nil {
		return nil, fmt.Errorf("reserve funds: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return nil, ErrInsufficientFunds
	}

	const insertQuery = `
		INSERT INTO orders (client_order_id, user_id, symbol, side, type, price, quantity, filled_quantity, status)
		VALUES ($1, $2::bigint, $3, $4, $5, $6::numeric, $7::numeric, $8::numeric, $9)
		RETURNING ` + orderColumns

	created, err := scanOrder(tx.QueryRow(ctx, insertQuery, orderValues(order)...))
	if err != nil {
		if mapped := asDuplicateOrder(err); mapped != nil {
			return nil, mapped
		}
		if mapped := asUserNotFound(err); mapped != nil {
			return nil, mapped
		}
		return nil, fmt.Errorf("create order: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit transaction: %w", err)
	}
	return created, nil
}

// UpdateOrderStatus обновляет статус заявки.
func (s *PGstorage) UpdateOrderStatus(ctx context.Context, orderID string, status models.OrderStatus) error {
	const query = `UPDATE orders SET status = $2, updated_at = now() WHERE id = $1::uuid`
	tag, err := s.db.Exec(ctx, query, orderID, string(status))
	if err != nil {
		return fmt.Errorf("update order status: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s", ErrOrderNotFound, orderID)
	}
	return nil
}
