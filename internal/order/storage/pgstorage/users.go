package pgstorage

import (
	"context"
	"strconv"

	"exchange/internal/order/models"

	"github.com/jackc/pgx/v5"
	"github.com/pkg/errors"
)

// CreateUser вставляет пользователя в таблицу users и возвращает созданную запись.
func (s *PGstorage) CreateUser(ctx context.Context, email, passwordHash string) (*models.User, error) {
	const query = `
		INSERT INTO users (email, password_hash)
		VALUES ($1, $2)
		RETURNING id, email, password_hash, created_at`

	user := &models.User{}
	var id int64
	err := s.db.QueryRow(ctx, query, email, passwordHash).Scan(
		&id, &user.Email, &user.PasswordHash, &user.CreatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, errors.New("user not created")
		}
		return nil, errors.Wrap(err, "create user")
	}
	user.ID = strconv.FormatInt(id, 10)
	return user, nil
}
