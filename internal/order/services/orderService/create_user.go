package orderService

import (
	"context"

	"exchange/internal/order/models"

	"golang.org/x/crypto/bcrypt"
)

// CreateUser: хеширует пароль (bcrypt) и вставляет пользователя в БД.
func (s *OrderService) CreateUser(ctx context.Context, email, password string) (*models.User, error) {
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return nil, err
	}
	return s.storage.CreateUser(ctx, email, string(hash))
}
