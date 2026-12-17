package pgstorage

import (
	"context"

	"exchange/internal/order/models"
)

// TODO: Deposit: INSERT ... ON CONFLICT (user_id, asset) DO UPDATE SET available = accounts.available + $3
func (s *PGstorage) Deposit(ctx context.Context, userID, asset, amount string) (*models.Account, error) {
	return nil, errNotImplemented
}
