package orderService

import (
	"errors"
	"fmt"

	"exchange/internal/order/models"

	"github.com/shopspring/decimal"
)

// validateOrder: базовая проверка входных данных. Дополняйте правилами (tick_size, lot_size, лимиты).
func validateOrder(o *models.Order) error {
	if o == nil {
		return errors.New("пустая заявка")
	}
	if o.UserID == "" {
		return errors.New("не указан user_id")
	}
	if o.ClientOrderID == "" {
		return errors.New("не указан client_order_id")
	}
	if o.Symbol == "" {
		return errors.New("не указан инструмент")
	}
	if o.Side != models.SideBuy && o.Side != models.SideSell {
		return fmt.Errorf("некорректная сторона заявки: %q", o.Side)
	}
	if o.Type != models.OrderTypeLimit && o.Type != models.OrderTypeMarket {
		return fmt.Errorf("некорректный тип заявки: %q", o.Type)
	}

	qty, err := decimal.NewFromString(o.Quantity)
	if err != nil || !qty.IsPositive() {
		return fmt.Errorf("количество должно быть положительным числом: %q", o.Quantity)
	}

	if o.Type == models.OrderTypeLimit {
		price, err := decimal.NewFromString(o.Price)
		if err != nil || !price.IsPositive() {
			return fmt.Errorf("для limit-заявки нужна положительная цена: %q", o.Price)
		}
	}
	return nil
}
