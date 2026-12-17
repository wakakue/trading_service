package orderService

import (
	"testing"

	"exchange/internal/order/models"
)

func TestValidateOrder(t *testing.T) {
	valid := func() *models.Order {
		return &models.Order{
			UserID:        "u1",
			ClientOrderID: "c1",
			Symbol:        "BTCUSDT",
			Side:          models.SideBuy,
			Type:          models.OrderTypeLimit,
			Price:         "100.5",
			Quantity:      "2",
		}
	}

	tests := []struct {
		name    string
		mutate  func(o *models.Order)
		wantErr bool
	}{
		{"ok limit", func(o *models.Order) {}, false},
		{"ok market без цены", func(o *models.Order) { o.Type = models.OrderTypeMarket; o.Price = "" }, false},
		{"нет user_id", func(o *models.Order) { o.UserID = "" }, true},
		{"нет client_order_id", func(o *models.Order) { o.ClientOrderID = "" }, true},
		{"плохая сторона", func(o *models.Order) { o.Side = "hold" }, true},
		{"нулевое количество", func(o *models.Order) { o.Quantity = "0" }, true},
		{"отрицательное количество", func(o *models.Order) { o.Quantity = "-1" }, true},
		{"мусор в количестве", func(o *models.Order) { o.Quantity = "abc" }, true},
		{"limit без цены", func(o *models.Order) { o.Price = "" }, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := valid()
			tt.mutate(o)
			err := validateOrder(o)
			if (err != nil) != tt.wantErr {
				t.Fatalf("validateOrder() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
