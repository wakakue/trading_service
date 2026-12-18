package ordereventsprocessor

import (
	"context"

	"exchange/internal/events"
)

type orderService interface {
	HandleOrderEvent(ctx context.Context, ev *events.OrderEvent) error
}

// OrderEventsProcessor передаёт события order-events в Order Service.
type OrderEventsProcessor struct {
	orderService orderService
}

func NewOrderEventsProcessor(orderService orderService) *OrderEventsProcessor {
	return &OrderEventsProcessor{orderService: orderService}
}

func (p *OrderEventsProcessor) Handle(ctx context.Context, ev *events.OrderEvent) error {
	return p.orderService.HandleOrderEvent(ctx, ev)
}
