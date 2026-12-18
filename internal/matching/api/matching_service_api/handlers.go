package matching_service_api

import (
	"context"

	"exchange/internal/matching/models"
	matchingpb "exchange/internal/pb/matching_api"
	modelspb "exchange/internal/pb/models"

	"github.com/shopspring/decimal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// orderFromProto: matchingpb.PlaceOrderRequest -> models.Order.
// Некорректные данные возвращаются как codes.InvalidArgument.
func orderFromProto(req *matchingpb.PlaceOrderRequest) (*models.Order, error) {
	price, err := decimal.NewFromString(req.GetPrice())
	if req.GetType() == modelspb.OrderType_ORDER_TYPE_MARKET {
		price = decimal.Zero
	} else if err != nil || !price.IsPositive() {
		return nil, status.Error(codes.InvalidArgument, "invalid price")
	}
	quantity, err := decimal.NewFromString(req.GetQuantity())
	if err != nil || !quantity.IsPositive() {
		return nil, status.Error(codes.InvalidArgument, "invalid quantity")
	}

	var side models.Side
	switch req.GetSide() {
	case modelspb.Side_SIDE_BUY:
		side = models.SideBuy
	case modelspb.Side_SIDE_SELL:
		side = models.SideSell
	default:
		return nil, status.Error(codes.InvalidArgument, "invalid side")
	}

	var orderType models.OrderType
	switch req.GetType() {
	case modelspb.OrderType_ORDER_TYPE_LIMIT:
		orderType = models.OrderTypeLimit
	case modelspb.OrderType_ORDER_TYPE_MARKET:
		orderType = models.OrderTypeMarket
	default:
		return nil, status.Error(codes.InvalidArgument, "invalid order type")
	}

	return &models.Order{
		ID:        req.GetOrderId(),
		UserID:    req.GetUserId(),
		Symbol:    req.GetSymbol(),
		Side:      side,
		Type:      orderType,
		Price:     price,
		Quantity:  quantity,
		Remaining: quantity,
	}, nil
}

func statusFromRemaining(o *models.Order, trades int) modelspb.OrderStatus {
	switch {
	case !o.Remaining.IsPositive():
		return modelspb.OrderStatus_ORDER_STATUS_FILLED
	case o.Quantity.Sub(o.Remaining).IsPositive():
		// market-заявка: неисполненный остаток отменяется, но часть исполнилась
		return modelspb.OrderStatus_ORDER_STATUS_PARTIALLY_FILLED
	case o.Type == models.OrderTypeMarket:
		return modelspb.OrderStatus_ORDER_STATUS_CANCELLED // market без сделок: остаток снят
	default:
		return modelspb.OrderStatus_ORDER_STATUS_OPEN
	}
}

func (s *MatchingServiceAPI) PlaceOrder(ctx context.Context, req *matchingpb.PlaceOrderRequest) (*matchingpb.PlaceOrderResponse, error) {
	o, err := orderFromProto(req)
	if err != nil {
		return nil, err
	}
	trades, err := s.engine.Submit(ctx, o)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	filled := o.Quantity.Sub(o.Remaining)
	return &matchingpb.PlaceOrderResponse{
		Status:         statusFromRemaining(o, len(trades)),
		FilledQuantity: filled.String(),
	}, nil
}

func (s *MatchingServiceAPI) CancelOrder(ctx context.Context, req *matchingpb.CancelOrderRequest) (*matchingpb.CancelOrderResponse, error) {
	if req.GetSymbol() == "" || req.GetOrderId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "symbol and order_id are required")
	}
	if err := s.engine.Cancel(ctx, req.GetSymbol(), req.GetOrderId()); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &matchingpb.CancelOrderResponse{
		Status: modelspb.OrderStatus_ORDER_STATUS_CANCELLED,
	}, nil
}

func (s *MatchingServiceAPI) GetOrderBook(ctx context.Context, req *matchingpb.GetOrderBookRequest) (*matchingpb.GetOrderBookResponse, error) {
	levels := int(req.GetLevels())
	if levels <= 0 {
		levels = 20
	}
	bids, asks, err := s.engine.Depth(ctx, req.GetSymbol(), levels)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	resp := &matchingpb.GetOrderBookResponse{}
	for _, l := range bids {
		resp.Bids = append(resp.Bids, &matchingpb.PriceLevel{
			Price:    l.Price.String(),
			Quantity: l.Quantity.String(),
		})
	}
	for _, l := range asks {
		resp.Asks = append(resp.Asks, &matchingpb.PriceLevel{
			Price:    l.Price.String(),
			Quantity: l.Quantity.String(),
		})
	}
	return resp, nil
}
