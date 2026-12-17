package order_service_api

import (
	"exchange/internal/order/models"
	modelspb "exchange/internal/pb/models"
	orderpb "exchange/internal/pb/order_api"
)

func orderModelToProto(order *models.Order) *modelspb.OrderModel {
	if order == nil {
		return nil
	}
	return &modelspb.OrderModel{
		Id:             order.ID,
		ClientOrderId:  order.ClientOrderID,
		UserId:         order.UserID,
		Symbol:         order.Symbol,
		Side:           sideToProto(order.Side),
		Type:           orderTypeToProto(order.Type),
		Price:          order.Price,
		Quantity:       order.Quantity,
		FilledQuantity: order.FilledQty,
		Status:         orderStatusToProto(order.Status),
	}
}

func protoOrderToModel(req *orderpb.PlaceOrderRequest) *models.Order {
	return &models.Order{
		ClientOrderID: req.GetClientOrderId(),
		UserID:        req.GetUserId(),
		Symbol:        req.GetSymbol(),
		Side:          sideFromProto(req.GetSide()),
		Type:          orderTypeFromProto(req.GetType()),
		Price:         req.GetPrice(),
		Quantity:      req.GetQuantity(),
	}
}

func sideToProto(side models.Side) modelspb.Side {
	switch side {
	case models.SideBuy:
		return modelspb.Side_SIDE_BUY
	case models.SideSell:
		return modelspb.Side_SIDE_SELL
	default:
		return modelspb.Side_SIDE_UNSPECIFIED
	}
}

func sideFromProto(side modelspb.Side) models.Side {
	switch side {
	case modelspb.Side_SIDE_BUY:
		return models.SideBuy
	case modelspb.Side_SIDE_SELL:
		return models.SideSell
	default:
		return ""
	}
}

func orderTypeToProto(orderType models.OrderType) modelspb.OrderType {
	switch orderType {
	case models.OrderTypeLimit:
		return modelspb.OrderType_ORDER_TYPE_LIMIT
	case models.OrderTypeMarket:
		return modelspb.OrderType_ORDER_TYPE_MARKET
	default:
		return modelspb.OrderType_ORDER_TYPE_UNSPECIFIED
	}
}

func orderTypeFromProto(orderType modelspb.OrderType) models.OrderType {
	switch orderType {
	case modelspb.OrderType_ORDER_TYPE_LIMIT:
		return models.OrderTypeLimit
	case modelspb.OrderType_ORDER_TYPE_MARKET:
		return models.OrderTypeMarket
	default:
		return ""
	}
}

func orderStatusToProto(status models.OrderStatus) modelspb.OrderStatus {
	switch status {
	case models.StatusNew:
		return modelspb.OrderStatus_ORDER_STATUS_NEW
	case models.StatusOpen:
		return modelspb.OrderStatus_ORDER_STATUS_OPEN
	case models.StatusPartiallyFilled:
		return modelspb.OrderStatus_ORDER_STATUS_PARTIALLY_FILLED
	case models.StatusFilled:
		return modelspb.OrderStatus_ORDER_STATUS_FILLED
	case models.StatusCancelled:
		return modelspb.OrderStatus_ORDER_STATUS_CANCELLED
	case models.StatusRejected:
		return modelspb.OrderStatus_ORDER_STATUS_REJECTED
	default:
		return modelspb.OrderStatus_ORDER_STATUS_UNSPECIFIED
	}
}
