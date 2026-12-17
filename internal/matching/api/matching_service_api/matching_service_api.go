package matching_service_api

import (
	"context"

	"exchange/internal/matching/models"
	matchingpb "exchange/internal/pb/matching_api"
)

type matchingEngine interface {
	Submit(ctx context.Context, o *models.Order) ([]*models.Trade, error)
	Cancel(ctx context.Context, symbol string, orderID int64) error
	Depth(ctx context.Context, symbol string, levels int) ([]models.Level, []models.Level, error)
}

// MatchingServiceAPI реализует grpc MatchingServiceServer.
type MatchingServiceAPI struct {
	matchingpb.UnimplementedMatchingServiceServer
	engine matchingEngine
}

func NewMatchingServiceAPI(engine matchingEngine) *MatchingServiceAPI {
	return &MatchingServiceAPI{engine: engine}
}
