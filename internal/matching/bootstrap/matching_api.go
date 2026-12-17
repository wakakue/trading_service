package bootstrap

import (
	server "exchange/internal/matching/api/matching_service_api"
	"exchange/internal/matching/engine"
)

func InitMatchingServiceAPI(e *engine.Engine) *server.MatchingServiceAPI {
	return server.NewMatchingServiceAPI(e)
}
