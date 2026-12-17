package bootstrap

import (
	"fmt"
	"log"

	"exchange/config"
	matchingclient "exchange/internal/order/clients/matching_client"
	matchingpb "exchange/internal/pb/matching_api"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// InitMatchingClient создаёт gRPC-клиент к Matching Service (соединение ленивое: поднимется при первом вызове).
func InitMatchingClient(cfg *config.Config) *matchingclient.Client {
	conn, err := grpc.NewClient(cfg.GRPC.MatchingAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Panic(fmt.Sprintf("ошибка создания gRPC-клиента Matching, %v", err))
	}
	return matchingclient.NewClient(matchingpb.NewMatchingServiceClient(conn))
}
