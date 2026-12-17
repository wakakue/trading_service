package bootstrap

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"exchange/config"
	server "exchange/internal/matching/api/matching_service_api"
	"exchange/internal/matching/engine"
	"exchange/internal/matching/outbox"
	matchingpb "exchange/internal/pb/matching_api"

	"google.golang.org/grpc"
)

// AppRun: восстанавливает книгу, запускает outbox relay и gRPC-сервер; останавливается по Ctrl+C / SIGTERM.
func AppRun(cfg *config.Config, e *engine.Engine, api *server.MatchingServiceAPI, relay *outbox.Relay) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := e.Recover(ctx); err != nil {
		panic(fmt.Errorf("failed to recover order book: %w", err))
	}

	go relay.Run(ctx)

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.GRPC.Port))
	if err != nil {
		panic(fmt.Errorf("failed to listen: %w", err))
	}

	s := grpc.NewServer()
	matchingpb.RegisterMatchingServiceServer(s, api)

	go func() {
		<-ctx.Done()
		slog.Info("matching-service: shutting down")
		s.GracefulStop()
	}()

	slog.Info("matching-service gRPC listening", "port", cfg.GRPC.Port)
	if err := s.Serve(lis); err != nil {
		panic(fmt.Errorf("failed to run gRPC server: %w", err))
	}
}
