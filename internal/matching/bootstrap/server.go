package bootstrap

import (
	"context"
	"expvar"
	"fmt"
	"log/slog"
	"net"
	"net/http"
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

	// Простейшие метрики engine (expvar): /debug/vars на http_port.
	if cfg.GRPC.HTTPPort > 0 {
		mux := http.NewServeMux()
		mux.Handle("/debug/vars", expvar.Handler())
		go func() {
			slog.Info("matching-service metrics listening", "port", cfg.GRPC.HTTPPort)
			if err := http.ListenAndServe(fmt.Sprintf(":%d", cfg.GRPC.HTTPPort), mux); err != nil {
				slog.Error("metrics server stopped", "error", err)
			}
		}()
	}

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
