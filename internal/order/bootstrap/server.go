package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"exchange/config"
	server "exchange/internal/order/api/order_service_api"
	ordereventsconsumer "exchange/internal/order/consumer/order_events_consumer"
	tradesconsumer "exchange/internal/order/consumer/trades_consumer"
	orderpb "exchange/internal/pb/order_api"

	"github.com/go-chi/chi/v5"
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	httpSwagger "github.com/swaggo/http-swagger"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// AppRun запускает консьюмер Kafka, gRPC-сервер и REST-gateway; останавливается по Ctrl+C / SIGTERM.
func AppRun(cfg *config.Config, api *server.OrderServiceAPI, tradesConsumer *tradesconsumer.TradesConsumer, orderEventsConsumer *ordereventsconsumer.OrderEventsConsumer) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go tradesConsumer.Consume(ctx)
	go orderEventsConsumer.Consume(ctx)

	grpcServer, err := startGRPCServer(cfg, api)
	if err != nil {
		panic(fmt.Errorf("failed to run gRPC server: %w", err))
	}

	httpServer, err := startGatewayServer(ctx, cfg)
	if err != nil {
		panic(fmt.Errorf("failed to run gateway server: %w", err))
	}

	<-ctx.Done()
	slog.Info("order-service: shutting down")

	grpcServer.GracefulStop()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(shutdownCtx)
}

func startGRPCServer(cfg *config.Config, api *server.OrderServiceAPI) (*grpc.Server, error) {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.GRPC.Port))
	if err != nil {
		return nil, err
	}

	s := grpc.NewServer()
	orderpb.RegisterOrderServiceServer(s, api)

	go func() {
		if err := s.Serve(lis); err != nil {
			slog.Error("gRPC server stopped", "error", err)
		}
	}()
	slog.Info("order-service gRPC listening", "port", cfg.GRPC.Port)
	return s, nil
}

func startGatewayServer(ctx context.Context, cfg *config.Config) (*http.Server, error) {
	r := chi.NewRouter()

	if _, err := os.Stat(cfg.GRPC.SwaggerPath); err == nil {
		r.Get("/swagger.json", func(w http.ResponseWriter, req *http.Request) {
			http.ServeFile(w, req, cfg.GRPC.SwaggerPath)
		})
		r.Get("/docs/*", httpSwagger.Handler(httpSwagger.URL("/swagger.json")))
	} else {
		slog.Warn("swagger-файл не найден, /docs отключён (запустите make generate-api)", "path", cfg.GRPC.SwaggerPath)
	}

	mux := runtime.NewServeMux()
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	endpoint := fmt.Sprintf("localhost:%d", cfg.GRPC.Port)
	if err := orderpb.RegisterOrderServiceHandlerFromEndpoint(ctx, mux, endpoint, opts); err != nil {
		return nil, err
	}
	r.Mount("/", mux)

	srv := &http.Server{Addr: fmt.Sprintf(":%d", cfg.GRPC.HTTPPort), Handler: r}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("gateway server stopped", "error", err)
		}
	}()
	slog.Info("order-service REST gateway listening", "port", cfg.GRPC.HTTPPort)
	return srv, nil
}
