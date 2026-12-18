# Docker по умолчанию; для podman: make up COMPOSE=podman-compose
COMPOSE ?= docker compose

.PHONY: init
init: install-tools generate-api tidy ## первичная настройка после клонирования

.PHONY: tidy
tidy: ## подтянуть зависимости (нужен сгенерированный internal/pb)
	go mod tidy

.PHONY: install-tools
install-tools: ## protoc-плагины (сам protoc ставится отдельно: brew install protobuf)
	go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
	go install github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-grpc-gateway@latest
	go install github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-openapiv2@latest

.PHONY: generate-api
generate-api:
	@./scripts/generate.sh

.PHONY: up
up:
	$(COMPOSE) up -d

.PHONY: down
down:
	$(COMPOSE) down

.PHONY: reset
reset: ## снести контейнеры вместе с данными (БД, Kafka, Redis)
	$(COMPOSE) down -v

.PHONY: logs
logs:
	$(COMPOSE) logs -f

.PHONY: run-order
run-order:
	go run ./cmd/order

.PHONY: run-matching
run-matching:
	go run ./cmd/matching

.PHONY: test
test:
	go test ./...

.PHONY: cov
cov:
	go test -cover ./...

.PHONY: seed-users
seed-users: ## создать тестовых пользователей через REST API (COUNT=5 DEPOSIT=1)
	./scripts/seed-users.sh $(or $(COUNT),5) $(if $(filter 1 true yes,$(DEPOSIT)),--with-deposit)

.PHONY: mock
mock:
	mockery

.PHONY: fmt
fmt:
	gofmt -w ./cmd ./config ./internal
