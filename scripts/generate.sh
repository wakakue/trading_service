#!/bin/bash
# Генерация gRPC-кода, gRPC-Gateway и OpenAPI.
# Нужны: protoc и плагины (make install-tools). $(go env GOPATH)/bin должен быть в PATH.

cd "$(dirname "$0")/.." || exit 1
export PATH="$PATH:$(go env GOPATH)/bin"

mkdir -p internal/pb internal/pb/swagger

# gRPC код для всех сервисов и моделей
protoc -I ./api \
  -I ./api/google/api \
  --go_out=./internal/pb --go_opt=paths=source_relative \
  --go-grpc_out=./internal/pb --go-grpc_opt=paths=source_relative \
  ./api/models/order_model.proto \
  ./api/order_api/order.proto \
  ./api/matching_api/matching.proto

# gRPC-Gateway (REST) только для Order Service: он смотрит наружу
protoc -I ./api \
  -I ./api/google/api \
  --grpc-gateway_out=./internal/pb \
  --grpc-gateway_opt paths=source_relative \
  --grpc-gateway_opt logtostderr=true \
  ./api/order_api/order.proto

# OpenAPI (swagger) для Order Service
protoc -I ./api \
  -I ./api/google/api \
  --openapiv2_out=./internal/pb/swagger \
  --openapiv2_opt logtostderr=true \
  ./api/order_api/order.proto
