# Trading service: биржа на микросервисах

Упрощённая биржа: пользователи выставляют заявки на покупку и продажу, движок сопоставляет
встречные заявки по правилу **price-time priority** и создаёт сделки.

Стек: **Go**, **gRPC** (+ gRPC-Gateway/Swagger), **Kafka**, **PostgreSQL**, **Redis**.

## Архитектура

```
Client ──REST/gRPC──► Order Service ──gRPC──► Matching Service
                        │   ▲                   │        │
                        │   │                   │        └─► Redis (книга заявок)
                  Postgres  └── Kafka: trades ◄─┘
                  (order_db)        (через outbox)   Postgres (matching_db)
                  + Redis (идемпотентность)
```

| Сервис | Отвечает за | Хранилища |
|---|---|---|
| **Order Service** | API для клиентов, валидация, резерв баланса, статусы заявок, **расчёты по сделкам** (читает Kafka) | Postgres `order_db`, Redis (идемпотентность) |
| **Matching Service** | книга заявок, матчинг, сделки, публикация событий (Outbox → Kafka) | Postgres `matching_db`, Redis (книга) |

Market Data Service в проекте нет. Свечей нет, стакан отдаётся из Matching через gRPC `GetOrderBook`.
Отдельного Settlement Service тоже нет: расчёты делает Order Service в консьюмере.

### Поток заявки
1. `POST /v1/orders` → Order Service валидирует, проверяет идемпотентность в Redis (`client_order_id`).
2. В одной транзакции резервирует средства (`available → locked`) и сохраняет заявку.
3. По **gRPC** отправляет заявку в Matching Service.
4. Matching сопоставляет заявку с книгой (Redis), в одной транзакции пишет сделки и события в `outbox_events`.
5. Outbox relay публикует `TradeExecuted` в Kafka (топик `trades`, ключ = символ).
6. Order Service читает `trades`, проверяет `processed_events` (дубликаты) и проводит расчёты.

### Контракты
- gRPC: `api/order_api/order.proto` (внешний), `api/matching_api/matching.proto` (внутренний).
- Kafka: топики `trades` и `order-events`, формат JSON, структуры в `internal/events/events.go`.
- Цены и количества везде **строки-decimal** (`shopspring/decimal`), никаких `float`.

## Структура репозитория

```
api/                      .proto (+ google/api от преподавателя)
cmd/order, cmd/matching   точки входа сервисов
config/                   загрузка yaml
configs/                  order-service.yaml, matching-service.yaml
internal/
  events/                 контракт Kafka-сообщений (общий)
  pb/                     сгенерированный код (make generate-api)
  order/                  Order Service
    api/ bootstrap/ clients/ consumer/ models/ services/ storage/
  matching/               Matching Service
    api/ bootstrap/ engine/ models/ outbox/ publisher/ storage/
scripts/                  generate.sh, command.mk, init-db.sql
docker-compose.yaml       postgres, redis, kafka, kafka-ui
```

## Быстрый старт

Нужно: Go (версия в `.go-version`), `protoc`, Docker (или Podman), по желанию `mockery`.

```bash
make up              # postgres (order_db, matching_db), redis, kafka + топики, kafka-ui
make init            # плагины protoc -> генерация internal/pb -> go mod tidy
make run-matching    # терминал 1
make run-order       # терминал 2
```

- Swagger: http://localhost:8080/docs/index.html (после `make generate-api`)
- Kafka UI: http://localhost:8081
- Порты: Order gRPC `50051`, Order REST `8080`, Matching gRPC `50052`.
- Podman: `make up COMPOSE=podman-compose`.
- Полный сброс данных: `make reset`.

Таблицы создаются автоматически при старте сервиса (`schema.sql` внутри `pgstorage`).

## Что уже сделано, а что нужно реализовать

Сделано: структура, конфиги, compose, proto, схемы БД, DI через `bootstrap`, graceful shutdown,
Kafka-консьюмер (ручной коммит), outbox relay, Redis-идемпотентность, валидация заявки + тест.

Помечено `TODO` в коде (ищется по `grep -rn TODO internal`):

- [ ] **Order storage**: `CreateOrderWithReserve`, `GetOrder`, `UpdateOrderStatus`, `Deposit`, `MarkEventProcessed`
- [ ] **Order service**: `PlaceOrder`, `CancelOrder`, `SettleTrade`
- [ ] **Order API** и **matching client**: маппинг proto ↔ модели
- [ ] **Matching engine**: `Submit` (price-time priority), `Cancel`, `Recover`
- [ ] **Redis книга заявок**: `Add`, `Remove`, `BestOpposite`, `Depth`
- [ ] **Matching storage**: `SaveTrades` (+ outbox в одной транзакции), `LoadOpenOrders`
- [ ] **Matching API**: хендлеры gRPC
- [ ] Консьюмер `order-events` (по образцу `trades_consumer`)
- [ ] Тесты движка (моки: `make mock`), нагрузочный тест, метрики

## Принятые решения (можно обсудить с преподавателем)

- Один Go-модуль, два `cmd`: проще для курсовой, общий `internal/pb` и `internal/events`.
- Отдельная БД у каждого сервиса; в `instruments` ключом служит `symbol` вместо `int id`, чтобы сервисы обменивались понятными строками.
- Матчинг строго последовательный по каждому инструменту (мьютекс на символ).
- Доставка Kafka at-least-once; идемпотентность на стороне консьюмера (`processed_events`).
- `.proto` из `students` сохранены, добавлен `grpc-gateway` только для внешнего Order API.

## Полезные команды

```bash
make test | make cov | make mock | make fmt | make logs
```
