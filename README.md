# Trading Service — биржа на микросервисах

Упрощённая крипто-биржа: пользователи выставляют заявки (ордера) на покупку и продажу,
движок сопоставляет встречные заявки по правилу **price-time priority** (сначала лучшая
цена, при равной цене — самая старая заявка) и создаёт сделки. По сделкам автоматически
проводятся расчёты по балансам.

Стек: **Go 1.26**, **gRPC** (+ gRPC-Gateway / Swagger для REST), **Kafka**, **PostgreSQL 15**,
**Redis 7**, `shopspring/decimal` для всех денежных вычислений.

---

## Содержание

- [Архитектура](#архитектура)
- [Потоки данных](#потоки-данных)
- [Сервисы](#сервисы)
- [API](#api)
- [Контракты Kafka](#контракты-kafka)
- [Модель данных](#модель-данных)
- [Конфигурация](#конфигурация)
- [Быстрый старт](#быстрый-старт)
- [Команды Make](#команды-make)
- [Тесты](#тесты)
- [Ключевые решения](#ключевые-решения)
- [Ограничения и roadmap](#ограничения-и-roadmap)
- [Структура репозитория](#структура-репозитория)

---

## Архитектура

Два независимых сервиса в одном Go-модуле `exchange`. У каждого — своя БД Postgres
и свой конфиг; общаются они по внутреннему gRPC и через Kafka.

```
                         ┌─────────────────────────────────────────────┐
   Client (REST/gRPC) ──►│  ORDER SERVICE          (cmd/order)         │
                         │  ─ users, accounts, orders, instruments     │
                         │  ─ валидация, резерв баланса, идемпотентность│
                         │  ─ расчёты по сделкам (Kafka consumer)      │
                         └──────┬───────────────────▲──────────────────┘
                                │ gRPC              │ gRPC
                                ▼                   │ (GetOrderBook, PlaceOrder,
                    ┌───────────────────────┐       │  CancelOrder)
                    │  MATCHING SERVICE     │       │
                    │  (cmd/matching)       │───────┘
                    │  ─ книга заявок       │
                    │  ─ движок матчинга    │
                    │  ─ outbox → Kafka     │
                    └───┬───────────┬───────┘
                        │           │
              ┌─────────▼───┐  ┌────▼──────────┐
              │  Redis      │  │  Postgres     │
              │  (книга)    │  │  order_db +   │
              └─────────────┘  │  matching_db  │
                               └──────▲────────┘
                                      │
                               ┌──────┴──────┐
                               │    Kafka    │
                               │ trades,     │
                               │ order-events│
                               └─────────────┘
```

| Сервис | Ответственность | Хранилища |
|---|---|---|
| **Order Service** | Внешний API для клиентов (gRPC + REST), пользователи и счета, валидация заявок, резерв/возврат средств, статусы заявок, **расчёты по сделкам** (читает Kafka) | Postgres `order_db`, Redis (идемпотентность `idem:*`) |
| **Matching Service** | Книга заявок, движок матчинга, запись сделок, публикация событий через transactional outbox | Postgres `matching_db`, Redis (книга заявок) |

Отдельных Market Data и Settlement сервисов **нет**: стакан (`GetOrderBook`) отдаёт
Matching Service, расчёты по сделкам выполняет Order Service в Kafka-консьюмере.

---

## Потоки данных

### Размещение заявки (PlaceOrder)

1. Клиент → `POST /v1/orders` (или gRPC `PlaceOrder`) → **Order Service**.
2. Order Service валидирует заявку: обязательные поля, `side`, `type`, положительное
   `quantity`, для limit — положительная `price`; проверяет соответствие `price` шагу
   `tick_size` и `quantity` шагу `lot_size` из таблицы `instruments`.
   Market-заявки на этом этапе отклоняются (`market orders are not supported`).
3. Идемпотентность: `SET idem:{user_id}:{client_order_id} 1 NX EX 900` в Redis.
   Повторный запрос с тем же ключом → ошибка `duplicate order request`.
   Ключ освобождается, если транзакция или вызов Matching завершились ошибкой.
4. `CreateOrderWithReserve` — **одна транзакция** Postgres: вставка в `orders`
   (status = `new`) + резерв средств:
   - покупатель limit: `available[quote] -= price*qty`, `locked[quote] += price*qty`;
   - продавец: `available[base] -= qty`, `locked[base] += qty`.
   При недостатке средств — `ErrInsufficientFunds`, заявка не создаётся.
   Уникальный индекс `(user_id, client_order_id)` в `orders` — вторая линия защиты
   от дублей.
5. Order Service вызывает Matching по gRPC `PlaceOrder` (таймаут 10 с).
   - **Успех**: Matching возвращает `status` (`open` / `partially_filled` / `filled`)
     и `filled_quantity`; Order Service сохраняет их через `UpdateOrderFill`.
   - **Ошибка**: резерв возвращается (`CancelOrderWithRelease`: `locked → available`,
     статус `cancelled`), ключ идемпотентности освобождается, клиент получает ошибку.
6. Matching `Engine.Submit` (под мьютексом символа):
   - цикл: `BestOpposite` → проверка пересечения цен → сделка `qty = min(remaining)`;
     цена сделки = **цена заявки из книги** (maker price);
   - частично исполненные заявки обновляются в Redis, исполненные удаляются;
   - неисполненный остаток limit-заявки встаёт в книгу; остаток market-заявки
     отменяется;
   - `SaveTrades` — одна транзакция Postgres: строки в `trades` (с `sequence`),
     события `TradeExecuted` в `outbox_events`, итоговый `remaining` всех затронутых
     заявок в `book_orders`;
   - событие `OrderEvent` (`accepted` / `partially_filled` / `filled`) пишется
     в outbox — его потеря не откатывает матчинг, только логируется.
7. **Outbox relay** (каждые `outbox_poll_interval_ms`, батч `outbox_batch_size`):
   выбирает `published_at IS NULL`, публикует в Kafka (`RequiredAcks: all`,
   ключ партиции = symbol) и проставляет `published_at`. При ошибке публикации
   порядок сохраняется — событие уйдёт на следующем тике.
8. **Order Service** читает топик `trades` (consumer group `order-service-trades`):
   `SettleTrade` → `RecordTradeSettlement` — одна транзакция:
   - `processed_events` (`INSERT ... ON CONFLICT DO NOTHING`) — защита от дублей;
   - блокировки заявок `FOR UPDATE`, расчёты (см. ниже);
   - `filled_quantity` и статус `partially_filled` / `filled`.
   Offset коммитится только после успешной обработки (at-least-once).

**Формулы расчётов** (`settleOrder`, активы из `instruments`: base/quote):

- Покупатель (резервировал quote по лимитной цене L, исполнился по цене P ≤ L):
  `locked[quote] -= L*qty`; `available[quote] += (L-P)*qty` (возврат улучшения цены);
  `available[base] += qty`.
- Продавец (резервировал base):
  `locked[base] -= qty`; `available[quote] += P*qty`.

Счёт создаётся при отсутствии (`INSERT ... ON CONFLICT DO NOTHING`), чтобы продавцу
не требовался заранее пополненный quote-счёт.

### Отмена заявки (CancelOrder)

1. Order Service проверяет владельца и статус (`new` / `open` / `partially_filled`).
2. gRPC `CancelOrder` → Matching `Engine.Cancel` (под мьютексом символа):
   удаление из Redis-книги + `book_orders` + событие `cancelled` в outbox.
   Идемпотентно: повторная отмена не падает.
3. `CancelOrderWithRelease` — одна транзакция: возврат неисполненного резерва
   (`locked → available` по оставшемуся количеству) + статус `cancelled`.
   Уже `filled`/`cancelled` заявку отменить нельзя.

### Авто-экспирация заявок (order_ttl_seconds)

Expiry-sweeper Matching Service (тик 10 с) выбирает из `book_orders` заявки
с `created_at` старше `matching.order_ttl_seconds` (900 = 15 минут) и под
мьютексом символа снимает их: Redis-книга + `book_orders` + событие `expired`
в outbox. Консьюмер order-events обрабатывает `expired` как `cancelled`:
`CancelOrderWithRelease` возвращает неисполненный остаток резерва
(`locked → available`) и ставит статус `cancelled`. `0` выключает экспирацию.

### Обновление статусов (order-events)

Второй консьюмер Order Service читает топик `order-events` и вызывает
`HandleOrderEvent`. Статусы `filled` / `partially_filled` **игнорируются** — их
фактически проставляет `SettleTrade` по сделкам. Обрабатываются:

| Событие | Переход | Guard (текущий статус) |
|---|---|---|
| `accepted` | `new → open` | только из `new` |
| `cancelled`, `expired` | → `cancelled` + возврат резерва (`CancelOrderWithRelease`) | из `new`/`open`/`partially_filled` |
| `rejected` | → `rejected` | из `new`/`open` |

Guard по текущему статусу защищает от дублей at-least-once: поздний дубликат
не откатывает более новый статус.

### Восстановление после рестарта

При старте Matching Service: `Engine.Recover` читает все строки `book_orders`
(`remaining > 0`), заливает их обратно в Redis-книгу и поднимает атомарный
счётчик `seq` до `MAX(seq)` — новые заявки не обгонят старые по времени.
Сами сделки и outbox не теряются: `trades`/`outbox_events` — обычные таблицы,
relay продолжит публиковать unpublished события.

---

## Сервисы

### Order Service (`cmd/order`, `internal/order/`)

- `api/order_service_api/` — gRPC-хендлеры `OrderService` (маппинг proto ↔ модели).
- `services/orderService/` — доменная логика: `PlaceOrder`, `CancelOrder`,
  `GetOrder`, `GetBalances`, `Deposit`, `CreateUser`, `SettleTrade`, `HandleOrderEvent`.
- `storage/pgstorage/` — `order_db`: users, instruments, accounts, orders,
  processed_events. `schema.sql` применяется при старте (`initTables`).
- `storage/redisstorage/` — `Acquire`/`Release` ключей идемпотентности (`SET NX EX`).
- `clients/matching_client/` — gRPC-клиент к Matching Service (маппинг, таймаут 10 с).
- `consumer/trades_consumer`, `consumer/order_events_consumer` — Kafka-консьюмеры
  (kafka-go, manual commit после обработки).
- `services/processors/` — тонкие адаптеры consumer → service.
- `bootstrap/` — wiring зависимостей и запуск (консьюмеры, gRPC, REST-gateway).

### Matching Service (`cmd/matching`, `internal/matching/`)

- `engine/engine.go` — ядро: `Submit` (матчинг), `Cancel`, `Depth`, `Recover`.
  На каждый символ — свой `sync.Mutex`: по инструменту матчит строго один поток,
  разные инструменты параллельны. Метрики expvar: `matching_orders_submitted_total`,
  `matching_trades_executed_total`.
- `storage/redisstorage/orderbook.go` — книга заявок поверх Redis (см. ниже).
- `storage/pgstorage/` — `matching_db`: trades, book_orders, outbox_events.
- `outbox/relay.go` — фоновая публикация outbox → Kafka.
- `publisher/` — kafka-go Writer (`Hash` balancer, `RequireAll`).
- `api/matching_service_api/` — внутренний gRPC API (вызывается только Order Service).
- `bootstrap/` — wiring + `Recover` при старте + metrics-сервер expvar.

---

## API

### Order Service — внешний API (gRPC `:50051`, REST `:8080`)

REST работает через gRPC-Gateway; Swagger UI: `http://localhost:8080/docs/index.html`
(после `make generate-api`).

| Метод | gRPC | REST | Описание |
|---|---|---|---|
| `CreateUser` | ✓ | `POST /v1/users` | Регистрация (email + пароль → bcrypt hash) |
| `PlaceOrder` | ✓ | `POST /v1/orders` | Разместить заявку (limit; market отклоняется) |
| `CancelOrder` | ✓ | `POST /v1/orders/cancel` | Отменить заявку (`user_id`, `order_id`) |
| `GetOrder` | ✓ | `GET /v1/orders/{order_id}` | Статус заявки |
| `GetBalances` | ✓ | `GET /v1/accounts/{user_id}/balances` | Балансы пользователя (`available`/`locked` по активам) |
| `Deposit` | ✓ | `POST /v1/accounts/deposit` | Пополнение баланса (для тестов, без платёжки) |

**PlaceOrderRequest**: `client_order_id` (ключ идемпотентности, обязателен),
`user_id`, `symbol` (`BTCUSDT`/`ETHUSDT`), `side` (`SIDE_BUY`/`SIDE_SELL`),
`type` (`ORDER_TYPE_LIMIT`), `price`, `quantity` — **decimal-строки**, не float.

**Ответ PlaceOrder**: `OrderModel` — `id`, `client_order_id`, `user_id`, `symbol`,
`side`, `type`, `price`, `quantity`, `filled_quantity`, `status`.

Статусы: `NEW` → `OPEN` → `PARTIALLY_FILLED` → `FILLED`; ветки `CANCELLED`, `REJECTED`.

Пример:

```bash
curl -X POST http://localhost:8080/v1/accounts/deposit \
  -H 'Content-Type: application/json' \
  -d '{"user_id":"1","asset":"USDT","amount":"1000"}'

curl -X POST http://localhost:8080/v1/orders \
  -H 'Content-Type: application/json' \
  -d '{"client_order_id":"ord-1","user_id":"1","symbol":"BTCUSDT",
       "side":"SIDE_BUY","type":"ORDER_TYPE_LIMIT","price":"50000","quantity":"0.001"}'
```

### Matching Service — внутренний API (gRPC `:50052`)

Не публикуется наружу; вызывает только Order Service.

| RPC | Описание |
|---|---|
| `PlaceOrder` | Принять заявку в движок; ответ: `status` + `filled_quantity` |
| `CancelOrder` | Убрать заявку из книги (идемпотентно) |
| `GetOrderBook` | Стакан: топ-N уровней `bids`/`asks` (`symbol`, `levels`, по умолчанию 20) |

Метрики/health: `GET http://localhost:9091/debug/vars` (expvar).

---

## Контракты Kafka

Топики: `trades`, `order-events`. Формат — JSON, структуры в
`internal/events/events.go` (общий контракт сервисов). Ключ партиции = `symbol`,
поэтому все события инструмента упорядочены.

**`trades` → `TradeExecuted`** (публикует Matching через outbox, читает Order Service):

```json
{
  "event_id": "uuid",            // идемпотентность консьюмера (processed_events)
  "trade_id": 123,
  "sequence": 7,                 // номер сделки внутри инструмента
  "symbol": "BTCUSDT",
  "price": "50000.00",           // decimal строкой
  "quantity": "0.001",
  "buy_order_id": 10,
  "sell_order_id": 11,
  "buyer_id": "1",
  "seller_id": "2",
  "executed_at": "2026-12-18T10:00:00Z"
}
```

**`order-events` → `OrderEvent`** (статусы заявок):

```json
{
  "event_id": "uuid",
  "order_id": 10,
  "symbol": "BTCUSDT",
  "type": "accepted",            // accepted | partially_filled | filled | cancelled | expired | rejected
  "occurred_at": "2026-12-18T10:00:00Z"
}
```

Доставка **at-least-once**: консьюмер коммитит offset после обработки, при рестарте
сообщение придёт повторно — дубли отсекаются `processed_events` (для trades) и
guard'ами по статусу (для order-events).

---

## Модель данных

Два отдельных Postgres-инстанса-логически (две БД в одном контейнере), таблицы
создаются автоматически из `schema.sql` при старте сервиса.

### `order_db` (Order Service)

| Таблица | Назначение |
|---|---|
| `users` | `id`, `email` (unique), `password_hash` (bcrypt), `created_at` |
| `instruments` | `symbol` PK (`BTCUSDT`, `ETHUSDT`), `base_asset`, `quote_asset`, `tick_size`, `lot_size`, `is_active`; сидится при старте |
| `accounts` | `(user_id, asset)` → `available`, `locked` (`NUMERIC(38,18)`, CHECK ≥ 0) |
| `orders` | `client_order_id`, `user_id`, `symbol`, `side`, `type`, `price` (NULL у market), `quantity`, `filled_quantity`, `status`; `UNIQUE(user_id, client_order_id)` |
| `processed_events` | `(consumer, event_id)` PK — идемпотентность Kafka-консьюмера |

### `matching_db` (Matching Service)

| Таблица | Назначение |
|---|---|
| `trades` | Сделки: `symbol`, `sequence` (UNIQUE(symbol, sequence)), стороны, price/quantity, `executed_at` |
| `book_orders` | Открытые заявки книги (`remaining > 0`) — источник восстановления Redis; только limit-заявки |
| `outbox_events` | `(topic, key=symbol, payload JSONB, published_at NULL)` — transactional outbox |

### Redis

**Книга заявок Matching** (на каждый инструмент):

- `book:{symbol}:bids` / `book:{symbol}:asks` — ZSET, `score` = цена;
  member = `"%020d:%d"` (`seq`, `order_id`): seq дополнен нулями, поэтому
  лексикографический порядок member'ов = порядок по времени (time priority).
- `order:{order_id}` — HASH с полями заявки (`price`, `remaining`, `seq`, ...).

Для asks `ZRANGE` сразу даёт старейшую заявку лучшей цены; для bids `ZREVRANGE`
переворачивает member'ы, поэтому `BestOpposite` берёт минимальный seq среди
member'ов лучшей цены через `ZRANGEBYSCORE`. Stale-члены (без хэша) пропускаются
и вычищаются (до 16 попыток, иначе ошибка `too many stale order book entries`).

**Идемпотентность Order Service**: `idem:{user_id}:{client_order_id}` = 1, TTL 24 ч.

---

## Конфигурация

YAML-конфиги: `configs/order-service.yaml`, `configs/matching-service.yaml`.
Путь можно переопределить переменной окружения `configPath`. Общая структура
(`config/config.go`):

```yaml
database:            # своя БД у каждого сервиса
  host / port / username / password / name / ssl_mode
kafka:
  host / port / trades_topic / order_events_topic / consumer_group
redis:
  host / port / password / db
grpc:
  port          # gRPC порт сервиса (50051 order / 50052 matching)
  http_port     # REST gateway (order) / expvar-метрики (matching: 9091, 0 = off)
  matching_addr # только order: адрес Matching Service
  swagger_path  # только order: путь к order.swagger.json
order:              # только order-service
  idempotency_ttl_seconds: 900        # 15 минут
  max_quantity: "1000000"
matching:           # только matching-service
  symbols: ["BTCUSDT", "ETHUSDT"]
  outbox_poll_interval_ms: 200
  outbox_batch_size: 100
  order_ttl_seconds: 900        # 15 минут до авто-снятия заявки с книги (0 = off)
```

Дефолтные значения для локальной разработки — в файлах `configs/*.yaml`
(Postgres на `localhost:5433`, Kafka `localhost:9092`, Redis `localhost:6379`).

---

## Быстрый старт

Требования: Go (версия в `.go-version`), `protoc` + protoc-плагины
(`make install-tools`), Docker или Podman.

```bash
# 1. Инфраструктура: postgres (order_db, matching_db), redis, kafka, kafka-ui
make up              # podman: make up COMPOSE=podman-compose

# 2. Первичная настройка: плагины protoc → генерация internal/pb → go mod tidy
make init

# 3. Запуск сервисов (два терминала)
make run-matching    # Matching Service: gRPC :50052, метрики :9091
make run-order       # Order Service: gRPC :50051, REST :8080

# 4. Тестовые пользователи (опционально): user1..userN@example.com,
#    пароль password123; DEPOSIT=1 пополняет USDT и BTC
make seed-users COUNT=3 DEPOSIT=1
```

Таблицы создаются автоматически при старте (`schema.sql` внутри `pgstorage`),
стакан восстанавливается из `book_orders`, outbox догоняет Kafka.

Полезные URL:

- REST API / Swagger UI: http://localhost:8080/docs/index.html
- Kafka UI: http://localhost:8081
- Matching metrics (expvar): http://localhost:9091/debug/vars

Полный сброс данных (БД, Kafka, Redis): `make reset`.

---

## Команды Make

| Команда | Действие |
|---|---|
| `make init` | install-tools + generate-api + tidy (после клонирования) |
| `make up` / `make down` | поднять/остановить инфраструктуру (`COMPOSE=podman-compose` для Podman) |
| `make reset` | `down -v`: снести контейнеры вместе с данными |
| `make logs` | логи контейнеров |
| `make run-order` / `make run-matching` | запуск сервисов (`go run ./cmd/...`) |
| `make seed-users` | тестовые пользователи через REST API (`COUNT=5`, `DEPOSIT=1` — с пополнением) |
| `make generate-api` | protoc → `internal/pb` (gRPC + gateway + swagger) |
| `make install-tools` | установить protoc-gen-go, protoc-gen-go-grpc, protoc-gen-grpc-gateway, protoc-gen-openapiv2 |
| `make tidy` | `go mod tidy` |
| `make test` / `make cov` | тесты / с покрытием |
| `make mock` | сгенерировать моки (`mockery`, конфиг `.mockery.yaml`) |
| `make fmt` | `gofmt -w ./cmd ./config ./internal` |

---

## Тесты

- `internal/matching/engine/engine_test.go` — юнит-тесты движка: price-time
  priority, частичные исполнения, market-заявки, отмены, восстановление,
  benchmark.
- `internal/order/services/orderService/validate_test.go` — валидация заявок.
- Моки для интерфейсов `OrderStorage`, `IdempotencyStore`, `MatchingClient`,
  `OrderBook`, `Store` генерируются mockery (`.mockery.yaml`) в `mocks/`.

---

## Ключевые решения

- **Один Go-модуль, два `cmd`**: общий `internal/pb` и
  `internal/events` как контракт между сервисами.
- **Decimal-строки везде** (`shopspring/decimal`, `NUMERIC(38,18)` в БД):
  никакого `float` для цен и количеств — точность финансовых расчётов.
- **Outbox pattern**: сделки и события пишутся в `outbox_events` в той же
  транзакции, что и `trades`/`book_orders` → событие в Kafka не может
  «оторваться» от сделки; relay гарантирует at-least-once.
- **`book_orders` — источник истины для восстановления**: Redis-книга
  перестраивается из Postgres при старте, `seq` восстанавливается до MAX.
- **Синхронный ответ Matching → статус заявки**: `PlaceOrder` сразу получает
  `filled_quantity`/`status`, а Kafka-события — для остальных асинхронных
  переходов и идемпотентности.
- **Идемпотентность на трёх уровнях**: Redis-ключ + `UNIQUE(user_id, client_order_id)`
  + `processed_events` в консьюмере.
- **Матчинг сериализован по символу** (мьютекс на инструмент) — корректность
  price-time priority без распределённых локов; разные инструменты параллельны.
- **Цена сделки = цена заявки из книги** (maker), limit-исполнение может дать
  улучшение цены — разница возвращается покупателю при расчётах.
- **`.proto` из `students`**: сохранены исходные контракты, `grpc-gateway`
  добавлен только для внешнего Order API; Matching API наружу не выставлен.
- **gRPC без TLS** (`insecure`) — учебный проект, не для production.

---

## Ограничения и roadmap

Известные упрощения:

- Market-заявки: матчинг поддерживает, но Order Service их отклоняет
  (`market orders are not supported`).
- Нет аутентификации/авторизации: `user_id` передаётся клиентом как есть,
  пароль хешируется bcrypt, но не проверяется ни в одном RPC.
- Нет DLQ: «ядовитые» Kafka-сообщения пропускаются с логом ошибки.
- Схема БД — `schema.sql` при старте, без миграций (план: goose/golang-migrate).
- Метрики — expvar (`/debug/vars`), план — Prometheus.
- Один инстанс каждого сервиса; outbox relay без leader election.
- gRPC без TLS и interceptors; нет ретраев matching-клиента.
- `GetOrderBook` есть только в Matching API (наружу через Order Service не проксируется).

---

## Структура репозитория

```
trading_service/
├── api/                        # .proto-контракты + google/api
│   ├── order_api/order.proto   #   внешний API Order Service (gRPC + REST)
│   ├── matching_api/matching.proto  # внутренний API Matching Service
│   ├── models/order_model.proto     # общие enum/OrderModel
│   └── google/api/            #   http.proto, annotations.proto (для gateway)
├── cmd/
│   ├── order/main.go          #   точка входа Order Service
│   └── matching/main.go       #   точка входа Matching Service
├── config/config.go           #   загрузка yaml-конфигов
├── configs/                   #   order-service.yaml, matching-service.yaml
├── internal/
│   ├── pb/                    #   сгенерированный код (make generate-api)
│   ├── events/events.go       #   контракт Kafka-сообщений (TradeExecuted, OrderEvent)
│   ├── order/                 #   Order Service
│   │   ├── api/order_service_api/   #   gRPC-хендлеры + мапперы
│   │   ├── bootstrap/               #   wiring и запуск
│   │   ├── clients/matching_client/ #   gRPC-клиент к Matching
│   │   ├── consumer/                #   Kafka-консьюмеры (trades, order-events)
│   │   ├── models/                  #   доменные модели
│   │   ├── services/
│   │   │   ├── orderService/        #   бизнес-логика
│   │   │   └── processors/          #   адаптеры consumer → service
│   │   └── storage/
│   │       ├── pgstorage/           #   order_db + schema.sql
│   │       └── redisstorage/        #   идемпотентность (SET NX EX)
│   └── matching/             #   Matching Service
│       ├── api/matching_service_api/ #  внутренние gRPC-хендлеры
│       ├── bootstrap/               #   wiring, Recover, metrics
│       ├── engine/                  #   матчер + тесты
│       ├── models/                  #   Order/Trade/Level/OutboxEvent
│       ├── outbox/                  #   relay: outbox_events → Kafka
│       ├── publisher/               #   kafka-go Writer
│       └── storage/
│           ├── pgstorage/           #   matching_db + schema.sql
│           └── redisstorage/        #   книга заявок (ZSET + HASH)
├── scripts/
│   ├── command.mk             #   все make-цели
│   ├── generate.sh            #   генерация pb + swagger
│   ├── seed-users.sh          #   тестовые пользователи через REST API
│   └── init-db.sql            #   CREATE DATABASE order_db / matching_db
├── docker-compose.yaml        #   postgres, redis, kafka, kafka-ui
├── .mockery.yaml              #   конфиг генерации моков
├── Makefile                   #   include scripts/command.mk
├── go.mod                     #   module exchange
└── .go-version
```
