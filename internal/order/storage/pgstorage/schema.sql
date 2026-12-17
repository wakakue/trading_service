CREATE TABLE IF NOT EXISTS users (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email         VARCHAR(255) NOT NULL UNIQUE,
    password_hash VARCHAR(255) NOT NULL,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS instruments (
    symbol      VARCHAR(20) PRIMARY KEY,           -- BTCUSDT
    base_asset  VARCHAR(10) NOT NULL,              -- BTC
    quote_asset VARCHAR(10) NOT NULL,              -- USDT
    tick_size   NUMERIC(38,18) NOT NULL,           -- шаг цены
    lot_size    NUMERIC(38,18) NOT NULL,           -- шаг количества
    is_active   BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS accounts (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id    UUID        NOT NULL REFERENCES users(id),
    asset      VARCHAR(10) NOT NULL,
    available  NUMERIC(38,18) NOT NULL DEFAULT 0 CHECK (available >= 0),
    locked     NUMERIC(38,18) NOT NULL DEFAULT 0 CHECK (locked >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (user_id, asset)
);

CREATE TABLE IF NOT EXISTS orders (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    client_order_id VARCHAR(64) NOT NULL,
    user_id         UUID        NOT NULL REFERENCES users(id),
    symbol          VARCHAR(20) NOT NULL REFERENCES instruments(symbol),
    side            VARCHAR(4)  NOT NULL CHECK (side IN ('buy', 'sell')),
    type            VARCHAR(6)  NOT NULL CHECK (type IN ('limit', 'market')),
    price           NUMERIC(38,18),                -- NULL для market
    quantity        NUMERIC(38,18) NOT NULL CHECK (quantity > 0),
    filled_quantity NUMERIC(38,18) NOT NULL DEFAULT 0,
    status          VARCHAR(20) NOT NULL DEFAULT 'new'
                    CHECK (status IN ('new','open','partially_filled','filled','cancelled','rejected')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (user_id, client_order_id)              -- идемпотентность на уровне БД
);
CREATE INDEX IF NOT EXISTS idx_orders_user_created ON orders (user_id, created_at);
CREATE INDEX IF NOT EXISTS idx_orders_symbol_status ON orders (symbol, status);

-- Защита консьюмера Kafka от повторной обработки одного и того же события
CREATE TABLE IF NOT EXISTS processed_events (
    consumer     VARCHAR(50) NOT NULL,
    event_id     UUID        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);

-- Справочник инструментов (начальные данные)
INSERT INTO instruments (symbol, base_asset, quote_asset, tick_size, lot_size) VALUES
    ('BTCUSDT', 'BTC', 'USDT', 0.01, 0.0001),
    ('ETHUSDT', 'ETH', 'USDT', 0.01, 0.001)
ON CONFLICT (symbol) DO NOTHING;
