CREATE TABLE IF NOT EXISTS trades (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    symbol       VARCHAR(20)    NOT NULL,
    sequence     BIGINT         NOT NULL,           -- порядковый номер сделки в инструменте
    buy_order_id UUID           NOT NULL,
    sell_order_id UUID          NOT NULL,
    buyer_id     BIGINT         NOT NULL,
    seller_id    BIGINT         NOT NULL,
    price        NUMERIC(38,18) NOT NULL,
    quantity     NUMERIC(38,18) NOT NULL,
    executed_at  TIMESTAMPTZ    NOT NULL DEFAULT now(),
    UNIQUE (symbol, sequence)
);
CREATE INDEX IF NOT EXISTS idx_trades_symbol_time ON trades (symbol, executed_at);

-- Открытые заявки в книге: источник для восстановления Redis после падения
CREATE TABLE IF NOT EXISTS book_orders (
    order_id   UUID PRIMARY KEY,
    user_id    BIGINT         NOT NULL,
    symbol     VARCHAR(20)    NOT NULL,
    side       VARCHAR(4)     NOT NULL CHECK (side IN ('buy', 'sell')),
    price      NUMERIC(38,18) NOT NULL,
    remaining  NUMERIC(38,18) NOT NULL,
    seq        BIGINT         NOT NULL,
    created_at TIMESTAMPTZ    NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_book_orders_symbol_side ON book_orders (symbol, side, price);

-- Outbox: события пишутся в одной транзакции со сделкой, потом уходят в Kafka
CREATE TABLE IF NOT EXISTS outbox_events (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    topic        VARCHAR(100) NOT NULL,
    key          VARCHAR(100) NOT NULL,             -- ключ партиции (symbol)
    payload      JSONB        NOT NULL,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ                        -- NULL, пока не отправлено
);
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished ON outbox_events (created_at) WHERE published_at IS NULL;
