-- Runs once, the first time the postgres container starts with an empty volume.

-- One row per staged file: pending -> processing -> done / failed
CREATE TABLE batches (
    batch_id      TEXT PRIMARY KEY,
    source        TEXT NOT NULL,                     -- binance / coingecko / csv
    file_path     TEXT NOT NULL,                     -- raw file in the staging volume
    status        TEXT NOT NULL DEFAULT 'pending',
    attempts      INT  NOT NULL DEFAULT 0,
    rows_written  INT  NOT NULL DEFAULT 0,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at   TIMESTAMPTZ,
    error         TEXT
);

-- Clean prices from both APIs, all converted to PKR
CREATE TABLE prices (
    id              BIGSERIAL PRIMARY KEY,
    coin            TEXT NOT NULL,
    source          TEXT NOT NULL,                   -- binance / coingecko
    observed_at     TIMESTAMPTZ NOT NULL,            -- stored in UTC
    price_usdt      DOUBLE PRECISION NOT NULL,
    price_pkr       DOUBLE PRECISION NOT NULL,
    change_24h_pct  DOUBLE PRECISION,
    volume_24h      DOUBLE PRECISION,
    market_cap_pkr  DOUBLE PRECISION,
    change_pct      DOUBLE PRECISION,                -- derived: % change since the previous reading
    gap_pct         DOUBLE PRECISION,                -- derived: Binance vs CoinGecko gap
    batch_id        TEXT REFERENCES batches (batch_id),
    UNIQUE (coin, source, observed_at)               -- same reading twice = same row (idempotency)
);
CREATE INDEX prices_latest ON prices (coin, source, observed_at DESC);

-- Trades from CSV files dropped in the inbox folder
CREATE TABLE portfolio (
    id             BIGSERIAL PRIMARY KEY,
    coin           TEXT NOT NULL,
    amount         DOUBLE PRECISION NOT NULL,
    buy_price_pkr  DOUBLE PRECISION NOT NULL,
    bought_on      DATE NOT NULL,
    batch_id       TEXT REFERENCES batches (batch_id),
    UNIQUE (coin, bought_on, amount, buy_price_pkr)
);

-- Price alerts found by the workers
CREATE TABLE alerts (
    id          BIGSERIAL PRIMARY KEY,
    coin        TEXT NOT NULL,
    rule        TEXT NOT NULL,                       -- move_5m / move_24h / source_gap
    message     TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL,                -- time of the reading that triggered it
    UNIQUE (coin, rule, created_at)
);
