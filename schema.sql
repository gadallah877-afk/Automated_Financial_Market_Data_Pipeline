
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS analytics;

-- ===========================
-- Staging / Raw (extract.py)
-- ===========================

CREATE TABLE IF NOT EXISTS raw.companies (
    ticker       VARCHAR(20) PRIMARY KEY,
    company_name VARCHAR(150) NOT NULL,
    sector       VARCHAR(100),
    industry     VARCHAR(150)
);

CREATE TABLE IF NOT EXISTS raw.prices (
    id           BIGSERIAL PRIMARY KEY,
    ticker       VARCHAR(20) NOT NULL,
    date         DATE NOT NULL,
    open         DOUBLE PRECISION,
    high         DOUBLE PRECISION,
    low          DOUBLE PRECISION,
    close        DOUBLE PRECISION,
    adj_close    DOUBLE PRECISION,
    volume       BIGINT,
    dividends    DOUBLE PRECISION,
    stock_splits DOUBLE PRECISION,
    batch_id     VARCHAR(50) NOT NULL,
    ingested_at  TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW()
);


CREATE INDEX IF NOT EXISTS idx_raw_prices_ticker_date 
ON raw.prices (ticker, date DESC);

CREATE TABLE IF NOT EXISTS raw.extract_runs (
    batch_id    VARCHAR(50) PRIMARY KEY,
    started_at  TIMESTAMP WITHOUT TIME ZONE,
    finished_at TIMESTAMP WITHOUT TIME ZONE,
    end_date    DATE,
    tickers     INTEGER,
    success     INTEGER,
    up_to_date  INTEGER,
    no_data     INTEGER,
    failed      INTEGER
);

-- =================================================
-- Historical / Analytics (transformation_finall.py)
-- =================================================

CREATE TABLE IF NOT EXISTS analytics.dim_companies (
    symbol       VARCHAR(20) PRIMARY KEY,
    company_name VARCHAR(150) NOT NULL,
    sector       VARCHAR(100),
    industry     VARCHAR(150),
    updated_at   TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS analytics.fact_daily_prices (
    symbol         VARCHAR(20) NOT NULL,
    trade_date     DATE NOT NULL,
    open           DOUBLE PRECISION NOT NULL,
    high           DOUBLE PRECISION NOT NULL,
    low            DOUBLE PRECISION NOT NULL,
    close          DOUBLE PRECISION NOT NULL,
    adj_close      DOUBLE PRECISION NOT NULL,
    volume         BIGINT,
    dividends      DOUBLE PRECISION DEFAULT 0.0,
    stock_splits   DOUBLE PRECISION DEFAULT 0.0,
    daily_return   DOUBLE PRECISION,
    sma_20         DOUBLE PRECISION,
    ema_20         DOUBLE PRECISION,
    volume_ma_20   DOUBLE PRECISION,
    volume_std_20  DOUBLE PRECISION,
    volume_ratio   DOUBLE PRECISION,
    volatility_20d DOUBLE PRECISION,
    loaded_at      TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,

    
    CONSTRAINT pk_fact_daily_prices PRIMARY KEY (symbol, trade_date),
    
    CONSTRAINT fk_fact_prices_company FOREIGN KEY (symbol) 
        REFERENCES analytics.dim_companies (symbol) ON DELETE CASCADE
);


CREATE INDEX IF NOT EXISTS idx_fact_prices_symbol_trade_date 
ON analytics.fact_daily_prices USING BTREE (symbol, trade_date DESC);