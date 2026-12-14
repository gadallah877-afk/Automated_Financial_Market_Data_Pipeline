import os
import numpy as np
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from sqlalchemy import create_engine


def get_pg_conn():
    return psycopg2.connect(
        host=os.environ.get("DB_HOST", "localhost"),
        port=os.environ.get("PGPORT", "5432"),
        dbname=os.environ.get("PGDATABASE", "market"),
        user=os.environ.get("PGUSER", "postgres"),
        password=os.environ.get("PGPASSWORD", "postgres"),
    )


def get_engine():
    host = os.environ.get("DB_HOST", "localhost")
    port = os.environ.get("PGPORT", "5432")
    db = os.environ.get("PGDATABASE", "market")
    user = os.environ.get("PGUSER", "postgres")
    password = os.environ.get("PGPASSWORD", "postgres")
    return create_engine(f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}")

def clean_and_transform(df: pd.DataFrame) -> pd.DataFrame:
    
    df = df.rename(columns={"ticker": "symbol", "date": "trade_date"}).copy()
    df["symbol"] = df["symbol"].str.strip().str.upper()
    df["trade_date"] = pd.to_datetime(df["trade_date"]).dt.date

    
    df["dividends"] = df["dividends"].fillna(0.0)
    df["stock_splits"] = df["stock_splits"].fillna(0.0)

    
    price_cols = ["open", "high", "low", "close", "adj_close"]
    df = df.dropna(subset=["symbol", "trade_date"] + price_cols)
    for col in price_cols:
        df = df[df[col] > 0]
    df = df[df["high"] >= df["low"]]

    
    df = df.sort_values(["ingested_at", "volume"], ascending=[False, False])
    df = df.drop_duplicates(subset=["symbol", "trade_date"], keep="first")

    
    df = df.sort_values(["symbol", "trade_date"], ascending=[True, True]).reset_index(drop=True)

    g = df.groupby("symbol", group_keys=False)

    
    df["daily_return"] = g["adj_close"].pct_change()

    
    df["sma_20"] = g["close"].transform(lambda s: s.rolling(20, min_periods=20).mean())
    df["ema_20"] = g["close"].transform(lambda s: s.ewm(span=20, adjust=False, min_periods=20).mean())

    
    df["volume_ma_20"] = g["volume"].transform(lambda s: s.rolling(20, min_periods=20).mean())
    df["volume_std_20"] = g["volume"].transform(lambda s: s.rolling(20, min_periods=20).std(ddof=1))
    df["volume_ratio"] = np.where(df["volume_ma_20"] > 0, df["volume"] / df["volume_ma_20"], np.nan)

    
    df["volatility_20d"] = g["daily_return"].transform(lambda s: s.rolling(20, min_periods=20).std(ddof=1))

    return df


def sync_dim_companies(conn):
    
    sql = """
    INSERT INTO analytics.dim_companies (symbol, company_name, sector, industry, updated_at)
    SELECT ticker, company_name, sector, industry, NOW()
    FROM raw.companies
    ON CONFLICT (symbol) DO UPDATE SET
        company_name = EXCLUDED.company_name,
        sector       = COALESCE(EXCLUDED.sector, analytics.dim_companies.sector),
        industry     = COALESCE(EXCLUDED.industry, analytics.dim_companies.industry),
        updated_at   = NOW();
    """
    with conn.cursor() as cur:
        cur.execute(sql)
    conn.commit()


def bulk_upsert_prices(conn, df: pd.DataFrame):
    if df.empty:
        print("No valid rows to load into analytics.fact_daily_prices.")
        return

    cols = [
        "symbol", "trade_date", "open", "high", "low", "close", "adj_close",
        "volume", "dividends", "stock_splits", "daily_return",
        "sma_20", "ema_20", "volume_ma_20", "volume_std_20", "volume_ratio", "volatility_20d"
    ]

    
    clean_df = df[cols].replace([np.inf, -np.inf], np.nan)
    records = []
    for row in clean_df.itertuples(index=False, name=None):
        fixed_row = tuple(
            None if pd.isna(val) else (int(val) if idx == 7 else val)
            for idx, val in enumerate(row)
        )
        records.append(fixed_row)

    upsert_sql = f"""
    INSERT INTO analytics.fact_daily_prices ({", ".join(cols)})
    VALUES %s
    ON CONFLICT (symbol, trade_date) DO UPDATE SET
        open           = EXCLUDED.open,
        high           = EXCLUDED.high,
        low            = EXCLUDED.low,
        close          = EXCLUDED.close,
        adj_close      = EXCLUDED.adj_close,
        volume         = EXCLUDED.volume,
        dividends      = EXCLUDED.dividends,
        stock_splits   = EXCLUDED.stock_splits,
        daily_return   = EXCLUDED.daily_return,
        sma_20         = EXCLUDED.sma_20,
        ema_20         = EXCLUDED.ema_20,
        volume_ma_20   = EXCLUDED.volume_ma_20,
        volume_std_20  = EXCLUDED.volume_std_20,
        volume_ratio   = EXCLUDED.volume_ratio,
        volatility_20d = EXCLUDED.volatility_20d,
        loaded_at      = NOW();
    """

    with conn.cursor() as cur:
        execute_values(cur, upsert_sql, records, page_size=2000)
    conn.commit()
    print(f"Done! Upserted {len(records)} clean rows into analytics.fact_daily_prices.")


if __name__ == "__main__":
    engine = get_engine()
    raw_df = pd.read_sql("SELECT * FROM raw.prices", engine)
    print(f"Read {len(raw_df)} raw rows from PostgreSQL...")

    transformed_df = clean_and_transform(raw_df)

    conn = get_pg_conn()
    try:
        sync_dim_companies(conn)
        bulk_upsert_prices(conn, transformed_df)
    finally:
        conn.close()