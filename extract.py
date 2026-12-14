"""
Extract only: pulls daily prices from Yahoo Finance (yfinance) and appends them
to raw.prices in PostgreSQL exactly as received. No cleaning, no price checks.

How it decides what to download, per ticker:
  * no rows in raw.prices yet      -> full history from DEFAULT_START
  * rows exist                     -> from (last stored date - OVERLAP_DAYS) to the last completed session
  * --start YYYY-MM-DD             -> force this start date for every ticker (use after splits)

Days inside the overlap are stored again as new copies. Spark keeps the newest copy
(highest ingested_at) for every (ticker, date).

Connection settings come from environment variables:
  PGHOST (localhost) PGPORT (5432) PGDATABASE (market) PGUSER (postgres) PGPASSWORD (postgres)

Examples
    python extract.py --tickers AAPL MSFT NVDA   # small test
    python extract.py                            # all tickers
    python extract.py --start 2001-01-01         # full reload
"""

import argparse
import logging
import os
import sys
import time
from datetime import datetime, timedelta, time as dt_time
from urllib.parse import quote_plus
from zoneinfo import ZoneInfo

import pandas as pd
import yfinance as yf
from sqlalchemy import create_engine, text

# ---------------------------------------------------------------- config

DEFAULT_START = "2001-01-01"   # used for tickers with no data in raw.prices yet
OVERLAP_DAYS = 5               # re-fetch the last days so Yahoo corrections are picked up
MAX_RETRIES = 3
RETRY_DELAY = 5                # seconds, multiplied by the attempt number
REQUEST_DELAY = 0.5

COMPANIES = {
    "AAPL": "Apple",
    "MSFT": "Microsoft",
    "GOOGL": "Alphabet (Google)",
    "AMZN": "Amazon",
    "NVDA": "NVIDIA",
    "META": "Meta",
    "TSLA": "Tesla",
    "AVGO": "Broadcom",
    "BRK-B": "Berkshire Hathaway",
    "JPM": "JPMorgan Chase",
    "V": "Visa",
    "MA": "Mastercard",
    "LLY": "Eli Lilly",
    "WMT": "Walmart",
    "COST": "Costco",
    "ORCL": "Oracle",
    "NFLX": "Netflix",
    "AMD": "AMD",
    "CRM": "Salesforce",
    "ADBE": "Adobe",
    "CSCO": "Cisco",
    "KO": "Coca-Cola",
    "PEP": "PepsiCo",
    "XOM": "Exxon Mobil",
    "JNJ": "Johnson & Johnson",
}

PRICE_COLUMNS = {
    "Date": "date",
    "Open": "open",
    "High": "high",
    "Low": "low",
    "Close": "close",
    "Adj Close": "adj_close",
    "Volume": "volume",
    "Dividends": "dividends",
    "Stock Splits": "stock_splits",
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
log = logging.getLogger("extract")


# ---------------------------------------------------------------- helpers

def database_url():
    return "postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}".format(
        user=quote_plus(os.environ.get("PGUSER", "postgres")),
        password=quote_plus(os.environ.get("PGPASSWORD", "postgres")),
        host=os.environ.get("DB_HOST", "localhost"),
        port=os.environ.get("PGPORT", "5432"),
        db=os.environ.get("PGDATABASE", "market"),
    )


def last_completed_session():
    """Latest weekday whose US market data should be complete (New York time, 19:00 cutoff)."""
    now = datetime.now(ZoneInfo("America/New_York"))
    day = now.date()
    if now.time() < dt_time(19, 0):
        day -= timedelta(days=1)
    while day.weekday() >= 5:
        day -= timedelta(days=1)
    return day


def get_watermarks(engine):
    """Latest date already stored in raw.prices for each ticker."""
    with engine.connect() as conn:
        rows = conn.execute(
            text("SELECT ticker, MAX(date) FROM raw.prices GROUP BY ticker")
        ).fetchall()
    return {ticker: last for ticker, last in rows}


def download_prices(symbol, start, end_exclusive):
    data = yf.download(
        tickers=symbol,
        start=start,
        end=end_exclusive,
        interval="1d",
        auto_adjust=False,
        actions=True,
        multi_level_index=False,
        progress=False,
        threads=False,
        timeout=30,
    )

    if data is None or data.empty:
        return pd.DataFrame()

    data.index.name = "Date"
    data = data.reset_index()[list(PRICE_COLUMNS)].rename(columns=PRICE_COLUMNS)
    data["date"] = pd.to_datetime(data["date"]).dt.date
    data.insert(0, "ticker", symbol)
    return data


def download_with_retries(symbol, start, end_exclusive):
    """Retry only the network call. Wait longer after every failed attempt (helps with rate limits)."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            return download_prices(symbol, start, end_exclusive)
        except Exception as error:
            if attempt == MAX_RETRIES:
                raise
            wait = RETRY_DELAY * attempt
            log.warning("%s: attempt %s/%s failed (%s), retrying in %ss",
                        symbol, attempt, MAX_RETRIES, error, wait)
            time.sleep(wait)


def save_prices(engine, data, batch_id):
    data = data.copy()
    data["batch_id"] = batch_id
    data["ingested_at"] = datetime.now()
    data.to_sql(
        "prices",
        engine,
        schema="raw",
        if_exists="append",
        index=False,
        method="multi",
        chunksize=1000,
    )


def get_sector_info(symbol):
    try:
        info = yf.Ticker(symbol).info
        return info.get("sector"), info.get("industry")
    except Exception as error:
        log.warning("%s: could not read sector (%s)", symbol, error)
        return None, None


def save_companies(engine, symbols):
    upsert = text(
        """
        INSERT INTO raw.companies (ticker, company_name, sector, industry)
        VALUES (:ticker, :company_name, :sector, :industry)
        ON CONFLICT (ticker) DO UPDATE
        SET company_name = EXCLUDED.company_name,
            sector       = COALESCE(EXCLUDED.sector, raw.companies.sector),
            industry     = COALESCE(EXCLUDED.industry, raw.companies.industry)
        """
    )
    rows = []
    for symbol in symbols:
        sector, industry = get_sector_info(symbol)
        rows.append({
            "ticker": symbol,
            "company_name": COMPANIES[symbol],
            "sector": sector,
            "industry": industry,
        })
        time.sleep(REQUEST_DELAY)

    with engine.begin() as conn:
        conn.execute(upsert, rows)


def save_run(engine, batch_id, started_at, end_date, tickers, results):
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO raw.extract_runs
                    (batch_id, started_at, finished_at, end_date, tickers,
                     success, up_to_date, no_data, failed)
                VALUES (:batch_id, :started_at, now(), :end_date, :tickers,
                        :success, :up_to_date, :no_data, :failed)
                """
            ),
            {
                "batch_id": batch_id,
                "started_at": started_at,
                "end_date": end_date,
                "tickers": tickers,
                "success": results["SUCCESS"],
                "up_to_date": results["UP_TO_DATE"],
                "no_data": results["NO_DATA"],
                "failed": results["FAILED"],
            },
        )


# ---------------------------------------------------------------- main

def main():
    parser = argparse.ArgumentParser(description="Extract prices into raw.prices")
    parser.add_argument("--tickers", nargs="+", help="Only these tickers (default: all)")
    parser.add_argument("--start", help="YYYY-MM-DD, force this start date for every ticker")
    parser.add_argument("--end", default="latest", help="latest or YYYY-MM-DD")
    args = parser.parse_args()

    symbols = [s.upper() for s in args.tickers] if args.tickers else list(COMPANIES)
    unknown = [s for s in symbols if s not in COMPANIES]
    if unknown:
        sys.exit(f"Unknown tickers (add them to COMPANIES): {unknown}")

    last_complete = last_completed_session()
    if args.end == "latest":
        end_date = last_complete
    else:
        end_date = min(datetime.strptime(args.end, "%Y-%m-%d").date(), last_complete)
    end_exclusive = (end_date + timedelta(days=1)).isoformat()  # yfinance end date is exclusive

    engine = create_engine(database_url())
    started_at = datetime.now()
    batch_id = started_at.strftime("%Y%m%d_%H%M%S")
    watermarks = get_watermarks(engine)

    save_companies(engine, symbols)

    log.info("Batch %s | tickers: %s | end date: %s", batch_id, len(symbols), end_date)

    results = {"SUCCESS": 0, "UP_TO_DATE": 0, "NO_DATA": 0, "FAILED": 0}

    for i, symbol in enumerate(symbols, start=1):
        last_saved = watermarks.get(symbol)

        if args.start:
            start = args.start
        elif last_saved:
            if last_saved >= end_date:
                results["UP_TO_DATE"] += 1
                log.info("[%s/%s] %s: up to date", i, len(symbols), symbol)
                continue
            start = (last_saved - timedelta(days=OVERLAP_DAYS)).isoformat()
        else:
            start = DEFAULT_START

        try:
            data = download_with_retries(symbol, start, end_exclusive)
            if data.empty:
                results["NO_DATA"] += 1
                log.info("[%s/%s] %s: no data from %s", i, len(symbols), symbol, start)
            else:
                save_prices(engine, data, batch_id)   # one transaction per ticker
                results["SUCCESS"] += 1
                log.info("[%s/%s] %s: %s rows from %s", i, len(symbols), symbol, len(data), start)
        except Exception as error:
            results["FAILED"] += 1
            log.error("[%s/%s] %s: FAILED (%s)", i, len(symbols), symbol, error)

        time.sleep(REQUEST_DELAY)

    save_run(engine, batch_id, started_at, end_date, len(symbols), results)
    log.info("Summary: %s", results)
    sys.exit(1 if results["FAILED"] else 0)


if __name__ == "__main__":
    main()
