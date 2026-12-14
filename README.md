# Automated Financial Market Data Pipeline

An end-to-end automated batch data engineering pipeline for extracting, cleaning, transforming, validating, and visualizing daily historical stock market data for **25 US equities** from **2001 to 2026** (~150k rows), orchestrated with **Apache Airflow** inside **Docker Compose**, stored in **PostgreSQL** (`raw` and `analytics` schemas), validated with **dbt**, and visualized in **Power BI**.

## Architecture Overview

1. **Extraction (`extract.py`):** Loads environment variables via `python-dotenv`, pulls daily (`1d`) OHLCV, dividends, and stock splits from `yfinance` up to the last completed US market session (`America/New_York`, 19:00 cutoff) using a **5-day overlap watermark** (`OVERLAP_DAYS = 5`), retry backoff, company metadata upsert into `raw.companies`, and run auditing in `raw.extract_runs`.
2. **Cleaning & Feature Engineering (`load_to_postgres.py`):** Loads environment variables via `python-dotenv`, reads `raw.prices`, standardizes symbols/dates, filters invalid prices (`open/high/low/close/adj_close > 0`, `high >= low`), deduplicates `(symbol, trade_date)` keeping the newest ingestion, computes technical indicators (`daily_return`, `sma_20`, `ema_20`, `volume_ma_20`, `volume_std_20`, `volume_ratio`, `volatility_20d`), and upserts `analytics.dim_companies` and `analytics.fact_daily_prices`.
3. **Data Quality & SQL Models (`module5_dbt/`):** Runs **13 automated quality checks** (`13/13 PASS`, `0` failed rows) in the `analytics` schema without altering core tables, building `analytics.data_quality_report` (table) and `analytics.advanced_stock_analytics` (view with `LAG()`, rolling `AVG() OVER()`, and `ROW_NUMBER()`).
4. **Orchestration (`dags/market_pipeline_dag.py` & Docker):** Runs on Airflow `2.10.2` via Docker Compose on schedule `0 22 * * 1-5` (weekdays 22:00 UTC) across 5 sequential tasks:
   - `check_project_environment`
   - `extract_and_load_raw`
   - `clean_transform_and_load_analytics`
   - `dbt_quality_checks_and_advanced_sql`
   - `pipeline_complete`
5. **BI & Reporting:** Interactive Power BI dashboards (`depi_dash1234final.pbix.pbix`) covering **Company Market Analytics** (25 companies, ~1T total volume, $91.6 avg stock price, 8.85% avg daily return, 1.91% avg volatility) and **Data Quality Report** (13/13 passed checks).

## Environment Configuration

The project uses `.env` (excluded from Git via `.gitignore`) and provides `.env.example` as a template:

- **Main PostgreSQL Database:** `DB_HOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`
- **Airflow Metadata Database:** `AIRFLOW_DB_USER`, `AIRFLOW_DB_PASSWORD`, `AIRFLOW_DB_NAME`
- **Airflow Admin User:** `AIRFLOW_ADMIN_USERNAME`, `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_ADMIN_FIRSTNAME`, `AIRFLOW_ADMIN_LASTNAME`, `AIRFLOW_ADMIN_EMAIL`

## Team Roles

- **Amr Ahmed (Team Leader & Automation):** Docker Compose, environment configuration, Airflow DAG orchestration, repository & automation workflow.
- **Mohamed Emad:** Data extraction (`extract.py`), watermark & 5-day overlap logic, `raw` ingestion.
- **Mayar Abdelaziz:** Data cleaning, deduplication, and indicator calculations (`load_to_postgres.py`).
- **Hassan Mohamed:** PostgreSQL database schema design (`schema.sql`), `raw` and `analytics` star schema.
- **Kholoud Mahmoud:** `dbt` quality checks (13/13 PASS), `data_quality_report`, and `advanced_stock_analytics`.
- **Rahma Mohamed:** Power BI dashboards and visual analytics.

## Quick Start

```bash
# 1. Create your local .env file from the template and fill in your values
cp .env.example .env

# 2. Start Airflow services via Docker Compose
docker compose up -d --build

# 3. Or run stages locally with environment variables set in .env
python extract.py
python load_to_postgres.py
cd module5_dbt && dbt build --profiles-dir .
