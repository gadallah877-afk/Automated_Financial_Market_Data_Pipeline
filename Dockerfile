FROM apache/airflow:2.10.2

USER airflow

RUN pip install --no-cache-dir \
    yfinance \
    pandas \
    psycopg2-binary \
    sqlalchemy \
    dbt-postgres \
    python-dotenv