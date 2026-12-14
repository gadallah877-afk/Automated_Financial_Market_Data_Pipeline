from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "depi_data_pipeline",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="depi_market_etl_pipeline",
    default_args=default_args,
    description="Extract raw prices -> Python curation -> dbt quality and advanced SQL",
    schedule="0 22 * * 1-5",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    tags=["DEPI", "DataEngineering", "PostgreSQL", "dbt"],
) as dag:

    check_environment = BashOperator(
        task_id="check_project_environment",
        bash_command="cd /opt/airflow/project && python --version && dbt --version && test -f extract.py && test -f load_to_postgres.py",
    )

    extract_raw_data = BashOperator(
        task_id="extract_and_load_raw",
        bash_command="cd /opt/airflow/project && python extract.py",
    )

    python_transform = BashOperator(
        task_id="clean_transform_and_load_analytics",
        bash_command="cd /opt/airflow/project && python load_to_postgres.py",
    )

    dbt_quality_and_analytics = BashOperator(
        task_id="dbt_quality_checks_and_advanced_sql",
        bash_command="cd /opt/airflow/project/module5_dbt && dbt build --profiles-dir .",
    )

    pipeline_complete = BashOperator(
        task_id="pipeline_complete",
        bash_command="echo 'Pipeline completed: curated analytics validated; Module 5 report and advanced SQL are ready.'",
    )

    check_environment >> extract_raw_data >> python_transform >> dbt_quality_and_analytics >> pipeline_complete
