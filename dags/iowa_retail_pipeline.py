"""Airflow DAG: runs the whole Iowa retail pipeline in order, once a month.

download (bronze) -> load Postgres (raw) -> upload to Azure + refresh API data -> dbt build -> analysis report
Each task runs one of the project's own scripts from the repo folder with the project's .venv,
so Airflow only orders, retries and logs the steps; the work stays in src/ and dbt/.
"""
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator

REPO = str(Path(__file__).resolve().parents[1])
PY = f"{REPO}/.venv/bin/python"
DBT = f"{REPO}/.venv/bin/dotenv run -- {REPO}/.venv/bin/dbt"

default_args = {
    "owner": "sai",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="iowa_retail_pipeline",
    description="Iowa liquor sales: bronze -> Postgres -> dbt -> analysis",
    start_date=datetime(2026, 1, 1),
    schedule="0 6 2 * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["iowa", "retail"],
) as dag:

    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command=f"{PY} src/ingest_iowa.py",
        cwd=REPO,
        execution_timeout=timedelta(minutes=60),
    )

    load_postgres = BashOperator(
        task_id="load_postgres",
        bash_command=f"{PY} src/load_postgres.py",
        cwd=REPO,
    )

    upload_azure = BashOperator(
        task_id="upload_azure",
        bash_command=f"{PY} src/upload_azure.py",
        cwd=REPO,
    )

    enrich_apis = BashOperator(
        task_id="enrich_apis",
        bash_command=f"{PY} src/enrich_apis.py",
        cwd=REPO,
        execution_timeout=timedelta(minutes=30),
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT} build --project-dir dbt --profiles-dir dbt",
        cwd=REPO,
    )

    analysis_report = BashOperator(
        task_id="analysis_report",
        bash_command=f"{PY} src/run_analysis.py",
        cwd=REPO,
    )

    ingest_bronze >> [load_postgres, upload_azure]
    load_postgres >> enrich_apis >> dbt_build >> analysis_report
