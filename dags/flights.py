import sys
from pathlib import Path
from pendulum import datetime
from datetime import timedelta
from airflow.sdk import dag, task

sys.path.append("/opt/airflow/scripts")

@dag(
    dag_id="flights_pipeline",
    start_date=datetime(year=2026, month=3, day=21, tz="America/Chicago"),
    end_date=datetime(year=2026, month=3, day=22, tz="America/Chicago"),
    schedule="*/30 * * * *",        # every 30 minutes
    catchup=False,
    default_args={
        "owner": "airflow",
        "retries": 0, # No retry for failed tasks
        "retry_delay": timedelta(minutes=5), # if retry is enabled, wait 5 minutes before retrying
    }
)
def flights_ops_medallion_pipe():
    # Ingestion task: bronze
    @task.python
    def ingest_bronze(**kwargs):
        from scripts.ingest import run_bronze_ingestion
        run_bronze_ingestion(**kwargs)

    ingest_bronze()

flights_ops_medallion_pipe()