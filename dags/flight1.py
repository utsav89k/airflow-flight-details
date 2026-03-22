import sys
from pathlib import Path
from pendulum import datetime
from datetime import timedelta
from airflow.sdk import dag, task

# Add project root to PYTHONPATH so imports work inside Airflow tasks.
# This supports `from scripts.ingest import run_bronze_ingestion`.
project_root = Path(__file__).resolve().parents[1]
if str(project_root) not in sys.path:
    sys.path.append(str(project_root))

@dag(
    dag_id="flights_pipeline1",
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
def flights_ops_medallion_pipe1():
    # Ingestion task: bronze
    @task.python
    def ingest_bronze(**kwargs):
        from scripts.ingest import run_bronze_ingestion
        run_bronze_ingestion(**kwargs)

    # Transformation task: silver
    @task.python
    def transform_silver(**kwargs):
        from scripts.transform import run_silver_transform
        run_silver_transform(**kwargs)

    # Aggregation task: gold
    @task.python
    def aggregate_gold(**kwargs):
        from scripts.aggregate import run_gold_aggregate
        run_gold_aggregate(**kwargs)

    # Load to Snowflake
    @task.python
    def load_to_snowflake(**kwargs):
        from scripts.load_to_snowflake import load_gold_to_snowflake
        load_gold_to_snowflake(**kwargs)

    bronze=ingest_bronze()
    silver=transform_silver()
    gold=aggregate_gold()
    warehouse=load_to_snowflake()

    bronze >> silver >> gold >> warehouse

flights_ops_medallion_pipe1()