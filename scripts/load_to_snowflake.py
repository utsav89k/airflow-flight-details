import pandas as pd
import snowflake.connector
from airflow.hooks.base import BaseHook
from dotenv import load_dotenv

load_dotenv() # Loading all the Env variables


def load_gold_to_snowflake(**kwargs):

    # Pulling gold file path from XCom
    gold_file = kwargs["ti"].xcom_pull(
        key="gold_file",
        task_ids="aggregate_gold"       
    )

    # Make sure if the gold file path exists
    if not gold_file:
        raise ValueError("Gold file not found in XCom")
    
    # Get the time window this run represents
    execution_date = kwargs["data_interval_start"].strftime("%Y-%m-%d %H:%M:%S")

    #  Reading gold CSV file
    df = pd.read_csv(gold_file)

    # Connect to Snowflake using Airflow connection
    conn = BaseHook.get_connection("flight_snowflake")
    # Fetching the Credentials from the Airflow connection and using them to connect to Snowflake
    sf_conn = snowflake.connector.connect(
        user=conn.login,
        password=conn.password,
        account=conn.extra_dejson["account"],
        warehouse=conn.extra_dejson.get("warehouse"),
        database=conn.extra_dejson.get("database"),
        schema=conn.schema,
        role=conn.extra_dejson.get("role")
    )


    # MERGE SQL — upsert into Snowflake
    merge_sql = """
        MERGE INTO FLIGHT_KPIS tgt
        USING (
            SELECT
                TO_TIMESTAMP(%s) AS WINDOW_START,
                %s AS ORIGIN_COUNTRY,
                %s AS TOTAL_FLIGHTS,
                %s AS AVG_VELOCITY,
                %s AS ON_GROUND
        ) src
        ON tgt.WINDOW_START = src.WINDOW_START
           AND tgt.ORIGIN_COUNTRY = src.ORIGIN_COUNTRY
        WHEN MATCHED THEN UPDATE SET
            TOTAL_FLIGHTS = src.TOTAL_FLIGHTS,
            AVG_VELOCITY  = src.AVG_VELOCITY,
            ON_GROUND     = src.ON_GROUND,
            LOAD_TIME     = CURRENT_TIMESTAMP()
        WHEN NOT MATCHED THEN INSERT
            (WINDOW_START, ORIGIN_COUNTRY, TOTAL_FLIGHTS, AVG_VELOCITY, ON_GROUND)
        VALUES
            (src.WINDOW_START, src.ORIGIN_COUNTRY, src.TOTAL_FLIGHTS, src.AVG_VELOCITY, src.ON_GROUND);
    """

    # Execute row by row
    with sf_conn.cursor() as cursor:
        for _, row in df.iterrows():
            cursor.execute(
                merge_sql,
                (
                    execution_date,
                    row["origin_country"],
                    int(row["total_flights"]),
                    float(row["avg_velocity"]),
                    int(row["on_ground"]),
                )
            )

    sf_conn.close()
    print(f"Gold data loaded to Snowflake for window: {execution_date}")