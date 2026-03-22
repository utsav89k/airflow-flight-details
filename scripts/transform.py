import json
import pandas as pd
from pathlib import Path
from datetime import timezone

def run_silver_transform(**kwargs):
    logical_date = kwargs["logical_date"]
    execution_date = logical_date.strftime("%Y%m%d")

    # Pulling out the bronze file path using XCom
    bronze_file = kwargs["ti"].xcom_pull(
        key="bronze_file",
        task_ids="ingest_bronze"        
    )

    if not bronze_file:
        raise ValueError("Bronze file path not found in XCom")

    # Create silver directory
    silver_path = Path("/opt/airflow/data/silver")
    silver_path.mkdir(parents=True, exist_ok=True)

    # Reading raw JSON from bronze layer
    with open(bronze_file) as f:
        raw = json.load(f)

    df_raw = pd.DataFrame(raw["states"])

# Convert to DataFrame and assign column names
    df_raw.columns = [
        "icao24", "callsign", "origin_country",
        "time_position", "last_contact",
        "longitude", "latitude", "baro_altitude",
        "on_ground", "velocity", "true_track",
        "vertical_rate", "sensors", "geo_altitude",
        "squawk", "spi", "position_source"
    ]

    # Keeping only useful columns for silver layer
    # Keep only useful columns
    df = df_raw[[
        "icao24",
        "origin_country",
        "velocity",
        "on_ground"
    ]]

    # Save as CSV
    output_file = silver_path / f"flights_silver_{execution_date}.csv"
    df.to_csv(output_file, index=False)

    print(f"Silver file saved at: {output_file}")

    # Sharing file path with next task
    kwargs["ti"].xcom_push(
        key="silver_file",
        value=str(output_file)
    )
