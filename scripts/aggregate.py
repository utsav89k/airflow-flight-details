import pandas as pd
from pathlib import Path

def run_gold_aggregate(**kwargs):
    # Pull silver file path from XCom
    silver_file = kwargs["ti"].xcom_pull(
        key="silver_file",
        task_ids="transform_silver"      
    )


    # checking out if the silver path exists or not
    if not silver_file:
        raise ValueError("Silver file path not found in XCom")
    

    # Read silver CSV
    df = pd.read_csv(silver_file)

    # Aggregate by country
    agg = (
        df.groupby("origin_country")
        .agg(
            total_flights=("icao24", "count"),    # total flights per country
            avg_velocity=("velocity", "mean"),     # average velocity per country
            on_ground=("on_ground", "sum")         # total on ground per country
        )
        .reset_index()
    )

    # creating the gold file path where we gonna store the gold layer data
    gold_file = silver_file.replace("silver", "gold")
    gold_path = Path(gold_file)

    # Creating the gold directory if it doesn't exist
    gold_path.parent.mkdir(parents=True, exist_ok=True)

    # Saving  the aggregated data to the desired gold location
    agg.to_csv(gold_path, index=False)

    print(f"Gold file saved at: {gold_path}")

    # Share gold file path with next task
    kwargs["ti"].xcom_push(
        key="gold_file",
        value=str(gold_path)
    )

    