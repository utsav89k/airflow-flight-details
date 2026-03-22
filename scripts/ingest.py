import requests      # to make HTTP calls to the API
import json          # to save data as JSON file
from datetime import datetime, timezone  # to create timestamp for filename
from pathlib import Path         # to handle file paths cleanly

URL = "https://opensky-network.org/api/states/all"


def run_bronze_ingestion(**kwargs):
    # Fetch data from API
    response = requests.get(URL, timeout=30)

    response.raise_for_status()
    # if the API call fails, this will raise an HTTPError with the appropriate message
    data = response.json()
    # Converting the API response into a Python dictionary

    # Timestamps to store the file with a unique name
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")

    # Create a filename with the timestamp path
    path = Path(f"/opt/airflow/data/bronze/flights_{timestamp}.json")

    # Create the directory if it doesn't exist
    path.parent.mkdir(parents=True, exist_ok=True)

    with open(path, "w") as f:
        json.dump(data, f)

    print(f"Bronze file saved at: {path}")

    kwargs["ti"].xcom_push(key="bronze_file", value=str(path))
    # sharing this file location with the next task 


