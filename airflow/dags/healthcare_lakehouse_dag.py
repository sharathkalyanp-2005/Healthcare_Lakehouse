from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta, timezone
import os
import requests
import pandas as pd
from minio import Minio
from io import BytesIO
from dotenv import load_dotenv

# -------------------------------
# Load environment variables
# -------------------------------
load_dotenv()

API_URL = "http://fastapi:8000"  # FastAPI inside Docker
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000").replace("http://", "")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "healthcare-raw")

client = Minio(
    MINIO_ENDPOINT,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False
)

collections = [
    "patients", "doctors", "lab_tests",
    "departments", "hospitals", "prescriptions", "appointments"
]

# -------------------------------
# Helper Function: Fetch & Store
# -------------------------------
def fetch_and_store(start_date, end_date, load_type="full"):
    """
    Fetch data from API and store it in MinIO partitioned by load date and timestamp.
    """
    for collection in collections:
        print(f"Extracting {collection} from {start_date} to {end_date}")
        page = 1
        all_data = []

        while True:
            url = f"{API_URL}/{collection}?start_date={start_date}&end_date={end_date}&page={page}&limit=1000"
            response = requests.get(url)
            if response.status_code != 200:
                print(f"Failed for {collection}: {response.text}")
                break

            data = response.json().get("data", [])
            if not data:
                break

            all_data.extend(data)
            if len(data) < 1000:
                break
            page += 1

        if not all_data:
            print(f"No data for {collection} in the given range.")
            continue

        df = pd.DataFrame(all_data)

        # -------------------------------
        # Partition Folder + Unique Timestamp
        # -------------------------------
        current_utc = datetime.now(timezone.utc)
        partition_date = current_utc.strftime("%Y-%m-%d")
        timestamp_str = current_utc.strftime("%H-%M-%S")  # unique timestamp

        partition_path = f"{collection}/{load_type}/load_date={partition_date}"

        # Add timestamp to avoid overwriting
        file_name = f"{collection}_{start_date}_to_{end_date}_{timestamp_str}.csv"
        object_path = f"{partition_path}/{file_name}"

        # Convert DataFrame → CSV
        csv_buffer = BytesIO()
        df.to_csv(csv_buffer, index=False)
        csv_buffer.seek(0)

        # Upload to MinIO
        client.put_object(
            bucket_name=MINIO_BUCKET,
            object_name=object_path,
            data=csv_buffer,
            length=csv_buffer.getbuffer().nbytes,
            content_type="text/csv"
        )

        print(f" Uploaded to MinIO: {object_path}")

# -------------------------------
# Airflow Python Callables
# -------------------------------
def run_full_load(**context):
    """Run full (historical) load"""
    fetch_and_store("2025-10-01", "2025-10-05", load_type="full")

def run_incremental_load(**context):
    """Run daily incremental load"""
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    fetch_and_store(today, today, load_type="incremental")

# -------------------------------
# DAG Definitions
# -------------------------------
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# Full Load DAG
with DAG(
    dag_id="api_to_raw_full_partitioned",
    default_args=default_args,
    start_date=datetime(2025, 10, 6),
    schedule_interval=None,  # Run manually
    catchup=False,
    tags=["healthcare", "etl"],
) as full_dag:
    full_load_task = PythonOperator(
        task_id="full_load_partitioned_v2",
        python_callable=run_full_load
    )

# Incremental Load DAG
with DAG(
    dag_id="api_to_raw_incremental_partitioned",
    default_args=default_args,
    start_date=datetime(2025, 10, 6),
    schedule_interval="@daily",
    catchup=False,
    tags=["healthcare", "etl"],
) as incremental_dag:
    incremental_load_task = PythonOperator(
        task_id="incremental_load_partitioned_v2",
        python_callable=run_incremental_load
    )
