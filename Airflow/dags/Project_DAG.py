from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator
import os
import time
from datetime import datetime, timezone
import requests
import pandas as pd
from dotenv import load_dotenv
from azure.storage.blob import ContainerClient


load_dotenv()

BLOB_SAS_URL = os.environ.get("BLOB_SAS_URL")
frankfurter_endpoint = os.environ.get("FRANKFURTER_ENDPOINT")
gold_api_key = os.getenv("GOLD_API_KEY")
gold_api_url = os.getenv("GOLD_API_ENDPOINT")


# ---------------------------------------------------------------------------
# Inputs (edit these)
# ---------------------------------------------------------------------------
START_DATE = "2026-01-01"   # YYYY-MM-DD
END_DATE = "2026-11-30"     # YYYY-MM-DD
BASE_CURRENCY = "USD"

FX_FOLDER = "exchange_rate_folder"            # blob folder for FX files
GOLD_FOLDER = "gold_prices_folder"        # blob folder for gold files
SILVER_FOLDER = "silver_prices_folder"    # blob folder for silver files

WAIT_BETWEEN_METALS_SECONDS = 60

DBT_DIR = "/opt/airflow/commerce_project"


def _parse(date_str: str) -> datetime:
    return datetime.strptime(date_str, "%Y-%m-%d")


# ---------------------------------------------------------------------------
# Your functions
# ---------------------------------------------------------------------------
def upload_file_to_azure(SAS_URL, key, data):
    # Big files (the FX CSV is ~35 MB) used to go up as ONE request and hit the socket write
    # timeout on a slow link. Forcing 4 MB blocks makes every request small, and the longer
    # timeouts give slow connections room.
    container = ContainerClient.from_container_url(
        SAS_URL,
        max_single_put_size=4 * 1024 * 1024,
        max_block_size=4 * 1024 * 1024,
        connection_timeout=60,
        read_timeout=300,
    )
    container.upload_blob(
        name=key, data=data, overwrite=True, max_concurrency=4, timeout=600
    )


def fetch_frankfurter_rates(url, base_currency: str, start_date: datetime, end_date: datetime):
    start_date_str = start_date.strftime("%Y-%m-%d")
    end_date_str = end_date.strftime("%Y-%m-%d")
    params = {
        "base": base_currency,
        "from": start_date_str,
        "to": end_date_str,
    }
    response = requests.get(url, params=params)
    response.raise_for_status()  # Raise an error for bad responses
    data = response.json()
    df = pd.DataFrame(data)
    # Filter to only include dates within the specified range
    df = df[(df["date"] >= start_date_str) & (df["date"] <= end_date_str)]
    df["date"] = pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d")
    # save the DataFrame to a CSV file
    csv_file_name = f"rates_{base_currency}_{start_date_str}_to_{end_date_str}.csv"
    df.to_csv(csv_file_name, index=False)
    # return the name of the CSV file
    return csv_file_name


def fetch_gold_price(url, start_date: datetime, end_date: datetime):
    start_timestamp = int(start_date.replace(tzinfo=timezone.utc).timestamp())
    end_timestamp = int(end_date.replace(tzinfo=timezone.utc).timestamp())
    params = {
        "symbol": "XAU",
        "groupBy": "day",
        "startTimestamp": start_timestamp,
        "endTimestamp": end_timestamp,
    }
    headers = {"x-api-key": gold_api_key}
    response = requests.get(url, params=params, headers=headers)
    response.raise_for_status()  # Raise an error for bad responses
    data = response.json()
    df = pd.DataFrame(data)
    df["day"] = pd.to_datetime(df["day"]).dt.strftime("%Y-%m-%d")
    csv_filename = f"gold_prices_{start_date.strftime('%Y-%m-%d')}_{end_date.strftime('%Y-%m-%d')}.csv"
    df.to_csv(csv_filename, index=False)
    return csv_filename


def fetch_silver_price(url, start_date: datetime, end_date: datetime):
    start_timestamp = int(start_date.replace(tzinfo=timezone.utc).timestamp())
    end_timestamp = int(end_date.replace(tzinfo=timezone.utc).timestamp())
    params = {
        "symbol": "XAG",
        "groupBy": "day",
        "startTimestamp": start_timestamp,
        "endTimestamp": end_timestamp,
    }
    headers = {"x-api-key": gold_api_key}
    response = requests.get(url, params=params, headers=headers)
    response.raise_for_status()  # Raise an error for bad responses
    data = response.json()
    df = pd.DataFrame(data)
    df["day"] = pd.to_datetime(df["day"]).dt.strftime("%Y-%m-%d")
    # fixed: was "gold_prices_..." which would overwrite the gold file
    csv_filename = f"silver_prices_{start_date.strftime('%Y-%m-%d')}_{end_date.strftime('%Y-%m-%d')}.csv"
    df.to_csv(csv_filename, index=False)
    return csv_filename


def ingest_data_from_stage_command():
    # returns the bash command of snowflake-cli to run sql script
    return "snow sql -f /opt/airflow/snowflake_sql_scripts/stage_data_ingestion.sql"


def _upload_local_csv(folder: str, csv_file_name: str):
    with open(csv_file_name, "rb") as f:
        upload_file_to_azure(BLOB_SAS_URL, f"{folder}/{csv_file_name}", f)


# ---------------------------------------------------------------------------
# DAG
# NOTE: everything below (tasks AND wiring) must stay indented inside this function.
# Anything at column 0 ends the DAG body, and Airflow then never sees those tasks.
# ---------------------------------------------------------------------------
@dag(
    dag_id="commerce_pipeline_dag",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["commerce", "fx", "gold", "silver", "azure", "snowflake"],
)
def commerce_project_dag():

    # ---------------- Branch 1: gold -> wait 60s -> silver -> upload ----------------
    @task
    def fetch_gold():
        return fetch_gold_price(gold_api_url, _parse(START_DATE), _parse(END_DATE))

    @task
    def wait_between_metals():
        time.sleep(WAIT_BETWEEN_METALS_SECONDS)

    @task
    def fetch_silver():
        return fetch_silver_price(gold_api_url, _parse(START_DATE), _parse(END_DATE))

    @task
    def upload_metals_to_azure(gold_file: str, silver_file: str):
        _upload_local_csv(GOLD_FOLDER, gold_file)
        _upload_local_csv(SILVER_FOLDER, silver_file)

    # ---------------- Branch 2: fx -> upload ----------------
    @task
    def fetch_fx():
        return fetch_frankfurter_rates(
            frankfurter_endpoint, BASE_CURRENCY, _parse(START_DATE), _parse(END_DATE)
        )

    @task
    def upload_fx_to_azure(fx_file: str):
        _upload_local_csv(FX_FOLDER, fx_file)

    # ---------------- Stage -> Snowflake (after both branches) ----------------
    ingest_to_snowflake = BashOperator(
        task_id="ingest_stage_to_snowflake",
        bash_command=ingest_data_from_stage_command(),
    )

    # ---------------- dbt layers (inside the DAG function now) ----------------
    @task.bash
    def bronze_layer_ingestion():
        return f"cd {DBT_DIR} && dbt run --select models/bronze"

    @task.bash
    def silver_layer_ingestion():
        return f"cd {DBT_DIR} && dbt run --select models/silver"

    @task.bash
    def gold_layer_ingestion():
        return f"cd {DBT_DIR} && dbt run --select models/gold"

    @task.bash
    def run_dbt_tests():
        return f"cd {DBT_DIR} && dbt test"

    # ---------------- wiring: branch 1 ----------------
    gold_file = fetch_gold()
    wait = wait_between_metals()
    silver_file = fetch_silver()
    gold_file >> wait >> silver_file
    metals_upload = upload_metals_to_azure(gold_file, silver_file)

    # ---------------- wiring: branch 2 ----------------
    fx_file = fetch_fx()
    fx_upload = upload_fx_to_azure(fx_file)

    # ---------------- dbt tasks ----------------
    bronze_layer_ingestion_task = bronze_layer_ingestion()
    silver_layer_ingestion_task = silver_layer_ingestion()
    gold_layer_ingestion_task = gold_layer_ingestion()
    run_dbt_tests_task = run_dbt_tests()

    # ---------------- join ----------------
    (
        [metals_upload, fx_upload]
        >> ingest_to_snowflake
        >> bronze_layer_ingestion_task
        >> silver_layer_ingestion_task
        >> gold_layer_ingestion_task
        >> run_dbt_tests_task
    )


commerce_project_dag()
