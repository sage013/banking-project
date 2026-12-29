from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.bash import BashOperator
import yaml
import snowflake.connector
from airflow.operators.python import PythonOperator
from cryptography.hazmat.primitives.serialization import (
    load_pem_private_key,
    Encoding,
    PrivateFormat,
    NoEncryption
)


def ingest_s3_to_raw():

    connection = connect_to_snowflake()
    cursor = connection.cursor()

    try:
        cursor.execute("""
            COPY INTO BANKING_DB.RAW.CDC_EVENTS
            FROM @BANKING_DB.RAW.BANKING_BRONZE_STAGE
            FILE_FORMAT = (FORMAT_NAME = 'BANKING_DB.RAW.BANKING_PARQUET_FORMAT')
            MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
        """)

        results = cursor.fetchall()

        for row in results:
            print(row)

    finally:
        cursor.close()
        connection.close()


def get_snowflake_connection_config():

    # Read the dbt profiles file
    with open(
        "/home/airflow/.dbt/profiles.yml",
        "r",
        encoding="utf-8"
    ) as file:
        config = yaml.safe_load(file)

    # Extract Airflow Snowflake configuration
    snowflake_config = config["banking_dbt"]["outputs"]["airflow"]

    # Read encrypted private key
    with open(snowflake_config["private_key_path"], "rb") as key_file:
        private_key_data = key_file.read()

    # Decrypt private key
    private_key = load_pem_private_key(
        private_key_data,
        password=snowflake_config["private_key_passphrase"].encode("utf-8")
    )

    # Convert key to DER-encoded bytes for Snowflake connector
    private_key_bytes = private_key.private_bytes(
        encoding=Encoding.DER,
        format=PrivateFormat.PKCS8,
        encryption_algorithm=NoEncryption()
    )

    return snowflake_config, private_key_bytes

def connect_to_snowflake():

    snowflake_config, private_key = get_snowflake_connection_config()

    connection = snowflake.connector.connect(
        account=snowflake_config["account"],
        user=snowflake_config["user"],
        private_key=private_key,
        warehouse=snowflake_config["warehouse"],
        database=snowflake_config["database"],
        schema=snowflake_config["schema"],
        role=snowflake_config["role"]
    )

    return connection

with DAG(
    dag_id="banking_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["banking", "dbt"],
) as dag:

    start = EmptyOperator(task_id="start")
    run_staging = BashOperator(
        task_id="run_staging",
        bash_command="cd /opt/airflow/banking_dbt && dbt run --target airflow --select stg_cdc_events",
        )
    end = EmptyOperator(task_id="end")
    ingest_raw = PythonOperator(
     task_id="ingest_s3_to_raw",
     python_callable=ingest_s3_to_raw
     )

    start >> ingest_raw  >> run_staging >> end