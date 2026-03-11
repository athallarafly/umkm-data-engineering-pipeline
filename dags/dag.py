from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pandas as pd
import pyodbc
from google.cloud import bigquery
import os
# import pymssql


# BIGQUERY CREDENTIAL
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = "/opt/airflow/credentials/service_account.json"

# PATH DATA
RAW_PATH = "/opt/airflow/data/umkm_raw.parquet"
CLEAN_PATH = "/opt/airflow/data/umkm_clean.parquet"


def get_sqlserver_connection():
    # return pymssql.connect(
    #     server="localhost",
    #     user="admin",
    #     password="admin",
    #     database="master"
    # )

    conn = pyodbc.connect(
        "DRIVER={ODBC Driver 17 for SQL Server};"
        "SERVER=host.docker.internal;"
        "DATABASE=master;"
        "UID=admin;"
        "PWD=admin"
    )

    return conn


def extract_umkm_data():

    conn = get_sqlserver_connection()

    query = "SELECT * FROM umkm_data_raw"

    df = pd.read_sql(query, conn)

    df.to_parquet(RAW_PATH)

    conn.close

def transform_umkm_data():

    df = pd.read_parquet(RAW_PATH)

    df = df.drop_duplicates()

    df.to_parquet(CLEAN_PATH)


def load_umkm_bigquery():

    df = pd.read_parquet(CLEAN_PATH)

    client = bigquery.Client()

    table_id = "p0-buddy-session.dwh.umkm_data"

    job_config = bigquery.LoadJobConfig(
        write_disposition ="WRITE_TRUNCATE"
    ) 

    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)

    job.result()

    print("Load selesai ke BigQuery")

# DEFAULT DAG CONFIG
default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="etl_umkm",
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["etl", "transform", "load_bigquery"]
)as dag:
    
    extract_umkm_task = PythonOperator(
        task_id="extract_umkm_data",
        python_callable=extract_umkm_data
    )

    transform_umkm_task = PythonOperator(
        task_id="transform_umkm_data",
        python_callable=transform_umkm_data
    )

    load_umkm_task = PythonOperator(
        task_id="load_umkm_bigquery",
        python_callable=load_umkm_bigquery
    )

    extract_umkm_task >> transform_umkm_task >> load_umkm_task