from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pandas as pd
import pyodbc
from google.cloud import bigquery
import os
import pymssql


# BIGQUERY CREDENTIAL
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = "/opt/airflow/credentials/service_account.json"

# PATH DATA
RAW_PATH = "/opt/airflow/data/umkm_raw.parquet"
CLEAN_PATH = "/opt/airflow/data/umkm_clean.parquet"


def get_sqlserver_connection():
    return pymssql.connect(
        server="localhost",
        user="admin",
        password="admin",
        database="master"
    )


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