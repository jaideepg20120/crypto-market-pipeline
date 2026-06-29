from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

import sys
sys.path.append("/usr/local/airflow/include")

from coingecko_api import extract_crypto_prices, load_crypto_prices_to_snowflake


with DAG(
    dag_id="crypto_coingecko_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["crypto", "api", "coingecko"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract_crypto_prices",
        python_callable=extract_crypto_prices,
    )

    load_task = PythonOperator(
        task_id="load_crypto_prices_to_snowflake",
        python_callable=load_crypto_prices_to_snowflake,
    )

    extract_task >> load_task