from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable

from plugins.crypto.coingecko_coin_details import API_KEY_VAR, sync

UTC = timezone.utc

with DAG(
    dag_id="sync_crypto_coingecko_details_dag",
    description="Sync CoinGecko coin details into cryptocurrency_top100 using coingecko_id",
    default_args={
        "owner": "crypto-data",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    schedule="0 * * * *",
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["crypto", "coingecko", "metadata"],
) as dag:

    @task
    def sync_coingecko_details() -> None:
        api_key = Variable.get(API_KEY_VAR, default_var="") if API_KEY_VAR else ""
        return sync(api_key)

    sync_coingecko_details()
