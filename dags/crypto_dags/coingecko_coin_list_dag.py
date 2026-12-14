from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable

from plugins.crypto.coingecko_coin_list import API_KEY_VAR, sync

UTC = timezone.utc

with DAG(
    dag_id="sync_crypto_coingecko_ids_dag",
    description="Sync CoinGecko ids into cryptocurrency_top100 by exact lower(symbol) and lower(name) match",
    default_args={
        "owner": "crypto-data",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    schedule="30 5 * * *",
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["crypto", "coingecko", "metadata"],
) as dag:

    @task
    def sync_coingecko_ids() -> None:
        api_key = Variable.get(API_KEY_VAR, default_var="") if API_KEY_VAR else ""
        return sync(api_key)

    sync_coingecko_ids()
