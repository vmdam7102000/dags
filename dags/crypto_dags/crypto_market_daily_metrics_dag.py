from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable

from plugins.crypto.market_daily_metrics import API_KEY_VAR, sync

UTC = timezone.utc

with DAG(
    dag_id="sync_crypto_market_daily_matrics_dag",
    description="Sync CoinGecko market metrics into cryptocurrency_market_metrics_daily",
    default_args={
        "owner": "crypto-data",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    schedule="10 6 * * *",
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["crypto", "coingecko", "metrics"],
) as dag:

    @task
    def sync_market_metrics() -> None:
        api_key = Variable.get(API_KEY_VAR, default_var="") if API_KEY_VAR else ""
        return sync(api_key)

    sync_market_metrics()
