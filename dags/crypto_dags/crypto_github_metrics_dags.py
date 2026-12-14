from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable

from plugins.crypto.github_metrics import API_KEY_VAR, GITHUB_API_KEY_VAR, sync

UTC = timezone.utc

with DAG(
    dag_id="sync_crypto_github_metrics_dag",
    description="Sync GitHub repo URLs from CoinMarketCap and refresh GitHub repo metrics into cryptocurrency_github_metrics_daily",
    default_args={
        "owner": "crypto-data",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    schedule="15 5 * * *",
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["crypto", "cmc", "github", "metadata"],
) as dag:

    @task
    def sync_github_metrics() -> None:
        api_key = Variable.get(API_KEY_VAR, default_var="") if API_KEY_VAR else ""
        github_api_key = (
            Variable.get(GITHUB_API_KEY_VAR, default_var="") if GITHUB_API_KEY_VAR else ""
        )
        return sync(api_key, github_api_key)

    sync_github_metrics()
