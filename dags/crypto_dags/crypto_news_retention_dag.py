"""90-day crypto news retention, initially paused for shadow deployment."""

from __future__ import annotations

from datetime import datetime, timezone

from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook

from plugins.common.config import load_yaml_config
from plugins.crypto_news.pipeline import apply_retention

UTC = timezone.utc

CONFIG = load_yaml_config("crypto_configs/news_sentiment.yml")["crypto_news"]

with DAG(
    dag_id="crypto_news_retention",
    schedule="30 3 * * *",
    start_date=datetime(2026, 9, 19, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={"owner": "crypto-data", "retries": 0},
    tags=["crypto", "news", "retention"],
) as dag:

    @task
    def purge() -> dict:
        conn = PostgresHook(postgres_conn_id=CONFIG["postgres_conn_id"]).get_conn()
        try:
            return apply_retention(conn, int(CONFIG["retention_days"]))
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    purge()
