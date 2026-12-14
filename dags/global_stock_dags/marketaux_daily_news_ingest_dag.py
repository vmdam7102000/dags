from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.python import get_current_context
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from plugins.common.batching import chunked
from plugins.global_stock.marketaux.repository import load_companies, record_run_summary
from plugins.global_stock.marketaux.service import sync_batch
from plugins.global_stock.marketaux.settings import API_CFG, CHUNK_SIZE, SCHEDULE

UTC = timezone.utc

with DAG(
    dag_id="sync_marketaux_news_dag",
    description="Collect Marketaux news in Postgres",
    default_args={
        "owner": "news-pipeline",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    schedule=SCHEDULE,
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["news", "marketaux", "global_stock"],
) as dag:

    @task
    def get_companies() -> list[dict[str, Any]]:
        return load_companies(
            Variable.get("stoxx_news_tickers", default_var="", deserialize_json=False)
        )

    @task
    def chunk_companies(companies: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
        return chunked(companies, CHUNK_SIZE)

    @task
    def sync_company_batch(companies: list[dict[str, Any]]) -> dict[str, Any]:
        api_key = Variable.get(API_CFG["api_key_var"], default_var="")
        return sync_batch(companies, get_current_context()["logical_date"], api_key)

    @task
    def record_collection_run(batch_results: list[dict[str, Any]]) -> dict[str, Any]:
        return record_run_summary(batch_results, get_current_context())

    companies = get_companies()
    company_batches = chunk_companies(companies)
    sync_tasks = sync_company_batch.expand(companies=company_batches)
    record_run = record_collection_run(sync_tasks)

    trigger_evaluations = TriggerDagRunOperator(
        task_id="trigger_daily_sentiment_evaluations",
        trigger_dag_id="daily_sentiment_evaluations_dag",
        logical_date="{{ logical_date }}",
        conf={"collection_run_id": "{{ run_id }}"},
        reset_dag_run=True,
        wait_for_completion=False,
    )

    record_run >> trigger_evaluations
