from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.decorators import task
from airflow.operators.python import get_current_context

from plugins.common.config import load_yaml_config
from plugins.global_stock.sentiment.aggregator import aggregate_daily_sentiment

UTC = timezone.utc

LOG = logging.getLogger(__name__)

CONFIG = load_yaml_config("global_stock_configs/sentiment_aggregation.yml")["sentiment_aggregation"]


with DAG(
    dag_id="daily_sentiment_aggregation_dag",
    description="Aggregate daily sentiment after evaluations",
    default_args={
        "owner": "news-pipeline",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    schedule=CONFIG.get("schedule_interval"),
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["news", "sentiment", "aggregation"],
) as dag:

    @task
    def aggregate() -> dict:
        context = get_current_context()
        logical_date = context["logical_date"]
        affected = aggregate_daily_sentiment(CONFIG, logical_date)
        LOG.info("Aggregated sentiment rows affected: %s", affected)
        return {"rows": affected}

    aggregate()
