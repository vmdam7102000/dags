from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.python import get_current_context
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from plugins.global_stock.sentiment.evaluator import evaluate_and_store
from plugins.global_stock.sentiment.settings import CONFIG, OPENROUTER_CFG

UTC = timezone.utc

LOG = logging.getLogger(__name__)

with DAG(
    dag_id="daily_sentiment_evaluations_dag",
    description="Evaluate news sentiment with AI",
    default_args={
        "owner": "news-pipeline",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    schedule=CONFIG.get("schedule_interval"),
    start_date=datetime(2025, 12, 1, tzinfo=UTC),
    catchup=True,
    max_active_runs=1,
    tags=["news", "sentiment", "evaluation"],
) as dag:

    @task
    def evaluate() -> dict[str, Any]:
        context = get_current_context()
        logical_date = context["logical_date"]
        configured = Variable.get(
            "stoxx_sentiment_models", default_var=OPENROUTER_CFG["model_name"]
        )
        models = list(dict.fromkeys(m.strip() for m in configured.split(",") if m.strip()))
        if not models:
            raise ValueError("No sentiment models configured")
        raw_tickers = Variable.get(
            "stoxx_sentiment_tickers",
            default_var=Variable.get("stoxx_news_tickers", default_var="", deserialize_json=False),
            deserialize_json=False,
        )
        tickers = sorted({t.strip() for t in raw_tickers.split(",") if t.strip()}) or None
        dag_run = context.get("dag_run")
        collection_run_id = ((dag_run.conf or {}) if dag_run else {}).get("collection_run_id")
        processed = sum(
            evaluate_and_store(logical_date, model, tickers=tickers) for model in models
        )
        LOG.info(
            "Evaluated sentiment for models=%s processed=%s collection_run_id=%s",
            models,
            processed,
            collection_run_id,
        )
        return {"processed": processed, "collection_run_id": collection_run_id}

    evaluate_task = evaluate()
    trigger_aggregation = TriggerDagRunOperator(
        task_id="trigger_daily_aggregation",
        trigger_dag_id="daily_sentiment_aggregation_dag",
        logical_date="{{ logical_date }}",
        reset_dag_run=True,
        wait_for_completion=False,
    )

    evaluate_task >> trigger_aggregation
