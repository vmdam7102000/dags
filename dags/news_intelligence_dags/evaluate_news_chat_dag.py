from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.python import get_current_context

from plugins.common.config import load_yaml_config
from plugins.news_intelligence.airflow_bridge import run_news_worker

UTC = timezone.utc

LOG = logging.getLogger(__name__)

CONFIG = load_yaml_config("news_intelligence_configs/chat_scoring.yml")["chat_scoring"]
ROOT = Path(__file__).resolve().parents[2]


def _should_run_model(model_key: str, conf: Mapping[str, Any]) -> tuple[bool, str]:
    selected_models = conf.get("models")
    if selected_models and model_key not in set(selected_models):
        return False, "model_filter"
    requested_source = str(conf.get("source_provider") or "gdelt").strip().lower()
    model_source = str(CONFIG["models"][model_key].get("source_provider") or "gdelt").strip().lower()
    if requested_source != "all" and requested_source != model_source:
        return False, "source_provider_filter"
    return True, ""


def _run_chat_model(model_key: str) -> dict[str, Any]:
    context = get_current_context()
    dag_run = context["dag_run"]
    conf = (dag_run.conf or {}) if dag_run else {}
    should_run, reason = _should_run_model(model_key, conf)
    if not should_run:
        return {"model_key": model_key, "skipped": True, "reason": reason}
    domain = str(conf.get("domain") or CONFIG.get("default_domain", "global_stock"))
    codes = conf.get("codes") or None
    max_workers = conf.get("max_workers")
    max_per_day = conf.get("max_per_entity_per_day")
    api_key = Variable.get(CONFIG["api"]["api_key_var"])
    result = run_news_worker(
        "score_chat",
        postgres_conn_id=CONFIG["postgres_conn_id"],
        worker_python=CONFIG["worker_python"],
        repo_root=ROOT,
        config=CONFIG,
        model_key=model_key,
        domain=domain,
        codes=codes,
        api_key=api_key,
        max_workers=int(max_workers) if max_workers is not None else None,
        published_start=conf.get("published_start"),
        published_end=conf.get("published_end"),
        max_per_entity_per_day=int(max_per_day) if max_per_day is not None else None,
    )
    LOG.info("Chat sentiment scoring result (%s): %s", model_key, result)
    return result


with DAG(
    dag_id="evaluate_news_chat_dag",
    description=(
        "Score news_intelligence articles via OpenRouter Chat Completions "
        "(google/gemini-3.1-flash-lite & openai/gpt-5-nano)"
    ),
    default_args={
        "owner": "news-pipeline",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    schedule=CONFIG.get("schedule"),
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["news", "news_intelligence", "sentiment", "chat", "openrouter"],
) as dag:

    @task
    def score_gdelt_gemini() -> dict[str, Any]:
        return _run_chat_model("gdelt_gemini")

    @task
    def score_gdelt_gpt() -> dict[str, Any]:
        return _run_chat_model("gdelt_gpt")

    @task
    def score_marketaux_gemini() -> dict[str, Any]:
        return _run_chat_model("marketaux_gemini")

    @task
    def score_marketaux_gpt() -> dict[str, Any]:
        return _run_chat_model("marketaux_gpt")

    score_gdelt_gemini()
    score_gdelt_gpt()
    score_marketaux_gemini()
    score_marketaux_gpt()
