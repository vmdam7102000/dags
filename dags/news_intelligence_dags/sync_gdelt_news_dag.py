from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.decorators import task
from airflow.operators.python import get_current_context
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.timetables.interval import CronDataIntervalTimetable

from plugins.common.config import load_yaml_config
from plugins.news_intelligence.airflow_bridge import run_news_worker

UTC = timezone.utc

LOG = logging.getLogger(__name__)

CONFIG = load_yaml_config("news_intelligence_configs/gdelt_ingest.yml")["gdelt_ingest"]
ROOT = Path(__file__).resolve().parents[2]
SCHEDULE_TZ = CONFIG.get("timezone", "Europe/Paris")


def _to_utc_datetime(value: Any) -> datetime:
    """Convert Pendulum/stdlib datetime or ISO string into a plain UTC stdlib datetime."""
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return datetime(
                value.year,
                value.month,
                value.day,
                value.hour,
                value.minute,
                value.second,
                value.microsecond,
                tzinfo=UTC,
            )
        return datetime.fromtimestamp(value.timestamp(), tz=UTC)
    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _resolve_ingest_window(
    context: Mapping[str, Any], conf: Mapping[str, Any]
) -> tuple[datetime, datetime]:
    dag_run = context["dag_run"]
    if conf.get("end"):
        window_end = _to_utc_datetime(conf["end"])
    elif getattr(dag_run, "run_type", None) == "manual":
        window_end = _to_utc_datetime(context["logical_date"])
    else:
        ref = context.get("data_interval_end") or context["logical_date"]
        window_end = _to_utc_datetime(ref)

    if conf.get("start"):
        window_start = _to_utc_datetime(conf["start"])
    else:
        lookback_hours = int(conf.get("lookback_hours") or CONFIG.get("default_lookback_hours", 14))
        window_start = window_end - timedelta(hours=lookback_hours)

    if window_start > window_end:
        raise ValueError(f"Invalid GDELT window: start={window_start} > end={window_end}")
    return window_start, window_end


with DAG(
    dag_id="sync_gdelt_news_dag",
    description=(
        "Discover news from GDELT (gkg_bulk / doc_batched), fetch full-text articles, "
        "record coverage in news_intelligence.ingestion_runs, and trigger 4-model scorers"
    ),
    default_args={
        "owner": "news-pipeline",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    schedule=CronDataIntervalTimetable(CONFIG["schedule"], timezone=SCHEDULE_TZ),
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["news", "news_intelligence", "gdelt", "ingest"],
) as dag:

    @task
    def prepare_run() -> dict[str, Any]:
        context = get_current_context()
        dag_run = context["dag_run"]
        conf = (dag_run.conf or {}) if dag_run else {}
        domain = str(conf.get("domain") or CONFIG.get("default_domain", "global_stock"))
        discovery_mode = str(
            conf.get("discovery_mode") or CONFIG.get("default_discovery_mode", "gkg_bulk")
        )
        window_start, window_end = _resolve_ingest_window(context, conf)
        codes = conf.get("codes") or None
        result = run_news_worker(
            "prepare_ingest",
            postgres_conn_id=CONFIG["postgres_conn_id"],
            worker_python=CONFIG["worker_python"],
            repo_root=ROOT,
            run_id=dag_run.run_id,
            dag_id=context["dag"].dag_id,
            domain=domain,
            source_provider="gdelt",
            discovery_mode=discovery_mode,
            window_start=window_start.isoformat(),
            window_end=window_end.isoformat(),
            codes=codes,
        )
        LOG.info("Prepared GDELT ingest run: %s", result)
        return result

    @task
    def discover_articles(prep: dict[str, Any]) -> dict[str, Any]:
        result = run_news_worker(
            "discover",
            postgres_conn_id=CONFIG["postgres_conn_id"],
            worker_python=CONFIG["worker_python"],
            repo_root=ROOT,
            run_id=prep["run_id"],
            config=CONFIG,
        )
        LOG.info("Discovered GDELT articles: %s", result)
        return result

    @task
    def fetch_article_bodies(disc: dict[str, Any]) -> dict[str, Any]:
        result = run_news_worker(
            "fetch",
            postgres_conn_id=CONFIG["postgres_conn_id"],
            worker_python=CONFIG["worker_python"],
            repo_root=ROOT,
            run_id=disc["run_id"],
            config=CONFIG,
        )
        LOG.info("Fetched GDELT article bodies: %s", result)
        return result

    @task
    def finalize_ingestion_run(fetched: dict[str, Any]) -> dict[str, Any]:
        result = run_news_worker(
            "finalize_ingest",
            postgres_conn_id=CONFIG["postgres_conn_id"],
            worker_python=CONFIG["worker_python"],
            repo_root=ROOT,
            run_id=fetched["run_id"],
        )
        LOG.info("Finalized GDELT ingestion run: %s", result)
        return result

    prep_task = prepare_run()
    disc_task = discover_articles(prep_task)
    fetch_task = fetch_article_bodies(disc_task)
    final_task = finalize_ingestion_run(fetch_task)

    trigger_chat = TriggerDagRunOperator(
        task_id="trigger_evaluate_news_chat",
        trigger_dag_id=CONFIG.get("trigger_chat_dag_id", "evaluate_news_chat_dag"),
        conf={
            "domain": "{{ dag_run.conf.get('domain', 'global_stock') if dag_run and dag_run.conf else 'global_stock' }}",
            "ingestion_run_id": "{{ run_id }}",
        },
        reset_dag_run=False,
        wait_for_completion=False,
    )

    trigger_decisions = TriggerDagRunOperator(
        task_id="trigger_evaluate_news_decisions",
        trigger_dag_id=CONFIG.get("trigger_decisions_dag_id", "evaluate_news_decisions_dag"),
        conf={
            "domain": "{{ dag_run.conf.get('domain', 'global_stock') if dag_run and dag_run.conf else 'global_stock' }}",
            "ingestion_run_id": "{{ run_id }}",
        },
        reset_dag_run=False,
        wait_for_completion=False,
    )

    final_task >> [trigger_chat, trigger_decisions]
