from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.python import get_current_context
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.timetables.interval import CronDataIntervalTimetable

from plugins.common.config import load_yaml_config
from plugins.news_intelligence.airflow_bridge import run_news_worker

UTC = timezone.utc

LOG = logging.getLogger(__name__)

CONFIG = load_yaml_config("news_intelligence_configs/marketaux_ingest.yml")["marketaux_ingest"]
ROOT = Path(__file__).resolve().parents[2]
SCHEDULE_TZ = CONFIG.get("timezone", "Europe/Paris")


def _to_utc_datetime(value: Any, *, end_of_day_if_date: bool = False) -> datetime:
    """Convert Pendulum/stdlib datetime or ISO date/timestamp string into UTC datetime."""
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
    if len(text) == 10 and text[4] == "-" and text[7] == "-":
        day = date.fromisoformat(text)
        if end_of_day_if_date:
            day = day + timedelta(days=1)
        return datetime(day.year, day.month, day.day, tzinfo=UTC)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _resolve_ingest_window(
    context: Mapping[str, Any], conf: Mapping[str, Any]
) -> tuple[datetime, datetime]:
    """Resolve the UTC discovery window from dag_run.conf or the Airflow interval."""
    dag_run = context["dag_run"]
    if conf.get("end"):
        window_end = _to_utc_datetime(conf["end"], end_of_day_if_date=True)
    elif getattr(dag_run, "run_type", None) == "manual":
        window_end = _to_utc_datetime(context["logical_date"])
    else:
        ref = context.get("data_interval_end") or context["logical_date"]
        window_end = _to_utc_datetime(ref)

    if conf.get("start"):
        window_start = _to_utc_datetime(conf["start"])
    else:
        lookback_hours = int(conf.get("lookback_hours") or CONFIG.get("default_lookback_hours", 24))
        window_start = window_end - timedelta(hours=lookback_hours)

    if window_start > window_end:
        raise ValueError(f"Invalid Marketaux window: start={window_start} > end={window_end}")
    return window_start, window_end


with DAG(
    dag_id="sync_marketaux_news_intel_dag",
    description=(
        "Discover news from Marketaux API into news_intelligence (title+snippet), "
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
    tags=["news", "news_intelligence", "marketaux", "ingest"],
) as dag:

    @task
    def prepare_run() -> dict[str, Any]:
        context = get_current_context()
        dag_run = context["dag_run"]
        conf = (dag_run.conf or {}) if dag_run else {}
        domain = str(conf.get("domain") or CONFIG.get("default_domain", "global_stock"))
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
            source_provider="marketaux",
            discovery_mode=str(CONFIG.get("default_discovery_mode", "api")),
            window_start=window_start.isoformat(),
            window_end=window_end.isoformat(),
            codes=codes,
        )
        LOG.info("Prepared Marketaux ingest run: %s", result)
        return result

    @task
    def discover_marketaux_articles(prep: dict[str, Any]) -> dict[str, Any]:
        context = get_current_context()
        dag_run = context["dag_run"]
        conf = (dag_run.conf or {}) if dag_run else {}
        api_key = Variable.get(CONFIG["api_key_var"])

        run_cfg = dict(CONFIG)
        for key in (
            "batch_symbols_size",
            "backfill_batch_symbols_size",
            "enable_search_pass",
            "search_batch_entities",
            "backfill_search_batch_entities",
            "search_max_pages",
            "search_max_query_chars",
            "search_max_terms_per_entity",
            "max_pages",
            "min_request_interval_seconds",
            "request_limit",
        ):
            if conf.get(key) is not None:
                run_cfg[key] = conf[key]

        result = run_news_worker(
            "discover",
            postgres_conn_id=CONFIG["postgres_conn_id"],
            worker_python=CONFIG["worker_python"],
            repo_root=ROOT,
            run_id=prep["run_id"],
            config=run_cfg,
            api_key=api_key,
        )
        LOG.info("Discovered Marketaux articles: %s", result)
        return result

    @task
    def finalize_ingestion_run(disc: dict[str, Any]) -> dict[str, Any]:
        result = run_news_worker(
            "finalize_ingest",
            postgres_conn_id=CONFIG["postgres_conn_id"],
            worker_python=CONFIG["worker_python"],
            repo_root=ROOT,
            run_id=disc["run_id"],
        )
        LOG.info("Finalized Marketaux ingestion run: %s", result)
        return result

    prep_task = prepare_run()
    disc_task = discover_marketaux_articles(prep_task)
    final_task = finalize_ingestion_run(disc_task)

    trigger_chat = TriggerDagRunOperator(
        task_id="trigger_evaluate_news_chat",
        trigger_dag_id=CONFIG.get("trigger_chat_dag_id", "evaluate_news_chat_dag"),
        conf={
            "domain": "{{ dag_run.conf.get('domain', 'global_stock') if dag_run and dag_run.conf else 'global_stock' }}",
            "source_provider": "marketaux",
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
            "source_provider": "marketaux",
            "ingestion_run_id": "{{ run_id }}",
        },
        reset_dag_run=False,
        wait_for_completion=False,
    )

    final_task >> [trigger_chat, trigger_decisions]
