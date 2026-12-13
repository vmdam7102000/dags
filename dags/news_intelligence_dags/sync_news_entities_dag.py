# dags/news_intelligence_dags/sync_news_entities_dag.py
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict

from airflow import DAG
from airflow.decorators import task
from airflow.timetables.interval import CronDataIntervalTimetable

from plugins.news_intelligence.airflow_bridge import run_news_worker
from plugins.utils.config_loader import load_yaml_config

CONFIG = load_yaml_config("news_intelligence_configs/entities.yml")["news_entities"]
ROOT = Path(__file__).resolve().parents[2]
SCHEDULE_TZ = CONFIG.get("timezone", "Europe/Paris")


with DAG(
    dag_id="sync_news_entities_dag",
    description=(
        "Sync multi-domain news entities (STOXX600 global_stock, raw_crypto_data crypto, "
        "electricity) into news_intelligence.entities"
    ),
    default_args={
        "owner": "news-pipeline",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    schedule=CronDataIntervalTimetable(CONFIG["schedule"], timezone=SCHEDULE_TZ),
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["news", "news_intelligence", "entities", "global_stock", "crypto", "electricity"],
) as dag:

    @task
    def sync_entities() -> Dict[str, Any]:
        result = run_news_worker(
            "sync_entities",
            postgres_conn_id=CONFIG["postgres_conn_id"],
            worker_python=CONFIG["worker_python"],
            repo_root=ROOT,
            config=CONFIG,
        )
        logging.info("Synced news_intelligence.entities: %s", result)
        return result

    sync_entities()
