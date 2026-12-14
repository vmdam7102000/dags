"""Manual reclassification of retained news without pretending CSE can backfill history."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

from plugins.common.config import load_yaml_config
from plugins.crypto_news.import_legacy import import_legacy
from plugins.crypto_news.pipeline import (
    aggregate_coin,
    classify_pending,
    load_universe,
    lock_coin,
    queue_reclassification,
    report_coin,
    restrict_universe,
    unlock_coin,
    validate_versions,
)

UTC = timezone.utc

CONFIG = load_yaml_config("crypto_configs/news_sentiment.yml")["crypto_news"]


def _connection():
    return PostgresHook(postgres_conn_id=CONFIG["postgres_conn_id"]).get_conn()


def _window_end() -> datetime:
    """Use the latest complete 02:00 UTC boundary unless explicitly pinned."""
    context = get_current_context()
    conf = dict(context["dag_run"].conf or {})
    now = datetime.now(UTC)
    if conf.get("window_end"):
        end = datetime.fromisoformat(str(conf["window_end"]).replace("Z", "+00:00"))
        if end.tzinfo is None:
            raise ValueError("window_end must include a UTC offset")
        end = end.astimezone(UTC)
    else:
        end = now.replace(hour=2, minute=0, second=0, microsecond=0)
        if end > now:
            end -= timedelta(days=1)
    if end.hour != 2 or end.minute or end.second or end.microsecond or end > now:
        raise ValueError("window_end must be a completed 02:00 UTC boundary")
    if end < now - timedelta(days=90):
        raise ValueError("window_end is outside the 90-day retention window")
    return end


with DAG(
    dag_id="crypto_news_reclassify",
    schedule=None,
    start_date=datetime(2026, 9, 19, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={"owner": "crypto-data", "retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["crypto", "news", "backfill"],
) as dag:

    @task
    def maybe_import_legacy(dag_run=None) -> dict:
        conf = dict(dag_run.conf or {}) if dag_run else {}
        if conf.get("mode", "reclassify") != "legacy_import":
            return {"mode": "reclassify"}
        source_id = conf.get("source_conn_id")
        if not source_id or source_id == CONFIG["postgres_conn_id"]:
            raise ValueError("Set a distinct source_conn_id for read-only legacy import")
        source = PostgresHook(postgres_conn_id=source_id).get_conn()
        target = _connection()
        try:
            return import_legacy(source, target)
        finally:
            source.close()
            target.close()

    @task
    def roster(import_result: dict) -> list[dict]:
        if import_result.get("mode") == "legacy_import" or "articles" in import_result:
            return []
        conn = _connection()
        try:
            validate_versions(conn, CONFIG)
            all_coins = load_universe(conn, datetime.now(UTC))
            conf = dict(get_current_context()["dag_run"].conf or {})
            return restrict_universe(all_coins, conf.get("symbols"))
        finally:
            conn.close()

    @task
    def reclassify(coin: dict) -> dict:
        conn = _connection()
        key = None
        try:
            key = lock_coin(conn, coin["symbol"], CONFIG["classifier_version"])
            queue_reclassification(conn, coin["symbol"], coin["name"], CONFIG)
            classify_pending(
                conn,
                coin["symbol"],
                CONFIG,
                Variable.get(CONFIG["openrouter_api_key_var"], default_var=""),
                datetime.now(UTC),
            )
            return coin
        finally:
            if key is not None:
                unlock_coin(conn, key)
            conn.close()

    @task
    def publish(coin: dict) -> None:
        conn = _connection()
        try:
            # Recompute the most recent complete calendar window; do not invent
            # historical Google results or use Coinfox's misleading --cob-dt.
            end = _window_end()
            aggregate_coin(conn, coin["symbol"], CONFIG, end)
            report_coin(
                conn,
                coin["symbol"],
                CONFIG,
                end,
                Variable.get(CONFIG["openrouter_api_key_var"], default_var=""),
            )
        finally:
            conn.close()

    publish.expand(coin=reclassify.expand(coin=roster(maybe_import_legacy())))
