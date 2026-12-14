"""Independent CCXT data-presence monitors; paused until rollout checks pass."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

from plugins.common.config import load_yaml_config
from plugins.data_alerts.ccxt import Dataset, MonitorConfig, run_monitor
from plugins.data_alerts.telegram import TelegramSender

UTC = timezone.utc

CONFIG = load_yaml_config("crypto_configs/ohlcv_alerts.yml")["ohlcv_alerts"]
INGEST = load_yaml_config("crypto_configs/ccxt_ohlcv_3m.yml")["ccxt_ohlcv_3m"]
RAW = Dataset("3m", INGEST["db"]["target_table"], 180_000, CONFIG["raw_grace_minutes"])
AGGREGATES = []
for timeframe in CONFIG["aggregate_timeframes"]:
    db = load_yaml_config(f"crypto_configs/ohlcv_{timeframe}.yml")[f"ohlcv_{timeframe}"]["db"]
    if (
        db["postgres_conn_id"] != INGEST["db"]["postgres_conn_id"]
        or db["source_table"] != RAW.table
    ):
        raise ValueError(
            "Monitored aggregates must use the configured raw OHLCV database and table"
        )
    AGGREGATES.append(
        Dataset(
            timeframe,
            db["target_table"],
            int(db["bucket_minutes"]) * 60_000,
            CONFIG["aggregate_grace_minutes"],
        )
    )


RECENT_CHECK_ID = "ccxt_ohlcv_recent"
HISTORY_CHECK_ID = "ccxt_ohlcv"


def make_monitor(
    dag_id,
    schedule,
    datasets,
    *,
    monitor_config: MonitorConfig,
):
    with DAG(
        dag_id=dag_id,
        schedule=schedule,
        start_date=datetime(2026, 11, 1, tzinfo=UTC),
        catchup=False,
        max_active_runs=1,
        is_paused_upon_creation=True,
        default_args={
            "owner": "crypto-data",
            "retries": 1,
            "retry_delay": timedelta(minutes=5),
            "execution_timeout": timedelta(minutes=CONFIG["execution_timeout_minutes"]),
        },
        tags=["crypto", "monitoring", "telegram", "ohlcv"],
    ) as dag:

        @task
        def check_and_notify():
            context = get_current_context()
            conf = dict(context["dag_run"].conf or {})
            dry_run = conf.get("dry_run", False)
            if not isinstance(dry_run, bool):
                raise ValueError("dag_run.conf.dry_run must be a JSON boolean")
            sender = None

            def send(text):
                nonlocal sender
                if sender is None:
                    cfg = CONFIG["telegram"]
                    sender = TelegramSender(
                        Variable.get(cfg["bot_token_variable"]),
                        Variable.get(cfg["chat_id_variable"]),
                        timeout=cfg["timeout_seconds"],
                        attempts=cfg["attempts"],
                    )
                sender.send(text)

            conn = PostgresHook(postgres_conn_id=INGEST["db"]["postgres_conn_id"]).get_conn()
            try:
                return run_monitor(
                    conn,
                    ingest_config=INGEST,
                    datasets=datasets,
                    run_id=context["run_id"],
                    dry_run=dry_run,
                    send=send,
                    log_url=context["task_instance"].log_url,
                    config=monitor_config,
                )
            finally:
                if sender is not None:
                    sender.close()
                conn.close()

        check_and_notify()
    return dag


def _base_config(
    *,
    check_id: str,
    lookback_days: int | None,
    reminder_cooldown_hours: float,
    title: str,
) -> MonitorConfig:
    return MonitorConfig(
        check_id=check_id,
        lookback_days=lookback_days,
        batch_size=int(CONFIG["batch_size"]),
        query_timeout_seconds=int(CONFIG["query_timeout_seconds"]),
        sample_limit=int(CONFIG["gap_sample_limit"]),
        display_timezone=str(CONFIG["display_timezone"]),
        max_chars=int(CONFIG["telegram"]["max_message_chars"]),
        reminder_cooldown_hours=float(reminder_cooldown_hours),
        max_messages=CONFIG["telegram"].get("max_messages_per_run"),
        inter_message_delay_seconds=float(
            CONFIG["telegram"].get("inter_message_delay_seconds", 0.0)
        ),
        title=title,
    )


RECENT_LOOKBACK_DAYS = int(CONFIG["raw_recent_lookback_days"])

monitor_ccxt_ohlcv_3m_dag = make_monitor(
    "monitor_ccxt_ohlcv_3m_dag",
    CONFIG.get("raw_recent_schedule", CONFIG["raw_schedule"]),
    [RAW],
    monitor_config=_base_config(
        check_id=RECENT_CHECK_ID,
        lookback_days=RECENT_LOOKBACK_DAYS,
        reminder_cooldown_hours=float(CONFIG["raw_recent_reminder_cooldown_hours"]),
        title=f"CCXT 3m ({RECENT_LOOKBACK_DAYS} ngày gần nhất) — kiểm tra dữ liệu",
    ),
)
monitor_ccxt_ohlcv_3m_history_dag = make_monitor(
    "monitor_ccxt_ohlcv_3m_history_dag",
    CONFIG["raw_history_schedule"],
    [RAW],
    monitor_config=_base_config(
        check_id=HISTORY_CHECK_ID,
        lookback_days=None,
        reminder_cooldown_hours=float(CONFIG["raw_history_reminder_cooldown_hours"]),
        title="CCXT 3m (toàn bộ lịch sử) — kiểm tra dữ liệu",
    ),
)
monitor_ccxt_ohlcv_aggregates_dag = make_monitor(
    "monitor_ccxt_ohlcv_aggregates_dag",
    CONFIG["aggregate_schedule"],
    AGGREGATES,
    monitor_config=_base_config(
        check_id=HISTORY_CHECK_ID,
        lookback_days=None,
        reminder_cooldown_hours=float(CONFIG["aggregate_reminder_cooldown_hours"]),
        title="CCXT Aggregates — kiểm tra dữ liệu",
    ),
)
