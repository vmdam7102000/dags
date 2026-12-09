"""Factory for the seven scheduled crypto OHLCV aggregation DAGs (15m through 7d)."""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Dict, Optional

from airflow import DAG
from airflow.decorators import task
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

from plugins.utils.config_loader import load_yaml_config
from plugins.utils.ohlcv_aggregate import (
    aggregate_ohlcv_window,
    aggregation_window,
    parse_conf_dt,
    parse_conf_symbols,
)

TIMEFRAME_DEFAULTS = (
    # (timeframe, default_schedule, default_lookback_days, default_batch_days, default_bucket_minutes, timeout_minutes)
    ("15m", "5/15 * * * *", 3, 3, 15, 30),
    ("1h", "6 * * * *", 7, 7, 60, 30),
    ("2h", "7 0-23/2 * * *", 14, 14, 120, 30),
    ("4h", "8 0-23/4 * * *", 14, 14, 240, 30),
    ("8h", "9 0-23/8 * * *", 30, 30, 480, 30),
    ("1d", "10 0 * * *", 90, 30, 1440, 60),
    ("7d", "30 0 * * 4", 365, 90, 10080, 60),
)


def make_aggregate_ohlcv_dag(
    timeframe: str,
    *,
    default_schedule: str,
    default_lookback_days: int,
    default_batch_days: Optional[int],
    default_bucket_minutes: int,
    default_timeout_minutes: int = 30,
) -> DAG:
    section = f"ohlcv_{timeframe}"
    config = load_yaml_config(f"crypto_configs/{section}.yml")[section]
    db_cfg = config["db"]
    lookback_days = int(db_cfg.get("lookback_days", default_lookback_days))
    batch_days = max(1, int(db_cfg.get("batch_days", default_batch_days or lookback_days)))
    conflict_keys = db_cfg.get("conflict_keys", ["symbol", "exchange", "timestamp"])
    source_table = db_cfg["source_table"]
    target_table = db_cfg["target_table"]
    bucket_ms = int(db_cfg.get("bucket_minutes", default_bucket_minutes)) * 60 * 1000
    schedule = config.get("schedule", default_schedule)
    timeout_minutes = int(config.get("execution_timeout_minutes", default_timeout_minutes))
    dag_id = f"aggregate_crypto_ohlcv_{timeframe}_dag"
    logger = logging.getLogger(dag_id)

    with DAG(
        dag_id=dag_id,
        description=f"Aggregate 3m OHLCV candles into {timeframe} timeframe",
        default_args={
            "owner": "crypto-data",
            "depends_on_past": False,
            "retries": 2,
            "retry_delay": timedelta(minutes=5),
            "execution_timeout": timedelta(minutes=timeout_minutes),
        },
        schedule_interval=schedule,
        start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
        catchup=False,
        max_active_runs=1,
        tags=["crypto", "ohlcv", "aggregation"],
    ) as dag:

        @task
        def aggregate() -> Dict[str, int]:
            context = get_current_context()
            dag_run = context.get("dag_run")
            conf = dict(dag_run.conf or {}) if dag_run and dag_run.conf else {}

            conf_since = parse_conf_dt(conf.get("since"), field_name="since")
            conf_until = parse_conf_dt(
                conf.get("until") if conf.get("until") not in (None, "") else conf.get("end"),
                field_name="until",
            )
            conf_symbols = parse_conf_symbols(conf.get("symbols"))

            start_ts_ms, end_ts_ms = aggregation_window(
                context,
                bucket_ms=bucket_ms,
                lookback_days=lookback_days,
                since=conf_since,
                until=conf_until,
            )
            if end_ts_ms <= start_ts_ms:
                logger.info("No complete closed bucket in the requested window")
                return {"inserted": 0}

            batch_ms = max(1, batch_days * 86_400_000 // bucket_ms) * bucket_ms
            total_inserted = 0

            if conf_symbols:
                logger.info("Applying symbol filter for aggregation: %s", conf_symbols)

            hook = PostgresHook(postgres_conn_id=db_cfg["postgres_conn_id"])
            conn = hook.get_conn()
            try:
                window_start = start_ts_ms
                while window_start < end_ts_ms:
                    window_end = min(window_start + batch_ms, end_ts_ms)
                    inserted = aggregate_ohlcv_window(
                        conn,
                        source_table=source_table,
                        target_table=target_table,
                        bucket_ms=bucket_ms,
                        start_ts_ms=window_start,
                        end_ts_ms=window_end,
                        conflict_keys=conflict_keys,
                        symbols=conf_symbols,
                    )
                    total_inserted += inserted
                    logger.info(
                        "Aggregated %s rows for window %s - %s",
                        inserted,
                        datetime.fromtimestamp(window_start / 1000, tz=timezone.utc),
                        datetime.fromtimestamp(window_end / 1000, tz=timezone.utc),
                    )
                    window_start = window_end

                logger.info(
                    "Total aggregated rows: %s for range %s - %s",
                    total_inserted,
                    datetime.fromtimestamp(start_ts_ms / 1000, tz=timezone.utc),
                    datetime.fromtimestamp(end_ts_ms / 1000, tz=timezone.utc),
                )
                return {"inserted": total_inserted}
            finally:
                conn.close()

        aggregate()
    return dag


for (
    _tf,
    _default_schedule,
    _default_lookback,
    _default_batch,
    _default_bucket_minutes,
    _default_timeout,
) in TIMEFRAME_DEFAULTS:
    _dag = make_aggregate_ohlcv_dag(
        _tf,
        default_schedule=_default_schedule,
        default_lookback_days=_default_lookback,
        default_batch_days=_default_batch,
        default_bucket_minutes=_default_bucket_minutes,
        default_timeout_minutes=_default_timeout,
    )
    globals()[_dag.dag_id] = _dag
