# dags/global_stock_dags/sync_stoxx600_fx_benchmark_dag.py
from __future__ import annotations

import logging
import math
import time
import urllib.parse
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Mapping, Tuple
from zoneinfo import ZoneInfo

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.timetables.interval import CronDataIntervalTimetable

from plugins.utils.api_utils import request_json
from plugins.utils.config_loader import load_yaml_config
from plugins.utils.db_utils import insert_dynamic_records

CONFIG = load_yaml_config("global_stock_configs/stoxx600_fx_benchmark.yml")[
    "stoxx600_fx_benchmark"
]
API_CFG = CONFIG["api"]
FX_CFG = CONFIG["fx"]
BENCHMARK_CFG = CONFIG["benchmark"]
DB_CFG = CONFIG["db"]
SCHEDULE_TZ = CONFIG.get("timezone", "Europe/Paris")


def _resolve_date_window(context: Mapping[str, Any]) -> Tuple[str, str]:
    """Resolve an inclusive [start, end] ISO date window for scheduled or manual runs."""
    dag_run = context["dag_run"]
    conf = (dag_run.conf or {}) if dag_run else {}
    if getattr(dag_run, "run_type", None) == "manual":
        reference_dt = context["logical_date"]
    else:
        reference_dt = context.get("data_interval_end") or context["logical_date"]
    reference_day = reference_dt.astimezone(ZoneInfo(SCHEDULE_TZ)).date()

    lookback_days = int(API_CFG.get("lookback_days", 7))
    end_day = date.fromisoformat(str(conf["end"])) if conf.get("end") else reference_day
    start_day = (
        date.fromisoformat(str(conf["start"]))
        if conf.get("start")
        else end_day - timedelta(days=lookback_days)
    )
    if start_day > end_day:
        raise ValueError(f"Invalid date window: start={start_day} > end={end_day}")
    return start_day.isoformat(), end_day.isoformat()


def _fetch_eodhd_series(
    symbol: str,
    start_date: str,
    end_date: str,
    api_key: str,
) -> List[Dict[str, Any]]:
    """Fetch daily EOD records from EODHD using shared api_utils retry & redaction."""
    url = API_CFG["url"].format(ticker=urllib.parse.quote(symbol, safe="."))
    params: Dict[str, Any] = {
        API_CFG.get("from_param", "from"): start_date,
        API_CFG.get("to_param", "to"): end_date,
        "period": "d",
        "fmt": API_CFG.get("fmt", "json"),
    }
    if api_key:
        params["api_token"] = api_key

    payload = request_json(
        url,
        params=params,
        timeout=API_CFG.get("timeout", 30),
        retries=int(API_CFG.get("retries", 3)),
        backoff=float(API_CFG.get("backoff", 1.5)),
        fatal_statuses=(401, 403),
    )
    if payload is None:
        raise RuntimeError(f"EODHD request failed for {symbol}")
    if isinstance(payload, dict) and payload.get("message") and payload.get("code"):
        raise RuntimeError(f"EODHD error for {symbol}: {payload.get('message')}")
    if not isinstance(payload, list):
        raise ValueError(f"Unexpected EODHD payload format for {symbol}: {type(payload)}")

    records = [row for row in payload if isinstance(row, dict)]
    if not records:
        raise RuntimeError(
            f"EODHD returned no EOD records for {symbol} [{start_date}..{end_date}]"
        )
    return records


def _set_session_utc(conn) -> None:
    with conn.cursor() as cursor:
        cursor.execute("SET TIME ZONE 'UTC'")


with DAG(
    dag_id="sync_stoxx600_fx_benchmark_dag",
    description=(
        "Sync daily EOD EUR FX rates and STOXX600 benchmark (LYYA.XETRA) "
        "from EODHD API to Postgres"
    ),
    default_args={
        "owner": "global-stock-data",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    schedule=CronDataIntervalTimetable(CONFIG["schedule"], timezone=SCHEDULE_TZ),
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["stock", "global", "stoxx600", "fx", "benchmark", "eodhd"],
) as dag:

    @task
    def sync_fx_rates() -> Dict[str, Any]:
        start_date, end_date = _resolve_date_window(get_current_context())
        api_key = Variable.get(API_CFG["api_key_var"])
        base_currency = str(FX_CFG.get("base_currency", "EUR")).upper()
        quote_currencies = [str(ccy).upper() for ccy in FX_CFG["quote_currencies"]]
        throttle_seconds = float(API_CFG.get("throttle_seconds", 1))

        fx_records: List[Dict[str, Any]] = []
        for idx, quote_ccy in enumerate(quote_currencies):
            symbol = f"{base_currency}{quote_ccy}.FOREX"
            rows = _fetch_eodhd_series(symbol, start_date, end_date, api_key)
            valid_for_ccy = 0
            for row in rows:
                close = row.get("close")
                row_date = row.get("date")
                if close is None or not row_date:
                    continue
                rate = float(close)
                if math.isfinite(rate) and rate > 0:
                    fx_records.append(
                        {
                            "date": row_date,
                            "base_currency": base_currency,
                            "quote_currency": quote_ccy,
                            "rate": rate,
                        }
                    )
                    valid_for_ccy += 1
            if valid_for_ccy == 0:
                raise RuntimeError(
                    f"No valid positive FX rates for {symbol} [{start_date}..{end_date}]"
                )
            if throttle_seconds > 0 and idx + 1 < len(quote_currencies):
                time.sleep(throttle_seconds)

        hook = PostgresHook(postgres_conn_id=DB_CFG["postgres_conn_id"])
        conn = hook.get_conn()
        try:
            _set_session_utc(conn)
            insert_dynamic_records(
                postgres_conn_id=DB_CFG["postgres_conn_id"],
                table=DB_CFG["fx_table"],
                records=fx_records,
                columns_map=DB_CFG["fx_columns"],
                conflict_keys=DB_CFG["fx_conflict_keys"],
                on_conflict_do_update=True,
                update_columns=DB_CFG["fx_update_columns"],
                conn=conn,
            )
        finally:
            conn.close()

        summary = {
            "start": start_date,
            "end": end_date,
            "currencies": len(quote_currencies),
            "fx_rows": len(fx_records),
        }
        logging.info("Synced STOXX600 FX rates: %s", summary)
        return summary

    @task
    def sync_benchmark_prices() -> Dict[str, Any]:
        start_date, end_date = _resolve_date_window(get_current_context())
        api_key = Variable.get(API_CFG["api_key_var"])
        ticker = BENCHMARK_CFG["ticker"]

        rows = _fetch_eodhd_series(ticker, start_date, end_date, api_key)

        hook = PostgresHook(postgres_conn_id=DB_CFG["postgres_conn_id"])
        conn = hook.get_conn()
        try:
            _set_session_utc(conn)
            with conn.cursor() as cursor:
                cursor.execute(
                    f"""
                    INSERT INTO {DB_CFG["company_table"]}
                        (ticker, name, exchange, universe, is_active)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (ticker) DO NOTHING
                    """,
                    (
                        ticker,
                        BENCHMARK_CFG.get("name", ticker),
                        BENCHMARK_CFG.get("exchange", "XETRA"),
                        BENCHMARK_CFG.get("universe", "benchmark"),
                        bool(BENCHMARK_CFG.get("is_active", False)),
                    ),
                )
                cursor.execute(
                    f"SELECT id FROM {DB_CFG['company_table']} WHERE ticker = %s",
                    (ticker,),
                )
                company_id = cursor.fetchone()[0]
            conn.commit()

            benchmark_records = [
                {
                    "company_id": company_id,
                    "ticker": ticker,
                    "date": row["date"],
                    "open": row.get("open"),
                    "high": row.get("high"),
                    "low": row.get("low"),
                    "close": row.get("close"),
                    "adjusted_close": row.get("adjusted_close"),
                    "volume": int(row.get("volume") or 0),
                }
                for row in rows
                if row.get("date")
            ]
            if not benchmark_records:
                raise RuntimeError(
                    f"No valid benchmark rows for {ticker} [{start_date}..{end_date}]"
                )

            insert_dynamic_records(
                postgres_conn_id=DB_CFG["postgres_conn_id"],
                table=DB_CFG["price_table"],
                records=benchmark_records,
                columns_map=DB_CFG["price_columns"],
                conflict_keys=DB_CFG["price_conflict_keys"],
                on_conflict_do_update=True,
                update_columns=DB_CFG["price_update_columns"],
                conn=conn,
            )
        finally:
            conn.close()

        summary = {
            "start": start_date,
            "end": end_date,
            "ticker": ticker,
            "benchmark_rows": len(benchmark_records),
        }
        logging.info("Synced STOXX600 benchmark prices: %s", summary)
        return summary

    sync_fx_rates() >> sync_benchmark_prices()
