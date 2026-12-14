from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook

from plugins.common.database import insert_dynamic_records
from plugins.common.http import request_json
from plugins.crypto.cmc_global_metrics import API_CFG, DB_CFG, _normalize_quote

UTC = timezone.utc

LOG = logging.getLogger(__name__)

with DAG(
    dag_id="sync_cmc_global_metrics_dag",
    description="Sync CoinMarketCap global metrics historical quotes",
    default_args={
        "owner": "crypto-data",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    schedule="0 5 * * *",  # daily at 05:00
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["crypto", "cmc", "metrics"],
) as dag:

    @task
    def extract() -> dict[str, Any]:
        api_key = Variable.get(API_CFG["api_key_var"], default_var="")
        if not api_key:
            raise ValueError("Missing API key: configure Variable cmc_api_key")

        params = {
            "interval": API_CFG.get("interval", "1d"),
            "count": API_CFG.get("count", 365),
        }
        headers = {
            "X-CMC_PRO_API_KEY": api_key,
            "Accept": "application/json",
        }

        payload = request_json(
            API_CFG["url"],
            params=params,
            headers=headers,
            timeout=API_CFG.get("timeout", 30),
        )
        if payload is None:
            raise ValueError("No payload returned from CMC global metrics API")

        status = payload.get("status", {})
        if status.get("error_message"):
            raise ValueError(f"CMC API error: {status.get('error_message')}")

        quotes = (payload.get("data") or {}).get("quotes") or []
        LOG.info("Fetched %s global metric quotes", len(quotes))
        return payload

    @task
    def transform(payload: dict[str, Any]) -> list[dict[str, Any]]:
        quotes = (payload.get("data") or {}).get("quotes") or []
        records: list[dict[str, Any]] = []

        for entry in quotes:
            record = _normalize_quote(entry)
            if record:
                records.append(record)

        LOG.info("Transformed %s records for sync_cmc_global_metrics_dag", len(records))
        return records

    @task
    def load(records: list[dict[str, Any]]) -> None:
        hook = PostgresHook(postgres_conn_id=DB_CFG["postgres_conn_id"])
        conn = hook.get_conn()
        try:
            if DB_CFG.get("truncate_before_load"):
                with conn.cursor() as cursor:
                    cursor.execute(f"TRUNCATE TABLE {DB_CFG['target_table']}")
                conn.commit()

            if not records:
                LOG.warning("No global metric records to load")
                return

            insert_dynamic_records(
                postgres_conn_id=DB_CFG["postgres_conn_id"],
                table=DB_CFG["target_table"],
                records=records,
                columns_map=DB_CFG["columns"],
                conflict_keys=DB_CFG["conflict_keys"],
                on_conflict_do_update=True,
                conn=conn,
            )

            LOG.info("Loaded %s rows into %s", len(records), DB_CFG["target_table"])
        finally:
            conn.close()

    load(transform(extract()))
