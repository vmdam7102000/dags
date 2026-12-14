from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook

from plugins.common.database import insert_dynamic_records
from plugins.vn_stock.stock_list import API_CFG, DB_CFG, _fetch_exchange

UTC = timezone.utc

LOG = logging.getLogger(__name__)

with DAG(
    dag_id="sync_stock_list",
    description="Sync stock list from Wifeed API to Postgres (YAML mapping)",
    default_args={
        "owner": "vn-stock-data",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    schedule="0 1 * * *",  # daily at 01:00
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["stock", "wifeed", "sync", "stock_list"],
) as dag:

    @task
    def fetch_stock_list() -> list[dict[str, Any]]:
        all_stocks: list[dict[str, Any]] = []
        for exchange in API_CFG["exchanges"]:
            all_stocks.extend(_fetch_exchange(exchange))

        if not all_stocks:
            raise ValueError("No stock data fetched from any exchange")

        LOG.info("Total stocks fetched: %s", len(all_stocks))
        return all_stocks

    @task
    def upsert_stock_list(records: list[dict[str, Any]]) -> None:
        hook = PostgresHook(postgres_conn_id=DB_CFG["postgres_conn_id"])
        conn = hook.get_conn()
        try:
            insert_dynamic_records(
                postgres_conn_id=DB_CFG["postgres_conn_id"],
                table=DB_CFG["table"],
                records=records,
                columns_map=DB_CFG["columns"],
                conflict_keys=DB_CFG["conflict_keys"],
                on_conflict_do_update=True,
                conn=conn,
            )
            LOG.info("Upserted %s stock rows into %s", len(records), DB_CFG["table"])
        finally:
            conn.close()

    data = fetch_stock_list()
    upsert_stock_list(data)
