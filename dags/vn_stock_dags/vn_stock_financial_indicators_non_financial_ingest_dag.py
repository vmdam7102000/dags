from __future__ import annotations

import logging
import time
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook

from plugins.common.batching import chunked
from plugins.common.database import get_all_stock_codes, insert_dynamic_records
from plugins.vn_stock.financial_indicators_non_financial import (
    API_CFG,
    CHUNK_SIZE,
    COLUMNS_MAP,
    DB_CFG,
    _fetch_financial_indicators,
)

UTC = timezone.utc

LOG = logging.getLogger(__name__)

with DAG(
    dag_id="sync_financial_indicators_non_financial",
    description="Sync financial indicators (TTM) from Wifeed API to Postgres",
    default_args={
        "owner": "vn-stock-data",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    schedule="0 4 * * *",  # daily at 04:00
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["stock", "wifeed", "financial-indicators"],
) as dag:

    @task
    def get_codes() -> list[str]:
        codes = get_all_stock_codes(
            postgres_conn_id=DB_CFG["postgres_conn_id"],
            stock_list_table=DB_CFG["stock_list_table"],
            code_column=DB_CFG.get("stock_list_code_column", "code"),
        )
        LOG.info("Fetched %s stock codes from %s", len(codes), DB_CFG["stock_list_table"])
        return codes

    @task
    def chunk_codes(codes: list[str]) -> list[list[str]]:
        return chunked(codes, CHUNK_SIZE)

    @task
    def sync_code_batch(codes: list[str]) -> None:
        api_key = Variable.get(API_CFG["api_key_var"], default_var="")
        hook = PostgresHook(postgres_conn_id=DB_CFG["postgres_conn_id"])
        conn = hook.get_conn()
        try:
            for code in codes:
                records = _fetch_financial_indicators(api_key, code)
                if not records:
                    time.sleep(API_CFG.get("throttle_seconds", 1))
                    continue

                insert_dynamic_records(
                    postgres_conn_id=DB_CFG["postgres_conn_id"],
                    table=DB_CFG["target_table"],
                    records=records,
                    columns_map=COLUMNS_MAP,
                    conflict_keys=DB_CFG["conflict_keys"],
                    on_conflict_do_update=DB_CFG.get("on_conflict_do_update", True),
                    conn=conn,
                )

                LOG.info(
                    "Inserted %s financial indicator rows for %s into %s",
                    len(records),
                    code,
                    DB_CFG["target_table"],
                )

                time.sleep(API_CFG.get("throttle_seconds", 1))
        finally:
            conn.close()

    codes = get_codes()
    code_batches = chunk_codes(codes)
    sync_code_batch.expand(codes=code_batches)
