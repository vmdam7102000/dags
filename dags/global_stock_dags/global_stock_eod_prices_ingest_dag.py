from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

from plugins.common.batching import chunked
from plugins.common.config import load_yaml_config
from plugins.common.eod_price_sync import sync_global_eod_one

UTC = timezone.utc

LOG = logging.getLogger(__name__)

CONFIG = load_yaml_config("global_stock_configs/global_eod_prices.yml")["global_eod_prices"]
API_CFG = CONFIG["api"]
DB_CFG = CONFIG["db"]
CHUNK_SIZE = 400  # keep number of batches under core.max_map_length
ADJUSTED_UPDATE_COLUMNS = ("adjusted_close",)


with DAG(
    dag_id="sync_global_eod_stock_prices_dag",
    description="Sync global EOD stock prices from EODHD API to Postgres",
    default_args={
        "owner": "global-stock-data",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    schedule="0 3 * * *",  # daily at 03:00
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["stock", "global", "eod", "eodhd"],
) as dag:

    @task
    def get_companies() -> list[dict[str, Any]]:
        hook = PostgresHook(postgres_conn_id=DB_CFG["postgres_conn_id"])
        conn = hook.get_conn()
        cursor = conn.cursor()
        id_col = DB_CFG.get("company_id_column", "id")
        ticker_col = DB_CFG.get("company_ticker_column", "ticker")
        table = DB_CFG["company_table"]
        where_clause = ""
        if DB_CFG.get("only_active", True):
            where_clause = " WHERE is_active = TRUE"
        try:
            cursor.execute(f"SELECT {id_col}, {ticker_col} FROM {table}{where_clause}")
            companies = [{"company_id": row[0], "ticker": row[1]} for row in cursor.fetchall()]
        finally:
            cursor.close()
            conn.close()
        LOG.info("Fetched %s companies from %s", len(companies), table)
        return companies

    @task
    def chunk_companies(companies: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
        return chunked(companies, CHUNK_SIZE)

    @task
    def sync_company_batch(companies: list[dict[str, Any]]) -> None:
        api_key = Variable.get(API_CFG["api_key_var"], default_var="")
        context = get_current_context()
        logical_date = context["logical_date"]
        hook = PostgresHook(postgres_conn_id=DB_CFG["postgres_conn_id"])
        conn = hook.get_conn()
        try:
            for company in companies:
                ticker = company.get("ticker")
                company_id = company.get("company_id")
                if not ticker or company_id is None:
                    continue
                sync_global_eod_one(
                    ticker=ticker,
                    company_id=company_id,
                    logical_date=logical_date,
                    lookback_days=API_CFG.get("lookback_days", 30),
                    api_cfg=API_CFG,
                    db_cfg=DB_CFG,
                    api_key=api_key,
                    update_columns=ADJUSTED_UPDATE_COLUMNS,
                    conn=conn,
                )
        finally:
            conn.close()

    companies = get_companies()
    company_batches = chunk_companies(companies)
    sync_company_batch.expand(companies=company_batches)
