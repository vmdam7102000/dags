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
from plugins.global_stock.fundamentals import sync_fundamentals

UTC = timezone.utc

LOG = logging.getLogger(__name__)

CONFIG = load_yaml_config("sp500_stock_configs/sp500_fundamentals.yml")["sp500_fundamentals"]
API_CFG = CONFIG["api"]
DB_CFG = CONFIG["db"]
CHUNK_SIZE = API_CFG.get("chunk_size", 200)

with DAG(
    dag_id="sync_sp500_stock_fundamentals",
    description="Sync S&P 500 stock fundamentals from EODHD API to Postgres",
    default_args={
        "owner": "sp500-stock-data",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    schedule=CONFIG.get("schedule", "0 4 * * *"),
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["stock", "sp500", "fundamentals", "eodhd"],
) as dag:

    @task
    def get_companies() -> list[dict[str, Any]]:
        db_cfg = DB_CFG
        hook = PostgresHook(postgres_conn_id=db_cfg["postgres_conn_id"])
        conn = hook.get_conn()
        cursor = conn.cursor()
        id_col = db_cfg.get("company_id_column", "id")
        ticker_col = db_cfg.get("company_ticker_column", "ticker")
        table = db_cfg["company_table"]
        where_clause = ""
        if db_cfg.get("only_active", True):
            where_clause = " WHERE is_active = TRUE"
        membership_table = db_cfg["membership_table"]
        mapping_table = db_cfg["mapping_table"]
        try:
            cursor.execute(
                f"""
                SELECT
                    company.{id_col},
                    company.{ticker_col},
                    COALESCE(provider.provider_ticker, company.{ticker_col})
                FROM {table} AS company
                LEFT JOIN LATERAL (
                    SELECT mapping.provider_ticker
                    FROM {membership_table} AS membership
                    JOIN {mapping_table} AS mapping
                      ON mapping.membership_id = membership.id
                     AND mapping.provider = 'EODHD'
                     AND mapping.mapping_status = 'resolved'
                    WHERE membership.source_ticker = company.{ticker_col}
                      AND membership.valid_to IS NULL
                    ORDER BY membership.valid_from DESC
                    LIMIT 1
                ) AS provider ON TRUE
                {where_clause.replace("is_active", "company.is_active")}
                """
            )
            companies = [
                {
                    "company_id": row[0],
                    "ticker": row[1],
                    "provider_ticker": row[2],
                }
                for row in cursor.fetchall()
            ]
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
        api_cfg = API_CFG
        db_cfg = DB_CFG
        api_key = Variable.get(api_cfg["api_key_var"], default_var="")
        context = get_current_context()
        logical_date = context["logical_date"]
        hook = PostgresHook(postgres_conn_id=db_cfg["postgres_conn_id"])
        conn = hook.get_conn()
        try:
            for company in companies:
                ticker = company.get("ticker")
                company_id = company.get("company_id")
                if not ticker or company_id is None:
                    continue
                sync_fundamentals(
                    api_cfg,
                    db_cfg,
                    api_key,
                    ticker,
                    company_id,
                    logical_date,
                    conn,
                    provider_ticker=company.get("provider_ticker"),
                )
        finally:
            conn.close()

    companies = get_companies()
    company_batches = chunk_companies(companies)
    sync_company_batch.expand(companies=company_batches)
