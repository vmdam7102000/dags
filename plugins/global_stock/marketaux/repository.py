from __future__ import annotations

import logging
from collections.abc import Iterable
from datetime import date, datetime, timezone
from typing import Any

from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import Json

from plugins.global_stock.marketaux.settings import API_CFG, DB_CFG

UTC = timezone.utc

LOG = logging.getLogger(__name__)


def _get_api_usage(conn, api_name: str, usage_date: date) -> int:
    cursor = None
    try:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT request_count FROM raw_global_stock_data.api_usage WHERE api_name = %s AND date = %s",
            (api_name, usage_date),
        )
        row = cursor.fetchone()
        return int(row[0]) if row else 0
    except Exception as exc:
        LOG.warning("Failed to read api_usage: %s", exc)
        return 0
    finally:
        if cursor:
            cursor.close()


def _increment_api_usage(conn, api_name: str, usage_date: date, count: int) -> None:
    if count <= 0:
        return
    cursor = None
    try:
        cursor = conn.cursor()
        cursor.execute(
            """
            INSERT INTO raw_global_stock_data.api_usage (api_name, date, request_count, last_request_at)
            VALUES (%s, %s, %s, NOW())
            ON CONFLICT (api_name, date)
            DO UPDATE SET
                request_count = api_usage.request_count + EXCLUDED.request_count,
                last_request_at = EXCLUDED.last_request_at
            """,
            (api_name, usage_date, count),
        )
        conn.commit()
    except Exception as exc:
        LOG.warning("Failed to update api_usage: %s", exc)
        conn.rollback()
    finally:
        if cursor:
            cursor.close()


def _init_request_budget(conn, logical_date: datetime) -> dict[str, int | None]:
    limit = API_CFG.get("request_limit")
    if not limit:
        return {"limit": None, "remaining": None, "count": 0}
    api_name = API_CFG.get("api_name", "marketaux")
    used = _get_api_usage(conn, api_name, logical_date.date())
    remaining = max(0, int(limit) - used)
    return {"limit": int(limit), "remaining": remaining, "count": 0}


def load_companies(strategy_tickers: str) -> list[dict[str, Any]]:
    hook = PostgresHook(postgres_conn_id=DB_CFG["postgres_conn_id"])
    conn = hook.get_conn()
    cursor = conn.cursor()

    company_table = DB_CFG["company_table"]
    news_table = DB_CFG["news_table"]
    id_col = DB_CFG.get("company_id_column", "id")
    ticker_col = DB_CFG.get("company_ticker_column", "ticker")
    name_col = DB_CFG.get("company_name_column", "name")
    universe_col = DB_CFG.get("company_universe_column", "universe")

    where_parts: list[str] = []
    params: list[Any] = []
    if DB_CFG.get("only_active", True):
        where_parts.append("c.is_active = TRUE")
    universe = DB_CFG.get("universe")
    if universe:
        where_parts.append(f"c.{universe_col} = %s")
        params.append(universe)
    where_clause = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""

    if strategy_tickers:
        tickers = sorted(
            {ticker.strip() for ticker in strategy_tickers.split(",") if ticker.strip()}
        )
        if tickers:
            where_parts.append(f"c.{ticker_col} = ANY(%s)")
            params.append(tickers)
            where_clause = f"WHERE {' AND '.join(where_parts)}"

    limit_clause = ""
    company_limit = DB_CFG.get("company_limit")
    if company_limit and not strategy_tickers:
        limit_clause = "LIMIT %s"
        params.append(int(company_limit))

    try:
        cursor.execute(
            f"""
            SELECT
                c.{id_col} AS company_id,
                c.{ticker_col} AS ticker,
                c.{name_col} AS name,
                MAX(n.published_at) AS last_published_at
            FROM {company_table} c
            LEFT JOIN {news_table} n ON n.company_id = c.{id_col}
            {where_clause}
            GROUP BY c.{id_col}, c.{ticker_col}, c.{name_col}
            ORDER BY c.{id_col}
            {limit_clause}
            """,
            params,
        )
        rows = cursor.fetchall()
    finally:
        cursor.close()
        conn.close()

    companies = [
        {
            "company_id": row[0],
            "ticker": row[1],
            "name": row[2],
            "last_published_at": row[3],
        }
        for row in rows
    ]
    LOG.info("Fetched %s companies for news sync", len(companies))
    return companies


def record_run_summary(
    batch_results: Iterable[dict[str, Any]], context: dict[str, Any]
) -> dict[str, Any]:
    dag_run = context["dag_run"]
    logical_date = context["logical_date"]
    run_id = dag_run.run_id
    dag_id = context["dag"].dag_id
    started_at = getattr(dag_run, "start_date", None) or datetime.now(UTC)
    completed_at = datetime.now(UTC)

    complete_set = set()
    failed_map: dict[str, str] = {}
    for batch in batch_results or []:
        if not isinstance(batch, dict):
            continue
        for ticker in batch.get("complete") or []:
            complete_set.add(str(ticker))
        for ticker, reason in (batch.get("failed") or {}).items():
            failed_map[str(ticker)] = str(reason)
    complete_set -= set(failed_map)
    complete_tickers = sorted(complete_set)

    if complete_tickers and not failed_map:
        status = "complete"
    elif complete_tickers and failed_map:
        status = "partial"
    else:
        status = "failed"

    table = DB_CFG.get("collection_runs_table", "stoxx600_strategy.collection_runs")
    metadata = {
        "complete_count": len(complete_tickers),
        "failed_count": len(failed_map),
    }

    hook = PostgresHook(postgres_conn_id=DB_CFG["postgres_conn_id"])
    conn = hook.get_conn()
    try:
        with conn.cursor() as cursor:
            cursor.execute("SET TIME ZONE 'UTC'")
            cursor.execute("SELECT to_regclass(%s)", (table,))
            if cursor.fetchone()[0] is None:
                LOG.warning(
                    "Collection runs table %s does not exist yet; skipping coverage log",
                    table,
                )
            else:
                cursor.execute(
                    f"""
                    INSERT INTO {table} (
                        run_id, dag_id, logical_date, started_at, completed_at,
                        complete_tickers, failed_tickers, status, metadata
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (run_id) DO UPDATE SET
                        dag_id = EXCLUDED.dag_id,
                        logical_date = EXCLUDED.logical_date,
                        started_at = EXCLUDED.started_at,
                        completed_at = EXCLUDED.completed_at,
                        complete_tickers = EXCLUDED.complete_tickers,
                        failed_tickers = EXCLUDED.failed_tickers,
                        status = EXCLUDED.status,
                        metadata = EXCLUDED.metadata
                    """,
                    (
                        run_id,
                        dag_id,
                        logical_date,
                        started_at,
                        completed_at,
                        complete_tickers,
                        Json(failed_map),
                        status,
                        Json(metadata),
                    ),
                )
                conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    summary = {
        "run_id": run_id,
        "status": status,
        "complete_count": len(complete_tickers),
        "failed_count": len(failed_map),
    }
    LOG.info("Recorded Marketaux collection run: %s", summary)
    return summary
