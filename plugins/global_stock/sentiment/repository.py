from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from plugins.common.config import load_sql
from plugins.global_stock.sentiment.settings import EVAL_CFG, POSTGRES_CFG


def _fetch_candidates(
    conn,
    logical_date: datetime,
    model_name: str,
    tickers: list[str] | None = None,
) -> list[dict[str, Any]]:
    lookback_days = int(EVAL_CFG.get("lookback_days", 1))
    start_date = (logical_date - timedelta(days=lookback_days)).date()
    end_date = logical_date.date()

    company_table = POSTGRES_CFG["company_table"]
    news_table = POSTGRES_CFG["news_table"]
    evaluation_table = POSTGRES_CFG["evaluation_table"]

    ticker_clause = ""
    params: list[Any] = [model_name, start_date, start_date, end_date]
    if tickers:
        ticker_clause = "AND c.ticker = ANY(%s)"
        params.append(tickers)

    sql = load_sql("sentiment/evaluate_candidates.sql").format(
        news_table=news_table,
        company_table=company_table,
        evaluation_table=evaluation_table,
        ticker_clause=ticker_clause,
    )

    cursor = conn.cursor()
    try:
        cursor.execute(sql, params)
        rows = cursor.fetchall()
    finally:
        cursor.close()
    return [
        {
            "article_id": row[0],
            "mongo_uuid": row[1],
            "company_id": row[2],
            "company_name": row[3],
            "title": row[4],
            "description": row[5],
            "snippet": row[6],
        }
        for row in rows
    ]


def _upsert_evaluations(conn, records: list[dict[str, Any]]) -> int:
    if not records:
        return 0
    evaluation_table = POSTGRES_CFG["evaluation_table"]
    sql = load_sql("sentiment/upsert_evaluations.sql").format(evaluation_table=evaluation_table)
    cursor = conn.cursor()
    try:
        cursor.executemany(
            sql,
            [
                (
                    rec["article_id"],
                    rec["model_name"],
                    rec["is_relevant"],
                    rec["sentiment_score"],
                    rec["sentiment_label"],
                )
                for rec in records
            ],
        )
        conn.commit()
        return cursor.rowcount or 0
    finally:
        cursor.close()
