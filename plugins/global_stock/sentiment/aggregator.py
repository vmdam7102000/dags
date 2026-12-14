from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from airflow.providers.postgres.hooks.postgres import PostgresHook

from plugins.common.config import load_sql


def aggregate_daily_sentiment(config: dict[str, Any], logical_date: datetime) -> int:
    postgres_conn_id = config["postgres_conn_id"]
    news_table = config["news_table"]
    evaluation_table = config["evaluation_table"]
    daily_table = config["daily_table"]

    lookback_days = int(config.get("lookback_days", 1))
    end_date = logical_date.date()
    start_date = (logical_date - timedelta(days=lookback_days)).date()

    model_filter: list[str] = list(config.get("model_filter") or [])
    model_clause = ""
    params: list[Any] = [start_date, end_date]
    if model_filter:
        model_clause = "AND se.model_name = ANY(%s)"
        params.append(model_filter)

    sql = load_sql("sentiment/aggregate_daily.sql").format(
        daily_table=daily_table,
        news_table=news_table,
        evaluation_table=evaluation_table,
        model_clause=model_clause,
    )

    hook = PostgresHook(postgres_conn_id=postgres_conn_id)
    conn = hook.get_conn()
    cursor = conn.cursor()
    try:
        cursor.execute(sql, params)
        conn.commit()
        return cursor.rowcount or 0
    finally:
        cursor.close()
        conn.close()
