from __future__ import annotations

import logging
import time
from datetime import datetime, timezone
from typing import Any

import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook

from plugins.common.database import insert_dynamic_records
from plugins.global_stock.marketaux.client import (
    MarketauxLimitReached,
    MarketauxPaymentRequired,
    _build_symbols,
    _fetch_news_for_company,
)
from plugins.global_stock.marketaux.repository import _increment_api_usage, _init_request_budget
from plugins.global_stock.marketaux.settings import API_CFG, DB_CFG
from plugins.global_stock.marketaux.transform import (
    _calculate_fetch_days,
    _prepare_postgres_records,
)

UTC = timezone.utc

LOG = logging.getLogger(__name__)


def _sync_one(
    api_key: str,
    company: dict[str, Any],
    logical_date: datetime,
    conn,
    session: requests.Session,
    budget: dict[str, int | None],
) -> None:
    company_id = company.get("company_id")
    company_name = company.get("name")
    ticker = company.get("ticker")
    last_published_at = company.get("last_published_at")

    if not company_id or not company_name:
        return

    fetch_days = _calculate_fetch_days(last_published_at, logical_date)
    if fetch_days is None:
        LOG.info("%s is up to date, skipping", company_name)
        return

    symbols = _build_symbols(api_key, ticker, company_name, session, budget)
    articles = _fetch_news_for_company(
        api_key,
        company_name,
        symbols,
        fetch_days,
        logical_date,
        session,
        budget,
    )

    if not articles:
        LOG.info("No articles for %s", company_name)
        return

    fetched_at = datetime.now(UTC).replace(tzinfo=None)

    records = _prepare_postgres_records(articles, company_id, fetched_at)
    if records:
        insert_dynamic_records(
            postgres_conn_id=DB_CFG["postgres_conn_id"],
            table=DB_CFG["news_table"],
            records=records,
            columns_map=DB_CFG["columns"],
            conflict_keys=DB_CFG["conflict_keys"],
            on_conflict_do_update=False,
            conn=conn,
        )

    LOG.info(
        "Fetched %s articles for %s (pg staged: %s)",
        len(articles),
        company_name,
        len(records),
    )

    time.sleep(API_CFG.get("throttle_seconds", 1))


def sync_batch(
    companies: list[dict[str, Any]], logical_date: datetime, api_key: str
) -> dict[str, Any]:
    if not companies:
        return {"complete": [], "failed": {}}

    hook = PostgresHook(postgres_conn_id=DB_CFG["postgres_conn_id"])
    conn = hook.get_conn()
    session = requests.Session()

    budget = _init_request_budget(conn, logical_date)
    api_name = API_CFG.get("api_name", "marketaux")
    complete: list[str] = []
    failed: dict[str, str] = {}

    try:
        for idx, company in enumerate(companies):
            ticker = str(company.get("ticker") or "").strip()
            try:
                _sync_one(api_key, company, logical_date, conn, session, budget)
                if ticker:
                    complete.append(ticker)
            except MarketauxLimitReached:
                LOG.warning("%s API limit reached; stopping batch", api_name)
                for remaining in companies[idx:]:
                    rem_ticker = str(remaining.get("ticker") or "").strip()
                    if rem_ticker:
                        failed[rem_ticker] = "marketaux_limit_reached"
                break
            except MarketauxPaymentRequired:
                LOG.error("Marketaux payment required; stopping batch")
                for remaining in companies[idx:]:
                    rem_ticker = str(remaining.get("ticker") or "").strip()
                    if rem_ticker:
                        failed[rem_ticker] = "marketaux_payment_required"
                break
            except Exception as exc:
                LOG.warning(
                    "Marketaux sync failed for %s: %s",
                    ticker or company.get("name"),
                    exc,
                )
                if ticker:
                    failed[ticker] = f"{type(exc).__name__}: {str(exc)[:200]}"
    finally:
        _increment_api_usage(conn, api_name, logical_date.date(), budget.get("count") or 0)
        session.close()
        conn.close()

    return {"complete": complete, "failed": failed}
