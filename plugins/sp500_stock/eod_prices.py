from __future__ import annotations

import logging
import time
from datetime import datetime, timedelta
from typing import Any

from plugins.common.config import load_yaml_config
from plugins.common.database import insert_dynamic_records
from plugins.common.http import request_json

LOG = logging.getLogger(__name__)

CONFIG = load_yaml_config("sp500_stock_configs/sp500_eod_prices.yml")["sp500_eod_prices"]
API_CFG = CONFIG["api"]
DB_CFG = CONFIG["db"]
CHUNK_SIZE = 400  # keep number of batches under core.max_map_length


def _build_date_range(execution_date: datetime) -> dict[str, str]:
    """
    Compute from and to dates based on execution_date & lookback_days.
    """
    lookback_days = API_CFG.get("lookback_days", 30)
    to_date = execution_date.date()
    from_date = (execution_date - timedelta(days=lookback_days)).date()
    from_param = API_CFG.get("from_param", "from")
    to_param = API_CFG.get("to_param", "to")
    return {
        from_param: from_date.strftime("%Y-%m-%d"),
        to_param: to_date.strftime("%Y-%m-%d"),
    }


def _enrich_records(
    records: list[dict[str, Any]],
    company_id: int,
    ticker: str,
) -> list[dict[str, Any]]:
    enriched: list[dict[str, Any]] = []
    for rec in records:
        if not isinstance(rec, dict):
            continue
        row = dict(rec)
        row["company_id"] = company_id
        row["ticker"] = ticker
        enriched.append(row)
    return enriched


def _sync_one(
    api_key: str,
    ticker: str,
    company_id: int,
    logical_date: datetime,
    conn,
    provider_ticker: str | None = None,
) -> None:
    """
    Fetch and insert EOD data for a single ticker within the lookback window.
    """
    date_range = _build_date_range(logical_date)
    params = {
        "fmt": API_CFG.get("fmt", "json"),
        **date_range,
    }
    if api_key:
        params["api_token"] = api_key

    request_ticker = provider_ticker or ticker
    url = API_CFG["url"].format(ticker=request_ticker)
    payload = request_json(
        url,
        params=params,
        timeout=API_CFG.get("timeout", 30),
    )
    if payload is None:
        LOG.warning("No EOD payload for %s", ticker)
        return

    if isinstance(payload, dict):
        if payload.get("message") and payload.get("code"):
            LOG.warning("EODHD error for %s: %s", ticker, payload.get("message"))
            return
        records = payload.get("data", payload)
    else:
        records = payload

    if not records:
        LOG.info("No EOD records for %s", ticker)
        return
    if not isinstance(records, list):
        LOG.warning("Unexpected EOD payload format for %s: %s", ticker, type(records))
        return

    enriched = _enrich_records(records, company_id, ticker)
    if not enriched:
        LOG.info("No valid EOD records for %s", ticker)
        return

    insert_dynamic_records(
        postgres_conn_id=DB_CFG["postgres_conn_id"],
        table=DB_CFG["price_table"],
        records=enriched,
        columns_map=DB_CFG["columns"],
        conflict_keys=DB_CFG["conflict_keys"],
        on_conflict_do_update=True,
        update_columns=["open", "high", "low", "close", "adjusted_close", "volume"],
        conn=conn,
    )

    LOG.info(
        "Inserted %s EOD records for %s into %s",
        len(enriched),
        ticker,
        DB_CFG["price_table"],
    )

    # Basic throttle to avoid hitting the API too aggressively
    time.sleep(API_CFG.get("throttle_seconds", 1))
