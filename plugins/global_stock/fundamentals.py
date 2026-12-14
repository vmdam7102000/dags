from __future__ import annotations

import json
import logging
import time
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from plugins.common.database import insert_dynamic_records
from plugins.common.http import request_json

LOG = logging.getLogger(__name__)

HIGHLIGHTS_COLUMNS = [
    {"json_key": "snapshot_id", "column": "snapshot_id"},
    {"json_key": "date_of_data", "column": "date_of_data"},
    {"json_key": "market_capitalization", "column": "market_capitalization"},
    {"json_key": "market_capitalization_mln", "column": "market_capitalization_mln"},
    {"json_key": "ebitda", "column": "ebitda"},
    {"json_key": "pe_ratio", "column": "pe_ratio"},
    {"json_key": "peg_ratio", "column": "peg_ratio"},
    {"json_key": "wall_street_target_price", "column": "wall_street_target_price"},
    {"json_key": "book_value", "column": "book_value"},
    {"json_key": "dividend_share", "column": "dividend_share"},
    {"json_key": "dividend_yield", "column": "dividend_yield"},
    {"json_key": "earnings_share", "column": "earnings_share"},
    {"json_key": "eps_estimate_current_year", "column": "eps_estimate_current_year"},
    {"json_key": "eps_estimate_next_year", "column": "eps_estimate_next_year"},
    {"json_key": "eps_estimate_next_quarter", "column": "eps_estimate_next_quarter"},
    {"json_key": "eps_estimate_current_quarter", "column": "eps_estimate_current_quarter"},
    {"json_key": "most_recent_quarter", "column": "most_recent_quarter"},
    {"json_key": "profit_margin", "column": "profit_margin"},
    {"json_key": "operating_margin_ttm", "column": "operating_margin_ttm"},
    {"json_key": "return_on_assets_ttm", "column": "return_on_assets_ttm"},
    {"json_key": "return_on_equity_ttm", "column": "return_on_equity_ttm"},
    {"json_key": "revenue_ttm", "column": "revenue_ttm"},
    {"json_key": "revenue_per_share_ttm", "column": "revenue_per_share_ttm"},
    {"json_key": "quarterly_revenue_growth_yoy", "column": "quarterly_revenue_growth_yoy"},
    {"json_key": "gross_profit_ttm", "column": "gross_profit_ttm"},
    {"json_key": "diluted_eps_ttm", "column": "diluted_eps_ttm"},
    {"json_key": "quarterly_earnings_growth_yoy", "column": "quarterly_earnings_growth_yoy"},
]

VALUATION_COLUMNS = [
    {"json_key": "snapshot_id", "column": "snapshot_id"},
    {"json_key": "date_of_data", "column": "date_of_data"},
    {"json_key": "trailing_pe", "column": "trailing_pe"},
    {"json_key": "forward_pe", "column": "forward_pe"},
    {"json_key": "price_sales_ttm", "column": "price_sales_ttm"},
    {"json_key": "price_book_mrq", "column": "price_book_mrq"},
    {"json_key": "enterprise_value", "column": "enterprise_value"},
    {"json_key": "enterprise_value_revenue", "column": "enterprise_value_revenue"},
    {"json_key": "enterprise_value_ebitda", "column": "enterprise_value_ebitda"},
]

SHARES_STATS_COLUMNS = [
    {"json_key": "snapshot_id", "column": "snapshot_id"},
    {"json_key": "date_of_data", "column": "date_of_data"},
    {"json_key": "shares_outstanding", "column": "shares_outstanding"},
    {"json_key": "shares_float", "column": "shares_float"},
    {"json_key": "percent_insiders", "column": "percent_insiders"},
    {"json_key": "percent_institutions", "column": "percent_institutions"},
    {"json_key": "shares_short", "column": "shares_short"},
    {"json_key": "shares_short_prior_month", "column": "shares_short_prior_month"},
    {"json_key": "short_ratio", "column": "short_ratio"},
    {"json_key": "short_percent_outstanding", "column": "short_percent_outstanding"},
    {"json_key": "short_percent_float", "column": "short_percent_float"},
]

TECHNICALS_COLUMNS = [
    {"json_key": "snapshot_id", "column": "snapshot_id"},
    {"json_key": "date_of_data", "column": "date_of_data"},
    {"json_key": "beta", "column": "beta"},
    {"json_key": "week_52_high", "column": "week_52_high"},
    {"json_key": "week_52_low", "column": "week_52_low"},
    {"json_key": "ma_50_day", "column": "ma_50_day"},
    {"json_key": "ma_200_day", "column": "ma_200_day"},
    {"json_key": "shares_short", "column": "shares_short"},
    {"json_key": "shares_short_prior_month", "column": "shares_short_prior_month"},
    {"json_key": "short_ratio", "column": "short_ratio"},
    {"json_key": "short_percent", "column": "short_percent"},
]


def _parse_date(value: Any) -> date | None:
    if not value:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        cleaned = value.strip()
        if not cleaned:
            return None
        try:
            return datetime.fromisoformat(cleaned.replace("Z", "+00:00")).date()
        except ValueError:
            return None
    return None


def _coerce_decimal(value: Any) -> Decimal | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        return value
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def _coerce_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return None
    try:
        return int(Decimal(str(value)))
    except (InvalidOperation, ValueError, TypeError):
        return None


def _get_snapshot_date(payload: dict[str, Any], logical_date: datetime) -> date:
    general = payload.get("General") if isinstance(payload, dict) else None
    updated_at = general.get("UpdatedAt") if isinstance(general, dict) else None
    parsed = _parse_date(updated_at)
    return parsed or logical_date.date()


def _fetch_fundamentals(
    api_cfg: dict[str, Any], api_key: str, ticker: str
) -> dict[str, Any] | None:
    params = {"fmt": api_cfg.get("fmt", "json")}
    if api_key:
        params["api_token"] = api_key

    payload = request_json(
        api_cfg["url"].format(ticker=ticker),
        params=params,
        timeout=api_cfg.get("timeout", 30),
        retries=api_cfg.get("retries", 3),
        backoff=api_cfg.get("backoff", 1.5),
        retry_statuses=api_cfg.get("retry_statuses"),
        fatal_statuses=api_cfg.get("fatal_statuses"),
    )
    if payload is None:
        LOG.warning("No fundamentals payload for %s", ticker)
        return None
    if isinstance(payload, dict):
        if payload.get("message") and payload.get("code"):
            LOG.warning("EODHD error for %s: %s", ticker, payload.get("message"))
            return None
        return payload

    LOG.warning("Unexpected fundamentals payload type for %s: %s", ticker, type(payload))
    return None


def _upsert_snapshot(
    db_cfg: dict[str, Any], conn, company_id: int, snapshot_date: date, payload: dict[str, Any]
) -> int | None:
    conflict_keys = db_cfg.get("snapshot_conflict_keys", ["company_id", "date_of_data"])
    conflict_sql = ", ".join(conflict_keys)
    insert_sql = f"""
        INSERT INTO {db_cfg["snapshot_table"]} (company_id, date_of_data, raw_json)
        VALUES (%s, %s, %s)
        ON CONFLICT ({conflict_sql}) DO UPDATE
        SET raw_json = EXCLUDED.raw_json
        RETURNING id
    """
    cursor = conn.cursor()
    try:
        cursor.execute(
            insert_sql,
            (company_id, snapshot_date, json.dumps(payload, ensure_ascii=True)),
        )
        row = cursor.fetchone()
        conn.commit()
        return row[0] if row else None
    except Exception:
        conn.rollback()
        LOG.exception("Failed to upsert fundamentals snapshot for company_id=%s", company_id)
        return None
    finally:
        cursor.close()


def _has_metrics(record: dict[str, Any]) -> bool:
    for key, value in record.items():
        if key in {"snapshot_id", "date_of_data"}:
            continue
        if value is not None:
            return True
    return False


def _insert_section(
    db_cfg: dict[str, Any],
    conn,
    table: str,
    columns_map: list[dict[str, str]],
    conflict_keys: list[str],
    record: dict[str, Any] | None,
) -> None:
    if not record or not _has_metrics(record):
        return
    insert_dynamic_records(
        postgres_conn_id=db_cfg["postgres_conn_id"],
        table=table,
        records=[record],
        columns_map=columns_map,
        conflict_keys=conflict_keys,
        on_conflict_do_update=True,
        conn=conn,
    )


def _build_highlights_record(
    highlights: Any,
    snapshot_id: int,
    snapshot_date: date,
) -> dict[str, Any] | None:
    if not isinstance(highlights, dict):
        return None
    return {
        "snapshot_id": snapshot_id,
        "date_of_data": snapshot_date,
        "market_capitalization": _coerce_int(highlights.get("MarketCapitalization")),
        "market_capitalization_mln": _coerce_decimal(highlights.get("MarketCapitalizationMln")),
        "ebitda": _coerce_int(highlights.get("EBITDA")),
        "pe_ratio": _coerce_decimal(highlights.get("PERatio")),
        "peg_ratio": _coerce_decimal(highlights.get("PEGRatio")),
        "wall_street_target_price": _coerce_decimal(highlights.get("WallStreetTargetPrice")),
        "book_value": _coerce_decimal(highlights.get("BookValue")),
        "dividend_share": _coerce_decimal(highlights.get("DividendShare")),
        "dividend_yield": _coerce_decimal(highlights.get("DividendYield")),
        "earnings_share": _coerce_decimal(highlights.get("EarningsShare")),
        "eps_estimate_current_year": _coerce_decimal(highlights.get("EPSEstimateCurrentYear")),
        "eps_estimate_next_year": _coerce_decimal(highlights.get("EPSEstimateNextYear")),
        "eps_estimate_next_quarter": _coerce_decimal(highlights.get("EPSEstimateNextQuarter")),
        "eps_estimate_current_quarter": _coerce_decimal(
            highlights.get("EPSEstimateCurrentQuarter")
        ),
        "most_recent_quarter": _parse_date(highlights.get("MostRecentQuarter")),
        "profit_margin": _coerce_decimal(highlights.get("ProfitMargin")),
        "operating_margin_ttm": _coerce_decimal(highlights.get("OperatingMarginTTM")),
        "return_on_assets_ttm": _coerce_decimal(highlights.get("ReturnOnAssetsTTM")),
        "return_on_equity_ttm": _coerce_decimal(highlights.get("ReturnOnEquityTTM")),
        "revenue_ttm": _coerce_int(highlights.get("RevenueTTM")),
        "revenue_per_share_ttm": _coerce_decimal(highlights.get("RevenuePerShareTTM")),
        "quarterly_revenue_growth_yoy": _coerce_decimal(
            highlights.get("QuarterlyRevenueGrowthYOY")
        ),
        "gross_profit_ttm": _coerce_int(highlights.get("GrossProfitTTM")),
        "diluted_eps_ttm": _coerce_decimal(highlights.get("DilutedEpsTTM")),
        "quarterly_earnings_growth_yoy": _coerce_decimal(
            highlights.get("QuarterlyEarningsGrowthYOY")
        ),
    }


def _build_valuation_record(
    valuation: Any,
    snapshot_id: int,
    snapshot_date: date,
) -> dict[str, Any] | None:
    if not isinstance(valuation, dict):
        return None
    return {
        "snapshot_id": snapshot_id,
        "date_of_data": snapshot_date,
        "trailing_pe": _coerce_decimal(valuation.get("TrailingPE")),
        "forward_pe": _coerce_decimal(valuation.get("ForwardPE")),
        "price_sales_ttm": _coerce_decimal(valuation.get("PriceSalesTTM")),
        "price_book_mrq": _coerce_decimal(valuation.get("PriceBookMRQ")),
        "enterprise_value": _coerce_int(valuation.get("EnterpriseValue")),
        "enterprise_value_revenue": _coerce_decimal(valuation.get("EnterpriseValueRevenue")),
        "enterprise_value_ebitda": _coerce_decimal(valuation.get("EnterpriseValueEbitda")),
    }


def _build_shares_stats_record(
    shares_stats: Any,
    snapshot_id: int,
    snapshot_date: date,
) -> dict[str, Any] | None:
    if not isinstance(shares_stats, dict):
        return None
    return {
        "snapshot_id": snapshot_id,
        "date_of_data": snapshot_date,
        "shares_outstanding": _coerce_int(shares_stats.get("SharesOutstanding")),
        "shares_float": _coerce_int(shares_stats.get("SharesFloat")),
        "percent_insiders": _coerce_decimal(shares_stats.get("PercentInsiders")),
        "percent_institutions": _coerce_decimal(shares_stats.get("PercentInstitutions")),
        "shares_short": _coerce_int(shares_stats.get("SharesShort")),
        "shares_short_prior_month": _coerce_int(shares_stats.get("SharesShortPriorMonth")),
        "short_ratio": _coerce_decimal(shares_stats.get("ShortRatio")),
        "short_percent_outstanding": _coerce_decimal(shares_stats.get("ShortPercentOutstanding")),
        "short_percent_float": _coerce_decimal(shares_stats.get("ShortPercentFloat")),
    }


def _build_technicals_record(
    technicals: Any,
    snapshot_id: int,
    snapshot_date: date,
) -> dict[str, Any] | None:
    if not isinstance(technicals, dict):
        return None
    return {
        "snapshot_id": snapshot_id,
        "date_of_data": snapshot_date,
        "beta": _coerce_decimal(technicals.get("Beta")),
        "week_52_high": _coerce_decimal(technicals.get("52WeekHigh")),
        "week_52_low": _coerce_decimal(technicals.get("52WeekLow")),
        "ma_50_day": _coerce_decimal(technicals.get("50DayMA")),
        "ma_200_day": _coerce_decimal(technicals.get("200DayMA")),
        "shares_short": _coerce_int(technicals.get("SharesShort")),
        "shares_short_prior_month": _coerce_int(technicals.get("SharesShortPriorMonth")),
        "short_ratio": _coerce_decimal(technicals.get("ShortRatio")),
        "short_percent": _coerce_decimal(technicals.get("ShortPercent")),
    }


def sync_fundamentals(
    api_cfg: dict[str, Any],
    db_cfg: dict[str, Any],
    api_key: str,
    ticker: str,
    company_id: int,
    logical_date: datetime,
    conn,
    provider_ticker: str | None = None,
) -> None:
    payload = _fetch_fundamentals(api_cfg, api_key, provider_ticker or ticker)
    if not payload:
        return

    snapshot_date = _get_snapshot_date(payload, logical_date)
    snapshot_id = _upsert_snapshot(db_cfg, conn, company_id, snapshot_date, payload)
    if snapshot_id is None:
        return

    highlights_record = _build_highlights_record(
        payload.get("Highlights"),
        snapshot_id,
        snapshot_date,
    )
    valuation_record = _build_valuation_record(
        payload.get("Valuation"),
        snapshot_id,
        snapshot_date,
    )
    shares_stats_record = _build_shares_stats_record(
        payload.get("SharesStats"),
        snapshot_id,
        snapshot_date,
    )
    technicals_record = _build_technicals_record(
        payload.get("Technicals"),
        snapshot_id,
        snapshot_date,
    )

    _insert_section(
        db_cfg,
        conn,
        db_cfg["highlights_table"],
        HIGHLIGHTS_COLUMNS,
        db_cfg.get("highlights_conflict_keys", ["snapshot_id"]),
        highlights_record,
    )
    _insert_section(
        db_cfg,
        conn,
        db_cfg["valuation_table"],
        VALUATION_COLUMNS,
        db_cfg.get("valuation_conflict_keys", ["snapshot_id"]),
        valuation_record,
    )
    _insert_section(
        db_cfg,
        conn,
        db_cfg["shares_stats_table"],
        SHARES_STATS_COLUMNS,
        db_cfg.get("shares_stats_conflict_keys", ["snapshot_id"]),
        shares_stats_record,
    )
    _insert_section(
        db_cfg,
        conn,
        db_cfg["technicals_table"],
        TECHNICALS_COLUMNS,
        db_cfg.get("technicals_conflict_keys", ["snapshot_id"]),
        technicals_record,
    )

    time.sleep(api_cfg.get("throttle_seconds", 1))
