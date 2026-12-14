from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

import ccxt.async_support as ccxt
from airflow import DAG
from airflow.decorators import task
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

from plugins.common.config import load_yaml_config
from plugins.crypto.ohlcv_aggregate import parse_conf_dt
from plugins.crypto.ohlcv_sync import (
    closed_candle_boundary_ms,
    fetch_ohlcv_rows,
    gateio_retry_since_ms,
    normalize_ohlcv_page,
    store_ohlcv_with_checkpoint,
    upsert_ohlcv_page,
)
from plugins.crypto.ohlcv_sync import (
    is_gateio_lookback_error as _is_gateio_lookback_error,
)
from plugins.crypto.ohlcv_sync import (
    sort_unique_ohlcv_rows as _sort_unique_ohlcv_rows,
)
from plugins.crypto.ohlcv_sync import (
    upsert_checkpoint as _upsert_checkpoint,
)

UTC = timezone.utc

CONFIG = load_yaml_config("crypto_configs/ccxt_ohlcv_3m.yml")["ccxt_ohlcv_3m_backfill_special"]
API_CFG = CONFIG["api"]
DB_CFG = CONFIG["db"]

TIMEFRAME: str = API_CFG.get("timeframe", "3m")
BATCH_LIMIT: int = int(API_CFG.get("limit", 1000))
SLEEP_FLOOR: float = float(API_CFG.get("rate_limit_floor", 0.2))
GATEIO_MAX_POINTS: int = int(API_CFG.get("gateio_max_points", 10000))
QUOTE = DB_CFG.get("symbol_quote", "USDT")
POOL_NAME: str = API_CFG.get("pool_name", "ccxt_ohlcv_pool")
PAIR_TASK_CONCURRENCY: int = int(API_CFG.get("task_concurrency", 3))
TARGET_SYMBOLS = {
    str(symbol).strip().upper()
    for symbol in API_CFG.get("include_symbols", [])
    if str(symbol).strip()
}
PAIR_OVERRIDES = {
    str(symbol).strip().upper(): str(pair).strip()
    for symbol, pair in (API_CFG.get("symbol_pair_overrides") or {}).items()
    if str(symbol).strip() and str(pair).strip()
}

logger = logging.getLogger("ccxt_ohlcv_3m_backfill_special_dag")


def _ensure_utc(dt_value: datetime) -> datetime:
    if dt_value.tzinfo is None:
        return dt_value.replace(tzinfo=UTC)
    return dt_value.astimezone(UTC)


def _since_from_checkpoint(last_ts_ms: int | None) -> int | None:
    if last_ts_ms is not None:
        return int(last_ts_ms) + _timeframe_to_ms(TIMEFRAME)
    try:
        since_days = int(API_CFG.get("since_days") or 0)
    except (TypeError, ValueError):
        since_days = 0
    if since_days > 0:
        cutoff = datetime.now(UTC) - timedelta(days=since_days)
        return int(cutoff.timestamp() * 1000)
    return None


def _timeframe_to_ms(timeframe: str) -> int:
    unit = timeframe[-1].lower()
    value = int(timeframe[:-1])
    factors = {
        "m": 60 * 1000,
        "h": 60 * 60 * 1000,
        "d": 24 * 60 * 60 * 1000,
        "w": 7 * 24 * 60 * 60 * 1000,
    }
    if unit not in factors:
        raise ValueError(f"Unsupported timeframe unit: {timeframe}")
    return value * factors[unit]


def _now_ms() -> int:
    return int(datetime.now(UTC).timestamp() * 1000)


def _resolve_market_symbol(exchange: ccxt.Exchange, symbol: str) -> str:
    override = PAIR_OVERRIDES.get(symbol.upper())
    if not override:
        return f"{symbol}/{QUOTE}"

    if hasattr(exchange, "markets") and override in exchange.markets:
        return override

    if hasattr(exchange, "markets_by_id") and override in exchange.markets_by_id:
        market = exchange.markets_by_id[override]
        if isinstance(market, list):
            market = market[0] if market else None
        if isinstance(market, dict) and market.get("symbol"):
            return str(market["symbol"])

    return override


def load_pairs(conn, symbols: list[str]) -> list[tuple[str, str]]:
    if not symbols:
        return []
    sql = f"""
    SELECT symbol, available_exchange
    FROM {DB_CFG["metadata_table"]}
    WHERE available_exchange IS NOT NULL
      AND available_exchange <> ''
      AND UPPER(symbol) = ANY(%s)
    """
    with conn.cursor() as cur:
        cur.execute(sql, (symbols,))
        rows = cur.fetchall()

    pairs: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for sym, exch_str in rows:
        exchanges = [e.strip().lower() for e in exch_str.split(",") if e.strip()]
        for ex in exchanges:
            pair = (str(sym).strip().upper(), ex)
            if pair in seen:
                continue
            seen.add(pair)
            pairs.append(pair)
    return pairs


def load_checkpoint(conn, symbol: str, exchange_id: str) -> int | None:
    sql = f"""
    SELECT last_ts_ms FROM {DB_CFG["checkpoint_table"]}
    WHERE symbol=%s AND exchange=%s AND timeframe=%s
    """
    with conn.cursor() as cur:
        cur.execute(sql, (symbol, exchange_id, TIMEFRAME))
        row = cur.fetchone()
    return row[0] if row else None


def upsert_checkpoint(
    conn, symbol: str, exchange_id: str, last_ts_ms: int, *, commit: bool = True
) -> None:
    _upsert_checkpoint(
        conn,
        table=DB_CFG["checkpoint_table"],
        symbol=symbol,
        exchange=exchange_id,
        timeframe=TIMEFRAME,
        last_ts_ms=last_ts_ms,
        commit=commit,
    )


def upsert_ohlcv(conn, records: list[dict[str, Any]], *, commit: bool = True) -> int:
    return upsert_ohlcv_page(
        conn,
        table=DB_CFG["target_table"],
        rows=records,
        commit=commit,
    )


def store_records(conn, symbol: str, exchange_id: str, records: list[dict[str, Any]]) -> int:
    """Keep the repair script API while using the shared atomic writer."""
    return store_ohlcv_with_checkpoint(
        conn,
        ohlcv_table=DB_CFG["target_table"],
        checkpoint_table=DB_CFG["checkpoint_table"],
        symbol=symbol,
        exchange=exchange_id,
        timeframe=TIMEFRAME,
        records=records,
    )


async def _fetch_ohlcv(
    exchange: ccxt.Exchange,
    market_symbol: str,
    since_ms: int | None,
    until_ms: int | None,
) -> list[list[Any]]:
    rows = await fetch_ohlcv_rows(
        exchange,
        market_symbol,
        timeframe=TIMEFRAME,
        timeframe_ms=_timeframe_to_ms(TIMEFRAME),
        since_ms=since_ms,
        until_ms=until_ms,
        limit=BATCH_LIMIT,
        sleep_floor=SLEEP_FLOOR,
        sleep=asyncio.sleep,
        now_ms=_now_ms,
    )
    return _sort_unique_ohlcv_rows(rows)


async def fetch_for_pair(
    exchange_id: str,
    symbol: str,
    since_ms: int | None,
    until_ms: int | None,
    *,
    closed_boundary_ms: int | None = None,
) -> list[dict[str, Any]]:
    timeframe_ms = _timeframe_to_ms(TIMEFRAME)
    if closed_boundary_ms is None:
        closed_boundary_ms = closed_candle_boundary_ms(_now_ms(), timeframe_ms)
    end_ms = min(until_ms, closed_boundary_ms) if until_ms is not None else closed_boundary_ms
    start_ms = since_ms if since_ms is not None else 0
    if end_ms <= start_ms:
        return []
    exchange_class = getattr(ccxt, exchange_id, None)
    if not exchange_class:
        raise ValueError(f"Exchange {exchange_id} not found in ccxt")
    exchange = exchange_class({"enableRateLimit": True})
    try:
        await exchange.load_markets()
        market_symbol = _resolve_market_symbol(exchange, symbol)
        logger.info(
            "Using market symbol %s for exchange=%s symbol=%s",
            market_symbol,
            exchange_id,
            symbol,
        )
        rows = await _fetch_ohlcv(exchange, market_symbol, since_ms, end_ms)
    finally:
        await exchange.close()

    return normalize_ohlcv_page(
        rows,
        symbol=symbol,
        exchange=exchange_id,
        since_ms=start_ms,
        until_ms=end_ms,
        timeframe_ms=timeframe_ms,
        closed_before_ms=closed_boundary_ms,
    )


with DAG(
    dag_id="sync_crypto_ohlcv_3m_backfill_special_dag",
    description="Manual 3m backfill sync for selected symbols only",
    default_args={
        "owner": "crypto-data",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    schedule=None,
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_tasks=PAIR_TASK_CONCURRENCY,
    max_active_runs=1,
    tags=["crypto", "ccxt", "ohlcv", "3m", "backfill"],
) as dag:

    @task
    def get_pairs() -> list[dict[str, str]]:
        if not TARGET_SYMBOLS:
            raise ValueError("Config include_symbols is empty for special backfill DAG")

        hook = PostgresHook(postgres_conn_id=DB_CFG["postgres_conn_id"])
        conn = hook.get_conn()
        try:
            conn.autocommit = False
            selected_symbols = sorted(TARGET_SYMBOLS)
            pairs = load_pairs(conn, selected_symbols)
            if not pairs:
                raise ValueError(
                    f"No symbol/exchange pairs found in metadata table for symbols={selected_symbols}"
                )
            logger.info("Loaded %s pairs for symbols=%s", len(pairs), selected_symbols)
            return [{"symbol": sym, "exchange": exch} for sym, exch in pairs]
        finally:
            conn.close()

    @task(pool=POOL_NAME)
    def sync_pair(pair: dict[str, str]) -> None:
        context = get_current_context()
        dag_run = context.get("dag_run")
        conf = dict(dag_run.conf or {}) if dag_run and dag_run.conf else {}
        conf_since = parse_conf_dt(conf.get("since"), field_name="since")
        conf_until = parse_conf_dt(
            conf.get("until") if conf.get("until") not in (None, "") else conf.get("end"),
            field_name="until",
        )

        if conf_since and conf_until and _ensure_utc(conf_until) <= _ensure_utc(conf_since):
            raise ValueError("`until` must be greater than `since`")

        symbol = pair["symbol"]
        exchange_id = pair["exchange"]
        timeframe_ms = _timeframe_to_ms(TIMEFRAME)
        fetch_now_ms = _now_ms()
        closed_boundary_ms = closed_candle_boundary_ms(fetch_now_ms, timeframe_ms)

        hook = PostgresHook(postgres_conn_id=DB_CFG["postgres_conn_id"])
        conn = hook.get_conn()
        try:
            conn.autocommit = False
            last_ts_ms = load_checkpoint(conn, symbol, exchange_id)
            since_ms = (
                int(_ensure_utc(conf_since).timestamp() * 1000)
                if conf_since
                else _since_from_checkpoint(last_ts_ms)
            )
            until_ms = int(_ensure_utc(conf_until).timestamp() * 1000) if conf_until else None
            until_ms = (
                min(until_ms, closed_boundary_ms) if until_ms is not None else closed_boundary_ms
            )
            logger.info(
                "Backfill fetching %s %s since=%s until=%s",
                exchange_id,
                symbol,
                since_ms,
                until_ms,
            )
            try:
                records = asyncio.run(
                    fetch_for_pair(
                        exchange_id,
                        symbol,
                        since_ms,
                        until_ms,
                        closed_boundary_ms=closed_boundary_ms,
                    )
                )
            except ccxt.BadRequest as exc:
                if exchange_id != "gateio" or not _is_gateio_lookback_error(exc):
                    raise

                retry_since_ms = gateio_retry_since_ms(
                    fetch_now_ms,
                    timeframe_ms,
                    since_ms,
                    max_points=GATEIO_MAX_POINTS,
                )

                if until_ms is not None and until_ms <= retry_since_ms:
                    logger.warning(
                        "Skipping %s %s: gateio lookback limit reached (since=%s, retry_since=%s, until=%s)",
                        exchange_id,
                        symbol,
                        since_ms,
                        retry_since_ms,
                        until_ms,
                    )
                    return

                logger.warning(
                    "Gate.io lookback limit for %s %s (since=%s). Retrying from since=%s with max_points=%s",
                    exchange_id,
                    symbol,
                    since_ms,
                    retry_since_ms,
                    GATEIO_MAX_POINTS,
                )
                records = asyncio.run(
                    fetch_for_pair(
                        exchange_id,
                        symbol,
                        retry_since_ms,
                        until_ms,
                        closed_boundary_ms=closed_boundary_ms,
                    )
                )
            if not records:
                logger.info("No new data for %s %s", exchange_id, symbol)
                return

            inserted = store_records(conn, symbol, exchange_id, records)
            logger.info("Upserted %s rows for %s %s", inserted, exchange_id, symbol)
        finally:
            conn.close()

    sync_pair.expand(pair=get_pairs())
