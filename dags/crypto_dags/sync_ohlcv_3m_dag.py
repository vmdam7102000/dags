# dags/crypto/sync_crypto_ohlcv_3m_dag_dag.py
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import ccxt.async_support as ccxt
from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook

from plugins.utils.config_loader import load_yaml_config
from plugins.utils.ohlcv_sync import (
    closed_candle_boundary_ms,
    fetch_ohlcv_rows,
    load_ohlcv_pairs,
    normalize_ohlcv_page,
    store_ohlcv_with_checkpoint,
)


CONFIG = load_yaml_config("crypto_configs/ccxt_ohlcv_3m.yml")["ccxt_ohlcv_3m"]
API_CFG = CONFIG["api"]
DB_CFG = CONFIG["db"]

TIMEFRAME: str = API_CFG.get("timeframe", "3m")
BATCH_LIMIT: int = int(API_CFG.get("limit", 1000))
TIMEFRAME_MS = 3 * 60 * 1000
SLEEP_FLOOR: float = float(API_CFG.get("rate_limit_floor", 0.2))
QUOTE = str(DB_CFG.get("symbol_quote", "USDT")).upper()
POOL_NAME: str = API_CFG.get("pool_name", "ccxt_ohlcv_pool")
PAIR_TASK_CONCURRENCY: int = int(API_CFG.get("task_concurrency", 3))
EXCLUDE_SYMBOLS = {
    str(symbol).strip().upper()
    for symbol in API_CFG.get("exclude_symbols", [])
    if str(symbol).strip()
}

if TIMEFRAME != "3m":
    raise ValueError("The incremental OHLCV DAG only supports the 3m timeframe")
if QUOTE != "USDT":
    raise ValueError(
        "CMC Top 50 (legacy cmc_top30 contract) requires SYMBOL/USDT markets"
    )

logger = logging.getLogger("ccxt_ohlcv_3m_dag")
if not logger.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)


def _now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def _since_from_checkpoint(last_ts_ms: Optional[int]) -> Optional[int]:
    if last_ts_ms is not None:
        return int(last_ts_ms) + TIMEFRAME_MS
    try:
        since_days = int(API_CFG.get("since_days") or 0)
    except (TypeError, ValueError):
        since_days = 0
    if since_days > 0:
        cutoff = datetime.now(timezone.utc) - timedelta(days=since_days)
        return int(cutoff.timestamp() * 1000)
    return None


def load_pairs(conn) -> List[Tuple[str, str]]:
    return load_ohlcv_pairs(conn, DB_CFG, EXCLUDE_SYMBOLS)

def load_checkpoint(conn, symbol: str, exchange_id: str) -> Optional[int]:
    """Prefer the real OHLCV tail so existing history is never backdated."""
    sql = f"""
    SELECT COALESCE(
        (
            SELECT MAX(price.timestamp)
            FROM {DB_CFG['target_table']} AS price
            WHERE price.symbol = %s AND price.exchange = %s
        ),
        (
            SELECT checkpoint.last_ts_ms
            FROM {DB_CFG['checkpoint_table']} AS checkpoint
            WHERE checkpoint.symbol = %s
              AND checkpoint.exchange = %s
              AND checkpoint.timeframe = %s
        )
    )
    """
    with conn.cursor() as cursor:
        cursor.execute(
            sql,
            (symbol, exchange_id, symbol, exchange_id, TIMEFRAME),
        )
        row = cursor.fetchone()
    return int(row[0]) if row and row[0] is not None else None


def store_records(conn, symbol: str, exchange_id: str, records: List[Dict[str, Any]]) -> int:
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
    ccxt_pair: str,
    since_ms: Optional[int],
    until_ms: int,
) -> List[List[Any]]:
    return await fetch_ohlcv_rows(
        exchange,
        ccxt_pair,
        timeframe=TIMEFRAME,
        timeframe_ms=TIMEFRAME_MS,
        since_ms=since_ms,
        until_ms=until_ms,
        limit=BATCH_LIMIT,
        sleep_floor=SLEEP_FLOOR,
        sleep=asyncio.sleep,
        now_ms=_now_ms,
    )


async def fetch_for_pair(
    exchange_id: str,
    symbol: str,
    since_ms: Optional[int],
    *,
    closed_boundary_ms: Optional[int] = None,
) -> List[Dict[str, Any]]:
    if closed_boundary_ms is None:
        closed_boundary_ms = closed_candle_boundary_ms(_now_ms(), TIMEFRAME_MS)
    if since_ms is not None and since_ms >= closed_boundary_ms:
        return []
    exchange_class = getattr(ccxt, exchange_id, None)
    if not exchange_class:
        raise ValueError(f"Exchange {exchange_id} not found in ccxt")
    ccxt_pair = f"{symbol}/{QUOTE}"
    exchange = exchange_class({"enableRateLimit": True})
    try:
        markets = await exchange.load_markets()
        market = markets.get(ccxt_pair)
        if market is None or market.get("spot") is not True:
            raise ValueError(f"Exact spot market {ccxt_pair} not found on {exchange_id}")
        rows = await _fetch_ohlcv(exchange, ccxt_pair, since_ms, closed_boundary_ms)
    finally:
        await exchange.close()

    return normalize_ohlcv_page(
        rows,
        symbol=symbol,
        exchange=exchange_id,
        since_ms=since_ms,
        until_ms=closed_boundary_ms,
        timeframe_ms=TIMEFRAME_MS,
        closed_before_ms=closed_boundary_ms,
    )


with DAG(
    dag_id="sync_crypto_ohlcv_3m_dag",
    description=(
        "Sync legacy Top 100 and CMC Top 50 SYMBOL/USDT OHLCV incrementally "
        "using legacy cmc_top30 names"
    ),
    default_args={
        "owner": "crypto-data",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    schedule_interval="*/3 * * * *",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    concurrency=PAIR_TASK_CONCURRENCY,
    max_active_runs=1,
    tags=["crypto", "ccxt", "ohlcv", "3m"],
) as dag:

    @task
    def get_pairs() -> List[Dict[str, str]]:
        hook = PostgresHook(postgres_conn_id=DB_CFG["postgres_conn_id"])
        conn = hook.get_conn()
        try:
            conn.autocommit = False
            pairs = load_pairs(conn)
            if not pairs:
                raise ValueError("No symbol/exchange pairs found for 3m sync")
            logger.info("Loaded %s unique symbol/exchange pairs to sync", len(pairs))
            return [
                {"symbol": symbol, "exchange": exchange}
                for symbol, exchange in pairs
            ]
        finally:
            conn.close()

    @task(pool=POOL_NAME)
    def sync_pair(pair: Dict[str, str]) -> None:
        symbol = pair["symbol"]
        exchange_id = pair["exchange"]

        hook = PostgresHook(postgres_conn_id=DB_CFG["postgres_conn_id"])
        conn = hook.get_conn()
        try:
            conn.autocommit = False
            last_ts_ms = load_checkpoint(conn, symbol, exchange_id)
            since_ms = _since_from_checkpoint(last_ts_ms)
            closed_boundary_ms = closed_candle_boundary_ms(_now_ms(), TIMEFRAME_MS)
            logger.info(
                "Fetching %s %s/%s since=%s closed_boundary=%s",
                exchange_id, symbol, QUOTE, since_ms, closed_boundary_ms,
            )

            records = asyncio.run(fetch_for_pair(
                exchange_id, symbol, since_ms, closed_boundary_ms=closed_boundary_ms,
            ))
            if not records:
                logger.info("No new closed data for %s %s", exchange_id, symbol)
                return

            inserted = store_records(conn, symbol, exchange_id, records)
            logger.info(
                "Upserted %s rows for %s %s since=%s closed_boundary=%s",
                inserted, exchange_id, symbol, since_ms, closed_boundary_ms,
            )
        finally:
            conn.close()

    sync_pair.expand(pair=get_pairs())
