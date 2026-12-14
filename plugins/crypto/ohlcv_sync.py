from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from datetime import datetime, timezone
from typing import (
    Any,
)

UTC = timezone.utc

LOG = logging.getLogger(__name__)


def closed_candle_boundary_ms(now_ms: int, timeframe_ms: int) -> int:
    """Return the fixed upper boundary for candles closed at ``now_ms``."""
    if timeframe_ms <= 0:
        raise ValueError("timeframe_ms must be positive")
    return (now_ms // timeframe_ms) * timeframe_ms


def is_gateio_lookback_error(exc: Exception) -> bool:
    """Return True when Gate.io rejects a historical request beyond its 10k-point limit."""
    message = str(exc)
    return "Candlestick too long ago" in message and "10000 points ago" in message


def gateio_retry_since_ms(
    now_ms: int,
    timeframe_ms: int,
    since_ms: int | None,
    *,
    max_points: int = 10_000,
) -> int:
    """Clamp ``since_ms`` inside Gate.io's maximum historical candle window."""
    if timeframe_ms <= 0:
        raise ValueError("timeframe_ms must be positive")
    gate_min_since_ms = now_ms - max(1, max_points) * timeframe_ms
    return max(since_ms, gate_min_since_ms) if since_ms is not None else gate_min_since_ms


def sort_unique_ohlcv_rows(rows: Iterable[Sequence[Any]]) -> list[list[Any]]:
    """Sort raw CCXT OHLCV rows ascending by timestamp, keeping the last duplicate."""
    unique_rows: dict[int, list[Any]] = {}
    for row in rows:
        if not row:
            continue
        unique_rows[int(row[0])] = list(row)
    return [unique_rows[ts] for ts in sorted(unique_rows)]


async def iter_ohlcv_pages(
    exchange: Any,
    market_symbol: str,
    *,
    timeframe: str,
    timeframe_ms: int,
    since_ms: int | None,
    until_ms: int | None,
    limit: int = 1000,
    sleep_floor: float = 0.2,
    sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
    now_ms: Callable[[], int] | None = None,
) -> AsyncIterator[list[list[Any]]]:
    """Yield raw CCXT OHLCV pages with exchange-aware pagination (Bybit, Gate.io, standard)."""
    if timeframe_ms <= 0:
        raise ValueError("timeframe_ms must be positive")

    exchange_id = str(getattr(exchange, "id", "") or "").strip().lower()
    delay = max(float(getattr(exchange, "rateLimit", 0) or 0) / 1000, sleep_floor)

    if exchange_id == "bybit" and since_ms is not None:
        clock = now_ms or (lambda: int(datetime.now(UTC).timestamp() * 1000))
        page_until_ms = until_ms if until_ms is not None else clock()
        while True:
            rows = await exchange.fetch_ohlcv(
                market_symbol,
                timeframe=timeframe,
                since=since_ms,
                limit=limit,
                params={"until": page_until_ms},
            )
            if not rows:
                break
            raw_timestamps = [int(row[0]) for row in rows if row]
            if not raw_timestamps:
                raise RuntimeError("CCXT returned an OHLCV page without timestamps")
            earliest_ts_ms = min(raw_timestamps)
            next_page_until_ms = earliest_ts_ms - 1
            if earliest_ts_ms > since_ms and next_page_until_ms >= page_until_ms:
                raise RuntimeError(
                    f"CCXT pagination did not advance for Bybit {market_symbol} "
                    f"(until={page_until_ms}, earliest={earliest_ts_ms})"
                )
            yield rows
            if earliest_ts_ms <= since_ms:
                break
            page_until_ms = next_page_until_ms
            await sleep(delay)
        return

    cursor_since_ms = since_ms
    while cursor_since_ms is None or until_ms is None or cursor_since_ms < until_ms:
        params: dict[str, Any] = {}
        if exchange_id == "gateio" and cursor_since_ms is not None:
            params["from"] = int(cursor_since_ms / 1000)
            if until_ms is not None:
                page_to_ms = until_ms
                if limit and limit > 0:
                    page_to_ms = min(
                        until_ms,
                        cursor_since_ms + (limit - 1) * timeframe_ms,
                    )
                params["to"] = int(page_to_ms / 1000)

        kwargs: dict[str, Any] = {
            "timeframe": timeframe,
            "since": cursor_since_ms,
            "limit": limit,
        }
        if params:
            kwargs["params"] = params

        rows = await exchange.fetch_ohlcv(market_symbol, **kwargs)
        if not rows:
            break
        raw_timestamps = [int(row[0]) for row in rows if row]
        if not raw_timestamps:
            raise RuntimeError("CCXT returned an OHLCV page without timestamps")
        next_since_ms = max(raw_timestamps) + timeframe_ms
        if cursor_since_ms is not None and next_since_ms <= cursor_since_ms:
            raise RuntimeError("CCXT pagination did not advance")
        yield rows
        cursor_since_ms = next_since_ms
        if until_ms is not None and cursor_since_ms >= until_ms:
            break
        await sleep(delay)


async def fetch_ohlcv_rows(
    exchange: Any,
    market_symbol: str,
    *,
    timeframe: str,
    timeframe_ms: int,
    since_ms: int | None,
    until_ms: int | None,
    limit: int = 1000,
    sleep_floor: float = 0.2,
    sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
    now_ms: Callable[[], int] | None = None,
) -> list[list[Any]]:
    """Collect all paginated CCXT OHLCV rows in [since_ms, until_ms)."""
    all_rows: list[list[Any]] = []
    async for rows in iter_ohlcv_pages(
        exchange,
        market_symbol,
        timeframe=timeframe,
        timeframe_ms=timeframe_ms,
        since_ms=since_ms,
        until_ms=until_ms,
        limit=limit,
        sleep_floor=sleep_floor,
        sleep=sleep,
        now_ms=now_ms,
    ):
        if until_ms is not None:
            all_rows.extend(row for row in rows if not row or int(row[0]) < until_ms)
        else:
            all_rows.extend(rows)
    return all_rows


def normalize_ohlcv_page(
    rows: Iterable[Sequence[Any]],
    *,
    symbol: str,
    exchange: str,
    since_ms: int | None,
    until_ms: int,
    timeframe_ms: int,
    closed_before_ms: int,
) -> list[dict[str, Any]]:
    """Keep closed candles in [since, until), sorted with the last duplicate winning."""
    if timeframe_ms <= 0:
        raise ValueError("timeframe_ms must be positive")
    unique: dict[int, dict[str, Any]] = {}
    for row in rows:
        if len(row) < 6:
            raise ValueError("CCXT OHLCV row must contain timestamp and OHLCV values")
        timestamp_ms = int(row[0])
        if since_ms is not None and timestamp_ms < since_ms:
            continue
        if timestamp_ms >= until_ms or timestamp_ms + timeframe_ms > closed_before_ms:
            continue
        unique[timestamp_ms] = {
            "symbol": symbol,
            "exchange": exchange,
            "timestamp": timestamp_ms,
            "open": row[1],
            "high": row[2],
            "low": row[3],
            "close": row[4],
            "volume": row[5],
            "datetime": datetime.fromtimestamp(timestamp_ms / 1000, tz=UTC),
        }
    return [unique[key] for key in sorted(unique)]


def upsert_ohlcv_page(
    conn,
    *,
    table: str,
    rows: Sequence[Mapping[str, Any]],
    commit: bool = True,
) -> int:
    if not rows:
        return 0
    # Keep normalization and imports usable without the database runtime installed.
    from psycopg2.extras import execute_values

    values = [
        (
            row["symbol"],
            row["exchange"],
            row["timestamp"],
            row["open"],
            row["high"],
            row["low"],
            row["close"],
            row["volume"],
            row["datetime"],
        )
        for row in rows
    ]
    with conn.cursor() as cursor:
        execute_values(
            cursor,
            f"""
            INSERT INTO {table} (
                symbol, exchange, timestamp, open, high, low, close, volume, datetime
            ) VALUES %s
            ON CONFLICT (symbol, exchange, timestamp) DO UPDATE SET
                open = EXCLUDED.open,
                high = EXCLUDED.high,
                low = EXCLUDED.low,
                close = EXCLUDED.close,
                volume = EXCLUDED.volume,
                datetime = EXCLUDED.datetime
            """,
            values,
            page_size=1000,
        )
    if commit:
        conn.commit()
    return len(values)


def upsert_checkpoint(
    conn,
    *,
    table: str,
    symbol: str,
    exchange: str,
    timeframe: str,
    last_ts_ms: int,
    commit: bool = True,
) -> None:
    with conn.cursor() as cursor:
        cursor.execute(
            f"""
            INSERT INTO {table} AS checkpoint (
                symbol, exchange, timeframe, last_ts_ms, updated_at
            ) VALUES (%s, %s, %s, %s, now())
            ON CONFLICT (symbol, exchange, timeframe) DO UPDATE SET
                last_ts_ms = GREATEST(
                    COALESCE(checkpoint.last_ts_ms, EXCLUDED.last_ts_ms),
                    EXCLUDED.last_ts_ms
                ),
                updated_at = now()
            """,
            (symbol, exchange, timeframe, last_ts_ms),
        )
    if commit:
        conn.commit()


def store_ohlcv_with_checkpoint(
    conn,
    *,
    ohlcv_table: str,
    checkpoint_table: str,
    symbol: str,
    exchange: str,
    timeframe: str,
    records: Sequence[Mapping[str, Any]],
) -> int:
    """Commit candles and their monotonic checkpoint in the caller's transaction."""
    if not records:
        return 0
    if conn.autocommit:
        raise ValueError("Atomic OHLCV storage requires autocommit=False")
    try:
        inserted = upsert_ohlcv_page(
            conn,
            table=ohlcv_table,
            rows=records,
            commit=False,
        )
        upsert_checkpoint(
            conn,
            table=checkpoint_table,
            symbol=symbol,
            exchange=exchange,
            timeframe=timeframe,
            last_ts_ms=max(record["timestamp"] for record in records),
            commit=False,
        )
        conn.commit()
        return inserted
    except Exception:
        conn.rollback()
        raise


def load_ohlcv_pairs(
    conn,
    db_cfg: Mapping[str, Any],
    exclude_symbols: Iterable[str] = (),
) -> list[tuple[str, str]]:
    """Shared ingest/monitor roster; preserve legacy and canonical selection."""
    excluded = {str(symbol).strip().upper() for symbol in exclude_symbols}
    target_table = db_cfg.get(
        "cmc_top30_symbol_target_table",
        "raw_crypto_data.cmc_top30_symbol_targets",
    )
    legacy_sql = f"""
    SELECT symbol, available_exchange
    FROM {db_cfg["metadata_table"]}
    WHERE available_exchange IS NOT NULL AND available_exchange <> ''
    """
    target_sql = f"""
    SELECT symbol, selected_exchange
    FROM {target_table}
    WHERE is_canonical IS TRUE
      AND mapping_status = 'resolved'
      AND backfill_status = 'complete'
      AND is_stablecoin IS FALSE
      AND is_wrapped IS FALSE
      AND selected_exchange IS NOT NULL
    """
    with conn.cursor() as cursor:
        cursor.execute(legacy_sql)
        legacy_rows = cursor.fetchall()
        cursor.execute(target_sql)
        target_rows = cursor.fetchall()

    pairs = set()
    excluded_hits = 0
    for symbol, exchange_csv in legacy_rows:
        normalized_symbol = str(symbol).strip().upper()
        if normalized_symbol in excluded:
            excluded_hits += 1
            continue
        for exchange in str(exchange_csv).split(","):
            normalized_exchange = exchange.strip().lower()
            if normalized_exchange:
                pairs.add((normalized_symbol, normalized_exchange))

    for symbol, exchange in target_rows:
        normalized_symbol = str(symbol).strip().upper()
        if normalized_symbol in excluded:
            excluded_hits += 1
            continue
        normalized_exchange = str(exchange).strip().lower()
        if normalized_exchange:
            pairs.add((normalized_symbol, normalized_exchange))

    if excluded_hits:
        LOG.info(
            "Skipped %s pairs due to exclude_symbols=%s",
            excluded_hits,
            sorted(excluded),
        )
    return sorted(pairs)
