from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, List, Mapping, Optional, Sequence


def parse_conf_dt(value: Any, *, field_name: str = "datetime") -> Optional[datetime]:
    """Parse an optional ISO-8601 datetime string from dag_run.conf."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"Invalid {field_name}: expected ISO-8601 string")
    text = value.strip()
    if not text:
        return None
    normalized = f"{text[:-1]}+00:00" if text.endswith(("Z", "z")) else text
    try:
        return datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise ValueError(f"Invalid {field_name} ISO-8601 datetime: {value!r}") from exc


def parse_conf_symbols(value: Any) -> Optional[List[str]]:
    """Parse an optional comma-separated string or collection of symbols."""
    if value is None:
        return None
    if isinstance(value, str):
        symbols = [s.strip().upper() for s in value.split(",") if s.strip()]
    elif isinstance(value, (list, tuple, set)):
        symbols = [str(s).strip().upper() for s in value if str(s).strip()]
    else:
        raise ValueError("`symbols` must be a list or comma-separated string")
    unique_symbols = sorted(set(symbols))
    return unique_symbols or None


def aggregation_window(
    context: Mapping[str, Any],
    *,
    bucket_ms: int,
    lookback_days: int,
    since: Optional[datetime] = None,
    until: Optional[datetime] = None,
    now: Optional[datetime] = None,
) -> tuple[int, int]:
    """Return a UTC, end-exclusive window containing only closed buckets.

    Scheduled/catchup runs end at their interval end. Manual runs retain the
    logical-date default, with explicit since/until overrides for backfills.
    """
    if bucket_ms <= 0 or lookback_days <= 0:
        raise ValueError("bucket_ms and lookback_days must be positive")

    def utc(value: datetime) -> datetime:
        # Coerce pendulum.DateTime (from Airflow context) to stdlib UTC datetime;
        # in Pendulum 3, DateTime.astimezone(timezone.utc) - timedelta strips tzinfo.
        aware = (
            value.replace(tzinfo=timezone.utc)
            if value.tzinfo is None
            else value.astimezone(timezone.utc)
        )
        return datetime(
            aware.year,
            aware.month,
            aware.day,
            aware.hour,
            aware.minute,
            aware.second,
            aware.microsecond,
            tzinfo=timezone.utc,
        )

    run_type = getattr(context.get("dag_run"), "run_type", "scheduled")
    reference = utc(context["logical_date"] if run_type == "manual" else context["data_interval_end"])
    end = utc(until) if until is not None else reference
    start = utc(since) if since is not None else end - timedelta(days=lookback_days)
    if end <= start:
        raise ValueError("End time must be greater than start time for aggregation window")
    closed_end = int(utc(now or datetime.now(timezone.utc)).timestamp() * 1000) // bucket_ms * bucket_ms
    start_ms = int(start.timestamp() * 1000) // bucket_ms * bucket_ms
    end_ms = min(int(end.timestamp() * 1000) // bucket_ms * bucket_ms, closed_end)
    return start_ms, end_ms


def aggregate_ohlcv_window(
    conn,
    *,
    source_table: str,
    target_table: str,
    bucket_ms: int,
    start_ts_ms: int,
    end_ts_ms: int,
    conflict_keys: Sequence[str] = ("symbol", "exchange", "timestamp"),
    symbols: Optional[Sequence[str]] = None,
    exchanges: Optional[Sequence[str]] = None,
) -> int:
    """Aggregate one bounded OHLCV window using the legacy table contract."""
    if end_ts_ms <= start_ts_ms:
        raise ValueError("end_ts_ms must be greater than start_ts_ms")
    if bucket_ms <= 0:
        raise ValueError("bucket_ms must be positive")

    filters = []
    params: List[Any] = [start_ts_ms, end_ts_ms]
    if symbols:
        filters.append(f"{source_table}.symbol = ANY(%s)")
        params.append([str(symbol).upper() for symbol in symbols])
    if exchanges:
        filters.append(f"{source_table}.exchange = ANY(%s)")
        params.append([str(exchange) for exchange in exchanges])
    filter_sql = "".join(f"\n          AND {condition}" for condition in filters)

    sql = f"""
    WITH base AS (
        SELECT
            symbol,
            exchange,
            ({source_table}.timestamp / {bucket_ms}) * {bucket_ms} AS bucket_ts,
            {source_table}.timestamp AS ts,
            open,
            high,
            low,
            close,
            volume,
            ROW_NUMBER() OVER (
                PARTITION BY symbol, exchange,
                    ({source_table}.timestamp / {bucket_ms})
                ORDER BY {source_table}.timestamp ASC
            ) AS rn_asc,
            ROW_NUMBER() OVER (
                PARTITION BY symbol, exchange,
                    ({source_table}.timestamp / {bucket_ms})
                ORDER BY {source_table}.timestamp DESC
            ) AS rn_desc
        FROM {source_table}
        WHERE {source_table}.timestamp >= %s
          AND {source_table}.timestamp < %s
          {filter_sql}
    ),
    aggregated AS (
        SELECT
            symbol,
            exchange,
            bucket_ts AS timestamp,
            MAX(open) FILTER (WHERE rn_asc = 1) AS open,
            MAX(high) AS high,
            MIN(low) AS low,
            MAX(close) FILTER (WHERE rn_desc = 1) AS close,
            SUM(volume) AS volume,
            to_timestamp(bucket_ts / 1000)::timestamptz AS datetime
        FROM base
        GROUP BY symbol, exchange, bucket_ts
    )
    INSERT INTO {target_table} (
        symbol, exchange, timestamp, open, high, low, close, volume, datetime
    )
    SELECT
        symbol, exchange, timestamp, open, high, low, close, volume, datetime
    FROM aggregated
    ON CONFLICT ({", ".join(conflict_keys)})
    DO UPDATE SET
        open = EXCLUDED.open,
        high = EXCLUDED.high,
        low = EXCLUDED.low,
        close = EXCLUDED.close,
        volume = EXCLUDED.volume,
        datetime = EXCLUDED.datetime;
    """
    with conn.cursor() as cursor:
        cursor.execute(sql, tuple(params))
        affected = cursor.rowcount
    conn.commit()
    return affected
