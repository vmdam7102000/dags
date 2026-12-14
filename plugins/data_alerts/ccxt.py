"""CCXT OHLCV presence checks. No Airflow or exchange API dependency."""

from __future__ import annotations

import json
import logging
import re
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Any

from plugins.crypto.ohlcv_sync import load_ohlcv_pairs
from plugins.data_alerts.formatting import build_messages
from plugins.data_alerts.state import (
    CheckResult,
    deliver_messages,
    load_states,
    store_results,
)

UTC = timezone.utc

LOG = logging.getLogger(__name__)

CHECK_ID = "ccxt_ohlcv"
RAW_STEP_MS = 180_000


@dataclass(frozen=True)
class Dataset:
    timeframe: str
    table: str
    step_ms: int
    grace_minutes: int

    def __post_init__(self):
        table_identifier(self.table)
        if self.step_ms <= 0 or self.grace_minutes < 0:
            raise ValueError("Invalid dataset bucket or grace period")


@dataclass(frozen=True)
class MonitorConfig:
    check_id: str = CHECK_ID
    lookback_days: int | None = None
    batch_size: int = 10
    query_timeout_seconds: int = 120
    sample_limit: int = 5
    display_timezone: str = "Asia/Ho_Chi_Minh"
    max_chars: int = 3500
    reminder_cooldown_hours: float = 0.0
    max_messages: int | None = None
    inter_message_delay_seconds: float = 0.0
    title: str = "CCXT — kiểm tra dữ liệu"

    def __post_init__(self):
        if not self.check_id or not str(self.check_id).strip():
            raise ValueError("check_id is required")
        if self.lookback_days is not None and self.lookback_days < 1:
            raise ValueError("lookback_days must be positive")
        if self.batch_size < 1 or self.query_timeout_seconds < 1 or not 1 <= self.sample_limit <= 5:
            raise ValueError("Invalid monitor limits")
        if not 1024 <= self.max_chars <= 3500:
            raise ValueError("max_chars must be between 1024 and 3500")
        if self.reminder_cooldown_hours < 0 or self.inter_message_delay_seconds < 0:
            raise ValueError(
                "reminder_cooldown_hours and inter_message_delay_seconds must be non-negative"
            )
        if self.max_messages is not None and self.max_messages < 1:
            raise ValueError("max_messages must be at least 1")


def table_identifier(table: str) -> str:
    if not re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]*\.[a-zA-Z_][a-zA-Z_0-9]*", table):
        raise ValueError("Expected a schema-qualified table name")
    return ".".join(f'"{part}"' for part in table.split("."))


def entity_key(symbol: str, exchange: str) -> str:
    return json.dumps([symbol, exchange], separators=(",", ":"))


def expected_window(
    baseline_ms: int,
    dataset: Dataset,
    checked_at: datetime,
    *,
    lookback_days: int | None = None,
) -> tuple[int, int]:
    if lookback_days is not None and lookback_days < 1:
        raise ValueError("lookback_days must be positive")
    step = dataset.step_ms
    eligible = int(checked_at.timestamp() * 1000) - dataset.grace_minutes * 60_000
    end = eligible // step * step
    effective_baseline = baseline_ms
    if lookback_days is not None:
        effective_baseline = max(effective_baseline, end - lookback_days * 86_400_000)
    start = (effective_baseline + step - 1) // step * step
    return start, end


def first_raw_timestamp(conn, table: str, symbol: str, exchange: str, closed_end_ms: int):
    with conn.cursor() as cursor:
        cursor.execute(
            f"""SELECT timestamp FROM {table_identifier(table)}
                WHERE symbol = %s AND exchange = %s AND timestamp < %s
                  AND mod(timestamp, %s) = 0
                ORDER BY timestamp LIMIT 1""",
            (symbol, exchange, closed_end_ms, RAW_STEP_MS),
        )
        row = cursor.fetchone()
        return int(row[0]) if row else None


def query_gaps(
    conn,
    dataset: Dataset,
    symbol: str,
    exchange: str,
    start_ms: int,
    end_ms: int,
    sample_limit: int = 5,
):
    """Scan timestamps once; a second indexed tail lookup closes the last gap.

    Only gap summaries leave Postgres, never the full history or an expected
    timestamp series. The missing ranges are [start_ms, end_ms).
    """
    if end_ms <= start_ms:
        return 0, []
    table = table_identifier(dataset.table)
    step = dataset.step_ms
    with conn.cursor() as cursor:
        cursor.execute(
            f"""
            WITH ordered AS (
                SELECT timestamp AS ts,
                       LAG(timestamp, 1, %(prev_init)s::bigint) OVER (ORDER BY timestamp) AS prev
                FROM {table}
                WHERE symbol = %(symbol)s AND exchange = %(exchange)s
                  AND timestamp >= %(start_ms)s AND timestamp < %(end_ms)s
                  AND mod(timestamp, %(step)s) = 0
            ), gaps AS (
                SELECT prev + %(step)s AS start_ms, ts AS end_ms
                FROM ordered WHERE ts - prev > %(step)s
                UNION ALL
                SELECT COALESCE((
                    SELECT timestamp + %(step)s FROM {table}
                    WHERE symbol = %(symbol)s AND exchange = %(exchange)s
                      AND timestamp >= %(start_ms)s AND timestamp < %(end_ms)s
                      AND mod(timestamp, %(step)s) = 0
                    ORDER BY timestamp DESC LIMIT 1
                ), %(start_ms)s), %(end_ms)s
            ), counted AS (
                SELECT start_ms, end_ms, (end_ms - start_ms) / %(step)s AS count
                FROM gaps WHERE end_ms > start_ms
            )
            SELECT COALESCE(SUM(count), 0), COALESCE((
                SELECT json_agg(sample ORDER BY start_ms DESC) FROM (
                    SELECT start_ms, end_ms, count FROM counted
                    ORDER BY start_ms DESC LIMIT %(sample_limit)s
                ) AS sample
            ), '[]'::json) FROM counted
            """,
            {
                "prev_init": start_ms - step,
                "symbol": symbol,
                "exchange": exchange,
                "start_ms": start_ms,
                "end_ms": end_ms,
                "step": step,
                "sample_limit": sample_limit,
            },
        )
        count, gaps = cursor.fetchone()
        return int(count), gaps


def check_pair(
    conn,
    dataset: Dataset,
    symbol: str,
    exchange: str,
    baseline_ms,
    checked_at: datetime,
    sample_limit: int = 5,
    *,
    check_id: str = CHECK_ID,
    lookback_days: int | None = None,
):
    details = {
        "timeframe": dataset.timeframe,
        "symbol": symbol,
        "exchange": exchange,
        "baseline_ms": baseline_ms,
        "missing_count": None,
        "gaps": [],
    }
    if baseline_ms is None:
        status = "missing" if dataset.timeframe == "3m" else "pending"
        details["reason"] = "NO_DATA" if status == "missing" else "NEEDS_RAW_BASELINE"
    else:
        start, end = expected_window(baseline_ms, dataset, checked_at, lookback_days=lookback_days)
        details.update(
            start_ms=start, end_ms=end, expected_count=max(0, (end - start) // dataset.step_ms)
        )
        if end <= start:
            status = "pending"
            details.update(reason="NOT_DUE", missing_count=0)
        else:
            count, gaps = query_gaps(conn, dataset, symbol, exchange, start, end, sample_limit)
            status = "missing" if count else "ok"
            reason = (
                "NO_DATA"
                if count == details["expected_count"]
                else ("GAPS" if count else "COMPLETE")
            )
            details.update(reason=reason, missing_count=count, gaps=gaps)
    return CheckResult(
        check_id, dataset.table, entity_key(symbol, exchange), status, checked_at, details
    )


def _begin_read_tx(conn, *, query_timeout_seconds: int, read_only: bool) -> None:
    with conn.cursor() as cursor:
        if read_only:
            cursor.execute("SET TRANSACTION READ ONLY")
        cursor.execute(
            "SELECT set_config('statement_timeout', %s, true)",
            (f"{query_timeout_seconds}s",),
        )


def run_monitor(
    conn,
    *,
    ingest_config: Mapping,
    datasets: Sequence[Dataset],
    run_id: str,
    send: Callable[[str], None] | None = None,
    dry_run: bool = False,
    checked_at: datetime | None = None,
    log_url: str = "",
    config: MonitorConfig | None = None,
    **overrides: Any,
) -> dict:
    if not datasets:
        raise ValueError("Invalid monitor limits or empty dataset list")
    if len({dataset.table for dataset in datasets}) != len(datasets):
        raise ValueError("Dataset tables must be unique")
    if (
        ingest_config["api"].get("timeframe", "3m") != "3m"
        or ingest_config["db"].get("symbol_quote", "USDT").upper() != "USDT"
    ):
        raise ValueError("Monitor requires the 3m USDT ingest configuration")
    cfg = replace(config, **overrides) if config is not None else MonitorConfig(**overrides)
    checked_at = checked_at or datetime.now(UTC)
    if checked_at.tzinfo is None:
        raise ValueError("checked_at must be timezone-aware")
    started = time.monotonic()
    conn.autocommit = False
    try:
        _begin_read_tx(conn, query_timeout_seconds=cfg.query_timeout_seconds, read_only=dry_run)
        previous = load_states(conn, cfg.check_id, allow_missing=dry_run)
        pairs = load_ohlcv_pairs(
            conn, ingest_config["db"], ingest_config["api"].get("exclude_symbols", [])
        )
        conn.rollback()
        if not pairs:
            raise RuntimeError(
                "No ingest pairs found; refusing to publish an empty successful scan"
            )
        baselines = {}
        for state in previous.values():
            baseline = state["details"].get("baseline_ms")
            if baseline is not None:
                key = state["entity_key"]
                baselines[key] = min(baseline, baselines.get(key, baseline))
        results = []
        raw_table = ingest_config["db"]["target_table"]
        closed_end = int(checked_at.timestamp() * 1000) // RAW_STEP_MS * RAW_STEP_MS
        for offset in range(0, len(pairs), cfg.batch_size):
            _begin_read_tx(conn, query_timeout_seconds=cfg.query_timeout_seconds, read_only=dry_run)
            for symbol, exchange in pairs[offset : offset + cfg.batch_size]:
                key = entity_key(symbol, exchange)
                observed = first_raw_timestamp(conn, raw_table, symbol, exchange, closed_end)
                candidates = [
                    value for value in (observed, baselines.get(key)) if value is not None
                ]
                baseline = min(candidates) if candidates else None
                for dataset in datasets:
                    results.append(
                        check_pair(
                            conn,
                            dataset,
                            symbol,
                            exchange,
                            baseline,
                            checked_at,
                            cfg.sample_limit,
                            check_id=cfg.check_id,
                            lookback_days=cfg.lookback_days,
                        )
                    )
            conn.rollback()
            LOG.info(
                "CCXT scan: %s/%s pairs checked",
                min(offset + cfg.batch_size, len(pairs)),
                len(pairs),
            )
        messages = build_messages(
            results,
            previous,
            run_id,
            timezone=cfg.display_timezone,
            log_url=log_url,
            max_chars=cfg.max_chars,
            title=cfg.title,
            reminder_cooldown_hours=cfg.reminder_cooldown_hours,
            max_messages=cfg.max_messages,
        )
        summary = {
            "dry_run": dry_run,
            "check_id": cfg.check_id,
            "lookback_days": cfg.lookback_days,
            "pairs": len(pairs),
            "checks": len(results),
            "missing": sum(r.status == "missing" for r in results),
            "pending": sum(r.status == "pending" for r in results),
            "messages": len(messages),
        }
        if dry_run:
            for message, _ in messages:
                LOG.info("[DRY RUN] %s", message)
            conn.rollback()
        else:
            if messages and send is None:
                raise ValueError("A sender is required when notifications are due")
            with conn.cursor() as cursor:
                cursor.execute(
                    "SELECT set_config('statement_timeout', %s, true)",
                    (f"{cfg.query_timeout_seconds}s",),
                )
            store_results(
                conn, results, check_id=cfg.check_id, datasets=[d.table for d in datasets]
            )
            deliver_messages(
                conn,
                messages,
                run_id,
                send,
                inter_message_delay_seconds=cfg.inter_message_delay_seconds,
            )
        summary["duration_seconds"] = round(time.monotonic() - started, 3)
        LOG.info("CCXT monitor result: %s", json.dumps(summary))
        return summary
    except Exception:
        conn.rollback()
        raise
