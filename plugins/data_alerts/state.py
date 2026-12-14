"""Persistence and delivery policy shared by data monitors.

Checkers supply results; only successfully checked entities may recover. Sending
and DB receipts are deliberately separate: a crash between them may duplicate a
message, but a failed send never suppresses the next attempt.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any


@dataclass(frozen=True)
class CheckResult:
    check_id: str
    dataset: str
    entity_key: str
    status: str
    checked_at: datetime
    details: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        if self.status not in {"ok", "missing", "pending"}:
            raise ValueError("CheckResult status must be ok, missing, or pending")
        if self.checked_at.tzinfo is None:
            raise ValueError("checked_at must be timezone-aware")

    @property
    def key(self) -> tuple[str, str, str]:
        return self.check_id, self.dataset, self.entity_key


def load_states(conn, check_id: str, *, allow_missing: bool = False) -> dict:
    with conn.cursor() as cursor:
        cursor.execute("SELECT to_regclass('monitoring.data_alert_state')")
        if cursor.fetchone()[0] is None:
            if allow_missing:
                return {}
            raise RuntimeError("Apply the data_alert_state migration before running the monitor")
        cursor.execute(
            """SELECT check_id, dataset, entity_key, status, checked_at, details,
                      last_notified_status, last_notified_run_id, last_notified_at
               FROM monitoring.data_alert_state WHERE check_id = %s""",
            (check_id,),
        )
        columns = (
            "check_id",
            "dataset",
            "entity_key",
            "status",
            "checked_at",
            "details",
            "last_notified_status",
            "last_notified_run_id",
            "last_notified_at",
        )
        return {tuple(row[:3]): dict(zip(columns, row, strict=False)) for row in cursor.fetchall()}


def _gap_metrics(details: Mapping[str, Any] | None) -> tuple[int | None, int | None]:
    details = details or {}
    count = details.get("missing_count")
    gap_ends = [int(gap["end_ms"]) for gap in details.get("gaps", []) if "end_ms" in gap]
    return (int(count) if count is not None else None), (max(gap_ends) if gap_ends else None)


def _is_escalated(result: CheckResult, previous: Mapping[str, Any]) -> bool:
    prev_details = previous.get("details") or {}
    curr_count, curr_gap_end = _gap_metrics(result.details)
    if "notified_missing_count" in prev_details:
        prev_count = prev_details["notified_missing_count"]
        if curr_count is not None and (prev_count is None or curr_count > int(prev_count)):
            return True
    if "notified_latest_gap_end_ms" in prev_details:
        prev_gap_end = prev_details["notified_latest_gap_end_ms"]
        if curr_gap_end is not None and (prev_gap_end is None or curr_gap_end > int(prev_gap_end)):
            return True
    return False


def notification_kind(
    result: CheckResult,
    previous: Mapping | None,
    run_id: str,
    *,
    reminder_cooldown_hours: float = 0,
) -> str | None:
    if reminder_cooldown_hours < 0:
        raise ValueError("reminder_cooldown_hours must be non-negative")
    previous = previous or {}
    if result.status == "pending":
        return None
    if previous.get("status") == "inactive":
        return "opened" if result.status == "missing" else None
    if (
        previous.get("last_notified_run_id") == run_id
        and previous.get("last_notified_status") == result.status
    ):
        return None
    notified = previous.get("last_notified_status")
    if result.status == "missing":
        if notified != "missing" or previous.get("status") == "inactive":
            return "opened"
        if reminder_cooldown_hours > 0 and not _is_escalated(result, previous):
            last_at = previous.get("last_notified_at")
            if last_at is not None and (result.checked_at - last_at) < timedelta(
                hours=reminder_cooldown_hours
            ):
                return None
        return "reminder"
    if notified == "missing" and previous.get("status") != "inactive":
        return "recovered"
    return None


def store_results(
    conn, results: Sequence[CheckResult], *, check_id: str, datasets: Sequence[str]
) -> None:
    """Publish a complete successful scan atomically; preserve delivery receipts."""
    if not results:
        raise ValueError("An empty scan cannot update alert state")
    if len({result.key for result in results}) != len(results):
        raise ValueError("Duplicate check results")
    if any(result.check_id != check_id for result in results) or {
        r.dataset for r in results
    } != set(datasets):
        raise ValueError("Check results do not belong to the requested scope")
    try:
        with conn.cursor() as cursor:
            for dataset in datasets:
                cursor.execute(
                    """UPDATE monitoring.data_alert_state SET status = 'inactive'
                       WHERE check_id = %s AND dataset = %s
                         AND NOT (entity_key = ANY(%s))""",
                    (check_id, dataset, [r.entity_key for r in results if r.dataset == dataset]),
                )
            for result in results:
                cursor.execute(
                    """INSERT INTO monitoring.data_alert_state AS state
                       (check_id, dataset, entity_key, status, checked_at, details)
                       VALUES (%s, %s, %s, %s, %s, %s::jsonb)
                       ON CONFLICT (check_id, dataset, entity_key) DO UPDATE SET
                         status = EXCLUDED.status, checked_at = EXCLUDED.checked_at,
                         details = CASE WHEN state.status = 'inactive'
                           THEN EXCLUDED.details
                           ELSE EXCLUDED.details || COALESCE(
                             (SELECT jsonb_object_agg(key, value)
                              FROM jsonb_each(state.details)
                              WHERE key IN ('notified_missing_count', 'notified_latest_gap_end_ms')),
                             '{}'::jsonb
                           )
                         END,
                         last_notified_at = CASE WHEN state.status = 'inactive'
                           THEN NULL ELSE state.last_notified_at END,
                         last_notified_status = CASE WHEN state.status = 'inactive'
                           THEN NULL ELSE state.last_notified_status END,
                         last_notified_run_id = CASE WHEN state.status = 'inactive'
                           THEN NULL ELSE state.last_notified_run_id END""",
                    (*result.key, result.status, result.checked_at, json.dumps(result.details)),
                )
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def deliver_messages(
    conn,
    messages,
    run_id: str,
    send: Callable[[str], None],
    *,
    inter_message_delay_seconds: float = 0.0,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    if inter_message_delay_seconds < 0:
        raise ValueError("inter_message_delay_seconds must be non-negative")
    for index, (text, results) in enumerate(messages):
        if index > 0 and inter_message_delay_seconds > 0:
            sleep(inter_message_delay_seconds)
        send(text)
        try:
            with conn.cursor() as cursor:
                for result in results:
                    notified_count, notified_gap_end = _gap_metrics(result.details)
                    receipt_details = json.dumps(
                        {
                            "notified_missing_count": notified_count,
                            "notified_latest_gap_end_ms": notified_gap_end,
                        }
                    )
                    cursor.execute(
                        """UPDATE monitoring.data_alert_state
                           SET last_notified_at = %s, last_notified_status = %s,
                               last_notified_run_id = %s,
                               details = details || %s::jsonb
                           WHERE check_id = %s AND dataset = %s AND entity_key = %s""",
                        (result.checked_at, result.status, run_id, receipt_details, *result.key),
                    )
            conn.commit()
        except Exception:
            conn.rollback()
            raise


def __getattr__(name: str):
    """Preserve legacy imports of formatting helpers from plugins.data_alerts.state."""
    if name in {"build_messages", "format_result"}:
        from plugins.data_alerts import formatting

        return getattr(formatting, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
