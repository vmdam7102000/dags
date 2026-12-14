"""Alert message formatting and Telegram digest packing."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from zoneinfo import ZoneInfo

from plugins.data_alerts.state import CheckResult, notification_kind


def _utf16_units(text: str) -> int:
    return len(text.encode("utf-16-le")) // 2


def _truncate_utf16(text: str, limit: int) -> str:
    if _utf16_units(text) <= limit:
        return text
    if limit <= 1:
        return "…"[: max(0, limit)]
    return text.encode("utf-16-le")[: (limit - 1) * 2].decode("utf-16-le", errors="ignore") + "…"


def _local_time(value, timezone: str) -> str:
    if value is None:
        return "n/a"
    if isinstance(value, int | float):
        value = datetime.fromtimestamp(value / 1000, ZoneInfo("UTC"))
    return value.astimezone(ZoneInfo(timezone)).strftime("%Y-%m-%d %H:%M:%S %z")


def _entity_label(result: CheckResult) -> str:
    details = result.details
    if "symbol" in details and "exchange" in details:
        return f"{details['symbol']}/{details['exchange']}"
    return result.entity_key


def format_result(result: CheckResult, kind: str, timezone: str) -> str:
    labels = {"opened": "MỚI PHÁT HIỆN", "reminder": "VẪN THIẾU", "recovered": "ĐÃ HỒI PHỤC"}
    details = result.details
    entity = _entity_label(result)
    lines = [f"[{labels[kind]}] {details.get('timeframe', result.dataset)} | {entity}"]
    count = details.get("missing_count")
    lines.append(
        f"Thiếu: {count if count is not None else 'chưa có dữ liệu'} nến; {details.get('reason', '')}"
    )
    if details.get("start_ms") is not None:
        lines.append(
            f"Khoảng kiểm tra [đầu, cuối): {_local_time(details['start_ms'], timezone)}"
            f" → {_local_time(details['end_ms'], timezone)}"
        )
    for gap in details.get("gaps", []):
        lines.append(
            f"  [{_local_time(gap['start_ms'], timezone)}, {_local_time(gap['end_ms'], timezone)}): {gap['count']} nến"
        )
    lines.append(f"Kiểm tra: {_local_time(result.checked_at, timezone)}")
    return "\n".join(lines)


def _format_compact_result(result: CheckResult, kind: str, timezone: str) -> str:
    labels = {"opened": "MỚI", "reminder": "VẪN THIẾU", "recovered": "HỒI PHỤC"}
    details = result.details
    tf = details.get("timeframe", result.dataset)
    entity = _entity_label(result)
    count = details.get("missing_count")
    count_str = f"{count} nến" if count is not None else "chưa có dữ liệu"
    reason = details.get("reason", "")
    gaps = details.get("gaps") or []
    gap_start = gaps[0].get("start_ms") if gaps and isinstance(gaps[0], Mapping) else None
    gap_note = f" | gần nhất {_local_time(gap_start, timezone)}" if gap_start is not None else ""
    return f"[{labels[kind]}] {tf} | {entity}: {count_str} ({reason}){gap_note}"


def _summary_line(items: Sequence[tuple[CheckResult, str]]) -> str:
    counts = {"opened": 0, "recovered": 0, "reminder": 0}
    tf_counts: dict[str, int] = {}
    for result, kind in items:
        counts[kind] += 1
        tf = str(result.details.get("timeframe", result.dataset))
        tf_counts[tf] = tf_counts.get(tf, 0) + 1
    tf_summary = ", ".join(f"{tf}={n}" for tf, n in tf_counts.items())
    return (
        f"Tổng quan: {len(items)} cảnh báo "
        f"(Mới: {counts['opened']}, Hồi phục: {counts['recovered']}, Vẫn thiếu: {counts['reminder']}) "
        f"| Khung: {tf_summary}"
    )


def _pack_detailed_messages(
    items: Sequence[tuple[CheckResult, str]],
    *,
    header: str,
    timezone: str,
    max_chars: int,
) -> list[tuple[str, list[CheckResult]]]:
    messages: list[tuple[str, list[CheckResult]]] = []
    entries: list[str] = []
    covered: list[CheckResult] = []
    entry_limit = max_chars - _utf16_units(header) - 2
    for result, kind in items:
        entry = _truncate_utf16(format_result(result, kind, timezone), entry_limit)
        candidate = header + "\n\n" + "\n\n".join(entries + [entry])
        if entries and _utf16_units(candidate) > max_chars:
            messages.append((header + "\n\n" + "\n\n".join(entries), covered))
            entries, covered = [], []
        entries.append(entry)
        covered.append(result)
    if entries:
        messages.append((header + "\n\n" + "\n\n".join(entries), covered))
    return messages


def _pack_compact_messages(
    items: Sequence[tuple[CheckResult, str]],
    *,
    header: str,
    timezone: str,
    max_chars: int,
    max_messages: int,
) -> list[tuple[str, list[CheckResult]]]:
    priority = {"opened": 0, "recovered": 1, "reminder": 2}
    prioritized = sorted(items, key=lambda item: priority[item[1]])
    summary = _truncate_utf16(_summary_line(prioritized), max_chars // 4)
    first_prefix = f"{header}\n{summary}"
    footer_max = f"... và {len(prioritized)} mục khác (xem chi tiết tại Airflow log)"

    messages: list[tuple[str, list[CheckResult]]] = []
    page_idx = 0
    prefix = first_prefix
    entries: list[str] = []
    covered: list[CheckResult] = []

    def _entry_for_page(
        result: CheckResult, kind: str, page_idx: int, remaining_after: int, prefix: str
    ) -> str:
        reserve = (
            _utf16_units(footer_max) + 1
            if page_idx == max_messages - 1 and remaining_after > 0
            else 0
        )
        limit = max(64, max_chars - _utf16_units(prefix) - 2 - reserve)
        return _truncate_utf16(_format_compact_result(result, kind, timezone), limit)

    for idx, (result, kind) in enumerate(prioritized):
        remaining_after = len(prioritized) - idx - 1

        entry = _entry_for_page(result, kind, page_idx, remaining_after, prefix)
        if page_idx < max_messages - 1:
            candidate = prefix + "\n\n" + "\n".join(entries + [entry])
            if entries and _utf16_units(candidate) > max_chars:
                messages.append((prefix + "\n\n" + "\n".join(entries), covered))
                page_idx += 1
                prefix = header
                entries, covered = [], []
                entry = _entry_for_page(result, kind, page_idx, remaining_after, prefix)

        if page_idx == max_messages - 1:
            extra = [footer_max] if remaining_after > 0 else []
            candidate = prefix + "\n\n" + "\n".join(entries + [entry, *extra])
            if _utf16_units(candidate) > max_chars:
                remaining_now = len(prioritized) - idx
                footer = _truncate_utf16(
                    f"... và {remaining_now} mục khác (xem chi tiết tại Airflow log)",
                    max_chars - _utf16_units(prefix) - 2,
                )
                entries.append(footer)
                covered.extend(item[0] for item in prioritized[idx:])
                break

        entries.append(entry)
        covered.append(result)

    if entries:
        messages.append((prefix + "\n\n" + "\n".join(entries), covered))
    return messages


def build_messages(
    results: Sequence[CheckResult],
    previous: Mapping,
    run_id: str,
    *,
    timezone: str = "Asia/Ho_Chi_Minh",
    log_url: str = "",
    max_chars: int = 3500,
    title: str = "Kiểm tra dữ liệu",
    reminder_cooldown_hours: float = 0,
    max_messages: int | None = None,
) -> list[tuple[str, list[CheckResult]]]:
    """Pack alert entries within Telegram limits and optionally compact large outages."""
    if not 1024 <= max_chars <= 3500:
        raise ValueError("max_chars must be between 1024 and 3500")
    if max_messages is not None and max_messages < 1:
        raise ValueError("max_messages must be at least 1")

    items: list[tuple[CheckResult, str]] = []
    for result in results:
        kind = notification_kind(
            result,
            previous.get(result.key),
            run_id,
            reminder_cooldown_hours=reminder_cooldown_hours,
        )
        if kind is not None:
            items.append((result, kind))
    if not items:
        return []

    header = title
    if log_url:
        header += "\nLog: " + log_url
    header = _truncate_utf16(header, max_chars // 3)

    detailed = _pack_detailed_messages(
        items,
        header=header,
        timezone=timezone,
        max_chars=max_chars,
    )
    if max_messages is None or len(detailed) <= max_messages:
        return detailed
    return _pack_compact_messages(
        items,
        header=header,
        timezone=timezone,
        max_chars=max_chars,
        max_messages=max_messages,
    )
