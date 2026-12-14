from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from plugins.common.config import load_yaml_config

UTC = timezone.utc

CONFIG = load_yaml_config("crypto_configs/cmc_global_metrics.yml")["sync_cmc_global_metrics_dag"]
API_CFG = CONFIG["api"]
DB_CFG = CONFIG["db"]
COLUMN_MAPPINGS = DB_CFG["columns"]


def _safe_float(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _extract_from_path(entry: dict[str, Any], path: list[str]) -> Any:
    value: Any = entry
    for key in path:
        if not isinstance(value, dict):
            return None
        value = value.get(key)
        if value is None:
            return None
    return value


def _normalize_timestamp(ts: Any) -> int | None:
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
    except ValueError:
        return None
    dt_utc = dt.astimezone(UTC)
    normalized_dt = datetime(
        dt_utc.year,
        dt_utc.month,
        dt_utc.day,
        tzinfo=UTC,
    )
    return int(normalized_dt.timestamp() * 1000)


def _normalize_quote(entry: dict[str, Any]) -> dict[str, Any] | None:
    record: dict[str, Any] = {}
    for mapping in COLUMN_MAPPINGS:
        json_key = mapping["json_key"]
        path = mapping.get("source_path") or [json_key]
        raw_value = _extract_from_path(entry, path)

        if mapping.get("value_type") == "float":
            record[json_key] = _safe_float(raw_value)
        else:
            record[json_key] = raw_value

    if "timestamp" in record:
        record["timestamp"] = _normalize_timestamp(record["timestamp"])
    if "quote_timestamp" in record:
        record["quote_timestamp"] = _normalize_timestamp(record["quote_timestamp"])

    if not record.get("timestamp"):
        return None
    return record
