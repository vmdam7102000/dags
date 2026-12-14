from __future__ import annotations

import logging
from collections.abc import Sequence
from typing import Any

from plugins.common.config import load_yaml_config
from plugins.common.http import request_json

LOG = logging.getLogger(__name__)

CONFIG = load_yaml_config("vn_stock_configs/financial_indicators_non_financial.yml")[
    "financial_indicators_non_financial"
]
API_CFG = CONFIG["api"]
DB_CFG = CONFIG["db"]
CHUNK_SIZE = 400  # keep number of batches under core.max_map_length


def _build_columns_map(columns: Sequence[Any]) -> list[dict[str, str]]:
    if not columns:
        return []
    if isinstance(columns[0], dict):
        return list(columns)
    return [{"json_key": str(col), "column": str(col)} for col in columns]


COLUMNS_MAP = _build_columns_map(DB_CFG["columns"])


def _normalize_records(records: list[dict[str, Any]], code: str) -> list[dict[str, Any]]:
    normalized: list[dict[str, Any]] = []
    for rec in records:
        if not isinstance(rec, dict):
            continue
        if not rec.get("mack"):
            rec = dict(rec)
            rec["mack"] = code
        normalized.append(rec)
    return normalized


def _fetch_financial_indicators(api_key: str, code: str) -> list[dict[str, Any]]:
    params = {
        "code": code,
        "type": API_CFG.get("type", "ttm"),
    }
    if api_key:
        params["apikey"] = api_key

    payload = request_json(
        API_CFG["url"],
        params=params,
        timeout=API_CFG.get("timeout", 30),
    )
    if payload is None:
        LOG.warning("No financial indicators payload for %s", code)
        return []

    records = payload.get("data", payload) if isinstance(payload, dict) else payload

    if not records:
        LOG.info("No financial indicators records for %s", code)
        return []

    if isinstance(records, dict):
        return _normalize_records([records], code)
    if isinstance(records, list):
        return _normalize_records([r for r in records if isinstance(r, dict)], code)

    LOG.info("Unexpected financial indicators payload type for %s", code)
    return []
