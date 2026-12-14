from __future__ import annotations

import json
import logging
from typing import Any

from plugins.common.config import load_yaml_config
from plugins.common.http import request_json

LOG = logging.getLogger(__name__)

CONFIG = load_yaml_config("vn_stock_configs/stock_basic_info.yml")["stock_basic_info"]
API_CFG = CONFIG["api"]
DB_CFG = CONFIG["db"]
CHUNK_SIZE = 400


def _normalize_record(rec: dict[str, Any]) -> dict[str, Any]:
    """
    Normalize each record before insert: json.dumps donvikiemtoan if it is not already a string.
    """
    normalized = dict(rec)
    dvkt = normalized.get("donvikiemtoan")
    if dvkt is not None and not isinstance(dvkt, str):
        try:
            normalized["donvikiemtoan"] = json.dumps(dvkt)
        except Exception:
            normalized["donvikiemtoan"] = None
    return normalized


def _fetch_basic_info(api_key: str, code: str) -> dict[str, Any] | None:
    params = {"code": code}
    if api_key:
        params["apikey"] = api_key

    payload = request_json(
        API_CFG["url"],
        params=params,
        timeout=API_CFG.get("timeout", 30),
    )
    if payload is None:
        LOG.warning("No basic info payload for %s", code)
        return None

    record: dict[str, Any] | None = None
    if isinstance(payload, dict):
        if "data" in payload:
            data = payload.get("data")
            if isinstance(data, list) and data:
                record = data[0]
            elif isinstance(data, dict):
                record = data
        else:
            record = payload
    elif isinstance(payload, list) and payload:
        first = payload[0]
        record = first if isinstance(first, dict) else None

    if not record:
        LOG.info("No basic info record for %s", code)
        return None

    return _normalize_record(record)
