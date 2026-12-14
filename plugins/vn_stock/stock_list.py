from __future__ import annotations

import logging
from typing import Any

from plugins.common.config import load_yaml_config
from plugins.common.http import request_json

LOG = logging.getLogger(__name__)

CONFIG = load_yaml_config("vn_stock_configs/stock_list.yml")["stock_list"]
API_CFG = CONFIG["api"]
DB_CFG = CONFIG["db"]


def _fetch_exchange(exchange: str) -> list[dict[str, Any]]:
    payload = request_json(
        API_CFG["url"],
        params={"san": exchange},
        timeout=API_CFG.get("timeout", 30),
    )
    if not isinstance(payload, dict):
        LOG.warning("No payload returned for %s", exchange)
        return []

    data = payload.get("data", []) or []
    LOG.info("Fetched %s stocks from %s", len(data), exchange)
    return data
