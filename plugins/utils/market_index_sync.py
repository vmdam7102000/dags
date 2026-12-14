"""Compatibility imports. Use plugins.vn_stock.market_index_sync for new code."""

from plugins.vn_stock.market_index_sync import build_sync_ranges as build_sync_ranges
from plugins.vn_stock.market_index_sync import (
    fetch_market_index_records as fetch_market_index_records,
)
from plugins.vn_stock.market_index_sync import (
    fetch_market_index_series as fetch_market_index_series,
)
from plugins.vn_stock.market_index_sync import (
    normalize_market_index_records as normalize_market_index_records,
)
from plugins.vn_stock.market_index_sync import request_json as request_json
from plugins.vn_stock.market_index_sync import (
    upsert_market_index_records as upsert_market_index_records,
)
from plugins.vn_stock.market_index_sync import utc_now_naive as utc_now_naive
