"""Compatibility imports. Use plugins.crypto.crypto_market_metrics for new code."""

from plugins.crypto.crypto_market_metrics import (
    DAILY_MARKET_METRIC_CONFLICT_KEYS as DAILY_MARKET_METRIC_CONFLICT_KEYS,
)
from plugins.crypto.crypto_market_metrics import (
    build_daily_market_metric_upsert_sql as build_daily_market_metric_upsert_sql,
)
from plugins.crypto.crypto_market_metrics import (
    upsert_daily_market_metric as upsert_daily_market_metric,
)
