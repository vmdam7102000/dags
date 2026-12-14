from __future__ import annotations

from plugins.common.config import load_yaml_config

CONFIG = load_yaml_config("global_stock_configs/marketaux_news.yml")["marketaux_news"]
API_CFG = CONFIG["api"]
DB_CFG = CONFIG["db"]
SCHEDULE = CONFIG.get("schedule", "0 6 * * *")

CHUNK_SIZE = API_CFG.get("chunk_size", 50)
