from __future__ import annotations

from plugins.common.config import load_yaml_config

CONFIG = load_yaml_config("global_stock_configs/sentiment_evaluations.yml")["sentiment_evaluations"]
OPENROUTER_CFG = CONFIG["openrouter"]
POSTGRES_CFG = CONFIG["postgres"]
EVAL_CFG = CONFIG["evaluation"]
