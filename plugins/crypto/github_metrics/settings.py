from __future__ import annotations

from plugins.common.config import load_yaml_config

CONFIG = load_yaml_config("crypto_configs/crypto_github_metrics.yml")[
    "sync_crypto_github_metrics_dag"
]
API_CFG = CONFIG["api"]
DB_CFG = CONFIG["db"]
API_KEY_VAR = API_CFG.get("api_key_var")
GITHUB_API_CFG = CONFIG.get("github_api") or {}
GITHUB_API_KEY_VAR = GITHUB_API_CFG.get("api_key_var")
