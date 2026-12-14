from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml


def load_yaml_config(relative_path: str) -> dict[str, Any]:
    """
    Load a YAML config file from the project include/config folder.

    relative_path: relative path under include/config, e.g. "stock_list.yml"
    """
    base_dir = Path(__file__).resolve().parents[2]
    config_path = base_dir / "include" / "config" / relative_path

    if not config_path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")

    with open(config_path, encoding="utf-8") as f:
        config = yaml.safe_load(f)
    if not isinstance(config, dict):
        raise ValueError(f"Expected a YAML mapping in {relative_path}")
    return config


def load_sql(relative_path: str) -> str:
    """Read a SQL template relative to include/sql at task runtime."""
    path = Path(__file__).resolve().parents[2] / "include" / "sql" / relative_path
    return path.read_text(encoding="utf-8")
