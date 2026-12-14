"""Helpers for DB-API rows, JSON payloads and snippets."""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any


def _build_snippet(title: str | None, body: str | None, max_chars: int = 600) -> str:
    clean_body = re.sub(r"\s+", " ", (body or "").strip())
    if clean_body:
        return clean_body[:max_chars].strip()
    return re.sub(r"\s+", " ", (title or "").strip())[:max_chars]


def _make_json_wrapper(db):
    module = type(db).__module__ if db is not None else ""
    if module.startswith("psycopg2"):
        from psycopg2.extras import Json

        return Json
    try:
        from psycopg.types.json import Jsonb

        return Jsonb
    except ImportError:
        from psycopg2.extras import Json

        return Json


def _wrap_json(value: Any, db=None):
    return _make_json_wrapper(db)(value)


def _fetch_all_dicts(cur) -> list[dict[str, Any]]:
    rows = cur.fetchall()
    if not rows:
        return []
    if isinstance(rows[0], Mapping):
        return [dict(r) for r in rows]
    cols = [desc[0] for desc in cur.description]
    return [dict(zip(cols, r, strict=False)) for r in rows]


def _fetch_one_dict(cur) -> dict[str, Any] | None:
    row = cur.fetchone()
    if row is None:
        return None
    if isinstance(row, Mapping):
        return dict(row)
    cols = [desc[0] for desc in cur.description]
    return dict(zip(cols, row, strict=False))
