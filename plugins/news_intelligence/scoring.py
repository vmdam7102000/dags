"""Shared candidate selection and scoring worker controls."""

from __future__ import annotations

import threading
import time
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx

from .stage_utils import _fetch_all_dicts

UTC = timezone.utc


def _select_scoring_candidates(
    db,
    *,
    domain: str,
    model_name: str,
    lookback_hours: int,
    max_per_entity: int,
    require_body: bool,
    min_content_chars: int,
    codes: Sequence[str] | None = None,
    published_start: datetime | None = None,
    published_end: datetime | None = None,
    max_per_entity_per_day: int | None = None,
    scoring_version: str | None = None,
    source_provider: str | None = None,
    allow_snippet_only: bool = False,
) -> list[dict[str, Any]]:
    if require_body and allow_snippet_only:
        body_clause = (
            "AND a.fetch_status = 'success' "
            "AND length(COALESCE(NULLIF(a.body, ''), NULLIF(a.snippet, ''), a.title, '')) >= %s"
        )
    elif require_body:
        body_clause = "AND a.fetch_status = 'success' AND length(COALESCE(a.body, '')) >= %s"
    else:
        body_clause = "AND (a.fetch_status = 'success' OR COALESCE(a.title, '') <> '')"
    version_join_clause = "AND s.scoring_version = %s" if scoring_version else ""
    version_exists_clause = "AND s2.scoring_version = %s" if scoring_version else ""
    source_clause = "AND a.source_provider = %s" if source_provider else ""

    params: list[Any] = [model_name]
    if scoring_version:
        params.append(scoring_version)
    params.append(domain)
    if source_provider:
        params.append(source_provider)

    if published_start is not None and published_end is not None:
        window_clause = (
            "AND COALESCE(a.published_at, a.gdelt_seendate) >= %s "
            "AND COALESCE(a.published_at, a.gdelt_seendate) < %s"
        )
        params.extend([published_start, published_end])
    else:
        since = datetime.now(UTC) - timedelta(hours=lookback_hours)
        window_clause = "AND (a.fetched_at >= %s OR a.created_at >= %s)"
        params.extend([since, since])

    params.append(model_name)
    if scoring_version:
        params.append(scoring_version)

    if require_body:
        params.append(min_content_chars)
    code_clause = ""
    if codes:
        code_clause = "AND e.canonical_code = ANY(%s)"
        params.append(list(codes))

    if max_per_entity_per_day is not None:
        partition_expr = "entity_id, DATE(event_ts AT TIME ZONE 'UTC')"
        cap = int(max_per_entity_per_day)
    else:
        partition_expr = "entity_id"
        cap = int(max_per_entity)
    params.append(cap)

    sql = f"""
        WITH eligible AS (
            SELECT
                a.id AS article_id,
                a.title,
                a.snippet,
                a.body,
                a.content_hash,
                e.id AS entity_id,
                e.domain,
                e.entity_type,
                e.canonical_code,
                e.display_name,
                COALESCE(a.published_at, a.gdelt_seendate, a.fetched_at) AS event_ts,
                ROW_NUMBER() OVER (
                    PARTITION BY
                        e.id,
                        DATE(COALESCE(a.published_at, a.gdelt_seendate, a.fetched_at) AT TIME ZONE 'UTC'),
                        COALESCE(NULLIF(a.content_hash, ''), LOWER(TRIM(COALESCE(a.title, ''))))
                    ORDER BY COALESCE(a.published_at, a.gdelt_seendate, a.fetched_at) ASC, a.id ASC
                ) AS dedup_rn
            FROM news_intelligence.article_entities ae
            JOIN news_intelligence.entities e ON e.id = ae.entity_id
            JOIN news_intelligence.articles a ON a.id = ae.article_id
            LEFT JOIN news_intelligence.article_scores s
                ON s.article_id = ae.article_id
               AND s.entity_id = ae.entity_id
               AND s.model_name = %s
               {version_join_clause}
               AND s.status = 'success'
            WHERE e.domain = %s
              AND e.is_active = TRUE
              {source_clause}
              {window_clause}
              AND s.id IS NULL
              AND NOT EXISTS (
                  SELECT 1
                  FROM news_intelligence.article_scores s2
                  JOIN news_intelligence.articles a2 ON a2.id = s2.article_id
                  WHERE s2.entity_id = ae.entity_id
                    AND s2.model_name = %s
                    {version_exists_clause}
                    AND s2.status = 'success'
                    AND a2.source_provider = a.source_provider
                    AND (
                        (
                            COALESCE(a.content_hash, '') <> ''
                            AND a2.content_hash = a.content_hash
                        )
                        OR (
                            length(TRIM(COALESCE(a.title, ''))) >= 15
                            AND LOWER(TRIM(COALESCE(a2.title, ''))) = LOWER(TRIM(a.title))
                            AND DATE(COALESCE(a2.published_at, a2.gdelt_seendate, a2.fetched_at) AT TIME ZONE 'UTC')
                                = DATE(COALESCE(a.published_at, a.gdelt_seendate, a.fetched_at) AT TIME ZONE 'UTC')
                        )
                    )
              )
              {body_clause}
              {code_clause}
        ),
        title_deduped AS (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY
                        entity_id,
                        DATE(event_ts AT TIME ZONE 'UTC'),
                        CASE
                            WHEN length(TRIM(COALESCE(title, ''))) >= 15
                            THEN LOWER(TRIM(title))
                            ELSE article_id::text
                        END
                    ORDER BY event_ts ASC, article_id ASC
                ) AS title_rn
            FROM eligible
            WHERE dedup_rn = 1
        ),
        ranked AS (
            SELECT
                article_id,
                title,
                snippet,
                body,
                content_hash,
                entity_id,
                domain,
                entity_type,
                canonical_code,
                display_name,
                ROW_NUMBER() OVER (
                    PARTITION BY {partition_expr}
                    ORDER BY event_ts DESC, article_id DESC
                ) AS rn
            FROM title_deduped
            WHERE title_rn = 1
        )
        SELECT * FROM ranked
        WHERE rn <= %s
        ORDER BY canonical_code, article_id DESC
    """
    with db.cursor() as cur:
        cur.execute(sql, params)
        return _fetch_all_dicts(cur)


def _parse_optional_utc(value: Any) -> datetime | None:
    if not value:
        return None
    if isinstance(value, datetime):
        return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)
    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    return parsed.astimezone(UTC) if parsed.tzinfo else parsed.replace(tzinfo=UTC)


class _CooldownGate:
    """Thread-safe shared backoff gate triggered briefly when any worker hits HTTP 429."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._until = 0.0

    def trigger(self, seconds: float) -> None:
        if seconds <= 0:
            return
        target = time.monotonic() + float(seconds)
        with self._lock:
            if target > self._until:
                self._until = target

    def wait_if_needed(self) -> None:
        with self._lock:
            remaining = self._until - time.monotonic()
        if remaining > 0:
            time.sleep(remaining)


def _resolve_scoring_workers(
    args: Mapping[str, Any],
    model_cfg: Mapping[str, Any],
    eval_cfg: Mapping[str, Any],
    *,
    default: int,
) -> int:
    raw = args.get("max_workers")
    if raw is None:
        raw = model_cfg.get("max_workers")
    if raw is None:
        raw = eval_cfg.get("max_workers")
    if raw is None:
        raw = default
    return max(1, min(24, int(raw)))


def _build_openrouter_client(*, timeout: float, workers: int, transport=None) -> httpx.Client:
    limits = httpx.Limits(
        max_connections=max(8, workers * 2),
        max_keepalive_connections=max(4, workers),
    )
    return httpx.Client(
        timeout=httpx.Timeout(connect=10.0, read=float(timeout), write=15.0, pool=15.0),
        limits=limits,
        transport=transport,
        trust_env=False,
    )
