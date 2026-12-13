"""Persistent multi-domain stages for news_intelligence ingestion & 4-model scoring."""

from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime, timedelta, timezone
import logging
import re
import threading
import time
from typing import Any, Dict, List, Mapping, Sequence, Tuple

import httpx

try:
    from plugins.news_intelligence.chat_scorer import (
        CHAT_SCORING_VERSION,
        build_chat_input_hash,
        score_chat_batch,
    )
    from plugins.news_intelligence.decisions_scorer import (
        build_decisions_config,
        build_decisions_input_hash,
        build_decisions_snippet_input_hash,
        score_article_decisions,
        score_snippet_batch_decisions,
    )
    from plugins.news_intelligence.entities import (
        sync_crypto_entities,
        sync_global_stock_entities,
        sync_static_domain_entities,
    )
    from plugins.news_intelligence.gdelt_discovery import discover_doc_batched, discover_gkg_bulk
except ImportError:
    from airflow_etl.plugins.news_intelligence.chat_scorer import (
        CHAT_SCORING_VERSION,
        build_chat_input_hash,
        score_chat_batch,
    )
    from airflow_etl.plugins.news_intelligence.decisions_scorer import (
        build_decisions_config,
        build_decisions_input_hash,
        build_decisions_snippet_input_hash,
        score_article_decisions,
        score_snippet_batch_decisions,
    )
    from airflow_etl.plugins.news_intelligence.entities import (
        sync_crypto_entities,
        sync_global_stock_entities,
        sync_static_domain_entities,
    )
    from airflow_etl.plugins.news_intelligence.gdelt_discovery import discover_doc_batched, discover_gkg_bulk

LOG = logging.getLogger(__name__)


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


def _fetch_all_dicts(cur) -> List[Dict[str, Any]]:
    rows = cur.fetchall()
    if not rows:
        return []
    if isinstance(rows[0], Mapping):
        return [dict(r) for r in rows]
    cols = [desc[0] for desc in cur.description]
    return [dict(zip(cols, r)) for r in rows]


def _fetch_one_dict(cur) -> Dict[str, Any] | None:
    row = cur.fetchone()
    if row is None:
        return None
    if isinstance(row, Mapping):
        return dict(row)
    cols = [desc[0] for desc in cur.description]
    return dict(zip(cols, row))


def stage_sync_entities(db, cfg: Mapping[str, Any]) -> Dict[str, Any]:
    """Synchronize entities across global_stock, crypto, and YAML static domains."""
    wrap = _make_json_wrapper(db)
    results = [
        sync_global_stock_entities(db, cfg, wrap),
        sync_crypto_entities(db, cfg, wrap),
        *sync_static_domain_entities(db, cfg, wrap),
    ]
    return {"domains": results, "total_synced": sum(r.get("synced", 0) for r in results)}


def _load_active_entities(db, domain: str, codes: Sequence[str] | None = None) -> List[Dict[str, Any]]:
    with db.cursor() as cur:
        if codes:
            cur.execute(
                """
                SELECT id, domain, entity_type, canonical_code, display_name, aliases, external_ref
                FROM news_intelligence.entities
                WHERE domain = %s AND is_active = TRUE AND canonical_code = ANY(%s)
                ORDER BY canonical_code
                """,
                (domain, list(codes)),
            )
        else:
            cur.execute(
                """
                SELECT id, domain, entity_type, canonical_code, display_name, aliases, external_ref
                FROM news_intelligence.entities
                WHERE domain = %s AND is_active = TRUE
                ORDER BY canonical_code
                """,
                (domain,),
            )
        return _fetch_all_dicts(cur)


def stage_prepare_ingest(db, args: Mapping[str, Any]) -> Dict[str, Any]:
    run_id = str(args["run_id"])
    dag_id = str(args["dag_id"])
    domain = str(args["domain"])
    source_provider = str(args.get("source_provider", "gdelt"))
    discovery_mode = str(args.get("discovery_mode", "gkg_bulk"))
    window_start = datetime.fromisoformat(str(args["window_start"])).astimezone(timezone.utc)
    window_end = datetime.fromisoformat(str(args["window_end"])).astimezone(timezone.utc)
    codes = args.get("codes") or None
    skip_if_complete = bool(args.get("skip_if_complete", False))

    entities = _load_active_entities(db, domain, codes=codes)
    if not entities:
        raise ValueError(f"No active entities found in news_intelligence.entities for domain={domain!r}")

    if skip_if_complete:
        with db.cursor() as cur:
            cur.execute(
                "SELECT status, completed_at FROM news_intelligence.ingestion_runs WHERE run_id = %s",
                (run_id,),
            )
            existing = _fetch_one_dict(cur)
        if existing and existing.get("status") == "complete":
            return {
                "run_id": run_id,
                "domain": domain,
                "discovery_mode": discovery_mode,
                "entity_count": len(entities),
                "window_start": window_start.isoformat(),
                "window_end": window_end.isoformat(),
                "already_complete": True,
            }

    metadata = {
        "requested_codes": list(codes) if codes else None,
        "entity_count": len(entities),
    }
    with db.cursor() as cur:
        cur.execute(
            """
            INSERT INTO news_intelligence.ingestion_runs (
                run_id, dag_id, domain, source_provider, discovery_mode,
                window_start, window_end, status, metadata
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, 'running', %s)
            ON CONFLICT (run_id) DO UPDATE SET
                discovery_mode = EXCLUDED.discovery_mode,
                window_start = EXCLUDED.window_start,
                window_end = EXCLUDED.window_end,
                status = 'running',
                metadata = EXCLUDED.metadata
            """,
            (
                run_id,
                dag_id,
                domain,
                source_provider,
                discovery_mode,
                window_start,
                window_end,
                _wrap_json(metadata, db),
            ),
        )
    return {
        "run_id": run_id,
        "domain": domain,
        "discovery_mode": discovery_mode,
        "entity_count": len(entities),
        "window_start": window_start.isoformat(),
        "window_end": window_end.isoformat(),
    }


def stage_discover(db, args: Mapping[str, Any], *, transport=None) -> Dict[str, Any]:
    run_id = str(args["run_id"])
    cfg = args.get("config") or {}
    with db.cursor() as cur:
        cur.execute(
            "SELECT * FROM news_intelligence.ingestion_runs WHERE run_id = %s",
            (run_id,),
        )
        run = _fetch_one_dict(cur)
    if run is None:
        raise ValueError(f"Ingestion run not found: {run_id}")

    requested_codes = (run.get("metadata") or {}).get("requested_codes")
    entities = _load_active_entities(db, run["domain"], codes=requested_codes)
    mode = run["discovery_mode"]
    prefiltered_files = args.get("prefiltered_files")

    if mode == "gkg_bulk":
        hits, requests_log = discover_gkg_bulk(
            entities,
            window_start=run["window_start"],
            window_end=run["window_end"],
            cfg=cfg,
            transport=transport,
            prefiltered_files=prefiltered_files,
        )
    elif mode == "doc_batched":
        hits, requests_log = discover_doc_batched(
            entities,
            window_start=run["window_start"],
            window_end=run["window_end"],
            cfg=cfg,
            transport=transport,
        )
    else:
        raise ValueError(f"Unsupported discovery_mode: {mode!r}")

    with db.cursor() as cur:
        for req in requests_log:
            cur.execute(
                """
                INSERT INTO news_intelligence.discovery_requests (
                    run_id, scope_key, request_ref, window_start, window_end,
                    status, result_count, attempts, error, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, now())
                ON CONFLICT (run_id, scope_key, window_start, window_end) DO UPDATE SET
                    status = EXCLUDED.status,
                    result_count = EXCLUDED.result_count,
                    attempts = news_intelligence.discovery_requests.attempts + 1,
                    error = EXCLUDED.error,
                    updated_at = now()
                """,
                (
                    run_id,
                    req["scope_key"],
                    req["request_ref"],
                    req["window_start"],
                    req["window_end"],
                    req["status"],
                    req["result_count"],
                    req["attempts"],
                    req["error"],
                ),
            )

        linked_pairs = 0
        for hit in hits:
            cur.execute(
                """
                INSERT INTO news_intelligence.articles (
                    source_provider, url, normalized_url, domain_host,
                    title, gdelt_seendate
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (normalized_url) DO UPDATE SET
                    title = COALESCE(NULLIF(news_intelligence.articles.title, ''), EXCLUDED.title),
                    gdelt_seendate = LEAST(
                        COALESCE(news_intelligence.articles.gdelt_seendate, EXCLUDED.gdelt_seendate),
                        COALESCE(EXCLUDED.gdelt_seendate, news_intelligence.articles.gdelt_seendate)
                    )
                RETURNING id
                """,
                (
                    run["source_provider"],
                    hit["url"],
                    hit["normalized_url"],
                    hit["domain_host"],
                    hit["title"],
                    hit["gdelt_seendate"],
                ),
            )
            article_row = cur.fetchone()
            article_id = article_row["id"] if isinstance(article_row, Mapping) else article_row[0]
            for eid, aliases in hit["entities"].items():
                cur.execute(
                    """
                    INSERT INTO news_intelligence.article_entities (
                        article_id, entity_id, first_run_id, matched_aliases, metadata
                    )
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (article_id, entity_id) DO UPDATE SET
                        matched_aliases = ARRAY(
                            SELECT DISTINCT x
                            FROM unnest(news_intelligence.article_entities.matched_aliases || EXCLUDED.matched_aliases) AS x
                        )
                    """,
                    (article_id, int(eid), run_id, list(aliases), _wrap_json(hit.get("metadata") or {}, db)),
                )
                linked_pairs += 1

    failed_requests = sum(1 for r in requests_log if r["status"] == "failed")
    return {
        "run_id": run_id,
        "requests": len(requests_log),
        "failed_requests": failed_requests,
        "articles_discovered": len(hits),
        "article_entity_links": linked_pairs,
    }


def stage_fetch_articles(db, args: Mapping[str, Any], *, transport=None) -> Dict[str, Any]:
    run_id = str(args["run_id"])
    cfg = args.get("config") or {}
    fetch_limit = int(cfg.get("max_fetch_per_run", 2000))
    max_attempts = int(cfg.get("max_article_fetch_attempts", 2))
    max_per_entity = int(cfg.get("max_fetch_per_entity") or 0)

    with db.cursor() as cur:
        if max_per_entity > 0:
            cur.execute(
                """
                WITH ranked AS (
                    SELECT
                        a.id,
                        a.url,
                        ROW_NUMBER() OVER (
                            PARTITION BY ae.entity_id
                            ORDER BY COALESCE(a.published_at, a.gdelt_seendate) DESC NULLS LAST, a.id DESC
                        ) AS rn
                    FROM news_intelligence.article_entities ae
                    JOIN news_intelligence.articles a ON a.id = ae.article_id
                    WHERE ae.first_run_id = %s
                      AND a.fetch_status <> 'success'
                      AND a.fetch_attempts < %s
                )
                SELECT id, url
                FROM ranked
                GROUP BY id, url
                HAVING MIN(rn) <= %s
                ORDER BY id
                LIMIT %s
                """,
                (run_id, max_attempts, max_per_entity, fetch_limit),
            )
        else:
            cur.execute(
                """
                SELECT DISTINCT a.id, a.url
                FROM news_intelligence.article_entities ae
                JOIN news_intelligence.articles a ON a.id = ae.article_id
                WHERE ae.first_run_id = %s
                  AND a.fetch_status <> 'success'
                  AND a.fetch_attempts < %s
                ORDER BY a.id
                LIMIT %s
                """,
                (run_id, max_attempts, fetch_limit),
            )
        pending = _fetch_all_dicts(cur)

    try:
        from plugins.news_intelligence.extraction import fetch_articles_concurrent
    except ImportError:
        from airflow_etl.plugins.news_intelligence.extraction import fetch_articles_concurrent

    outcomes = fetch_articles_concurrent(pending, cfg, transport=transport)
    succeeded = 0
    failed = 0
    with db.cursor() as cur:
        for article_id, outcome in outcomes:
            if outcome.status == "success":
                succeeded += 1
                cur.execute(
                    """
                    UPDATE news_intelligence.articles
                    SET final_url = %s,
                        canonical_url = %s,
                        title = COALESCE(%s, title),
                        snippet = %s,
                        body = %s,
                        content_hash = %s,
                        published_at = %s,
                        publication_error = %s,
                        fetch_status = 'success',
                        fetch_error = NULL,
                        fetch_attempts = fetch_attempts + 1,
                        fetched_at = now()
                    WHERE id = %s
                    """,
                    (
                        outcome.final_url,
                        outcome.canonical_url,
                        outcome.title,
                        outcome.snippet,
                        outcome.text,
                        outcome.content_hash,
                        outcome.published_at,
                        outcome.publication_error,
                        article_id,
                    ),
                )
            else:
                failed += 1
                cur.execute(
                    """
                    UPDATE news_intelligence.articles
                    SET final_url = COALESCE(%s, final_url),
                        fetch_status = 'failed',
                        fetch_error = %s,
                        fetch_attempts = fetch_attempts + 1,
                        fetched_at = COALESCE(fetched_at, now())
                    WHERE id = %s
                    """,
                    (outcome.final_url, outcome.error, article_id),
                )

    return {
        "run_id": run_id,
        "attempted": len(pending),
        "succeeded": succeeded,
        "failed": failed,
    }


def stage_finalize_ingest(db, args: Mapping[str, Any]) -> Dict[str, Any]:
    run_id = str(args["run_id"])
    with db.cursor() as cur:
        cur.execute("SELECT * FROM news_intelligence.ingestion_runs WHERE run_id = %s", (run_id,))
        run = _fetch_one_dict(cur)
        if run is None:
            raise ValueError(f"Ingestion run not found: {run_id}")
        cur.execute(
            """
            SELECT scope_key, status, error
            FROM news_intelligence.discovery_requests
            WHERE run_id = %s
            """,
            (run_id,),
        )
        reqs = _fetch_all_dicts(cur)

    requested_codes = (run.get("metadata") or {}).get("requested_codes")
    entities = _load_active_entities(db, run["domain"], codes=requested_codes)
    all_codes = sorted(e["canonical_code"] for e in entities)
    failed_reqs = [r for r in reqs if r["status"] in {"failed", "partial"}]

    if not reqs:
        status = "complete" if run["discovery_mode"] == "gkg_bulk" else "failed"
        complete_codes = all_codes if status == "complete" else []
        failed_codes = {} if status == "complete" else {"_discovery": "no_requests_recorded"}
    elif not failed_reqs:
        status = "complete"
        complete_codes = all_codes
        failed_codes = {}
    elif len(failed_reqs) < len(reqs):
        status = "partial"
        complete_codes = []
        failed_codes = {r["scope_key"]: r["error"] or r["status"] for r in failed_reqs}
    else:
        status = "failed"
        complete_codes = []
        failed_codes = {r["scope_key"]: r["error"] or r["status"] for r in failed_reqs}

    completed_at = datetime.now(timezone.utc)
    with db.cursor() as cur:
        cur.execute(
            """
            UPDATE news_intelligence.ingestion_runs
            SET completed_at = %s,
                complete_codes = %s,
                failed_codes = %s,
                status = %s
            WHERE run_id = %s
            """,
            (completed_at, complete_codes, _wrap_json(failed_codes, db), status, run_id),
        )
    return {
        "run_id": run_id,
        "status": status,
        "complete_count": len(complete_codes),
        "failed_count": len(failed_codes),
        "completed_at": completed_at.isoformat(),
    }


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
) -> List[Dict[str, Any]]:
    body_clause = (
        "AND a.fetch_status = 'success' AND length(COALESCE(a.body, '')) >= %s"
        if require_body
        else "AND (a.fetch_status = 'success' OR COALESCE(a.title, '') <> '')"
    )
    version_join_clause = "AND s.scoring_version = %s" if scoring_version else ""
    version_exists_clause = "AND s2.scoring_version = %s" if scoring_version else ""

    params: List[Any] = [model_name]
    if scoring_version:
        params.append(scoring_version)
    params.append(domain)

    if published_start is not None and published_end is not None:
        window_clause = (
            "AND COALESCE(a.published_at, a.gdelt_seendate) >= %s "
            "AND COALESCE(a.published_at, a.gdelt_seendate) < %s"
        )
        params.extend([published_start, published_end])
    else:
        since = datetime.now(timezone.utc) - timedelta(hours=lookback_hours)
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
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    return parsed.astimezone(timezone.utc) if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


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


def stage_score_chat(db, args: Mapping[str, Any], *, transport=None) -> Dict[str, Any]:
    cfg = args["config"]
    api_cfg = cfg["api"]
    model_key = str(args["model_key"])
    model_cfg = cfg["models"][model_key]
    model_name = str(model_cfg["model_name"])
    domain = str(args.get("domain", "global_stock"))
    codes = args.get("codes") or None
    api_key = str(args.get("api_key") or "")
    if not api_key:
        raise ValueError("Missing OpenRouter API key for chat scoring")

    eval_cfg = cfg.get("evaluation") or {}
    published_start = _parse_optional_utc(args.get("published_start"))
    published_end = _parse_optional_utc(args.get("published_end"))
    max_per_day = args.get("max_per_entity_per_day")
    score_by_version = bool(args.get("score_by_version", False))
    candidates = _select_scoring_candidates(
        db,
        domain=domain,
        model_name=model_name,
        lookback_hours=int(eval_cfg.get("lookback_hours", 48)),
        max_per_entity=int(eval_cfg.get("max_per_entity", 50)),
        require_body=bool(eval_cfg.get("require_body", True)),
        min_content_chars=int(eval_cfg.get("min_content_chars", 200)),
        codes=codes,
        published_start=published_start,
        published_end=published_end,
        max_per_entity_per_day=int(max_per_day) if max_per_day is not None else None,
        scoring_version=CHAT_SCORING_VERSION if score_by_version else None,
    )
    if not candidates:
        return {"model_key": model_key, "model_name": model_name, "scored": 0, "failed": 0}

    batch_size = int(eval_cfg.get("batch_size", 10))
    sleep_seconds = float(eval_cfg.get("sleep_seconds", 0.0))
    workers = _resolve_scoring_workers(args, model_cfg, eval_cfg, default=8)
    timeout = float(api_cfg.get("timeout", 60))

    grouped: Dict[int, List[Dict[str, Any]]] = {}
    for item in candidates:
        grouped.setdefault(int(item["entity_id"]), []).append(item)

    work_batches: List[Tuple[Dict[str, Any], List[Dict[str, Any]]]] = []
    for entity_items in grouped.values():
        entity = entity_items[0]
        for idx in range(0, len(entity_items), batch_size):
            batch = entity_items[idx : idx + batch_size]
            prepared = [
                {
                    "article_id": int(row["article_id"]),
                    "title": str(row.get("title") or ""),
                    "snippet": str(row.get("snippet") or _build_snippet(row.get("title"), row.get("body"))),
                }
                for row in batch
            ]
            work_batches.append((entity, prepared))

    scored = 0
    failed = 0
    total_articles = len(candidates)
    total_batches = len(work_batches)
    t0 = time.monotonic()

    def _persist_batch(
        entity: Mapping[str, Any],
        prepared: Sequence[Mapping[str, Any]],
        out: Mapping[str, Any] | None,
        exc: Exception | None,
    ) -> Tuple[int, int]:
        batch_ok = 0
        batch_fail = 0
        if exc is not None or out is None:
            LOG.warning("Chat batch failed for %s (%s): %s", entity["canonical_code"], model_name, exc)
            batch_fail = len(prepared)
            err_text = f"{type(exc).__name__}: {str(exc)[:180]}" if exc else "empty_response"
            with db.cursor() as cur:
                for item in prepared:
                    ihash = build_chat_input_hash(
                        entity_code=str(entity["canonical_code"]),
                        model_name=model_name,
                        scoring_version=CHAT_SCORING_VERSION,
                        title=item["title"],
                        snippet=item["snippet"],
                    )
                    cur.execute(
                        """
                        INSERT INTO news_intelligence.article_scores (
                            article_id, entity_id, model_key, model_name,
                            scoring_backend, scoring_version, input_hash,
                            status, error, evaluated_at
                        )
                        VALUES (%s, %s, %s, %s, 'chat_completions', %s, %s, 'failed', %s, now())
                        ON CONFLICT (article_id, entity_id, model_name, input_hash) DO UPDATE SET
                            status = 'failed', error = EXCLUDED.error, evaluated_at = now()
                        """,
                        (
                            item["article_id"],
                            int(entity["entity_id"]),
                            model_key,
                            model_name,
                            CHAT_SCORING_VERSION,
                            ihash,
                            err_text,
                        ),
                    )
            return batch_ok, batch_fail

        usage = out["usage"]
        n_items = len(prepared)
        per_item_pt = (
            int(usage["prompt_tokens"]) // n_items
            if usage.get("prompt_tokens") is not None
            else None
        )
        per_item_ct = (
            int(usage["completion_tokens"]) // n_items
            if usage.get("completion_tokens") is not None
            else None
        )
        per_item_cost = (
            float(usage["reported_cost"]) / n_items
            if usage.get("reported_cost") is not None
            else None
        )
        with db.cursor() as cur:
            for item in prepared:
                aid = item["article_id"]
                res = out["results"].get(aid)
                ihash = build_chat_input_hash(
                    entity_code=str(entity["canonical_code"]),
                    model_name=model_name,
                    scoring_version=CHAT_SCORING_VERSION,
                    title=item["title"],
                    snippet=item["snippet"],
                )
                if res is None:
                    batch_fail += 1
                    cur.execute(
                        """
                        INSERT INTO news_intelligence.article_scores (
                            article_id, entity_id, model_key, model_name,
                            scoring_backend, scoring_version, input_hash,
                            status, error, evaluated_at
                        )
                        VALUES (%s, %s, %s, %s, 'chat_completions', %s, %s, 'failed', 'missing_article_in_response', now())
                        ON CONFLICT (article_id, entity_id, model_name, input_hash) DO UPDATE SET
                            status = EXCLUDED.status, error = EXCLUDED.error, evaluated_at = now()
                        """,
                        (aid, int(entity["entity_id"]), model_key, model_name, CHAT_SCORING_VERSION, ihash),
                    )
                    continue
                batch_ok += 1
                cur.execute(
                    """
                    INSERT INTO news_intelligence.article_scores (
                        article_id, entity_id, model_key, model_name,
                        scoring_backend, scoring_version, input_hash,
                        is_relevant, score_100, raw_score, sentiment_label,
                        evidence_role, prompt_tokens, completion_tokens,
                        reported_cost, status, error, evaluated_at
                    )
                    VALUES (%s, %s, %s, %s, 'chat_completions', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'success', NULL, now())
                    ON CONFLICT (article_id, entity_id, model_name, input_hash) DO UPDATE SET
                        is_relevant = EXCLUDED.is_relevant,
                        score_100 = EXCLUDED.score_100,
                        raw_score = EXCLUDED.raw_score,
                        sentiment_label = EXCLUDED.sentiment_label,
                        evidence_role = EXCLUDED.evidence_role,
                        prompt_tokens = EXCLUDED.prompt_tokens,
                        completion_tokens = EXCLUDED.completion_tokens,
                        reported_cost = EXCLUDED.reported_cost,
                        status = 'success',
                        error = NULL,
                        evaluated_at = now()
                    """,
                    (
                        aid,
                        int(entity["entity_id"]),
                        model_key,
                        model_name,
                        CHAT_SCORING_VERSION,
                        ihash,
                        res["is_relevant"],
                        res["score_100"],
                        res["raw_score"],
                        res["sentiment_label"],
                        res["evidence_role"],
                        per_item_pt,
                        per_item_ct,
                        per_item_cost,
                    ),
                )
        return batch_ok, batch_fail

    cooldown = _CooldownGate()
    with _build_openrouter_client(timeout=timeout, workers=workers, transport=transport) as shared_client:
        def _call_batch(
            entity: Mapping[str, Any],
            prepared: Sequence[Mapping[str, Any]],
        ) -> Tuple[Mapping[str, Any], Sequence[Mapping[str, Any]], Dict[str, Any] | None, Exception | None]:
            cooldown.wait_if_needed()
            try:
                out = score_chat_batch(
                    entity=entity,
                    articles=prepared,
                    model_cfg=model_cfg,
                    api_cfg=api_cfg,
                    api_key=api_key,
                    client=shared_client,
                )
                return entity, prepared, out, None
            except Exception as exc:
                if "429" in str(exc):
                    cooldown.trigger(2.0)
                return entity, prepared, None, exc

        if workers <= 1 or total_batches <= 1:
            for entity, prepared in work_batches:
                _, _, out, exc = _call_batch(entity, prepared)
                ok_n, fail_n = _persist_batch(entity, prepared, out, exc)
                scored += ok_n
                failed += fail_n
                if sleep_seconds > 0:
                    time.sleep(sleep_seconds)
        else:
            LOG.info(
                "Chat scoring [%s] starting: %d articles in %d batches (workers=%d)",
                model_key,
                total_articles,
                total_batches,
                workers,
            )
            max_in_flight = workers * 2
            batch_iter = iter(work_batches)
            in_flight = set()
            done_batches = 0
            with ThreadPoolExecutor(max_workers=workers) as pool:
                for _ in range(min(max_in_flight, total_batches)):
                    ent, prep = next(batch_iter)
                    in_flight.add(pool.submit(_call_batch, ent, prep))
                while in_flight:
                    done, in_flight = wait(in_flight, return_when=FIRST_COMPLETED)
                    for fut in done:
                        ent, prep, out, exc = fut.result()
                        ok_n, fail_n = _persist_batch(ent, prep, out, exc)
                        scored += ok_n
                        failed += fail_n
                        done_batches += 1
                        if done_batches % 25 == 0 or done_batches == total_batches:
                            LOG.info(
                                "Chat scoring [%s]: %d/%d batches (%d/%d articles, ok=%d fail=%d workers=%d elapsed=%.1fs)",
                                model_key,
                                done_batches,
                                total_batches,
                                scored + failed,
                                total_articles,
                                scored,
                                failed,
                                workers,
                                time.monotonic() - t0,
                            )
                        nxt = next(batch_iter, None)
                        if nxt is not None:
                            in_flight.add(pool.submit(_call_batch, nxt[0], nxt[1]))

    return {
        "model_key": model_key,
        "model_name": model_name,
        "scored": scored,
        "failed": failed,
        "workers": workers,
    }


def stage_score_decisions(db, args: Mapping[str, Any], *, transport=None) -> Dict[str, Any]:
    cfg = args["config"]
    api_cfg = cfg["api"]
    model_key = str(args["model_key"])
    model_cfg = cfg["models"][model_key]
    domain = str(args.get("domain", "global_stock"))
    codes = args.get("codes") or None
    api_key = str(args.get("api_key") or "")
    if not api_key:
        raise ValueError("Missing OpenRouter API key for decisions scoring")

    dec_cfg = build_decisions_config(model_cfg, api_cfg)
    model_name = dec_cfg["model"]
    scoring_version = dec_cfg["scoring_version"]
    input_mode = dec_cfg["input_mode"]
    eval_cfg = cfg.get("evaluation") or {}

    published_start = _parse_optional_utc(args.get("published_start"))
    published_end = _parse_optional_utc(args.get("published_end"))
    max_per_day = args.get("max_per_entity_per_day")
    score_by_version = bool(args.get("score_by_version", False))
    candidates = _select_scoring_candidates(
        db,
        domain=domain,
        model_name=model_name,
        lookback_hours=int(eval_cfg.get("lookback_hours", 48)),
        max_per_entity=int(eval_cfg.get("max_articles_per_entity_per_run", 20)),
        require_body=True,
        min_content_chars=int(eval_cfg.get("min_content_chars", 200 if input_mode == "snippet" else 300)),
        codes=codes,
        published_start=published_start,
        published_end=published_end,
        max_per_entity_per_day=int(max_per_day) if max_per_day is not None else None,
        scoring_version=scoring_version if score_by_version else None,
    )
    if not candidates:
        return {
            "model_key": model_key,
            "model_name": model_name,
            "scoring_version": scoring_version,
            "input_mode": input_mode,
            "scored": 0,
            "failed": 0,
        }

    sleep_seconds = float(eval_cfg.get("sleep_seconds", 0.0))
    workers = _resolve_scoring_workers(args, model_cfg, eval_cfg, default=4)
    total = len(candidates)
    scored = 0
    failed = 0
    t0 = time.monotonic()

    def _persist_decision(row: Mapping[str, Any], ihash: str, res: Mapping[str, Any]) -> Tuple[int, int]:
        with db.cursor() as cur:
            if res["status"] == "success":
                cur.execute(
                    """
                    INSERT INTO news_intelligence.article_scores (
                        article_id, entity_id, model_key, model_name,
                        scoring_backend, scoring_version, input_hash,
                        is_relevant, score_100, raw_score, sentiment_label,
                        evidence_role, match_score, highlights, analysis,
                        prompt_tokens, completion_tokens, reported_cost,
                        status, error, evaluated_at
                    )
                    VALUES (%s, %s, %s, %s, 'decisions', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'success', NULL, now())
                    ON CONFLICT (article_id, entity_id, model_name, input_hash) DO UPDATE SET
                        is_relevant = EXCLUDED.is_relevant,
                        score_100 = EXCLUDED.score_100,
                        raw_score = EXCLUDED.raw_score,
                        sentiment_label = EXCLUDED.sentiment_label,
                        evidence_role = EXCLUDED.evidence_role,
                        match_score = EXCLUDED.match_score,
                        highlights = EXCLUDED.highlights,
                        analysis = EXCLUDED.analysis,
                        prompt_tokens = EXCLUDED.prompt_tokens,
                        completion_tokens = EXCLUDED.completion_tokens,
                        reported_cost = EXCLUDED.reported_cost,
                        status = 'success',
                        error = NULL,
                        evaluated_at = now()
                    """,
                    (
                        int(row["article_id"]),
                        int(row["entity_id"]),
                        model_key,
                        model_name,
                        scoring_version,
                        ihash,
                        res["is_relevant"],
                        res["score_100"],
                        res["raw_score"],
                        res["sentiment_label"],
                        res["evidence_role"],
                        res["match_score"],
                        _wrap_json(res["highlights"], db),
                        _wrap_json(res["analysis"], db),
                        res["prompt_tokens"],
                        res["completion_tokens"],
                        res["reported_cost"],
                    ),
                )
                return 1, 0
            cur.execute(
                """
                INSERT INTO news_intelligence.article_scores (
                    article_id, entity_id, model_key, model_name,
                    scoring_backend, scoring_version, input_hash,
                    status, error, evaluated_at
                )
                VALUES (%s, %s, %s, %s, 'decisions', %s, %s, %s, %s, now())
                ON CONFLICT (article_id, entity_id, model_name, input_hash) DO UPDATE SET
                    status = EXCLUDED.status, error = EXCLUDED.error, evaluated_at = now()
                """,
                (
                    int(row["article_id"]),
                    int(row["entity_id"]),
                    model_key,
                    model_name,
                    scoring_version,
                    ihash,
                    res["status"],
                    res.get("error"),
                ),
            )
            return 0, 1

    cooldown = _CooldownGate()
    with _build_openrouter_client(timeout=dec_cfg["timeout"], workers=workers, transport=transport) as shared_client:
        if input_mode == "snippet":
            snippet_chars = int(dec_cfg.get("snippet_chars", 600))
            snippet_batch_size = max(1, int(dec_cfg.get("snippet_batch_size", 6)))

            grouped: Dict[int, List[Dict[str, Any]]] = {}
            for item in candidates:
                grouped.setdefault(int(item["entity_id"]), []).append(item)

            work_batches: List[Tuple[Dict[str, Any], List[Dict[str, Any]]]] = []
            for entity_items in grouped.values():
                entity = entity_items[0]
                for idx in range(0, len(entity_items), snippet_batch_size):
                    chunk = entity_items[idx : idx + snippet_batch_size]
                    prepared = [
                        {
                            "article_id": int(r["article_id"]),
                            "entity_id": int(r["entity_id"]),
                            "canonical_code": str(r["canonical_code"]),
                            "title": str(r.get("title") or ""),
                            "snippet": str(
                                r.get("snippet") or _build_snippet(r.get("title"), r.get("body"), max_chars=snippet_chars)
                            )[:snippet_chars],
                        }
                        for r in chunk
                    ]
                    work_batches.append((entity, prepared))

            total_batches = len(work_batches)

            def _call_snippet_batch(
                entity: Mapping[str, Any],
                prepared: Sequence[Mapping[str, Any]],
            ) -> Tuple[Mapping[str, Any], Sequence[Mapping[str, Any]], Dict[str, Any]]:
                cooldown.wait_if_needed()
                batch_res = score_snippet_batch_decisions(
                    entity=entity,
                    articles=prepared,
                    config=dec_cfg,
                    api_key=api_key,
                    client=shared_client,
                )
                if batch_res.get("error") == "http_429":
                    cooldown.trigger(3.0)
                return entity, prepared, batch_res

            def _persist_snippet_batch(
                entity: Mapping[str, Any],
                prepared: Sequence[Mapping[str, Any]],
                batch_res: Mapping[str, Any],
            ) -> Tuple[int, int]:
                b_ok = 0
                b_fail = 0
                by_aid = batch_res.get("results") or {}
                batch_ok = batch_res.get("status") == "success"
                batch_err = batch_res.get("error") or "invalid_decisions_output"
                for item in prepared:
                    ihash = build_decisions_snippet_input_hash(
                        entity_code=str(entity["canonical_code"]),
                        model_name=model_name,
                        scoring_version=scoring_version,
                        title=str(item["title"]),
                        snippet=str(item["snippet"]),
                    )
                    if batch_ok and item["article_id"] in by_aid:
                        ok_n, fail_n = _persist_decision(item, ihash, by_aid[item["article_id"]])
                    else:
                        ok_n, fail_n = _persist_decision(
                            item, ihash, {"status": "failed", "error": batch_err}
                        )
                    b_ok += ok_n
                    b_fail += fail_n
                return b_ok, b_fail

            if workers <= 1 or total_batches <= 1:
                for entity, prepared in work_batches:
                    _, _, batch_res = _call_snippet_batch(entity, prepared)
                    ok_n, fail_n = _persist_snippet_batch(entity, prepared, batch_res)
                    scored += ok_n
                    failed += fail_n
                    if sleep_seconds > 0:
                        time.sleep(sleep_seconds)
            else:
                LOG.info(
                    "Decisions snippet scoring [%s] starting: %d articles in %d batches (batch_size=%d, workers=%d, version=%s)",
                    model_key,
                    total,
                    total_batches,
                    snippet_batch_size,
                    workers,
                    scoring_version,
                )
                max_in_flight = workers * 2
                batch_iter = iter(work_batches)
                in_flight = set()
                done_batches = 0
                with ThreadPoolExecutor(max_workers=workers) as pool:
                    for _ in range(min(max_in_flight, total_batches)):
                        ent, prep = next(batch_iter)
                        in_flight.add(pool.submit(_call_snippet_batch, ent, prep))
                    while in_flight:
                        done, in_flight = wait(in_flight, return_when=FIRST_COMPLETED)
                        for fut in done:
                            ent, prep, batch_res = fut.result()
                            ok_n, fail_n = _persist_snippet_batch(ent, prep, batch_res)
                            scored += ok_n
                            failed += fail_n
                            done_batches += 1
                            if done_batches % 25 == 0 or done_batches == total_batches:
                                LOG.info(
                                    "Decisions snippet scoring [%s]: %d/%d batches (%d/%d articles, ok=%d fail=%d workers=%d elapsed=%.1fs)",
                                    model_key,
                                    done_batches,
                                    total_batches,
                                    scored + failed,
                                    total,
                                    scored,
                                    failed,
                                    workers,
                                    time.monotonic() - t0,
                                )
                            nxt = next(batch_iter, None)
                            if nxt is not None:
                                in_flight.add(pool.submit(_call_snippet_batch, nxt[0], nxt[1]))
        else:
            def _call_one(row: Mapping[str, Any]) -> Tuple[Mapping[str, Any], str, Dict[str, Any]]:
                cooldown.wait_if_needed()
                ihash = build_decisions_input_hash(
                    entity_code=str(row["canonical_code"]),
                    model_name=model_name,
                    scoring_version=scoring_version,
                    content_hash=str(row.get("content_hash") or ""),
                )
                res = score_article_decisions(
                    title=str(row.get("title") or ""),
                    body=str(row.get("body") or ""),
                    entity=row,
                    config=dec_cfg,
                    api_key=api_key,
                    client=shared_client,
                )
                if res.get("error") == "http_429":
                    cooldown.trigger(3.0)
                return row, ihash, res

            if workers <= 1 or total <= 1:
                for row in candidates:
                    _, ihash, res = _call_one(row)
                    ok_n, fail_n = _persist_decision(row, ihash, res)
                    scored += ok_n
                    failed += fail_n
                    if sleep_seconds > 0:
                        time.sleep(sleep_seconds)
            else:
                LOG.info(
                    "Decisions full-text scoring [%s] starting: %d articles (workers=%d, version=%s)",
                    model_key,
                    total,
                    workers,
                    scoring_version,
                )
                max_in_flight = workers * 2
                cand_iter = iter(candidates)
                in_flight = set()
                done_count = 0
                with ThreadPoolExecutor(max_workers=workers) as pool:
                    for _ in range(min(max_in_flight, total)):
                        in_flight.add(pool.submit(_call_one, next(cand_iter)))
                    while in_flight:
                        done, in_flight = wait(in_flight, return_when=FIRST_COMPLETED)
                        for fut in done:
                            row, ihash, res = fut.result()
                            ok_n, fail_n = _persist_decision(row, ihash, res)
                            scored += ok_n
                            failed += fail_n
                            done_count += 1
                            if done_count % 50 == 0 or done_count == total:
                                LOG.info(
                                    "Decisions full-text scoring [%s]: %d/%d articles (ok=%d fail=%d workers=%d elapsed=%.1fs)",
                                    model_key,
                                    done_count,
                                    total,
                                    scored,
                                    failed,
                                    workers,
                                    time.monotonic() - t0,
                                )
                            nxt = next(cand_iter, None)
                            if nxt is not None:
                                in_flight.add(pool.submit(_call_one, nxt))

    return {
        "model_key": model_key,
        "model_name": model_name,
        "scoring_version": scoring_version,
        "input_mode": input_mode,
        "scored": scored,
        "failed": failed,
        "workers": workers,
    }
