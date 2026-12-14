"""Synchronize entities, discover articles and finalize ingestion runs."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

from .entities import (
    sync_crypto_entities,
    sync_global_stock_entities,
    sync_static_domain_entities,
)
from .gdelt_discovery import discover_doc_batched, discover_gkg_bulk
from .marketaux_discovery import discover_marketaux_api
from .stage_utils import _fetch_all_dicts, _fetch_one_dict, _make_json_wrapper, _wrap_json

UTC = timezone.utc


def stage_sync_entities(db, cfg: Mapping[str, Any]) -> dict[str, Any]:
    """Synchronize entities across global_stock, crypto, and YAML static domains."""
    wrap = _make_json_wrapper(db)
    results = [
        sync_global_stock_entities(db, cfg, wrap),
        sync_crypto_entities(db, cfg, wrap),
        *sync_static_domain_entities(db, cfg, wrap),
    ]
    return {"domains": results, "total_synced": sum(r.get("synced", 0) for r in results)}


def _load_active_entities(
    db, domain: str, codes: Sequence[str] | None = None
) -> list[dict[str, Any]]:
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


def stage_prepare_ingest(db, args: Mapping[str, Any]) -> dict[str, Any]:
    run_id = str(args["run_id"])
    dag_id = str(args["dag_id"])
    domain = str(args["domain"])
    source_provider = str(args.get("source_provider", "gdelt"))
    discovery_mode = str(args.get("discovery_mode", "gkg_bulk"))
    window_start = datetime.fromisoformat(str(args["window_start"])).astimezone(UTC)
    window_end = datetime.fromisoformat(str(args["window_end"])).astimezone(UTC)
    codes = args.get("codes") or None
    skip_if_complete = bool(args.get("skip_if_complete", False))

    entities = _load_active_entities(db, domain, codes=codes)
    if not entities:
        raise ValueError(
            f"No active entities found in news_intelligence.entities for domain={domain!r}"
        )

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


def stage_discover(db, args: Mapping[str, Any], *, transport=None) -> dict[str, Any]:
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
    elif mode == "api":
        api_key = str(args.get("api_key") or cfg.get("api_key") or "")
        hits, requests_log = discover_marketaux_api(
            entities,
            window_start=run["window_start"],
            window_end=run["window_end"],
            cfg=cfg,
            api_key=api_key,
            db=db,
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
            fetch_status = str(hit.get("fetch_status") or "pending")
            cur.execute(
                """
                INSERT INTO news_intelligence.articles (
                    source_provider, url, normalized_url, domain_host,
                    title, snippet, content_hash, published_at, gdelt_seendate,
                    fetch_status, fetched_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (source_provider, normalized_url) DO UPDATE SET
                    title = COALESCE(NULLIF(news_intelligence.articles.title, ''), EXCLUDED.title),
                    snippet = COALESCE(
                        NULLIF(news_intelligence.articles.snippet, ''), EXCLUDED.snippet
                    ),
                    content_hash = COALESCE(
                        NULLIF(news_intelligence.articles.content_hash, ''), EXCLUDED.content_hash
                    ),
                    published_at = COALESCE(
                        news_intelligence.articles.published_at, EXCLUDED.published_at
                    ),
                    gdelt_seendate = LEAST(
                        COALESCE(news_intelligence.articles.gdelt_seendate, EXCLUDED.gdelt_seendate),
                        COALESCE(EXCLUDED.gdelt_seendate, news_intelligence.articles.gdelt_seendate)
                    ),
                    fetch_status = CASE
                        WHEN news_intelligence.articles.fetch_status = 'success' THEN 'success'
                        WHEN EXCLUDED.fetch_status = 'success' THEN 'success'
                        ELSE news_intelligence.articles.fetch_status
                    END,
                    fetched_at = COALESCE(
                        news_intelligence.articles.fetched_at, EXCLUDED.fetched_at
                    )
                RETURNING id
                """,
                (
                    run["source_provider"],
                    hit["url"],
                    hit["normalized_url"],
                    hit["domain_host"],
                    hit.get("title"),
                    hit.get("snippet"),
                    hit.get("content_hash"),
                    hit.get("published_at"),
                    hit.get("gdelt_seendate"),
                    fetch_status,
                    hit.get("fetched_at"),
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
                    (
                        article_id,
                        int(eid),
                        run_id,
                        list(aliases),
                        _wrap_json(hit.get("metadata") or {}, db),
                    ),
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


def stage_fetch_articles(db, args: Mapping[str, Any], *, transport=None) -> dict[str, Any]:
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


def stage_finalize_ingest(db, args: Mapping[str, Any]) -> dict[str, Any]:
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

    completed_at = datetime.now(UTC)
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
