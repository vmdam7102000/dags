"""Score article bodies or snippet batches through the decisions endpoint."""

from __future__ import annotations

import logging
import time
from collections.abc import Mapping, Sequence
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from typing import Any

from .decisions_scorer import (
    build_decisions_config,
    build_decisions_input_hash,
    build_decisions_snippet_input_hash,
    score_article_decisions,
    score_snippet_batch_decisions,
)
from .scoring import (
    _build_openrouter_client,
    _CooldownGate,
    _parse_optional_utc,
    _resolve_scoring_workers,
    _select_scoring_candidates,
)
from .stage_utils import _build_snippet, _wrap_json

LOG = logging.getLogger(__name__)


def stage_score_decisions(db, args: Mapping[str, Any], *, transport=None) -> dict[str, Any]:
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
    source_provider = args.get("source_provider") or model_cfg.get("source_provider") or None
    allow_snippet_only = bool(
        model_cfg.get(
            "allow_snippet_only",
            eval_cfg.get("allow_snippet_only", source_provider == "marketaux"),
        )
    )
    default_min_chars = 40 if allow_snippet_only else (200 if input_mode == "snippet" else 300)
    min_content_chars = int(
        model_cfg.get("min_content_chars", eval_cfg.get("min_content_chars", default_min_chars))
    )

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
        min_content_chars=min_content_chars,
        codes=codes,
        published_start=published_start,
        published_end=published_end,
        max_per_entity_per_day=int(max_per_day) if max_per_day is not None else None,
        scoring_version=scoring_version if score_by_version else None,
        source_provider=str(source_provider) if source_provider else None,
        allow_snippet_only=allow_snippet_only,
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

    def _persist_decision(
        row: Mapping[str, Any], ihash: str, res: Mapping[str, Any]
    ) -> tuple[int, int]:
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
    with _build_openrouter_client(
        timeout=dec_cfg["timeout"], workers=workers, transport=transport
    ) as shared_client:
        if input_mode == "snippet":
            snippet_chars = int(dec_cfg.get("snippet_chars", 600))
            snippet_batch_size = max(1, int(dec_cfg.get("snippet_batch_size", 6)))

            grouped: dict[int, list[dict[str, Any]]] = {}
            for item in candidates:
                grouped.setdefault(int(item["entity_id"]), []).append(item)

            work_batches: list[tuple[dict[str, Any], list[dict[str, Any]]]] = []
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
                                r.get("snippet")
                                or _build_snippet(
                                    r.get("title"), r.get("body"), max_chars=snippet_chars
                                )
                            )[:snippet_chars],
                        }
                        for r in chunk
                    ]
                    work_batches.append((entity, prepared))

            total_batches = len(work_batches)

            def _call_snippet_batch(
                entity: Mapping[str, Any],
                prepared: Sequence[Mapping[str, Any]],
            ) -> tuple[Mapping[str, Any], Sequence[Mapping[str, Any]], dict[str, Any]]:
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
            ) -> tuple[int, int]:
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

            def _call_one(row: Mapping[str, Any]) -> tuple[Mapping[str, Any], str, dict[str, Any]]:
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
