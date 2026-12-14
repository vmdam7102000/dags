"""Score candidate articles through the chat endpoint."""

from __future__ import annotations

import logging
import time
from collections.abc import Mapping, Sequence
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from typing import Any

from .chat_scorer import (
    CHAT_SCORING_VERSION,
    build_chat_input_hash,
    score_chat_batch,
)
from .scoring import (
    _build_openrouter_client,
    _CooldownGate,
    _parse_optional_utc,
    _resolve_scoring_workers,
    _select_scoring_candidates,
)
from .stage_utils import _build_snippet

LOG = logging.getLogger(__name__)


def stage_score_chat(db, args: Mapping[str, Any], *, transport=None) -> dict[str, Any]:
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
    source_provider = args.get("source_provider") or model_cfg.get("source_provider") or None
    allow_snippet_only = bool(
        model_cfg.get(
            "allow_snippet_only",
            eval_cfg.get("allow_snippet_only", source_provider == "marketaux"),
        )
    )
    default_min_chars = 40 if allow_snippet_only else 200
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
        max_per_entity=int(eval_cfg.get("max_per_entity", 50)),
        require_body=bool(eval_cfg.get("require_body", True)),
        min_content_chars=min_content_chars,
        codes=codes,
        published_start=published_start,
        published_end=published_end,
        max_per_entity_per_day=int(max_per_day) if max_per_day is not None else None,
        scoring_version=CHAT_SCORING_VERSION if score_by_version else None,
        source_provider=str(source_provider) if source_provider else None,
        allow_snippet_only=allow_snippet_only,
    )
    if not candidates:
        return {"model_key": model_key, "model_name": model_name, "scored": 0, "failed": 0}

    batch_size = int(eval_cfg.get("batch_size", 10))
    sleep_seconds = float(eval_cfg.get("sleep_seconds", 0.0))
    workers = _resolve_scoring_workers(args, model_cfg, eval_cfg, default=8)
    timeout = float(api_cfg.get("timeout", 60))

    grouped: dict[int, list[dict[str, Any]]] = {}
    for item in candidates:
        grouped.setdefault(int(item["entity_id"]), []).append(item)

    work_batches: list[tuple[dict[str, Any], list[dict[str, Any]]]] = []
    for entity_items in grouped.values():
        entity = entity_items[0]
        for idx in range(0, len(entity_items), batch_size):
            batch = entity_items[idx : idx + batch_size]
            prepared = [
                {
                    "article_id": int(row["article_id"]),
                    "title": str(row.get("title") or ""),
                    "snippet": str(
                        row.get("snippet") or _build_snippet(row.get("title"), row.get("body"))
                    ),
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
    ) -> tuple[int, int]:
        batch_ok = 0
        batch_fail = 0
        if exc is not None or out is None:
            LOG.warning(
                "Chat batch failed for %s (%s): %s", entity["canonical_code"], model_name, exc
            )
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
                        (
                            aid,
                            int(entity["entity_id"]),
                            model_key,
                            model_name,
                            CHAT_SCORING_VERSION,
                            ihash,
                        ),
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
    with _build_openrouter_client(
        timeout=timeout, workers=workers, transport=transport
    ) as shared_client:

        def _call_batch(
            entity: Mapping[str, Any],
            prepared: Sequence[Mapping[str, Any]],
        ) -> tuple[
            Mapping[str, Any], Sequence[Mapping[str, Any]], dict[str, Any] | None, Exception | None
        ]:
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
