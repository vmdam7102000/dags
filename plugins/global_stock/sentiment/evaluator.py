from __future__ import annotations

import logging
import time
from collections import defaultdict
from collections.abc import Iterable
from datetime import datetime
from typing import Any

import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook

from plugins.global_stock.sentiment.client import _call_openrouter
from plugins.global_stock.sentiment.repository import _fetch_candidates, _upsert_evaluations
from plugins.global_stock.sentiment.settings import EVAL_CFG, POSTGRES_CFG

LOG = logging.getLogger(__name__)


def _determine_sentiment(score: float | None) -> str:
    if score is None:
        return "neutral"
    if score >= EVAL_CFG.get("positive_threshold", 60):
        return "positive"
    if score <= EVAL_CFG.get("negative_threshold", 40):
        return "negative"
    return "neutral"


def _iter_company_batches(
    candidates: list[dict[str, Any]],
) -> Iterable[tuple[str, list[dict[str, Any]]]]:
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    max_per_company = int(EVAL_CFG.get("max_per_company", 50))

    for candidate in candidates:
        uuid = candidate.get("mongo_uuid")
        if not uuid:
            continue
        text = " ".join(
            [
                candidate.get("title") or "",
                candidate.get("description") or candidate.get("snippet") or "",
            ]
        ).strip()
        if not text:
            continue
        company_name = candidate.get("company_name") or "Unknown"
        if len(grouped[company_name]) >= max_per_company:
            continue
        grouped[company_name].append(
            {
                "article_id": candidate["article_id"],
                "uuid": uuid,
                "text": text,
            }
        )

    batch_size = int(EVAL_CFG.get("batch_size", 10))
    for company_name, articles in grouped.items():
        for i in range(0, len(articles), batch_size):
            yield company_name, articles[i : i + batch_size]


def evaluate_and_store(
    logical_date: datetime,
    model_name: str,
    tickers: list[str] | None = None,
) -> int:
    hook = PostgresHook(postgres_conn_id=POSTGRES_CFG["postgres_conn_id"])
    conn = hook.get_conn()
    session = requests.Session()

    processed = 0
    try:
        candidates = _fetch_candidates(conn, logical_date, model_name, tickers=tickers)
        if not candidates:
            LOG.info("No unevaluated articles found")
            return 0

        sleep_seconds = float(EVAL_CFG.get("sleep_seconds", 1))

        for company_name, batch in _iter_company_batches(candidates):
            payload = [{"uuid": item["uuid"], "text": item["text"]} for item in batch]
            results = _call_openrouter(session, company_name, payload, model_name)
            if not results:
                LOG.info("No results for %s batch size %s", company_name, len(batch))
                time.sleep(sleep_seconds)
                continue

            uuid_map = {item["uuid"]: item["article_id"] for item in batch}
            records: list[dict[str, Any]] = []
            for result in results:
                uuid = result.get("uuid")
                if uuid not in uuid_map:
                    continue
                is_relevant = bool(result.get("relevant"))
                score = result.get("sentiment_score")
                sentiment_score = float(score) if score is not None else None
                records.append(
                    {
                        "article_id": uuid_map[uuid],
                        "model_name": model_name,
                        "is_relevant": is_relevant,
                        "sentiment_score": sentiment_score,
                        "sentiment_label": _determine_sentiment(sentiment_score),
                    }
                )

            processed += _upsert_evaluations(conn, records)
            time.sleep(sleep_seconds)
    finally:
        session.close()
        conn.close()

    return processed
