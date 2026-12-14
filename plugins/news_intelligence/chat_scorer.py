"""OpenRouter Chat Completions sentiment scorer (Gemini Flash Lite & GPT-5 Nano)."""

from __future__ import annotations

import json
import logging
import math
from collections.abc import Mapping, Sequence
from hashlib import sha256
from typing import Any

import httpx

try:
    from plugins.news_intelligence.http_client import RemoteError, request_json
except ImportError:
    from airflow_etl.plugins.news_intelligence.http_client import RemoteError, request_json

LOG = logging.getLogger(__name__)
CHAT_SCORING_VERSION = "chat-sentiment-v1"


def determine_sentiment_label(
    score_100: float | None,
    *,
    positive_threshold: float = 60.0,
    negative_threshold: float = 40.0,
) -> str | None:
    if score_100 is None:
        return None
    if score_100 >= positive_threshold:
        return "positive"
    if score_100 <= negative_threshold:
        return "negative"
    return "neutral"


def build_chat_input_hash(
    *,
    entity_code: str,
    model_name: str,
    scoring_version: str,
    title: str,
    snippet: str,
) -> str:
    payload = json.dumps(
        {
            "entity_code": entity_code,
            "model_name": model_name,
            "scoring_version": scoring_version,
            "title": title,
            "snippet": snippet,
        },
        sort_keys=True,
        ensure_ascii=False,
    )
    return sha256(payload.encode("utf-8")).hexdigest()


def _build_prompt(
    entity_name: str, entity_code: str, domain: str, articles: Sequence[Mapping[str, Any]]
) -> str:
    lines = [
        f"You are a financial and market news sentiment evaluator for domain '{domain}'.",
        f"Target entity: {entity_name} ({entity_code}).",
        "Evaluate each article below strictly for its direct impact on the target entity.",
        'Return ONLY valid JSON: {"results": [{"article_id": <int>, "is_relevant": <bool>, "sentiment_score": <float 0-100 or null>}]}.',
        "Rules: 0 = extremely negative, 50 = neutral, 100 = extremely positive. If not relevant to the target entity, set is_relevant=false and sentiment_score=null.",
        "",
        "Articles:",
    ]
    for item in articles:
        lines.append(
            f"- article_id={item['article_id']} | title={item['title']} | text={item['snippet']}"
        )
    return "\n".join(lines)


def _extract_json_object(content: str) -> dict[str, Any]:
    text = (content or "").strip()
    if text.startswith("```"):
        text = text.strip("`")
        if text.lower().startswith("json"):
            text = text[4:].strip()
    start = text.find("{")
    end = text.rfind("}")
    if start != -1 and end != -1 and end > start:
        text = text[start : end + 1]
    data = json.loads(text)
    if not isinstance(data, dict):
        raise ValueError("Chat response is not a JSON object")
    return data


def score_chat_batch(
    *,
    entity: Mapping[str, Any],
    articles: Sequence[Mapping[str, Any]],
    model_cfg: Mapping[str, Any],
    api_cfg: Mapping[str, Any],
    api_key: str,
    transport=None,
    client: httpx.Client | None = None,
) -> dict[str, Any]:
    """Score a batch of articles for one entity via OpenRouter Chat Completions."""
    model_name = str(model_cfg["model_name"])
    api_url = str(api_cfg.get("api_url", "https://openrouter.ai/api/v1/chat/completions"))
    timeout = float(api_cfg.get("timeout", 60))
    retries = int(api_cfg.get("retries", 3))
    positive_threshold = float(api_cfg.get("positive_threshold", 60.0))
    negative_threshold = float(api_cfg.get("negative_threshold", 40.0))

    body: dict[str, Any] = {
        "model": model_name,
        "messages": [
            {
                "role": "user",
                "content": _build_prompt(
                    str(entity["display_name"]),
                    str(entity["canonical_code"]),
                    str(entity["domain"]),
                    articles,
                ),
            }
        ],
    }
    extra_body = model_cfg.get("extra_body") or {}
    if isinstance(extra_body, Mapping):
        body.update(extra_body)
    elif model_name.startswith("google/gemini-3"):
        body["reasoning"] = {"enabled": False}
        body["include_reasoning"] = False
    elif model_name.startswith("openai/gpt-5"):
        body["reasoning"] = {"effort": "minimal"}
        body["include_reasoning"] = False

    if api_cfg.get("response_format") == "json_object":
        body["response_format"] = {"type": "json_object"}

    owns_client = client is None
    active_client = (
        httpx.Client(timeout=timeout, transport=transport, trust_env=False)
        if owns_client
        else client
    )
    try:
        response = request_json(
            active_client,
            "POST",
            api_url,
            retries=retries,
            headers={
                "Authorization": f"Bearer {api_key}",
                "Content-Type": "application/json",
            },
            json=body,
        )
    finally:
        if owns_client:
            active_client.close()

    usage = response.get("usage") or {}
    choices = response.get("choices") or []
    if not choices or not isinstance(choices[0], Mapping):
        raise RemoteError("empty_chat_choices", response=response)
    content = str((choices[0].get("message") or {}).get("content") or "")
    parsed = _extract_json_object(content)
    raw_results = parsed.get("results")
    if not isinstance(raw_results, list):
        raise ValueError("Missing 'results' list in chat response")

    by_id: dict[int, dict[str, Any]] = {}
    for entry in raw_results:
        if not isinstance(entry, Mapping) or "article_id" not in entry:
            continue
        aid = int(entry["article_id"])
        is_rel = bool(entry.get("is_relevant"))
        raw_val = entry.get("sentiment_score")
        score_100 = None
        if is_rel and raw_val is not None:
            val = float(raw_val)
            if math.isfinite(val):
                score_100 = max(0.0, min(100.0, val))
        by_id[aid] = {
            "article_id": aid,
            "is_relevant": is_rel,
            "score_100": score_100,
            "raw_score": score_100,
            "sentiment_label": determine_sentiment_label(
                score_100,
                positive_threshold=positive_threshold,
                negative_threshold=negative_threshold,
            ),
            "evidence_role": "substantive" if is_rel else "no_evidence",
        }

    return {
        "results": by_id,
        "usage": {
            "prompt_tokens": usage.get("prompt_tokens"),
            "completion_tokens": usage.get("completion_tokens"),
            "reported_cost": usage.get("cost"),
        },
        "actual_model": response.get("model") or model_name,
    }
