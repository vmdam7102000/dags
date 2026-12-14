from __future__ import annotations

import json
from typing import Any

import requests
from airflow.models import Variable

from plugins.common.http import request_json
from plugins.global_stock.sentiment.settings import OPENROUTER_CFG


def _build_prompt(company_name: str, articles: list[dict[str, str]]) -> str:
    payload = json.dumps(articles, indent=2, ensure_ascii=True)
    return f"""
        You are an expert in financial news analysis.

        Company: {company_name}

        Analyze each article below and return a JSON array describing each one.

        Rules:
        1. Decide if the article is relevant to {company_name}.
        2. If relevant, assign a sentiment score 0-100 for the company's stock impact.
        If not relevant, sentiment_score = null.
        3. Always return the same UUID exactly.

        Return JSON matching this schema:
        {{
        "results": [
            {{
            "uuid": "exact-uuid-from-input",
            "relevant": true,
            "sentiment_score": 73.5
            }}
        ]
        }}

        Articles to analyze:
        {payload}
    """


def _parse_results(content: str) -> list[dict[str, Any]]:
    if not content:
        return []
    text = content.strip()
    try:
        parsed = json.loads(text)
        return parsed.get("results", []) if isinstance(parsed, dict) else []
    except json.JSONDecodeError:
        start = text.find("{")
        end = text.rfind("}")
        if start == -1 or end == -1 or end <= start:
            return []
        try:
            parsed = json.loads(text[start : end + 1])
            return parsed.get("results", []) if isinstance(parsed, dict) else []
        except json.JSONDecodeError:
            return []


def _call_openrouter(
    session: requests.Session,
    company_name: str,
    articles: list[dict[str, str]],
    model_name: str,
) -> list[dict[str, Any]]:
    api_key = Variable.get(OPENROUTER_CFG.get("api_key_var"))

    headers = {"Authorization": f"Bearer {api_key}"}
    payload: dict[str, Any] = {
        "model": model_name,
        "messages": [{"role": "user", "content": _build_prompt(company_name, articles)}],
    }
    if model_name.startswith("google/gemini-3"):
        payload["reasoning"] = {"enabled": False}
        payload["include_reasoning"] = False
    response_format = OPENROUTER_CFG.get("response_format")
    if response_format == "json_object":
        payload["response_format"] = {"type": "json_object"}
    elif response_format == "json_schema":
        payload["response_format"] = {
            "type": "json_schema",
            "json_schema": {
                "name": "BatchEvaluation",
                "schema": {
                    "type": "object",
                    "properties": {
                        "results": {
                            "type": "array",
                            "items": {
                                "type": "object",
                                "properties": {
                                    "uuid": {"type": "string"},
                                    "relevant": {"type": "boolean"},
                                    "sentiment_score": {"type": ["number", "null"]},
                                },
                                "required": ["uuid", "relevant", "sentiment_score"],
                                "additionalProperties": False,
                            },
                        }
                    },
                    "required": ["results"],
                    "additionalProperties": False,
                },
            },
        }

    response = request_json(
        OPENROUTER_CFG["api_url"],
        method="POST",
        headers=headers,
        json=payload,
        timeout=OPENROUTER_CFG.get("timeout", 60),
        retries=OPENROUTER_CFG.get("retries", 3),
        backoff=OPENROUTER_CFG.get("backoff", 2),
        retry_statuses=OPENROUTER_CFG.get("retry_statuses"),
        fatal_statuses=OPENROUTER_CFG.get("fatal_statuses"),
        session=session,
    )
    if not isinstance(response, dict):
        return []
    try:
        content = response["choices"][0]["message"]["content"]
    except (KeyError, TypeError, IndexError):
        return []
    return _parse_results(content)
