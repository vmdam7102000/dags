from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

UTC = timezone.utc

LOG = logging.getLogger(__name__)


def _normalize_text(value: Any) -> str | None:
    text = str(value or "").strip()
    return text or None


def _safe_int(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _parse_timestamp(value: Any) -> datetime | None:
    text = _normalize_text(value)
    if not text:
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None


def _extract_github_repo_url(coin_payload: dict[str, Any]) -> str | None:
    urls = coin_payload.get("urls")
    if not isinstance(urls, dict):
        return None

    source_code_urls = urls.get("source_code")
    if not isinstance(source_code_urls, list):
        return None

    for value in source_code_urls:
        url = _normalize_text(value)
        if url and "github.com/" in url.lower():
            return url
    return None


def _transform_payload(coin_id: int, payload: dict[str, Any]) -> dict[str, Any] | None:
    data = payload.get("data")
    if not isinstance(data, dict):
        LOG.warning(f"Payload missing data object for coin_id={coin_id}")
        return None

    coin_payload = data.get(str(coin_id))
    if not isinstance(coin_payload, dict):
        LOG.warning(f"Payload data missing coin node for coin_id={coin_id}")
        return None

    github_repo_url = _extract_github_repo_url(coin_payload)
    if not github_repo_url:
        LOG.info(f"No GitHub repo found in urls.source_code for coin_id={coin_id}")
        return None

    status = payload.get("status")
    source_last_synced_at = None
    if isinstance(status, dict):
        source_last_synced_at = _parse_timestamp(status.get("timestamp"))

    metric_date = (
        source_last_synced_at.astimezone(UTC).date()
        if source_last_synced_at
        else datetime.now(UTC).date()
    )

    return {
        "coin_id": coin_id,
        "github_repo_url": github_repo_url,
        "metric_date": metric_date,
        "stars": None,
        "forks": None,
        "subscribers": None,
        "open_issues": None,
        "closed_issues": None,
        "total_issues": None,
        "pull_requests_merged": None,
        "pull_request_contributors": None,
        "commits_4_weeks": None,
        "code_additions_4_weeks": None,
        "code_deletions_4_weeks": None,
        "active_developers_4_weeks": None,
        "last_commit_at": None,
        "source_last_synced_at": source_last_synced_at,
    }


def _transform_github_metrics(
    coin_id: int,
    metric_date,
    github_repo_url: str,
    payload: dict[str, Any],
) -> dict[str, Any]:
    return {
        "coin_id": coin_id,
        "metric_date": metric_date,
        "github_repo_url": github_repo_url,
        "stars": _safe_int(payload.get("stargazers_count")),
        "forks": _safe_int(payload.get("forks_count")),
        "open_issues": _safe_int(payload.get("open_issues_count")),
        "subscribers": _safe_int(payload.get("subscribers_count")),
    }
