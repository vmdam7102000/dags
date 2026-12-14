from __future__ import annotations

import logging
import time
from typing import Any
from urllib.parse import quote, urlparse

from plugins.common.http import request_json
from plugins.crypto.github_metrics.settings import API_CFG, GITHUB_API_CFG

from .transform import _normalize_text

LOG = logging.getLogger(__name__)


def _build_headers(api_key: str) -> dict[str, str]:
    headers = {"Accept": "application/json"}
    api_key_header = API_CFG.get("api_key_header")
    if api_key and api_key_header:
        headers[api_key_header] = api_key
    return headers


def _build_github_headers(github_api_key: str) -> dict[str, str]:
    headers = {
        "Accept": GITHUB_API_CFG.get("accept", "application/vnd.github+json"),
    }
    if github_api_key:
        auth_prefix = GITHUB_API_CFG.get("api_key_prefix", "Bearer")
        headers["Authorization"] = f"{auth_prefix} {github_api_key}"

    api_version = GITHUB_API_CFG.get("api_version")
    if api_version:
        headers["X-GitHub-Api-Version"] = api_version
    return headers


def _fetch_coin_info(api_key: str, coin_id: int) -> dict[str, Any] | None:
    timeout = API_CFG.get("timeout", 60)
    LOG.info(
        f"Fetching CoinMarketCap info for coin_id={coin_id} url={API_CFG['url']} timeout={timeout}s"
    )
    request_started_at = time.monotonic()
    payload = request_json(
        API_CFG["url"],
        headers=_build_headers(api_key),
        params={"id": coin_id},
        timeout=timeout,
        retries=API_CFG.get("retries", 3),
        backoff=API_CFG.get("backoff", 1.5),
        retry_statuses=API_CFG.get("retry_statuses"),
    )
    elapsed = time.monotonic() - request_started_at
    LOG.info(f"Finished CoinMarketCap request for coin_id={coin_id} in {elapsed:.2f}s")
    if not isinstance(payload, dict):
        LOG.warning(f"CoinMarketCap payload is empty or not a dict for coin_id={coin_id}")
        return None

    status = payload.get("status")
    if isinstance(status, dict) and status.get("error_code") not in (None, 0):
        LOG.warning(
            f"CMC info API returned error for coin_id={coin_id}: "
            f"{status.get('error_message') or status.get('error_code')}"
        )
        return None

    LOG.info(f"CoinMarketCap payload OK for coin_id={coin_id} keys={sorted(payload.keys())}")
    return payload


def _parse_github_repo_url(repo_url: str) -> dict[str, str] | None:
    normalized_url = _normalize_text(repo_url)
    if not normalized_url:
        return None

    parsed = urlparse(normalized_url)
    path_parts = [part for part in parsed.path.split("/") if part]
    if len(path_parts) < 2:
        return None

    owner = path_parts[0].strip()
    repo = path_parts[1].strip()
    if repo.endswith(".git"):
        repo = repo[:-4]

    if not owner or not repo:
        return None

    return {
        "owner": owner,
        "repo": repo,
    }


def _build_github_repo_api_url(owner: str, repo: str) -> str:
    url_template = GITHUB_API_CFG["url_template"]
    return url_template.format(
        owner=quote(owner, safe=""),
        repo=quote(repo, safe=""),
    )


def _fetch_github_repo_metrics(github_api_key: str, github_repo_url: str) -> dict[str, Any] | None:
    repo_ref = _parse_github_repo_url(github_repo_url)
    if not repo_ref:
        LOG.warning(f"Cannot parse GitHub repo URL: {github_repo_url}")
        return None

    api_url = _build_github_repo_api_url(repo_ref["owner"], repo_ref["repo"])
    timeout = GITHUB_API_CFG.get("timeout", 60)
    LOG.info(
        f"Fetching GitHub repo metrics for repo={repo_ref['owner']}/{repo_ref['repo']} "
        f"url={api_url} timeout={timeout}s"
    )
    request_started_at = time.monotonic()
    payload = request_json(
        api_url,
        headers=_build_github_headers(github_api_key),
        timeout=timeout,
        retries=GITHUB_API_CFG.get("retries", 3),
        backoff=GITHUB_API_CFG.get("backoff", 1.5),
        retry_statuses=GITHUB_API_CFG.get("retry_statuses"),
        fatal_statuses=GITHUB_API_CFG.get("fatal_statuses"),
    )
    elapsed = time.monotonic() - request_started_at
    LOG.info(
        f"Finished GitHub repo request for repo={repo_ref['owner']}/{repo_ref['repo']} "
        f"in {elapsed:.2f}s"
    )
    if not isinstance(payload, dict):
        LOG.warning(
            f"GitHub payload is empty or not a dict for repo={repo_ref['owner']}/{repo_ref['repo']}"
        )
        return None

    return payload
