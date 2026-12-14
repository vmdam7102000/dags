"""Full-text HTML extraction, strict publication timestamps, and per-host bounded fetcher."""

from __future__ import annotations

import hashlib
import json
import re
import sys
import threading
import time
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urljoin, urlsplit

import httpx
import trafilatura
from lxml import html as lxml_html

try:
    from plugins.news_intelligence.http_client import (
        PublicWebTransport,
        RemoteError,
        retry_delay,
        validate_url,
    )
except ImportError:
    from airflow_etl.plugins.news_intelligence.http_client import (
        PublicWebTransport,
        RemoteError,
        retry_delay,
        validate_url,
    )

UTC = timezone.utc

MAX_BYTES = 5 * 1024 * 1024
_CHALLENGE_MARKERS = (
    "just a moment",
    "access denied",
    "verify you are human",
    "attention required",
)


@dataclass
class FetchOutcome:
    original_url: str
    status: str = "failed"
    final_url: str | None = None
    http_status: int | None = None
    error: str | None = None
    title: str | None = None
    text: str | None = None
    snippet: str | None = None
    published_at: datetime | None = None
    publication_error: str | None = None
    canonical_url: str | None = None
    content_hash: str | None = None
    metadata: dict = field(default_factory=dict)


def _read_stamp(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        stamp = datetime.fromisoformat(text)
        return stamp.astimezone(UTC) if stamp.tzinfo else None
    except (ValueError, OverflowError):
        return None


def extract_published_time(raw_html: str) -> tuple[datetime | None, str | None]:
    """Extract explicit UTC publication timestamp from HTML meta or JSON-LD."""
    if not raw_html:
        return None, "missing_publication_time"
    tree = lxml_html.fromstring(raw_html)
    values = tree.xpath(
        '//meta[@property="article:published_time"]/@content'
        ' | //*[@itemprop="datePublished"]/@content'
        ' | //time[@itemprop="datePublished"]/@datetime'
    )

    def _article_dates(node):
        if isinstance(node, list):
            for item in node:
                yield from _article_dates(item)
        elif isinstance(node, dict):
            types = node.get("@type", [])
            if isinstance(types, str):
                types = [types]
            if (
                isinstance(types, list)
                and any(
                    isinstance(kind, str)
                    and (kind.endswith("Article") or kind.endswith("BlogPosting"))
                    for kind in types
                )
            ) and ("datePublished" in node):
                yield node["datePublished"]
            yield from _article_dates(node.get("@graph"))
            yield from _article_dates(node.get("mainEntity"))

    for script in tree.xpath('//script[@type="application/ld+json"]/text()'):
        try:
            values.extend(_article_dates(json.loads(script)))
        except (ValueError, RecursionError):
            continue

    stamps = {ts for val in values if (ts := _read_stamp(val)) is not None}
    if len(stamps) > 1:
        return None, "conflicting_publication_times"
    if stamps:
        return stamps.pop(), None
    return None, "ambiguous_publication_time" if values else "missing_publication_time"


def build_snippet(title: str | None, body: str | None, max_chars: int = 600) -> str:
    clean_body = re.sub(r"\s+", " ", (body or "").strip())
    if clean_body:
        return clean_body[:max_chars].strip()
    return re.sub(r"\s+", " ", (title or "").strip())[:max_chars]


def parse_html(
    raw: str, url: str, *, min_chars: int = 300
) -> tuple[str, str | None, dict, str | None]:
    tree = lxml_html.fromstring(raw)
    html_title = re.sub(r"\s+", " ", " ".join(tree.xpath("//title/text()"))).strip()
    if any(marker in html_title.lower() for marker in _CHALLENGE_MARKERS):
        raise RemoteError("challenge_page")

    for node in tree.xpath('//script[@type="application/ld+json"]/text()'):
        try:
            structured = json.loads(node)
        except ValueError:
            continue

        def _paywalled(value) -> bool:
            if isinstance(value, dict):
                if value.get("isAccessibleForFree") in (False, "False", "false"):
                    return True
                return any(_paywalled(v) for v in value.values())
            return isinstance(value, list) and any(_paywalled(v) for v in value)

        if _paywalled(structured):
            raise RemoteError("paywall_detected")

    extracted = trafilatura.extract(
        raw,
        url=url,
        output_format="json",
        with_metadata=True,
        include_comments=False,
        include_tables=True,
        favor_precision=True,
    )
    if not extracted:
        raise RemoteError("no_article_content")
    data = json.loads(extracted)
    text = str(data.pop("text", "") or "").strip()
    if len(text) < min_chars:
        raise RemoteError("insufficient_content")
    data.pop("comments", None)
    title = str(data.get("title") or html_title or "").strip() or None
    links = tree.xpath(
        '//link[contains(concat(" ", normalize-space(@rel), " "), " canonical ")]/@href'
    )
    canonical = urljoin(url, links[0]) if links else None
    return text, title, data, canonical


_HTML_PARSE_LOCK = threading.Lock()
_CIRCUIT_BREAKER_ERRORS = {
    "network_error",
    "http_403",
    "http_429",
    "challenge_page",
    "paywall_detected",
    "http_500",
    "http_502",
    "http_503",
    "http_504",
}


def _build_fetch_client(
    cfg: Mapping[str, Any], *, transport=None, max_workers: int = 16
) -> httpx.Client:
    timeout_s = float(cfg.get("http_timeout_seconds", 12))
    connect_s = min(5.0, timeout_s)
    limits = httpx.Limits(
        max_connections=max(16, max_workers * 2),
        max_keepalive_connections=max(8, max_workers),
    )
    active_transport = transport if transport is not None else PublicWebTransport(limits=limits)
    return httpx.Client(
        transport=active_transport,
        trust_env=False,
        timeout=httpx.Timeout(connect=connect_s, read=timeout_s, write=connect_s, pool=connect_s),
        follow_redirects=False,
        headers={
            "User-Agent": cfg.get("user_agent", "NewsIntelligence/1.0"),
            "Accept": "text/html,application/xhtml+xml",
        },
    )


def fetch_article(
    url: str,
    cfg: Mapping[str, Any],
    *,
    transport=None,
    client: httpx.Client | None = None,
    sleep=time.sleep,
) -> FetchOutcome:
    result = FetchOutcome(original_url=url)
    max_retries = int(cfg.get("fetch_max_retries", 0))
    max_retry_wait = float(cfg.get("fetch_max_retry_after_seconds", 5.0))
    min_chars = int(cfg.get("min_content_chars", 300))
    max_chars = int(cfg.get("max_content_chars", 80000))
    snippet_chars = int(cfg.get("snippet_chars", 600))
    current = url

    owns_client = client is None
    active_client = (
        _build_fetch_client(cfg, transport=transport, max_workers=4) if owns_client else client
    )

    try:
        raw_html = None
        for _ in range(6):
            validate_url(current)
            result.final_url = current
            response_html = None
            redirect_target = None
            for attempt in range(max_retries + 1):
                try:
                    with active_client.stream("GET", current) as response:
                        result.http_status = response.status_code
                        if response.is_redirect and response.headers.get("location"):
                            redirect_target = urljoin(current, response.headers["location"])
                            break
                        if response.status_code == 429 or response.status_code >= 500:
                            if attempt < max_retries:
                                sleep(
                                    retry_delay(response.headers, attempt, max_wait=max_retry_wait)
                                )
                                continue
                            raise RemoteError(
                                f"http_{response.status_code}", status=response.status_code
                            )
                        if not response.is_success:
                            raise RemoteError(
                                f"http_{response.status_code}", status=response.status_code
                            )
                        ctype = (response.headers.get("content-type") or "").lower()
                        if (
                            ctype
                            and "html" not in ctype
                            and "xml" not in ctype
                            and "text" not in ctype
                        ):
                            raise RemoteError("unsupported_content_type")
                        chunks = []
                        size = 0
                        for chunk in response.iter_bytes():
                            size += len(chunk)
                            if size > MAX_BYTES:
                                raise RemoteError("response_too_large")
                            chunks.append(chunk)
                        encoding = response.encoding or "utf-8"
                        response_html = b"".join(chunks).decode(encoding, errors="replace")
                        break
                except httpx.TransportError:
                    if attempt == max_retries:
                        raise RemoteError("network_error") from None
                    sleep(min(2**attempt, max_retry_wait))
            if redirect_target:
                current = redirect_target
                continue
            raw_html = response_html
            break

        if raw_html is None:
            raise RemoteError("too_many_redirects")

        raw_clean = raw_html.replace("\x00", "")
        with _HTML_PARSE_LOCK:
            text, title, meta, canonical = parse_html(
                raw_clean, result.final_url or url, min_chars=min_chars
            )
            text = text[:max_chars]
            pub_ts, pub_err = extract_published_time(raw_clean)
        result.status = "success"
        result.title = title
        result.text = text
        result.snippet = build_snippet(title, text, max_chars=snippet_chars)
        result.published_at = pub_ts
        result.publication_error = pub_err
        result.canonical_url = canonical
        result.metadata = meta
        result.content_hash = hashlib.sha256(text.encode("utf-8")).hexdigest()
    except RemoteError as exc:
        result.error = exc.code
    except Exception as exc:
        result.error = f"parse_error:{type(exc).__name__}"
    finally:
        if owns_client:
            active_client.close()
    return result


def fetch_articles_concurrent(
    articles: Sequence[Mapping[str, Any]],
    cfg: Mapping[str, Any],
    *,
    transport=None,
) -> list[tuple[int, FetchOutcome]]:
    """Fetch multiple pending URLs concurrently with connection pooling, per-host limits, and a host circuit breaker."""
    if not articles:
        return []
    max_workers = max(1, int(cfg.get("fetch_workers", 16)))
    per_host = max(1, int(cfg.get("fetch_max_per_host", 3)))
    circuit_threshold = int(cfg.get("fetch_host_circuit_threshold", 4))
    locks_guard = threading.Lock()
    host_semaphores: dict[str, threading.Semaphore] = {}
    host_consecutive_failures: dict[str, int] = {}
    host_circuit_open: set[str] = set()

    total = len(articles)
    t0 = time.monotonic()

    with _build_fetch_client(cfg, transport=transport, max_workers=max_workers) as shared_client:

        def _run_one(item: Mapping[str, Any]) -> tuple[int, FetchOutcome]:
            article_id = int(item["id"])
            url = str(item["url"])
            host = (urlsplit(url).hostname or "").lower()
            with locks_guard:
                if circuit_threshold > 0 and host and host in host_circuit_open:
                    return article_id, FetchOutcome(
                        original_url=url,
                        status="failed",
                        error="host_circuit_open",
                    )
                sem = host_semaphores.setdefault(host, threading.Semaphore(per_host))
            with sem:
                with locks_guard:
                    if circuit_threshold > 0 and host and host in host_circuit_open:
                        return article_id, FetchOutcome(
                            original_url=url,
                            status="failed",
                            error="host_circuit_open",
                        )
                outcome = fetch_article(url, cfg, client=shared_client)
            if circuit_threshold > 0 and host:
                with locks_guard:
                    if outcome.status == "success":
                        host_consecutive_failures[host] = 0
                    elif outcome.error in _CIRCUIT_BREAKER_ERRORS:
                        fails = host_consecutive_failures.get(host, 0) + 1
                        host_consecutive_failures[host] = fails
                        if fails >= circuit_threshold:
                            host_circuit_open.add(host)
            return article_id, outcome

        results: list[tuple[int, FetchOutcome]] = []
        if max_workers == 1 or total <= 1:
            for item in articles:
                results.append(_run_one(item))
            return results

        ok_count = 0
        fail_count = 0
        circuit_count = 0
        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futures = [pool.submit(_run_one, item) for item in articles]
            for done, fut in enumerate(as_completed(futures), start=1):
                aid, out = fut.result()
                results.append((aid, out))
                if out.status == "success":
                    ok_count += 1
                else:
                    fail_count += 1
                    if out.error == "host_circuit_open":
                        circuit_count += 1
                if done % 200 == 0 or done == total:
                    print(
                        f"fetch progress: {done}/{total} ok={ok_count} fail={fail_count} "
                        f"circuit_skipped={circuit_count} workers={max_workers} "
                        f"elapsed={time.monotonic() - t0:.1f}s",
                        file=sys.stderr,
                        flush=True,
                    )
        return results
