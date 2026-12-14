"""Marketaux API news discovery into news_intelligence with rate-limit pacing."""

from __future__ import annotations

import hashlib
import logging
import re
import time
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlsplit

import httpx

from .entities import AliasMatcher
from .http_client import retry_delay, url_identity

UTC = timezone.utc

LOG = logging.getLogger(__name__)

DEFAULT_NEWS_URL = "https://api.marketaux.com/v1/news/all"
DEFAULT_API_NAME = "marketaux"

# Translate EODHD exchange suffixes in news_intelligence.entities into Marketaux
# (Yahoo-style) exchange suffixes so European tickers match provider entities.
EXCHANGE_SUFFIX_MAP: dict[str, str] = {
    ".XETRA": ".DE",
    ".LSE": ".L",
    ".WAR": ".WA",
    ".F": ".DE",
}

_SENSITIVE_TOKEN_RE = re.compile(r"(?i)(api_token|apikey|api_key|token)=([^&\s]+)")


class MarketauxLimitReached(RuntimeError):
    """Raised when the configured or provider-reported daily Marketaux budget is exhausted."""


class MarketauxPaymentRequired(RuntimeError):
    """Raised when Marketaux responds with HTTP 402 Payment Required."""


class _RequestPacer:
    """Enforce a minimum interval between requests and adapt to Marketaux rate-limit headers."""

    def __init__(
        self,
        *,
        min_interval_seconds: float,
        cooldown_seconds: float,
        sleep: Callable[[float], Any] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._min_interval = max(0.0, float(min_interval_seconds))
        self._cooldown = max(0.0, float(cooldown_seconds))
        self._sleep = sleep
        self._clock = clock
        self._next_allowed = 0.0

    def wait(self) -> None:
        """Pause if needed so requests stay below the per-minute rate limit."""
        now = self._clock()
        remaining = self._next_allowed - now
        if remaining > 0:
            self._sleep(remaining)
        self._next_allowed = self._clock() + self._min_interval

    def observe_headers(self, headers: Mapping[str, str]) -> int | None:
        """Inspect Marketaux rate/usage headers and return remaining daily quota if present."""
        rate_remaining = _parse_optional_int(headers.get("x-ratelimit-remaining"))
        if rate_remaining is not None and rate_remaining <= 1 and self._cooldown > 0:
            self._next_allowed = max(self._next_allowed, self._clock() + self._cooldown)
        return _parse_optional_int(headers.get("x-usagelimit-remaining"))


def _parse_optional_int(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(str(value).strip())
    except ValueError:
        return None


def _redact_text(value: Any) -> str:
    return _SENSITIVE_TOKEN_RE.sub(r"\1=***", str(value))


def _clean_text(value: Any) -> str:
    if not value:
        return ""
    cleaned = str(value).replace("\x00", " ")
    return re.sub(r"\s+", " ", cleaned).strip()


def to_marketaux_symbol(canonical_code: str) -> str:
    """Translate an EODHD-style canonical ticker into a Marketaux-compatible symbol."""
    code = canonical_code.strip().upper()
    for src_suffix, dst_suffix in EXCHANGE_SUFFIX_MAP.items():
        if code.endswith(src_suffix):
            return code[: -len(src_suffix)] + dst_suffix
    return code


def _build_symbol_lookup(entities: Sequence[Mapping[str, Any]]) -> dict[str, list[int]]:
    """Map normalized provider symbols (canonical and Marketaux-translated) to entity IDs."""
    exact_map: dict[str, list[int]] = {}
    base_counts: dict[str, set[int]] = {}
    for entity in entities:
        eid = int(entity["id"])
        code = str(entity["canonical_code"]).strip().upper()
        if not code:
            continue
        translated = to_marketaux_symbol(code)
        for sym in dict.fromkeys((code, translated)):
            bucket = exact_map.setdefault(sym, [])
            if eid not in bucket:
                bucket.append(eid)
        if "." in code:
            base = code.split(".", 1)[0]
            if len(base) >= 3:
                base_counts.setdefault(base, set()).add(eid)

    # Allow bare-symbol fallback only when unambiguous within the active entity set.
    for base, eids in base_counts.items():
        if len(eids) == 1 and base not in exact_map:
            exact_map[base] = [next(iter(eids))]
    return exact_map


def _parse_published_at(value: Any) -> datetime | None:
    if not value:
        return None
    if isinstance(value, datetime):
        return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed.astimezone(UTC) if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _build_marketaux_snippet(
    title: str,
    description: str,
    snippet: str,
    *,
    max_chars: int = 600,
) -> str:
    """Build a bounded snippet from Marketaux description/snippet/title metadata."""
    clean_desc = _clean_text(description)
    clean_snip = _clean_text(snippet)
    if clean_desc and clean_snip:
        if clean_snip.lower() in clean_desc.lower():
            combined = clean_desc
        elif clean_desc.lower() in clean_snip.lower():
            combined = clean_snip
        else:
            combined = f"{clean_desc} {clean_snip}"
    else:
        combined = clean_desc or clean_snip or _clean_text(title)
    return combined[:max_chars].strip()


def _build_content_hash(title: str, snippet: str) -> str | None:
    norm_title = _clean_text(title).lower()
    norm_snippet = _clean_text(snippet).lower()
    basis = "\n".join(part for part in (norm_title, norm_snippet) if part)
    if not basis:
        return None
    return hashlib.sha256(basis.encode("utf-8")).hexdigest()


def _read_daily_usage(db, api_name: str, usage_date) -> int:
    if db is None:
        return 0
    try:
        with db.cursor() as cur:
            cur.execute("SELECT to_regclass('raw_global_stock_data.api_usage')")
            reg_row = cur.fetchone()
            reg = (
                next(iter(reg_row.values()))
                if isinstance(reg_row, Mapping)
                else (reg_row[0] if reg_row else None)
            )
            if reg is None:
                return 0
            cur.execute(
                """
                SELECT request_count
                FROM raw_global_stock_data.api_usage
                WHERE api_name = %s AND date = %s
                """,
                (api_name, usage_date),
            )
            row = cur.fetchone()
            if row is None:
                return 0
            val = row["request_count"] if isinstance(row, Mapping) else row[0]
            return int(val or 0)
    except Exception as exc:
        LOG.warning("Failed to read raw_global_stock_data.api_usage: %s", exc)
        return 0


def _increment_daily_usage(db, api_name: str, usage_date, count: int) -> None:
    if db is None or count <= 0:
        return
    try:
        with db.cursor() as cur:
            cur.execute("SELECT to_regclass('raw_global_stock_data.api_usage')")
            reg_row = cur.fetchone()
            reg = (
                next(iter(reg_row.values()))
                if isinstance(reg_row, Mapping)
                else (reg_row[0] if reg_row else None)
            )
            if reg is None:
                return
            cur.execute(
                """
                INSERT INTO raw_global_stock_data.api_usage (
                    api_name, date, request_count, last_request_at
                )
                VALUES (%s, %s, %s, now())
                ON CONFLICT (api_name, date) DO UPDATE SET
                    request_count = raw_global_stock_data.api_usage.request_count
                        + EXCLUDED.request_count,
                    last_request_at = EXCLUDED.last_request_at
                """,
                (api_name, usage_date, int(count)),
            )
    except Exception as exc:
        LOG.warning("Failed to update raw_global_stock_data.api_usage: %s", exc)


def _fetch_marketaux_page(
    client: httpx.Client,
    *,
    url: str,
    params: Mapping[str, Any],
    pacer: _RequestPacer,
    budget: dict[str, int | None],
    retries: int,
    backoff: float,
    sleep: Callable[[float], Any],
) -> tuple[dict[str, Any], int]:
    """Request one Marketaux page with rate pacing, 429 retry/backoff, and 402 abort."""
    remaining = budget.get("remaining")
    if remaining is not None and remaining <= 0:
        raise MarketauxLimitReached("Marketaux daily request limit reached")

    last_error = "network_error"
    for attempt in range(retries + 1):
        pacer.wait()
        try:
            response = client.get(url, params=params)
        except httpx.TransportError as exc:
            last_error = f"transport_error: {_redact_text(exc)[:160]}"
            if attempt < retries:
                sleep(min(backoff ** (attempt + 1), 60.0))
                continue
            raise RuntimeError(last_error) from None

        budget["count"] = int(budget.get("count") or 0) + 1
        if remaining is not None:
            remaining = max(0, remaining - 1)
            budget["remaining"] = remaining

        provider_usage_remaining = pacer.observe_headers(response.headers)
        if provider_usage_remaining is not None:
            if remaining is None:
                budget["remaining"] = provider_usage_remaining
            else:
                budget["remaining"] = min(remaining, provider_usage_remaining)
            remaining = budget["remaining"]

        if response.status_code == 402:
            raise MarketauxPaymentRequired("Marketaux HTTP 402 payment required")

        if response.status_code == 429 or response.status_code >= 500:
            last_error = f"http_{response.status_code}"
            if attempt < retries:
                if "retry-after" in response.headers:
                    delay = retry_delay(response.headers, attempt, max_wait=60.0)
                else:
                    delay = min(max(backoff ** (attempt + 1), 5.0), 60.0)
                LOG.warning(
                    "Marketaux %s (attempt %d/%d); sleeping %.1fs",
                    last_error,
                    attempt + 1,
                    retries + 1,
                    delay,
                )
                sleep(delay)
                continue
            raise RuntimeError(last_error)

        if not response.is_success:
            raise RuntimeError(f"http_{response.status_code}")

        try:
            payload = response.json()
        except ValueError as exc:
            raise RuntimeError("invalid_json_response") from exc
        if not isinstance(payload, dict):
            raise RuntimeError("invalid_json_response")
        if "error" in payload:
            err = payload.get("error")
            code = err.get("code") if isinstance(err, Mapping) else str(err)
            if str(code).lower() in {"usage_limit_reached", "limit_reached"}:
                raise MarketauxLimitReached(f"Marketaux API error: {code}")
            raise RuntimeError(f"api_error:{code}")

        return payload, attempt + 1

    raise RuntimeError(last_error)


def _match_article_entities(
    article: Mapping[str, Any],
    *,
    symbol_lookup: Mapping[str, Sequence[int]],
    matcher: AliasMatcher,
    allowed_ids: set[int],
    title: str,
    description: str,
    snippet: str,
) -> tuple[dict[int, list[str]], dict[str, float]]:
    """Match an article to entities using Marketaux symbols first and AliasMatcher second."""
    matched: dict[int, list[str]] = {}
    match_scores: dict[str, float] = {}

    raw_entities = article.get("entities")
    if isinstance(raw_entities, Sequence) and not isinstance(raw_entities, str | bytes):
        for ent in raw_entities:
            if not isinstance(ent, Mapping):
                continue
            raw_sym = str(ent.get("symbol") or "").strip().upper()
            if not raw_sym:
                continue
            candidate_ids = symbol_lookup.get(raw_sym) or ()
            for eid in candidate_ids:
                if eid not in allowed_ids:
                    continue
                bucket = matched.setdefault(eid, [])
                tag = f"symbol:{raw_sym}"
                if tag not in bucket:
                    bucket.append(tag)
                raw_score = ent.get("match_score")
                if raw_score is not None:
                    try:
                        match_scores[raw_sym] = max(
                            match_scores.get(raw_sym, 0.0), float(raw_score)
                        )
                    except (TypeError, ValueError):
                        pass

    for eid, aliases in matcher.match_text(title, description, snippet).items():
        if eid not in allowed_ids:
            continue
        bucket = matched.setdefault(eid, [])
        for alias in aliases:
            if alias not in bucket:
                bucket.append(alias)

    return matched, match_scores


def discover_marketaux_api(
    entities: Sequence[Mapping[str, Any]],
    *,
    window_start: datetime,
    window_end: datetime,
    cfg: Mapping[str, Any],
    api_key: str,
    db=None,
    transport=None,
    sleep: Callable[[float], Any] = time.sleep,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Discover Marketaux articles for a domain's entities over a UTC window.

    Args:
        entities: Active entity rows from ``news_intelligence.entities``.
        window_start: Inclusive UTC lower bound for ``published_after``.
        window_end: Exclusive/upper UTC bound for ``published_before``.
        cfg: Marketaux ingest configuration mapping.
        api_key: Marketaux API token (never logged).
        db: Optional DB-API connection for reading/updating ``raw_global_stock_data.api_usage``.
        transport: Optional ``httpx`` transport for deterministic offline testing.
        sleep: Sleep callable injected for tests.

    Returns:
        Tuple ``(hits, requests_log)`` compatible with ``ingestion.stage_discover``.
    """
    if not api_key:
        raise ValueError("Missing Marketaux API key for news_intelligence discovery")

    start_utc = window_start.astimezone(UTC) if window_start.tzinfo else window_start.replace(tzinfo=UTC)
    end_utc = window_end.astimezone(UTC) if window_end.tzinfo else window_end.replace(tzinfo=UTC)
    if start_utc > end_utc:
        raise ValueError(f"Invalid Marketaux window: start={start_utc} > end={end_utc}")

    news_url = str(cfg.get("news_url") or DEFAULT_NEWS_URL)
    api_name = str(cfg.get("api_name") or DEFAULT_API_NAME)
    language = str(cfg.get("language") or "en").strip()
    filter_entities = bool(cfg.get("filter_entities", True))
    limit = max(1, min(50, int(cfg.get("limit", 50))))
    max_pages = max(1, int(cfg.get("max_pages", 5)))
    retries = max(0, int(cfg.get("retries", 4)))
    backoff = float(cfg.get("backoff", 2.0))
    timeout = float(cfg.get("timeout", 30.0))
    snippet_chars = max(80, int(cfg.get("snippet_chars", 600)))
    max_per_entity = int(cfg.get("max_hits_per_entity_per_run", 200))
    user_agent = str(cfg.get("user_agent") or "NewsIntelligence/1.0")

    is_multi_day = (end_utc - start_utc) > timedelta(days=2)
    default_batch_size = int(
        cfg.get("backfill_batch_symbols_size", 5)
        if is_multi_day
        else cfg.get("batch_symbols_size", 10)
    )
    batch_size = max(1, int(cfg.get("batch_size_override") or default_batch_size))

    min_interval = float(cfg.get("min_request_interval_seconds", 2.1))
    cooldown = float(cfg.get("rate_limit_cooldown_seconds", 4.0))
    pacer = _RequestPacer(
        min_interval_seconds=min_interval,
        cooldown_seconds=cooldown,
        sleep=sleep,
    )

    usage_date = datetime.now(UTC).date()
    request_limit = cfg.get("request_limit")
    if request_limit:
        used_today = _read_daily_usage(db, api_name, usage_date)
        budget: dict[str, int | None] = {
            "limit": int(request_limit),
            "remaining": max(0, int(request_limit) - used_today),
            "count": 0,
        }
    else:
        budget = {"limit": None, "remaining": None, "count": 0}

    symbol_lookup = _build_symbol_lookup(entities)
    matcher = AliasMatcher(entities)
    allowed_ids = {int(e["id"]) for e in entities}

    # Build deduplicated provider symbols in deterministic canonical_code order.
    ordered_symbols: list[str] = []
    seen_symbols: set[str] = set()
    for entity in entities:
        sym = to_marketaux_symbol(str(entity["canonical_code"]))
        if sym and sym not in seen_symbols:
            seen_symbols.add(sym)
            ordered_symbols.append(sym)

    batches = [
        ordered_symbols[idx : idx + batch_size]
        for idx in range(0, len(ordered_symbols), batch_size)
    ]

    published_after = start_utc.strftime("%Y-%m-%dT%H:%M")
    published_before = end_utc.strftime("%Y-%m-%dT%H:%M")

    merged_hits: dict[str, dict[str, Any]] = {}
    entity_counts: dict[int, int] = {}
    requests_log: list[dict[str, Any]] = []
    stop_reason: str | None = None

    with httpx.Client(
        timeout=httpx.Timeout(connect=10.0, read=timeout, write=15.0, pool=15.0),
        headers={"User-Agent": user_agent},
        transport=transport,
        trust_env=False,
    ) as client:
        try:
            for batch_idx, symbols in enumerate(batches):
                scope_key = f"marketaux:b{batch_idx + 1:03d}:{symbols[0]}"
                request_ref = ",".join(symbols)[:500]
                req_entry: dict[str, Any] = {
                    "scope_key": scope_key,
                    "request_ref": request_ref,
                    "window_start": start_utc,
                    "window_end": end_utc,
                    "status": "complete",
                    "result_count": 0,
                    "attempts": 0,
                    "error": None,
                }
                if stop_reason is not None:
                    req_entry["status"] = "failed"
                    req_entry["error"] = stop_reason
                    requests_log.append(req_entry)
                    continue

                batch_results = 0
                try:
                    for page in range(1, max_pages + 1):
                        params: dict[str, Any] = {
                            "api_token": api_key,
                            "symbols": ",".join(symbols),
                            "published_after": published_after,
                            "published_before": published_before,
                            "limit": limit,
                            "page": page,
                        }
                        if language:
                            params["language"] = language
                        if filter_entities:
                            params["filter_entities"] = "true"

                        payload, attempts = _fetch_marketaux_page(
                            client,
                            url=news_url,
                            params=params,
                            pacer=pacer,
                            budget=budget,
                            retries=retries,
                            backoff=backoff,
                            sleep=sleep,
                        )
                        req_entry["attempts"] += attempts

                        raw_articles = payload.get("data")
                        if not isinstance(raw_articles, list) or not raw_articles:
                            break

                        batch_results += len(raw_articles)
                        fetched_now = datetime.now(UTC)
                        for article in raw_articles:
                            if not isinstance(article, Mapping):
                                continue
                            raw_url = str(article.get("url") or "").strip()
                            norm_url = url_identity(raw_url)
                            if not norm_url:
                                continue
                            pub_at = _parse_published_at(article.get("published_at"))
                            if pub_at is None:
                                continue

                            title = _clean_text(article.get("title"))
                            description = _clean_text(article.get("description"))
                            raw_snippet = _clean_text(article.get("snippet"))
                            snippet = _build_marketaux_snippet(
                                title, description, raw_snippet, max_chars=snippet_chars
                            )
                            matched, match_scores = _match_article_entities(
                                article,
                                symbol_lookup=symbol_lookup,
                                matcher=matcher,
                                allowed_ids=allowed_ids,
                                title=title,
                                description=description,
                                snippet=snippet,
                            )
                            if not matched:
                                continue

                            kept_entities: dict[int, list[str]] = {}
                            for eid, aliases in matched.items():
                                if entity_counts.get(eid, 0) >= max_per_entity:
                                    continue
                                kept_entities[eid] = aliases
                            if not kept_entities:
                                continue

                            existing = merged_hits.get(norm_url)
                            if existing is None:
                                host = (urlsplit(norm_url).hostname or "").lower()
                                merged_hits[norm_url] = {
                                    "url": raw_url,
                                    "normalized_url": norm_url,
                                    "domain_host": host,
                                    "title": title or None,
                                    "snippet": snippet or None,
                                    "content_hash": _build_content_hash(title, snippet),
                                    "published_at": pub_at,
                                    "gdelt_seendate": None,
                                    "fetch_status": "success",
                                    "fetched_at": fetched_now,
                                    "entities": {
                                        eid: list(aliases)
                                        for eid, aliases in kept_entities.items()
                                    },
                                    "metadata": {
                                        "provider": "marketaux",
                                        "uuid": article.get("uuid"),
                                        "source": article.get("source"),
                                        "language": article.get("language"),
                                        "entity_match_scores": match_scores,
                                    },
                                }
                                for eid in kept_entities:
                                    entity_counts[eid] = entity_counts.get(eid, 0) + 1
                            else:
                                for eid, aliases in kept_entities.items():
                                    bucket = existing["entities"].setdefault(eid, [])
                                    if not bucket:
                                        entity_counts[eid] = entity_counts.get(eid, 0) + 1
                                    for alias in aliases:
                                        if alias not in bucket:
                                            bucket.append(alias)

                        meta = payload.get("meta") if isinstance(payload.get("meta"), Mapping) else {}
                        returned = _parse_optional_int(meta.get("returned"))
                        if returned is None:
                            returned = len(raw_articles)
                        if returned < limit:
                            break
                        found = _parse_optional_int(meta.get("found"))
                        if found is not None and page * limit >= found:
                            break
                except MarketauxPaymentRequired:
                    stop_reason = "marketaux_payment_required"
                    req_entry["status"] = "failed"
                    req_entry["error"] = stop_reason
                    LOG.error("Marketaux HTTP 402 payment required; halting discovery cleanly")
                except MarketauxLimitReached:
                    stop_reason = "marketaux_limit_reached"
                    req_entry["status"] = "failed"
                    req_entry["error"] = stop_reason
                    LOG.warning("Marketaux daily limit reached; halting discovery cleanly")
                except Exception as exc:
                    req_entry["status"] = "failed"
                    req_entry["error"] = _redact_text(exc)[:200]
                    LOG.warning("Marketaux batch %s failed: %s", scope_key, req_entry["error"])

                req_entry["result_count"] = batch_results
                requests_log.append(req_entry)

                if (batch_idx + 1) % 10 == 0 or (batch_idx + 1) == len(batches):
                    LOG.info(
                        "Marketaux discovery progress: %d/%d batches (requests=%d, articles=%d, remaining_budget=%s)",
                        batch_idx + 1,
                        len(batches),
                        budget.get("count"),
                        len(merged_hits),
                        budget.get("remaining"),
                    )
        finally:
            _increment_daily_usage(db, api_name, usage_date, int(budget.get("count") or 0))

    return list(merged_hits.values()), requests_log
