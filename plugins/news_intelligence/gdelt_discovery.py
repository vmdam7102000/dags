"""GDELT discovery backends: high-throughput GKG 15m bulk feed + batched DOC API fallback."""

from __future__ import annotations

import atexit
import contextlib
import csv
import io
import logging
import multiprocessing
import re
import zipfile
from collections.abc import Mapping, Sequence
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from concurrent.futures.process import BrokenProcessPool
from datetime import datetime, timedelta, timezone
from time import monotonic, sleep
from typing import Any
from urllib.parse import urlsplit

import httpx

try:
    from plugins.news_intelligence.entities import AliasMatcher
    from plugins.news_intelligence.http_client import RemoteError, request_json, url_identity
except ImportError:
    from airflow_etl.plugins.news_intelligence.entities import AliasMatcher
    from airflow_etl.plugins.news_intelligence.http_client import (
        RemoteError,
        request_json,
        url_identity,
    )

UTC = timezone.utc

LOG = logging.getLogger(__name__)

GDELT_MASTERFILELIST_URL = "https://data.gdeltproject.org/gdeltv2/masterfilelist.txt"
GDELT_LASTUPDATE_URL = "https://data.gdeltproject.org/gdeltv2/lastupdate.txt"
GDELT_DOC_URL = "https://api.gdeltproject.org/api/v2/doc/doc"
DOC_LIMIT = 250
DOC_MIN_WINDOW = timedelta(minutes=15)
_GKG_FILE_RE = re.compile(r"/(\d{14})\.gkg\.csv\.zip$", re.IGNORECASE)
_PAGE_TITLE_RE = re.compile(r"<PAGE_TITLE>(.*?)</PAGE_TITLE>", re.IGNORECASE | re.DOTALL)


def normalize_gdelt_url(url: str) -> str:
    """Upgrade http://data.gdeltproject.org/ to https:// to avoid per-file HTTP 301 round-trips."""
    cleaned = str(url or "").strip()
    if cleaned.lower().startswith("http://data.gdeltproject.org/"):
        return "https://" + cleaned[len("http://") :]
    return cleaned


def parse_gdelt_timestamp(value: str | None) -> datetime | None:
    if not value:
        return None
    text = value.strip()
    for fmt in ("%Y%m%d%H%M%S", "%Y%m%dT%H%M%SZ"):
        try:
            return datetime.strptime(text, fmt).replace(tzinfo=UTC)
        except ValueError:
            continue
    return None


def parse_gkg_filelist(
    filelist_text: str,
    *,
    window_start: datetime,
    window_end: datetime,
) -> list[tuple[datetime, str]]:
    """Extract sorted (timestamp_utc, url) for .gkg.csv.zip files inside (window_start, window_end]."""
    start_utc = window_start.astimezone(UTC)
    end_utc = window_end.astimezone(UTC)
    selected: list[tuple[datetime, str]] = []
    seen_urls = set()
    for line in filelist_text.splitlines():
        parts = line.strip().split()
        if len(parts) < 3:
            continue
        url = normalize_gdelt_url(parts[2])
        match = _GKG_FILE_RE.search(url)
        if not match:
            continue
        stamp = parse_gdelt_timestamp(match.group(1))
        if stamp is None or not (start_utc <= stamp <= end_utc):
            continue
        if url not in seen_urls:
            seen_urls.add(url)
            selected.append((stamp, url))
    selected.sort(key=lambda item: item[0])
    return selected


def _extract_page_title(v2_extras: str) -> str:
    if not v2_extras:
        return ""
    match = _PAGE_TITLE_RE.search(v2_extras)
    return re.sub(r"\s+", " ", match.group(1)).strip() if match else ""


def _clean_v2_orgs(raw_orgs: str) -> str:
    if not raw_orgs:
        return ""
    # V2Organizations format: "Org Name,123;Another Org,456"
    names = []
    for entry in raw_orgs.split(";"):
        name = entry.split(",", 1)[0].strip()
        if name:
            names.append(name)
    return " ; ".join(names)


def parse_gkg_csv_stream(
    csv_stream: io.TextIOBase,
    matcher: AliasMatcher,
    *,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    max_hits_per_entity: int = 200,
) -> list[dict[str, Any]]:
    """Scan a GDELT GKG v2 TSV stream and match active entities via compiled AliasMatcher."""
    csv.field_size_limit(10 * 1024 * 1024)
    reader = csv.reader(csv_stream, delimiter="\t")
    start_utc = window_start.astimezone(UTC) if window_start else None
    end_utc = window_end.astimezone(UTC) if window_end else None

    by_url: dict[str, dict[str, Any]] = {}
    entity_counts: dict[int, int] = {}

    for row in reader:
        if len(row) < 15:
            continue
        raw_url = (row[4] or "").strip().split("#", 1)[0]
        if not raw_url.startswith(("http://", "https://")):
            continue
        seendate = parse_gdelt_timestamp(row[1])
        if seendate is not None:
            if start_utc and seendate < start_utc:
                continue
            if end_utc and seendate > end_utc:
                continue

        # Column 25 (0-indexed) is TranslationInfo; non-empty only for non-English translingual feeds.
        translation_info = row[25].strip() if len(row) > 25 else ""
        if translation_info and "srclc:" in translation_info.lower():
            continue

        v2_orgs = _clean_v2_orgs(row[14] if len(row) > 14 else "")
        v1_orgs = row[13] if len(row) > 13 else ""
        page_title = _extract_page_title(row[26] if len(row) > 26 else "")
        url_words = re.sub(r"[^A-Za-z0-9]+", " ", urlsplit(raw_url).path)

        matched = matcher.match_text(page_title, v2_orgs, v1_orgs, url_words)
        if not matched:
            continue

        normalized = url_identity(raw_url)
        if not normalized:
            continue

        accepted: dict[int, list[str]] = {}
        for eid, aliases in matched.items():
            if entity_counts.get(eid, 0) < max_hits_per_entity:
                accepted[eid] = aliases
        if not accepted:
            continue

        existing = by_url.get(normalized)
        if existing is None:
            host = (urlsplit(normalized).hostname or "").lower()
            existing = {
                "url": raw_url,
                "normalized_url": normalized,
                "domain_host": host,
                "title": page_title or None,
                "gdelt_seendate": seendate,
                "entities": {},
                "metadata": {"source_common_name": row[3] if len(row) > 3 else ""},
            }
            by_url[normalized] = existing
        elif not existing["title"] and page_title:
            existing["title"] = page_title

        for eid, aliases in accepted.items():
            if eid not in existing["entities"]:
                entity_counts[eid] = entity_counts.get(eid, 0) + 1
                existing["entities"][eid] = list(aliases)
            else:
                for alias in aliases:
                    if alias not in existing["entities"][eid]:
                        existing["entities"][eid].append(alias)

    return list(by_url.values())


def fetch_gkg_filelist_streaming(
    client: httpx.Client,
    filelist_url: str,
    *,
    window_start: datetime,
    window_end: datetime,
) -> list[tuple[datetime, str]]:
    """Stream masterfilelist.txt or lastupdate.txt line-by-line with low memory usage."""
    start_utc = window_start.astimezone(UTC)
    end_utc = window_end.astimezone(UTC)
    selected: list[tuple[datetime, str]] = []
    seen_urls = set()
    with client.stream("GET", filelist_url) as resp:
        resp.raise_for_status()
        for line in resp.iter_lines():
            parts = line.strip().split()
            if len(parts) < 3:
                continue
            url = normalize_gdelt_url(parts[2])
            match = _GKG_FILE_RE.search(url)
            if not match:
                continue
            stamp = parse_gdelt_timestamp(match.group(1))
            if stamp is None or not (start_utc <= stamp <= end_utc):
                continue
            if url not in seen_urls:
                seen_urls.add(url)
                selected.append((stamp, url))
    selected.sort(key=lambda item: item[0])
    return selected


def list_gkg_files_for_range(
    *,
    window_start: datetime,
    window_end: datetime,
    cfg: Mapping[str, Any],
    transport=None,
) -> list[tuple[datetime, str]]:
    """Fetch GDELT masterfilelist.txt once via streaming and filter all GKG URLs in [window_start, window_end]."""
    timeout = max(60.0, float(cfg.get("gkg_filelist_timeout_seconds", 60)))
    filelist_url = normalize_gdelt_url(cfg.get("gkg_filelist_url") or GDELT_MASTERFILELIST_URL)
    with httpx.Client(
        timeout=timeout,
        transport=transport,
        trust_env=False,
        follow_redirects=True,
        headers={"User-Agent": cfg.get("user_agent", "NewsIntelligence/1.0")},
    ) as client:
        return fetch_gkg_filelist_streaming(
            client,
            filelist_url,
            window_start=window_start,
            window_end=window_end,
        )


_WORKER_MATCHER: AliasMatcher | None = None
_WORKER_CLIENT: httpx.Client | None = None


def _close_gkg_worker() -> None:
    global _WORKER_CLIENT
    if _WORKER_CLIENT is not None:
        with contextlib.suppress(Exception):
            _WORKER_CLIENT.close()
        _WORKER_CLIENT = None


def _init_gkg_worker(
    timeout: float,
    user_agent: str,
) -> None:
    global _WORKER_CLIENT
    _WORKER_CLIENT = httpx.Client(
        timeout=httpx.Timeout(connect=10.0, read=timeout, write=10.0, pool=15.0),
        limits=httpx.Limits(max_connections=4, max_keepalive_connections=2),
        trust_env=False,
        follow_redirects=True,
        headers={"User-Agent": user_agent},
    )
    atexit.register(_close_gkg_worker)


def _download_and_parse_gkg_file(
    client: httpx.Client,
    matcher: AliasMatcher,
    idx: int,
    stamp: datetime,
    file_url: str,
    window_start: datetime,
    window_end: datetime,
    max_hits: int,
) -> tuple[int, dict[str, Any], list[dict[str, Any]]]:
    req_entry: dict[str, Any] = {
        "scope_key": f"gkg:{stamp.strftime('%Y%m%d%H%M%S')}",
        "request_ref": file_url,
        "window_start": stamp - timedelta(minutes=15),
        "window_end": stamp,
        "status": "complete",
        "result_count": 0,
        "attempts": 1,
        "error": None,
    }
    file_hits: list[dict[str, Any]] = []
    try:
        zresp = client.get(file_url)
        zresp.raise_for_status()
        with zipfile.ZipFile(io.BytesIO(zresp.content)) as zf:
            csv_name = next((n for n in zf.namelist() if n.lower().endswith(".csv")), None)
            if not csv_name:
                raise ValueError("empty_gkg_zip")
            with zf.open(csv_name) as raw_member:
                text_stream = io.TextIOWrapper(raw_member, encoding="utf-8", errors="replace")
                file_hits = parse_gkg_csv_stream(
                    text_stream,
                    matcher,
                    window_start=window_start,
                    window_end=window_end,
                    max_hits_per_entity=max_hits,
                )
        req_entry["result_count"] = len(file_hits)
    except Exception as exc:
        LOG.warning("GDELT GKG file failed (%s): %s", file_url, exc)
        req_entry["status"] = "failed"
        req_entry["error"] = f"{type(exc).__name__}: {str(exc)[:200]}"
    return idx, req_entry, file_hits


def _gkg_process_worker(
    idx: int,
    stamp: datetime,
    file_url: str,
    window_start: datetime,
    window_end: datetime,
    max_hits: int,
) -> tuple[int, dict[str, Any], list[dict[str, Any]]]:
    assert _WORKER_CLIENT is not None and _WORKER_MATCHER is not None
    return _download_and_parse_gkg_file(
        _WORKER_CLIENT,
        _WORKER_MATCHER,
        idx,
        stamp,
        file_url,
        window_start,
        window_end,
        max_hits,
    )


def discover_gkg_bulk(
    entities: Sequence[Mapping[str, Any]],
    *,
    window_start: datetime,
    window_end: datetime,
    cfg: Mapping[str, Any],
    transport=None,
    prefiltered_files: Sequence[tuple[datetime, str]] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Download GDELT 15-minute GKG .zip feeds covering [window_start, window_end] and match locally."""
    timeout = max(30.0, float(cfg.get("gkg_http_timeout_seconds", 45)))
    max_files = int(cfg.get("gkg_max_files_per_run", 120))
    max_hits = int(cfg.get("max_hits_per_entity_per_run", 200))
    workers = max(1, min(16, int(cfg.get("gkg_download_workers", 6))))
    user_agent = str(cfg.get("user_agent", "NewsIntelligence/1.0"))
    filelist_url = normalize_gdelt_url(
        cfg.get("gkg_filelist_url")
        or (
            GDELT_LASTUPDATE_URL
            if (window_end - window_start) <= timedelta(minutes=25)
            else GDELT_MASTERFILELIST_URL
        )
    )

    if prefiltered_files is not None:
        files = sorted(
            (
                (
                    ts if isinstance(ts, datetime) else datetime.fromisoformat(str(ts)),
                    normalize_gdelt_url(str(url)),
                )
                for ts, url in prefiltered_files
            ),
            key=lambda item: item[0],
        )
    else:
        with httpx.Client(
            timeout=httpx.Timeout(connect=10.0, read=timeout, write=10.0, pool=15.0),
            transport=transport,
            trust_env=False,
            follow_redirects=True,
            headers={"User-Agent": user_agent},
        ) as list_client:
            files = fetch_gkg_filelist_streaming(
                list_client,
                filelist_url,
                window_start=window_start,
                window_end=window_end,
            )
            if not files and filelist_url == GDELT_LASTUPDATE_URL:
                files = fetch_gkg_filelist_streaming(
                    list_client,
                    GDELT_MASTERFILELIST_URL,
                    window_start=window_start,
                    window_end=window_end,
                )

    if len(files) > max_files:
        LOG.warning(
            "GDELT GKG file list has %d files; capping to latest %d",
            len(files),
            max_files,
        )
        files = files[-max_files:]

    requests_log: list[dict[str, Any]] = []
    merged_hits: dict[str, dict[str, Any]] = {}
    t0 = monotonic()
    total_files = len(files)
    results_by_idx: dict[int, tuple[dict[str, Any], list[dict[str, Any]]]] = {}

    use_processes = (
        bool(cfg.get("gkg_use_processes", True))
        and transport is None
        and workers > 1
        and total_files > 1
        and "fork" in multiprocessing.get_all_start_methods()
        and not multiprocessing.current_process().daemon
    )

    matcher = AliasMatcher(entities)
    ran_with_processes = False
    if use_processes:
        global _WORKER_MATCHER
        pool_workers = min(workers, total_files)
        prev_matcher = _WORKER_MATCHER
        _WORKER_MATCHER = matcher
        try:
            ctx = multiprocessing.get_context("fork")
            done_count = 0
            with ProcessPoolExecutor(
                max_workers=pool_workers,
                mp_context=ctx,
                initializer=_init_gkg_worker,
                initargs=(timeout, user_agent),
            ) as pool:
                futures = [
                    pool.submit(
                        _gkg_process_worker,
                        idx,
                        stamp,
                        file_url,
                        window_start,
                        window_end,
                        max_hits,
                    )
                    for idx, (stamp, file_url) in enumerate(files)
                ]
                for fut in as_completed(futures):
                    idx, req_entry, file_hits = fut.result()
                    results_by_idx[idx] = (req_entry, file_hits)
                    done_count += 1
                    if done_count % 24 == 0 or done_count == total_files:
                        LOG.info(
                            "GDELT GKG progress: %d/%d files downloaded & matched (workers=%d, mode=process, elapsed=%.1fs)",
                            done_count,
                            total_files,
                            pool_workers,
                            monotonic() - t0,
                        )
            ran_with_processes = True
        except (AssertionError, PermissionError, OSError, BrokenProcessPool) as exc:
            LOG.warning(
                "ProcessPoolExecutor unavailable for GDELT GKG (%s); falling back to ThreadPoolExecutor",
                exc,
            )
            results_by_idx.clear()
        finally:
            _WORKER_MATCHER = prev_matcher

    if not ran_with_processes and total_files > 0:
        limits = httpx.Limits(
            max_connections=max(8, workers * 2),
            max_keepalive_connections=max(4, workers),
        )
        with httpx.Client(
            timeout=httpx.Timeout(connect=10.0, read=timeout, write=10.0, pool=15.0),
            transport=transport,
            limits=limits,
            trust_env=False,
            follow_redirects=True,
            headers={"User-Agent": user_agent},
        ) as client:
            if workers <= 1 or total_files <= 1:
                for idx, (stamp, file_url) in enumerate(files):
                    _, req_entry, file_hits = _download_and_parse_gkg_file(
                        client, matcher, idx, stamp, file_url, window_start, window_end, max_hits
                    )
                    results_by_idx[idx] = (req_entry, file_hits)
            else:
                done_count = 0
                with ThreadPoolExecutor(max_workers=workers) as pool:
                    futures = [
                        pool.submit(
                            _download_and_parse_gkg_file,
                            client,
                            matcher,
                            idx,
                            stamp,
                            file_url,
                            window_start,
                            window_end,
                            max_hits,
                        )
                        for idx, (stamp, file_url) in enumerate(files)
                    ]
                    for fut in as_completed(futures):
                        idx, req_entry, file_hits = fut.result()
                        results_by_idx[idx] = (req_entry, file_hits)
                        done_count += 1
                        if done_count % 24 == 0 or done_count == total_files:
                            LOG.info(
                                "GDELT GKG progress: %d/%d files downloaded & matched (workers=%d, mode=thread, elapsed=%.1fs)",
                                done_count,
                                total_files,
                                workers,
                                monotonic() - t0,
                            )

    for idx in range(total_files):
        req_entry, file_hits = results_by_idx[idx]
        for hit in file_hits:
            norm = hit["normalized_url"]
            existing = merged_hits.get(norm)
            if existing is None:
                merged_hits[norm] = hit
            else:
                if not existing["title"] and hit["title"]:
                    existing["title"] = hit["title"]
                for eid, aliases in hit["entities"].items():
                    bucket = existing["entities"].setdefault(eid, [])
                    for alias in aliases:
                        if alias not in bucket:
                            bucket.append(alias)
        requests_log.append(req_entry)

    return list(merged_hits.values()), requests_log


class RequestPacer:
    def __init__(self, interval: float):
        self.interval = max(0.0, float(interval))
        self._next = 0.0

    def wait(self, seconds: float = 0.0) -> None:
        delay = max(0.0, float(seconds), self._next - monotonic())
        if delay > 0:
            sleep(delay)
        self._next = monotonic() + self.interval


def build_doc_batches(
    entities: Sequence[Mapping[str, Any]],
    *,
    max_query_chars: int = 220,
) -> list[tuple[str, list[Mapping[str, Any]]]]:
    """Pack entity aliases into bounded OR-queries for GDELT DOC 2.0 API."""
    batches: list[tuple[str, list[Mapping[str, Any]]]] = []
    current_phrases: list[str] = []
    current_entities: list[Mapping[str, Any]] = []
    suffix = " sourcelang:english"

    def _flush() -> None:
        if not current_phrases:
            return
        terms = " OR ".join(current_phrases)
        query = (f"({terms})" if len(current_phrases) > 1 else terms) + suffix
        batches.append((query, list(current_entities)))
        current_phrases.clear()
        current_entities.clear()

    for entity in entities:
        aliases = [
            f'"{a.strip()}"'
            for a in (entity.get("aliases") or ())[:3]
            if a and '"' not in a and "\\" not in a
        ]
        if not aliases:
            continue
        candidate = current_phrases + aliases
        projected = len(" OR ".join(candidate)) + len(suffix) + 2
        if current_phrases and projected > max_query_chars:
            _flush()
        current_phrases.extend(aliases)
        current_entities.append(entity)

    _flush()
    return batches


def discover_doc_batched(
    entities: Sequence[Mapping[str, Any]],
    *,
    window_start: datetime,
    window_end: datetime,
    cfg: Mapping[str, Any],
    transport=None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Query GDELT DOC 2.0 API with batched OR-queries and 15-minute window splitting."""
    doc_url = cfg.get("doc_url", GDELT_DOC_URL)
    pacer = RequestPacer(float(cfg.get("doc_request_interval_seconds", 5.0)))
    timeout = float(cfg.get("http_timeout_seconds", 30))
    max_query_chars = int(cfg.get("doc_max_query_chars", 220))
    batches = build_doc_batches(entities, max_query_chars=max_query_chars)
    requests_log: list[dict[str, Any]] = []
    merged_hits: dict[str, dict[str, Any]] = {}

    with httpx.Client(
        timeout=timeout,
        transport=transport,
        trust_env=False,
        headers={"User-Agent": cfg.get("user_agent", "NewsIntelligence/1.0")},
    ) as client:
        for batch_idx, (query, batch_entities) in enumerate(batches):
            batch_matcher = AliasMatcher(batch_entities)
            single_entity_id = int(batch_entities[0]["id"]) if len(batch_entities) == 1 else None
            pending: list[tuple[datetime, datetime]] = [
                (window_start.astimezone(UTC), window_end.astimezone(UTC))
            ]
            while pending:
                w_start, w_end = pending.pop(0)
                scope_key = f"doc:b{batch_idx}"
                req_entry = {
                    "scope_key": scope_key,
                    "request_ref": query[:500],
                    "window_start": w_start,
                    "window_end": w_end,
                    "status": "complete",
                    "result_count": 0,
                    "attempts": 1,
                    "error": None,
                }
                try:
                    pacer.wait()
                    second = timedelta(seconds=1)
                    payload = request_json(
                        client,
                        "GET",
                        doc_url,
                        retries=2,
                        retry_rate_limit=False,
                        sleep=pacer.wait,
                        params={
                            "query": query,
                            "mode": "ArtList",
                            "format": "json",
                            "sort": "DateDesc",
                            "maxrecords": DOC_LIMIT,
                            "startdatetime": (w_start - second).strftime("%Y%m%d%H%M%S"),
                            "enddatetime": (w_end + second).strftime("%Y%m%d%H%M%S"),
                        },
                    )
                    items = payload.get("articles", [] if payload == {} else None)
                    if not isinstance(items, list):
                        raise RemoteError("invalid_gdelt_response")
                    req_entry["result_count"] = len(items)
                    if len(items) >= DOC_LIMIT and (w_end - w_start) >= 2 * DOC_MIN_WINDOW:
                        mid = (w_start + (w_end - w_start) / 2).replace(microsecond=0)
                        req_entry["status"] = "split"
                        pending.insert(0, (mid, w_end))
                        pending.insert(0, (w_start, mid))
                    else:
                        if len(items) >= DOC_LIMIT:
                            req_entry["status"] = "partial"
                        for item in items:
                            if not isinstance(item, dict):
                                continue
                            raw_url = str(item.get("url") or "").strip().split("#", 1)[0]
                            if not raw_url:
                                continue
                            lang = str(item.get("language") or "").strip().lower()
                            if lang and lang not in {"en", "english"}:
                                continue
                            seendate = parse_gdelt_timestamp(item.get("seendate"))
                            if seendate and not (w_start <= seendate <= w_end):
                                continue
                            norm = url_identity(raw_url)
                            if not norm:
                                continue
                            title = str(item.get("title") or "").strip()
                            url_words = re.sub(r"[^A-Za-z0-9]+", " ", urlsplit(raw_url).path)
                            matched = batch_matcher.match_text(title, url_words)
                            if not matched and single_entity_id is not None:
                                matched = {
                                    single_entity_id: [
                                        str(batch_entities[0].get("display_name") or "")
                                    ]
                                }
                            if not matched:
                                continue
                            existing = merged_hits.get(norm)
                            if existing is None:
                                existing = {
                                    "url": raw_url,
                                    "normalized_url": norm,
                                    "domain_host": (urlsplit(norm).hostname or "").lower(),
                                    "title": title or None,
                                    "gdelt_seendate": seendate,
                                    "entities": {},
                                    "metadata": {"domain": item.get("domain")},
                                }
                                merged_hits[norm] = existing
                            for eid, aliases in matched.items():
                                bucket = existing["entities"].setdefault(eid, [])
                                for alias in aliases:
                                    if alias and alias not in bucket:
                                        bucket.append(alias)
                except Exception as exc:
                    LOG.warning("GDELT DOC request failed (%s): %s", scope_key, exc)
                    req_entry["status"] = "failed"
                    req_entry["error"] = f"{type(exc).__name__}: {str(exc)[:200]}"
                requests_log.append(req_entry)

    return list(merged_hits.values()), requests_log
