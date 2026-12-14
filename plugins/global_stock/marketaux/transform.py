from __future__ import annotations

import hashlib
import re
import unicodedata
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any

from plugins.global_stock.marketaux.settings import API_CFG

UTC = timezone.utc

GENERIC_BLOCKLIST = {
    "arthur",
    "admiral",
    "advanced",
    "auto",
    "automatic",
    "barry",
    "bentley",
    "block",
    "booking",
    "ge",
    "gartner",
    "brown",
    "cadence",
    "car",
    "carnival",
    "check",
    "coinbase",
    "compass",
    "descartes",
    "deutsche",
    "dominos",
    "east",
    "edwards",
    "evolution",
    "fair",
    "first",
    "fisher",
    "gallagher",
    "hannover",
    "intact",
    "heico",
    "japan",
    "mitsubishi",
    "new",
    "nice",
    "recruit",
    "ross",
    "royal",
    "s&p",
    "sartorius",
    "merck",
    "lotus",
    "otsuka",
    "old",
    "nippon",
    "schindler",
    "schneider",
    "screen",
    "siemens",
    "singapore",
    "smith",
    "start",
    "republic",
    "swedish",
    "tokyo",
    "trade",
    "tyler",
    "united",
    "universal",
    "vinci",
    "visa",
    "waste",
    "west",
    "on",
    "northern",
    "adobe",
    "be",
    "cloudfare",
    "costar",
    "capital",
    "element",
    "fast",
    "goodman",
    "grab",
    "ww",
    "american",
    "trend",
    "hilton",
    "hydro",
    "m",
    "investment",
    "live",
    "lundin",
    "z",
    "mastercard",
    "microsoft",
    "monday",
    "monster",
    "the",
    "o",
    "pan",
    "pro",
    "progressive",
    "pure",
    "rational",
    "restaurant",
    "charles",
    "sigma",
    "george",
}


def _normalize_company_name(name: str) -> str:
    cleaned = name.lower().replace("&", "and")
    cleaned = re.sub(r"[^a-z0-9\s]", " ", cleaned)
    tokens = [token for token in cleaned.split() if token and token not in GENERIC_BLOCKLIST]
    return " ".join(tokens)


_OR_SUFFIX_TOKENS = {"PLC", "AG", "AB", "LTD", "BV", "SE", "NA", "SA", "SPA", "NV", "SAS"}
_OR_GENERIC_END = {
    "bank",
    "group",
    "holding",
    "plc",
    "corp",
    "corporation",
    "sa",
    "nv",
    "ag",
    "inc",
    "ltd",
    "auto",
    "e",
}
_OR_STOPWORDS = {"and", "&", "of"}


def _build_or_name_variants(entity_name: str) -> list[str]:
    base = (entity_name or "").strip()
    if not base:
        return []
    variants: list[str] = []

    def _add(val: str) -> None:
        if not val:
            return
        ascii_form = re.sub(
            r"\s+",
            " ",
            unicodedata.normalize("NFKD", val).encode("ascii", "ignore").decode("ascii"),
        ).strip()
        nfc_form = re.sub(r"\s+", " ", unicodedata.normalize("NFC", val)).strip()
        for form in (nfc_form, ascii_form):
            if len(form) >= 2 and form not in variants:
                variants.append(form)

    _add(base)
    words = base.split()
    while words:
        if len(words) >= 2 and words[-2].lower() == "class" and len(words[-1]) == 1:
            words = words[:-2]
            if words:
                _add(" ".join(words))
            continue
        token_norm = re.sub(r"[.\s]", "", words[-1]).upper()
        if token_norm in _OR_SUFFIX_TOKENS:
            words = words[:-1]
            if words:
                _add(" ".join(words))
            continue
        break

    base_words = base.split()
    for n in range(1, min(5, len(base_words) + 1)):
        prefix = " ".join(base_words[:n])
        last_word = prefix.split()[-1].lower()
        if last_word in _OR_STOPWORDS:
            continue
        if last_word in _OR_GENERIC_END and n <= 2:
            continue
        if n == 1 and prefix.lower() in GENERIC_BLOCKLIST:
            continue
        _add(prefix)
    return variants


def _build_search_terms(name: str) -> list[str]:
    variants = _build_or_name_variants(name)
    if variants:
        return ["(" + "|".join(f'"{v}"' for v in variants[:8]) + ")"]
    normalized = _normalize_company_name(name)
    return [normalized] if normalized else ([name.strip()] if name.strip() else [])


def _parse_published_at(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def _ensure_uuid(article: dict[str, Any]) -> str:
    existing = article.get("uuid")
    if existing:
        return str(existing)
    url = article.get("url") or ""
    published_at = article.get("published_at") or ""
    base = f"{url}|{published_at}"
    digest = hashlib.sha1(base.encode("utf-8")).hexdigest()
    article["uuid"] = digest
    return digest


def _extract_source(article: dict[str, Any]) -> str | None:
    source = article.get("source")
    if isinstance(source, dict):
        return source.get("name") or source.get("id")
    return source


def _prepare_postgres_records(
    articles: Sequence[dict[str, Any]],
    company_id: int,
    fetched_at: datetime,
) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for article in articles:
        published_at = _parse_published_at(article.get("published_at"))
        if not published_at:
            continue
        if published_at.tzinfo is not None:
            published_at = published_at.astimezone(UTC).replace(tzinfo=None)
        records.append(
            {
                "mongo_uuid": _ensure_uuid(article),
                "company_id": company_id,
                "published_at": published_at,
                "source": _extract_source(article),
                "language": article.get("language"),
                "title": article.get("title"),
                "description": article.get("description"),
                "snippet": article.get("snippet"),
                "url": article.get("url"),
                "fetched_at": fetched_at,
            }
        )
    return records


def _calculate_fetch_days(
    last_published_at: datetime | None,
    logical_date: datetime,
) -> int | None:
    if not last_published_at:
        return API_CFG.get("lookback_days", 30)
    latest = last_published_at.replace(tzinfo=None)
    logical = logical_date.replace(tzinfo=None)
    days_diff = (logical.date() - latest.date()).days
    if days_diff <= 0:
        return None
    return max(1, days_diff + 1)
