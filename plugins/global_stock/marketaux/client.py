from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime, timedelta
from typing import Any

import requests

from plugins.common.http import request_json
from plugins.global_stock.marketaux.settings import API_CFG
from plugins.global_stock.marketaux.transform import _build_search_terms, _ensure_uuid


class MarketauxLimitReached(RuntimeError):
    pass


class MarketauxPaymentRequired(RuntimeError):
    pass


def _request_marketaux_json(
    url: str,
    params: dict[str, Any],
    session: requests.Session,
    budget: dict[str, int | None],
) -> Any | None:
    remaining = budget.get("remaining")
    if remaining is not None and remaining <= 0:
        raise MarketauxLimitReached("Marketaux daily limit reached")
    try:
        payload = request_json(
            url,
            params=params,
            timeout=API_CFG.get("timeout", 30),
            retries=API_CFG.get("retries", 3),
            backoff=API_CFG.get("backoff", 1.5),
            retry_statuses=API_CFG.get("retry_statuses"),
            fatal_statuses=API_CFG.get("fatal_statuses"),
            session=session,
        )
    except requests.HTTPError as exc:
        status_code = exc.response.status_code if exc.response else None
        if status_code == 402:
            raise MarketauxPaymentRequired("Marketaux payment required") from exc
        raise
    budget["count"] = int(budget.get("count") or 0) + 1
    if remaining is not None:
        budget["remaining"] = max(0, remaining - 1)
    return payload


def _extract_articles(payload: Any) -> list[dict[str, Any]]:
    if payload is None:
        return []
    if isinstance(payload, dict):
        data = payload.get("data", [])
    elif isinstance(payload, list):
        data = payload
    else:
        return []
    return [item for item in data if isinstance(item, dict)]


def _paginate_news(
    url: str,
    params: dict[str, Any],
    session: requests.Session,
    budget: dict[str, int | None],
) -> Iterable[list[dict[str, Any]]]:
    page_param = API_CFG.get("page_param", "page")
    limit_param = API_CFG.get("limit_param", "limit")
    limit = API_CFG.get("limit", 50)
    max_pages = API_CFG.get("max_pages", 10)

    page = 1
    while page <= max_pages:
        page_params = dict(params)
        page_params[page_param] = page
        page_params[limit_param] = limit
        payload = _request_marketaux_json(url, page_params, session, budget)
        if payload is None:
            raise RuntimeError("Marketaux request failed after retries")
        data = _extract_articles(payload)
        if not data:
            break
        yield data
        next_page = None
        if isinstance(payload, dict):
            meta = payload.get("meta") or payload.get("pagination") or {}
            next_page = meta.get("next_page") or meta.get("next")
        if next_page:
            page = int(next_page)
            continue
        if len(data) < limit:
            break
        page += 1


def _get_entity_symbols(
    api_key: str,
    name: str,
    session: requests.Session,
    budget: dict[str, int | None],
) -> list[str]:
    if not API_CFG.get("enable_entity_search", True):
        return []
    if not api_key:
        return []
    params = {
        API_CFG.get("api_key_param", "api_token"): api_key,
        API_CFG.get("search_param", "search"): name,
        API_CFG.get("limit_param", "limit"): API_CFG.get("entity_search_limit", 10),
    }
    payload = _request_marketaux_json(
        API_CFG["entity_search_url"],
        params,
        session,
        budget,
    )
    symbols: set[str] = set()
    for item in _extract_articles(payload):
        for key in ("symbol", "ticker", "stock_symbol", "exchange_symbol"):
            value = item.get(key)
            if value:
                symbols.add(str(value))
        entity = item.get("entity")
        if isinstance(entity, dict):
            for key in ("symbol", "ticker", "stock_symbol", "exchange_symbol"):
                value = entity.get(key)
                if value:
                    symbols.add(str(value))
    return sorted(symbols)


def _build_symbols(
    api_key: str,
    ticker: str | None,
    company_name: str,
    session: requests.Session,
    budget: dict[str, int | None],
) -> list[str]:
    symbols: list[str] = []
    if ticker:
        symbols.append(ticker)
    symbols.extend(_get_entity_symbols(api_key, company_name, session, budget))
    seen = set()
    deduped: list[str] = []
    for symbol in symbols:
        if symbol and symbol not in seen:
            seen.add(symbol)
            deduped.append(symbol)
    return deduped


def _build_date_filters(logical_date: datetime, days_back: int) -> dict[str, str]:
    end_date = logical_date.date()
    start_date = end_date - timedelta(days=days_back)
    return {
        API_CFG.get("published_after_param", "published_after"): start_date.strftime("%Y-%m-%d"),
        API_CFG.get("published_before_param", "published_before"): end_date.strftime("%Y-%m-%d"),
    }


def _fetch_news_for_company(
    api_key: str,
    company_name: str,
    symbols: list[str],
    days_back: int,
    logical_date: datetime,
    session: requests.Session,
    budget: dict[str, int | None],
) -> list[dict[str, Any]]:
    if not api_key:
        raise RuntimeError("Marketaux API key is missing")
    base_params = {
        API_CFG.get("api_key_param", "api_token"): api_key,
        **_build_date_filters(logical_date, days_back),
    }
    language = API_CFG.get("language")
    if language:
        base_params["language"] = language

    articles: dict[str, dict[str, Any]] = {}

    if symbols:
        symbols_param = API_CFG.get("symbols_param", "symbols")
        params = dict(base_params)
        params[symbols_param] = ",".join(symbols)
        for page in _paginate_news(API_CFG["news_url"], params, session, budget):
            for article in page:
                uuid = _ensure_uuid(article)
                articles[uuid] = article

    if not symbols or API_CFG.get("enable_search_fallback", True):
        search_terms = _build_search_terms(company_name)
        search_param = API_CFG.get("search_param", "search")
        for term in search_terms:
            params = dict(base_params)
            params[search_param] = term
            for page in _paginate_news(API_CFG["news_url"], params, session, budget):
                for article in page:
                    uuid = _ensure_uuid(article)
                    articles[uuid] = article

    return list(articles.values())
