"""Bounded retrying HTTP client and DNS-pinned public-web transport (SSRF-safe)."""

from __future__ import annotations

import ipaddress
import random
import socket
import threading
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import httpx

UTC = timezone.utc


class RemoteError(Exception):
    def __init__(
        self,
        code: str,
        *,
        status: int | None = None,
        response: Any = None,
        retry_after: float | None = None,
    ):
        super().__init__(code)
        self.code = code
        self.status = status
        self.response = response
        self.retry_after = retry_after


def retry_delay(headers, attempt: int, *, max_wait: float = 300.0) -> float:
    value = headers.get("retry-after", "") if headers else ""
    try:
        delay = float(value)
    except ValueError:
        try:
            delay = (parsedate_to_datetime(value) - datetime.now(UTC)).total_seconds()
        except (TypeError, ValueError, OverflowError):
            delay = min(2**attempt, 30) + random.uniform(0.0, 0.5)
    if delay > max_wait:
        raise RemoteError(f"retry_after_exceeds_{int(max_wait)}_seconds")
    return max(0.0, float(delay))


def request_json(
    client: httpx.Client,
    method: str,
    url: str,
    *,
    retries: int = 3,
    sleep=time.sleep,
    capture_non_json: bool = False,
    retry_rate_limit: bool = True,
    **kwargs,
) -> dict[str, Any]:
    for attempt in range(retries + 1):
        try:
            response = client.request(method, url, **kwargs)
        except httpx.TransportError:
            if attempt == retries:
                raise RemoteError("network_error") from None
            sleep(min(2**attempt, 30))
            continue
        try:
            data = response.json()
        except ValueError:
            data = None
        diagnostic = (
            {"body_excerpt": response.text[:1500]}
            if capture_non_json and not isinstance(data, dict)
            else data
        )
        if response.status_code == 429 and not retry_rate_limit:
            delay = retry_delay(response.headers, 0) if "retry-after" in response.headers else None
            raise RemoteError("http_429", status=429, response=diagnostic, retry_after=delay)
        if (response.status_code == 429 or response.status_code >= 500) and (attempt < retries):
            sleep(retry_delay(response.headers, attempt))
            continue
        if not response.is_success:
            raise RemoteError(
                f"http_{response.status_code}", status=response.status_code, response=diagnostic
            )
        if not isinstance(data, dict):
            raise RemoteError("invalid_json_response", response=diagnostic)
        if "error" in data:
            raise RemoteError("api_error", response=data)
        return data
    raise AssertionError("unreachable")


def validate_url(url: str):
    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError:
        raise RemoteError("invalid_url") from None
    if (
        parts.scheme not in {"http", "https"}
        or not parts.hostname
        or parts.username
        or parts.password
        or port not in {None, 80, 443}
    ):
        raise RemoteError("unsafe_url")
    return parts


def url_identity(url: str) -> str | None:
    try:
        parts = validate_url(url)
    except RemoteError:
        return None
    host = parts.hostname.lower()
    if ":" in host:
        host = f"[{host}]"
    if parts.port and (
        (parts.scheme == "http" and parts.port != 80)
        or (parts.scheme == "https" and parts.port != 443)
    ):
        netloc = f"{host}:{parts.port}"
    else:
        netloc = host
    query = [
        (key, value)
        for key, value in parse_qsl(parts.query, keep_blank_values=True)
        if not key.lower().startswith("utm_") and key.lower() not in {"gclid", "fbclid", "msclkid"}
    ]
    return urlunsplit((parts.scheme, netloc, parts.path or "/", urlencode(query), ""))


def public_addresses(host: str, port: int | None) -> list[str]:
    try:
        addresses = list(
            dict.fromkeys(
                result[4][0] for result in socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
            )
        )
    except OSError:
        raise httpx.ConnectError("DNS lookup failed") from None
    if not addresses or any(not ipaddress.ip_address(ip).is_global for ip in addresses):
        raise RemoteError("non_public_destination")
    return addresses


class PublicWebTransport(httpx.HTTPTransport):
    """Pin the validated public IP while preserving Host and TLS SNI, with bounded DNS caching."""

    def __init__(self, *args, dns_cache_ttl: float = 300.0, **kwargs):
        super().__init__(*args, **kwargs)
        self._dns_cache_ttl = max(0.0, float(dns_cache_ttl))
        self._dns_lock = threading.Lock()
        self._dns_cache: dict[tuple[str, int | None], tuple[float, str]] = {}

    def _resolve_pinned_ip(self, host: str, port: int | None) -> str:
        key = (host.lower(), port)
        now = time.monotonic()
        if self._dns_cache_ttl > 0:
            with self._dns_lock:
                cached = self._dns_cache.get(key)
                if cached is not None and cached[0] > now:
                    return cached[1]
        ip = public_addresses(host, port)[0]
        if self._dns_cache_ttl > 0:
            with self._dns_lock:
                self._dns_cache[key] = (now + self._dns_cache_ttl, ip)
        return ip

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        parts = validate_url(str(request.url))
        ip = self._resolve_pinned_ip(parts.hostname, request.url.port)
        extensions = dict(request.extensions, sni_hostname=request.url.host)
        pinned = httpx.Request(
            method=request.method,
            url=request.url.copy_with(host=ip),
            headers=request.headers,
            stream=request.stream,
            extensions=extensions,
        )
        return super().handle_request(pinned)
