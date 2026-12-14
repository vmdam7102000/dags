"""Small Bot API client. Never expose token-bearing URLs in errors or logs."""

from __future__ import annotations

import contextlib
import time
from collections.abc import Callable

import requests


class TelegramError(RuntimeError):
    pass


class TelegramSender:
    def __init__(
        self,
        token: str,
        chat_id: str,
        *,
        timeout: float = 10,
        attempts: int = 3,
        session=None,
        sleep: Callable = time.sleep,
    ):
        if not token or not str(chat_id).strip():
            raise ValueError("Telegram bot token and chat ID are required")
        if timeout <= 0 or attempts < 1:
            raise ValueError("Telegram timeout and attempts must be positive")
        self._token = token
        self._url = f"https://api.telegram.org/bot{token}/sendMessage"
        self._chat_id = str(chat_id)
        self._timeout = timeout
        self._attempts = attempts
        self._owns_session = session is None
        self._session = session or requests.Session()
        self._sleep = sleep

    def close(self) -> None:
        if self._owns_session:
            self._session.close()

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.close()

    def send(self, text: str) -> None:
        if not text or len(text.encode("utf-16-le")) // 2 > 3500:
            raise ValueError("Telegram messages must contain 1–3500 UTF-16 units")
        error = "Telegram request failed"
        for attempt in range(self._attempts):
            delay = 2**attempt
            retryable = True
            try:
                response = self._session.post(
                    self._url,
                    json={"chat_id": self._chat_id, "text": text},
                    timeout=self._timeout,
                )
                status = response.status_code
                try:
                    payload = response.json()
                except ValueError:
                    payload = {}
                if 200 <= status < 300 and isinstance(payload, dict) and payload.get("ok") is True:
                    return
                try:
                    code = (
                        int(payload.get("error_code", status))
                        if isinstance(payload, dict)
                        else status
                    )
                except (TypeError, ValueError):
                    code = status
                safe_desc = ""
                if isinstance(payload, dict) and payload.get("description"):
                    cleaned = str(payload["description"]).replace(self._token, "[REDACTED]")
                    safe_desc = f": {cleaned[:200]}"
                error = f"Telegram API rejected the message (http={status}, code={code}{safe_desc})"
                retryable = status == 429 or status >= 500 or code == 429 or code >= 500
                if code == 429 or status == 429:
                    parameters = payload.get("parameters", {}) if isinstance(payload, dict) else {}
                    with contextlib.suppress(TypeError, ValueError):
                        delay = max(delay, float(parameters.get("retry_after", delay)))
            except requests.RequestException as exc:
                # requests exceptions contain the full URL, including the bot token.
                error = f"Telegram transport failed ({type(exc).__name__})"
            if not retryable or attempt + 1 == self._attempts or delay > 60:
                break
            self._sleep(delay)
        raise TelegramError(error) from None
