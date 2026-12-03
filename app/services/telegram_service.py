import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import httpx

from app.core.config import AlertSettings

logger = logging.getLogger(__name__)
MAX_INLINE_RETRY_DELAY = 30


class TelegramError(Exception):
    def __init__(self, category: str, *, retryable: bool = False, retry_after: int = 0,
                 request_latency_ms: float | None = None):
        super().__init__(category)
        self.category = category
        self.retryable = retryable
        self.retry_after = retry_after
        self.request_latency_ms = request_latency_ms


@dataclass(frozen=True)
class SendResult:
    attempts: int
    request_latency_ms: float | None = None
    accepted_at: datetime | None = None
    accepted_tick: float | None = None
    message_id: int | None = None
    failure_category: str | None = None


class TelegramService:
    def __init__(self, settings: AlertSettings, *, transport=None,
                 clock=time.monotonic, utc_now=lambda: datetime.now(timezone.utc),
                 sleep=asyncio.sleep):
        self.settings = settings
        self._clock = clock
        self._utc_now = utc_now
        self._sleep = sleep
        self._send_not_before = 0.0
        # HTTP client debug/info logs can contain the token in the request path.
        for namespace in ("httpx", "httpcore"):
            logging.getLogger(namespace).setLevel(logging.WARNING)
        self._client = httpx.AsyncClient(
            base_url="https://api.telegram.org", transport=transport, trust_env=False,
            timeout=settings.request_timeout_seconds, follow_redirects=False,
        )

    async def close(self):
        await self._client.aclose()

    async def _request(self, method: str, payload: dict, timeout: int | None = None) -> tuple[Any, float]:
        timeout = timeout if timeout is not None else self.settings.request_timeout_seconds
        start = self._clock()
        try:
            async with asyncio.timeout(timeout):
                response = await self._client.post(
                    f"/bot{self.settings.bot_token}/{method}", json=payload, timeout=timeout,
                )
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout):
            raise TelegramError("connection_failure", retryable=True) from None
        except (httpx.TimeoutException, TimeoutError):
            raise TelegramError("timeout_ambiguous") from None
        except httpx.RequestError:
            raise TelegramError("network_ambiguous") from None
        latency = (self._clock() - start) * 1000
        status = response.status_code
        try:
            data = response.json()
        except ValueError:
            data = {}
        if not isinstance(data, dict):
            data = {}
        code = data.get("error_code")
        code = status if type(code) is not int else code
        if status == 429 or code == 429:
            parameters = data.get("parameters")
            retry = parameters.get("retry_after") if isinstance(parameters, dict) else None
            retry = retry if type(retry) is int and 0 < retry <= 2**31 - 1 else 1
            raise TelegramError("rate_limited", retryable=True, retry_after=retry, request_latency_ms=latency)
        if status in {401, 403} or code in {401, 403}:
            category = "authorization"
        elif status == 409 or code == 409:
            category = "poll_conflict"
        elif status == 400 or code == 400:
            category = "invalid_chat_or_request"
        elif response.is_success and data.get("ok") is True and "result" in data:
            return data["result"], latency
        elif status >= 500 or code >= 500:
            raise TelegramError("telegram_unavailable", retryable=data.get("ok") is False,
                                request_latency_ms=latency)
        else:
            category = "api_rejected" if data.get("ok") is False else "unexpected_response"
        raise TelegramError(category, request_latency_ms=latency)

    async def call(self, method: str, payload: dict, *, timeout: int | None = None):
        result, _ = await self._request(method, payload, timeout)
        return result

    async def send(self, event_id: str, text: str, before_attempt: Callable[[int], Awaitable[None]]) -> SendResult:
        if self._clock() < self._send_not_before:
            return SendResult(0, failure_category="rate_limited")
        payload = {"chat_id": self.settings.chat_id, "text": text}
        if self.settings.ack_enabled:
            payload["reply_markup"] = {"inline_keyboard": [[
                {"text": "Confirmar recepción", "callback_data": f"ack:{event_id}"}
            ]]}

        for attempt in range(1, self.settings.max_retries + 2):
            await before_attempt(attempt)
            try:
                result, latency = await self._request("sendMessage", payload)
            except TelegramError as error:
                delay = max(error.retry_after, min(2 ** (attempt - 1), 8))
                if error.category == "rate_limited":
                    self._send_not_before = self._clock() + error.retry_after
                if error.retryable and attempt <= self.settings.max_retries and delay <= MAX_INLINE_RETRY_DELAY:
                    logger.warning("Telegram retry event_id=%s attempt=%d category=%s", event_id, attempt, error.category)
                    await self._sleep(delay)
                    continue
                return SendResult(attempt, error.request_latency_ms, failure_category=error.category)
            message_id = result.get("message_id") if isinstance(result, dict) else None
            return SendResult(attempt, latency, self._utc_now(), self._clock(),
                              message_id if type(message_id) is int else None)
        raise AssertionError("No Telegram attempts configured")

    async def handle_callback(self, callback: dict, acknowledge: Callable[[str, int, int], Awaitable[bool]]):
        query_id = callback.get("id")
        if not isinstance(query_id, str):
            return
        message = callback.get("message")
        message = message if isinstance(message, dict) else {}
        chat = message.get("chat")
        chat_id = chat.get("id") if isinstance(chat, dict) else None
        message_id = message.get("message_id")
        data = callback.get("data")
        text = "Confirmación no autorizada."
        if type(chat_id) is int and chat_id == self.settings.chat_id and type(message_id) is int:
            text = "Evento no disponible."
            if isinstance(data, str) and data.startswith("ack:"):
                event_id = data[4:]
                if len(event_id) == 32 and all(char in "0123456789abcdef" for char in event_id):
                    if await acknowledge(event_id, chat_id, message_id):
                        text = "Recepción confirmada."
        await self.call("answerCallbackQuery", {"callback_query_id": query_id, "text": text})

    async def poll_acknowledgments(self, acknowledge: Callable[[str, int, int], Awaitable[bool]]):
        offset = 0
        while True:
            try:
                updates = await self.call("getUpdates", {
                    "offset": offset, "timeout": 20, "allowed_updates": ["callback_query"],
                }, timeout=20 + self.settings.request_timeout_seconds)
                if not isinstance(updates, list):
                    raise TelegramError("unexpected_response")
                for update in updates:
                    if not isinstance(update, dict) or type(update.get("update_id")) is not int:
                        continue
                    callback = update.get("callback_query")
                    if isinstance(callback, dict):
                        try:
                            await self.handle_callback(callback, acknowledge)
                        except TelegramError as error:
                            if error.category == "rate_limited":
                                raise
                            logger.warning("Telegram callback response failed category=%s", error.category)
                    offset = max(offset, update["update_id"] + 1)
            except TelegramError as error:
                logger.warning("Telegram acknowledgment poll failed category=%s", error.category)
                if error.category in {"authorization", "poll_conflict", "invalid_chat_or_request"}:
                    return
                await self._sleep(max(2, error.retry_after))
