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
POLL_SECONDS = 20
POLL_READ_MARGIN_SECONDS = 10
POLL_WARNING_INTERVAL_SECONDS = 60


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
    _polling_tokens: set[str] = set()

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

    async def _request(self, method: str, payload: dict, *, read_wait: int = 0) -> tuple[Any, float]:
        timeout = self.settings.request_timeout_seconds
        read_timeout = read_wait + max(timeout, POLL_READ_MARGIN_SECONDS) if read_wait else timeout
        limits = httpx.Timeout(timeout, read=read_timeout)
        deadline = read_timeout + 3 * timeout if read_wait else timeout
        start = self._clock()
        try:
            async with asyncio.timeout(deadline):
                response = await self._client.post(
                    f"/bot{self.settings.bot_token}/{method}", json=payload, timeout=limits,
                )
        except httpx.ConnectTimeout:
            raise TelegramError("connect_timeout", retryable=True) from None
        except httpx.PoolTimeout:
            raise TelegramError("pool_timeout", retryable=True) from None
        except httpx.ConnectError:
            raise TelegramError("connection_failure", retryable=True) from None
        except httpx.ReadTimeout:
            raise TelegramError("read_timeout") from None
        except httpx.WriteTimeout:
            raise TelegramError("write_timeout") from None
        except (httpx.TimeoutException, TimeoutError):
            raise TelegramError("request_timeout") from None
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

    async def call(self, method: str, payload: dict, *, read_wait: int = 0):
        result, _ = await self._request(method, payload, read_wait=read_wait)
        return result

    async def send(self, event_id: str, text: str, before_attempt: Callable[[int], Awaitable[None]]) -> SendResult:
        if self._clock() < self._send_not_before:
            return SendResult(0, failure_category="rate_limited")
        payload = {"chat_id": self.settings.chat_id, "text": text, "parse_mode": "HTML"}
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
        token = self.settings.bot_token
        if token in self._polling_tokens:
            logger.warning("Telegram acknowledgment poller already running for this bot in this process")
            return
        self._polling_tokens.add(token)
        try:
            await self._poll(acknowledge)
        finally:
            self._polling_tokens.discard(token)

    async def _poll(self, acknowledge: Callable[[str, int, int], Awaitable[bool]]):
        offset = 0
        failures = 0
        last_warning: dict[str, float] = {}
        while True:
            try:
                updates = await self.call("getUpdates", {
                    "offset": offset, "timeout": POLL_SECONDS, "allowed_updates": ["callback_query"],
                }, read_wait=POLL_SECONDS)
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
                            self._warn_poll(last_warning, "answerCallbackQuery", error.category)
                    offset = max(offset, update["update_id"] + 1)
                if failures:
                    logger.info("Telegram acknowledgment polling resumed")
                    failures = 0
            except TelegramError as error:
                if error.category == "poll_conflict":
                    logger.warning("Telegram acknowledgment polling stopped (HTTP 409). "
                                   "Check for another getUpdates consumer or an active webhook.")
                    return
                if error.category in {"authorization", "invalid_chat_or_request"}:
                    logger.warning("Telegram acknowledgment polling stopped category=%s", error.category)
                    return
                self._warn_poll(last_warning, "getUpdates", error.category)
                failures = min(failures + 1, 5)
                await self._sleep(max(2 ** failures, error.retry_after))

    def _warn_poll(self, last_warning: dict[str, float], method: str, category: str):
        key = f"{method}:{category}"
        now = self._clock()
        if key not in last_warning or now - last_warning[key] >= POLL_WARNING_INTERVAL_SECONDS:
            logger.warning("Telegram callback polling issue method=%s category=%s", method, category)
            last_warning[key] = now
