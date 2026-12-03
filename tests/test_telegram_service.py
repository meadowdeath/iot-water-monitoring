import asyncio
import json
import unittest
from unittest.mock import AsyncMock, Mock, patch

import httpx

from app.core.config import AlertSettings, alert_settings_from_env
from app.services.telegram_service import TelegramService


class TelegramTests(unittest.IsolatedAsyncioTestCase):
    def client(self, handler, **settings):
        service = TelegramService(
            AlertSettings(telegram_enabled=True, bot_token="test-token", chat_id=42, **settings),
            transport=httpx.MockTransport(handler),
        )
        self.addAsyncCleanup(service.close)
        return service

    def test_missing_and_invalid_credentials_disable_telegram(self):
        for config in [{}, {"TELEGRAM_ENABLED": "true"}, {
            "TELEGRAM_ENABLED": "true", "TELEGRAM_BOT_TOKEN": "123:" + "A" * 32,
            "TELEGRAM_CHAT_ID": "@invalid",
        }]:
            with patch("app.core.config.load_dotenv"), patch.dict("os.environ", config, clear=True):
                self.assertFalse(alert_settings_from_env().telegram_enabled)

    def test_valid_environment_loads_custom_policy(self):
        env = {"TELEGRAM_ENABLED": "true", "TELEGRAM_BOT_TOKEN": "123:" + "A" * 32,
               "TELEGRAM_CHAT_ID": "-123456", "ALERT_CRITICAL_CONFIRMATIONS": "2", "TELEGRAM_ACK_ENABLED": "true",
               "ALERT_COOLDOWN_SECONDS": "obsolete value"}
        with patch("app.core.config.load_dotenv"), patch.dict("os.environ", env, clear=True):
            settings = alert_settings_from_env()
        self.assertTrue(settings.telegram_enabled)
        self.assertTrue(settings.ack_enabled)
        self.assertEqual((settings.chat_id, settings.critical_confirmations), (-123456, 2))
        self.assertNotIn(env["TELEGRAM_BOT_TOKEN"], repr(settings))

    async def test_success_and_optional_button(self):
        def handler(request):
            self.assertTrue(request.url.path.endswith("/sendMessage"))
            payload = json.loads(request.content)
            self.assertEqual(payload["chat_id"], 42)
            self.assertEqual(payload["text"], "ALERTA IoT")
            self.assertEqual(payload["parse_mode"], "HTML")
            self.assertEqual(payload["reply_markup"]["inline_keyboard"][0][0]["callback_data"], "ack:" + "a" * 32)
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 7}})

        service = self.client(handler, ack_enabled=True)
        record = AsyncMock()
        result = await service.send("a" * 32, "ALERTA IoT", record)
        self.assertEqual((result.attempts, result.message_id), (1, 7))
        self.assertIsNotNone(result.accepted_at)
        record.assert_awaited_once_with(1)

    async def test_permanent_api_failures_are_not_retried(self):
        for status, category in [(400, "invalid_chat_or_request"), (401, "authorization"), (403, "authorization")]:
            with self.subTest(status=status):
                service = self.client(lambda _: httpx.Response(status, json={"ok": False}))
                result = await service.send("event", "text", AsyncMock())
                self.assertEqual((result.attempts, result.failure_category), (1, category))

    async def test_429_respects_retry_after_and_measures_final_request(self):
        clock = [10.0]
        responses = iter([
            httpx.Response(429, json={"ok": False, "parameters": {"retry_after": 4}}),
            httpx.Response(200, json={"ok": True, "result": {"message_id": 1}}),
        ])

        def handler(_):
            clock[0] += 0.125
            return next(responses)

        async def sleep(seconds):
            clock[0] += seconds

        service = self.client(handler)
        service._clock = lambda: clock[0]
        service._sleep = AsyncMock(side_effect=sleep)
        result = await service.send("event", "text", AsyncMock())
        service._sleep.assert_awaited_once_with(4)
        self.assertEqual((result.attempts, result.accepted_tick, result.request_latency_ms), (2, 14.25, 125))

    async def test_long_429_does_not_stall_worker_or_send_next_event_early(self):
        service = self.client(lambda _: httpx.Response(429, json={"parameters": {"retry_after": 120}}))
        record = AsyncMock()
        first = await service.send("event-1", "text", record)
        second = await service.send("event-2", "text", record)
        self.assertEqual((first.failure_category, second.failure_category), ("rate_limited", "rate_limited"))
        self.assertEqual(second.attempts, 0)
        record.assert_awaited_once_with(1)

    async def test_timeout_is_ambiguous_and_not_retried(self):
        def handler(request):
            raise httpx.ReadTimeout("sensitive request details", request=request)

        service = self.client(handler)
        result = await service.send("event", "text", AsyncMock())
        self.assertEqual((result.attempts, result.failure_category), (1, "read_timeout"))
        self.assertIsNone(result.accepted_at)

    async def test_connection_errors_retry_only_to_limit(self):
        def handler(request):
            raise httpx.ConnectError("network offline", request=request)

        service = self.client(handler, max_retries=2)
        service._sleep = AsyncMock()
        result = await service.send("event", "text", AsyncMock())
        self.assertEqual((result.attempts, result.failure_category), (3, "connection_failure"))
        self.assertEqual(service._sleep.await_count, 2)

    async def test_poller_dispatches_authorized_callbacks_and_advances_offset(self):
        requests = []
        second_poll = asyncio.Event()
        blocked = asyncio.Event()
        event_id = "a" * 32

        async def handler(request):
            method = request.url.path.rsplit("/", 1)[-1]
            payload = json.loads(request.content)
            requests.append((method, payload))
            if method == "answerCallbackQuery":
                return httpx.Response(200, json={"ok": True, "result": True})
            if payload["offset"] == 0:
                self.assertEqual(payload["timeout"], 20)
                self.assertEqual(request.extensions["timeout"], {
                    "connect": 5, "read": 30, "write": 5, "pool": 5,
                })
                return httpx.Response(200, json={"ok": True, "result": [
                    {"update_id": 5, "callback_query": {
                        "id": "bad", "data": "ack:" + event_id,
                        "message": {"chat": {"id": 1}, "message_id": 7},
                    }},
                    {"update_id": 6, "callback_query": {
                        "id": "good", "data": "ack:" + event_id,
                        "message": {"chat": {"id": 42}, "message_id": 7},
                    }},
                ]})
            second_poll.set()
            await blocked.wait()

        service = self.client(handler, ack_enabled=True)
        acknowledge = AsyncMock(return_value=True)
        task = asyncio.create_task(service.poll_acknowledgments(acknowledge))
        try:
            await asyncio.wait_for(second_poll.wait(), 2)
            self.assertEqual(requests[-1][1]["offset"], 7)
            self.assertEqual(requests[1][1]["text"], "Confirmación no autorizada.")
            self.assertEqual(requests[2][1]["text"], "Recepción confirmada.")
            acknowledge.assert_awaited_once_with(event_id, 42, 7)
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

    async def test_idle_poll_backoff_throttling_conflict_and_send_independence(self):
        responses = iter([None, httpx.ReadTimeout, httpx.ReadTimeout, httpx.ConnectTimeout, 409])

        def handler(request):
            if request.url.path.endswith("/sendMessage"):
                return httpx.Response(200, json={"ok": True, "result": {"message_id": 7}})
            result = next(responses)
            if result is None:
                return httpx.Response(200, json={"ok": True, "result": []})
            if result == 409:
                return httpx.Response(409, json={"ok": False})
            raise result("private URL", request=request)

        service = self.client(handler, ack_enabled=True)
        service._sleep = AsyncMock()
        with self.assertLogs(level="WARNING") as logs:
            await service.poll_acknowledgments(AsyncMock())
        self.assertEqual([call.args[0] for call in service._sleep.await_args_list], [2, 4, 8])
        self.assertEqual(sum("category=read_timeout" in line for line in logs.output), 1)
        self.assertTrue(any("category=connect_timeout" in line for line in logs.output))
        self.assertTrue(any("HTTP 409" in line for line in logs.output))
        self.assertFalse(any("private URL" in line or "test-token" in line for line in logs.output))
        result = await service.send("b" * 32, "<b>Recuperación</b>", AsyncMock())
        self.assertEqual(result.message_id, 7)

    async def test_only_one_poller_per_bot_in_process(self):
        started = asyncio.Event()

        async def handler(_):
            started.set()
            await asyncio.Event().wait()

        first, second = self.client(handler), self.client(Mock(side_effect=AssertionError("second poll")))
        task = asyncio.create_task(first.poll_acknowledgments(AsyncMock()))
        try:
            await asyncio.wait_for(started.wait(), 2)
            with self.assertLogs(level="WARNING"):
                await second.poll_acknowledgments(AsyncMock())
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertNotIn(first.settings.bot_token, TelegramService._polling_tokens)
