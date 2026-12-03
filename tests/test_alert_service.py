import asyncio
import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, Mock, patch

from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import AlertSettings
from app.database.database import Base
from app.database.models import AlertEvent
from app.services.alert_service import AlertService, AlertState
from app.services.telegram_service import SendResult


class AlertTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        self.addAsyncCleanup(engine.dispose)
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        self.sessions = async_sessionmaker(engine, expire_on_commit=False)
        self.tick = 0.0
        self.settings = AlertSettings(telegram_enabled=True, chat_id=42)
        self.telegram = Mock(close=AsyncMock(), send=AsyncMock(side_effect=self.send))

    def now(self):
        return datetime(2026, 12, 2, tzinfo=timezone.utc) + timedelta(seconds=self.tick)

    async def send(self, event_id, message, before_attempt):
        await before_attempt(1)
        self.tick += 0.125
        return SendResult(1, 125, self.now(), self.tick, 7)

    async def start(self, *, telegram=True, size=32):
        self.alerts = AlertService(
            self.settings, self.telegram if telegram else None, sessions=self.sessions,
            clock=lambda: self.tick, utc_now=self.now, queue_size=size,
        )
        await self.alerts.start()
        self.addAsyncCleanup(self.alerts.stop)

    async def packet(self, seq, class_id=1, device="ESP32", uptime=None, delta=0.5):
        self.tick += delta
        await self.alerts.observe(device, seq, seq * 500 if uptime is None else uptime, 1600, 1605.5,
                                  {"available": class_id is not None, "class_id": class_id, "label": None})

    async def events(self):
        async with self.sessions() as session:
            return (await session.scalars(select(AlertEvent).order_by(AlertEvent.confirmed_at))).all()

    async def flush(self):
        await asyncio.wait_for(self.alerts._queue.join(), 2)

    async def test_baseline_and_each_confirmed_transition_without_cooldown(self):
        await self.start()
        for seq in range(1, 5):
            await self.packet(seq, 0)
        self.assertIs(self.alerts._devices["ESP32"].state, AlertState.UNKNOWN)
        await self.packet(5, 0)
        self.assertIs(self.alerts._devices["ESP32"].state, AlertState.NORMAL)
        await self.packet(6, 0)
        await self.packet(7)
        await self.packet(8)
        self.assertEqual(await self.events(), [])
        self.telegram.send.assert_not_awaited()
        for seq in range(9, 12):
            await self.packet(seq)
        await self.flush()
        self.assertEqual(self.telegram.send.await_count, 1)
        for seq in range(12, 16):
            await self.packet(seq, 0)
        self.assertEqual(len(await self.events()), 1)
        for seq in range(16, 19):
            await self.packet(seq, 0)
        for seq in range(19, 22):
            await self.packet(seq)
        await self.flush()
        events = await self.events()
        self.assertEqual([row.notification_status for row in events], ["accepted"] * 3)
        self.assertEqual([row.sequence_id for row in events], [9, 16, 21])
        self.assertEqual([row.event_type for row in events], ["critical", "recovery", "critical"])
        self.assertEqual(events[0].recovered_at, events[1].confirmed_at)
        self.assertEqual(events[1].critical_event_id, events[0].event_id)
        self.assertEqual(events[1].detection_latency_ms, 2000)
        self.assertIsNotNone(events[1].acceptance_latency_ms)
        messages = [call.args[1] for call in self.telegram.send.await_args_list]
        self.assertIn("Agua limpia → Agua turbia", messages[0])
        self.assertIn("CONDICIÓN NORMAL RESTABLECIDA", messages[1])
        self.assertIn("Agua turbia → Agua limpia", messages[1])
        self.assertIn("Agua limpia → Agua turbia", messages[2])

    async def test_initial_turbid_notification_has_no_invented_previous_state(self):
        await self.start()
        for seq in (1, 2):
            await self.packet(seq, device="<b> & ESP32")
        self.assertEqual(await self.events(), [])
        await self.packet(3, device="<b> & ESP32")
        await self.flush()
        event, = await self.events()
        message = self.telegram.send.await_args.args[1]
        self.assertEqual(event.confirmed_at, datetime(2026, 12, 2, 0, 0, 1, 500000, tzinfo=timezone.utc))
        self.assertIn("<b>DETECCIÓN INICIAL DE TURBIDEZ</b>", message)
        self.assertIn("&lt;b&gt; &amp; ESP32", message)
        self.assertIn("<b>Turbidez filtrada:</b> 1605.5 ADC", message)
        self.assertIn("<b>Fecha:</b> 01/12/2026", message)
        self.assertIn("<b>Hora:</b> 18:00:01", message)
        self.assertNotIn("Agua limpia", message)
        self.assertNotIn(event.event_id, message)

    async def test_unavailable_interrupts_streaks_without_false_recovery(self):
        await self.start(telegram=False)
        for seq, label in enumerate([1, 1, None, 1, 1, 1, 0, 0, 0, 0, None, 0], 1):
            await self.packet(seq, label)
        critical, = await self.events()
        self.assertEqual((critical.sequence_id, critical.notification_status), (6, "disabled"))
        self.assertIsNone(critical.recovered_at)
        for seq in range(13, 17):
            await self.packet(seq, 0)
        self.assertEqual((await self.events())[1].event_type, "recovery")

    async def test_duplicates_gaps_reboots_and_independent_devices(self):
        await self.start(telegram=False)
        for seq in (1, 2, 1, 2, 4, 5):
            await self.packet(seq)
        await self.packet(1, device="other")
        await self.packet(2, device="other")
        self.assertEqual(await self.events(), [])
        await self.packet(6)
        await self.packet(3, device="other")
        await self.packet(1, uptime=301)
        await self.packet(2, uptime=801)
        await self.packet(3, uptime=1301)
        self.assertEqual([event.device_id for event in await self.events()], ["ESP32", "other"])

    async def test_event_write_failure_does_not_commit_state_or_queue(self):
        await self.start(telegram=False)
        await self.packet(1)
        await self.packet(2)
        with patch.object(self.alerts, "_sessions", side_effect=RuntimeError("write failed")):
            with self.assertRaises(RuntimeError):
                await self.packet(3)
        self.assertEqual(await self.events(), [])
        await self.packet(3)
        await self.packet(3)
        self.assertEqual(len(await self.events()), 1)

    async def test_queue_saturation_records_dropped_without_waiting_for_sender(self):
        self.settings = replace(self.settings, critical_confirmations=1)
        await self.start(size=1)
        started, release = asyncio.Event(), asyncio.Event()

        async def blocked_send(*args):
            started.set()
            await release.wait()
            return await self.send(*args)

        self.telegram.send.side_effect = blocked_send
        try:
            await self.packet(1, device="a")
            await asyncio.wait_for(started.wait(), 2)
            await self.packet(1, device="b")
            await asyncio.wait_for(self.packet(1, device="c"), 2)
            dropped = (await self.events())[-1]
            self.assertEqual((dropped.device_id, dropped.notification_status, dropped.failure_category),
                             ("c", "dropped", "queue_full"))
        finally:
            release.set()
        await self.flush()
        self.assertEqual(self.telegram.send.await_count, 2)

    async def test_utc_persistence_latency_and_idempotent_acknowledgment(self):
        self.settings = replace(self.settings, ack_enabled=True)
        self.telegram.poll_acknowledgments = AsyncMock()
        await self.start()
        for seq in (1, 2, 3):
            await self.packet(seq)
        await self.flush()
        event, = await self.events()
        self.assertEqual(event.detected_at.tzinfo, timezone.utc)
        self.assertEqual((event.detection_latency_ms, event.request_latency_ms), (1000, 125))
        self.assertEqual(event.acceptance_latency_ms, event.queue_latency_ms + 125)
        self.assertEqual(event.send_attempts, 1)
        self.assertIsNotNone(event.enqueued_at)
        self.assertIsNotNone(event.processing_at)
        self.assertFalse(await self.alerts._acknowledge(event.event_id, 999, 7))
        self.assertFalse(await self.alerts._acknowledge(event.event_id, 42, 99))
        self.tick += 2
        self.assertTrue(await self.alerts._acknowledge(event.event_id, 42, 7))
        stored, = await self.events()
        self.assertEqual(stored.acknowledgment_latency_ms, 2125)
        self.tick += 8
        self.assertTrue(await self.alerts._acknowledge(event.event_id, 42, 7))
        self.assertEqual((await self.events())[0].acknowledged_at, stored.acknowledged_at)
        for seq in range(4, 9):
            await self.packet(seq, 0)
        await self.flush()
        recovery = (await self.events())[1]
        self.assertTrue(await self.alerts._acknowledge(recovery.event_id, 42, 7))
        acknowledged = (await self.events())[1]
        self.assertEqual(acknowledged.acknowledgment_latency_ms, 125)
        self.tick += 2
        self.assertTrue(await self.alerts._acknowledge(recovery.event_id, 42, 7))
        self.assertEqual((await self.events())[1].acknowledged_at, acknowledged.acknowledged_at)

    async def test_shutdown_cancels_pending_notification_and_marks_interrupted(self):
        self.settings = replace(self.settings, critical_confirmations=1)
        await self.start()
        started = asyncio.Event()

        async def blocked_send(event_id, message, before_attempt):
            await before_attempt(1)
            started.set()
            await asyncio.Event().wait()

        self.telegram.send.side_effect = blocked_send
        await self.packet(1)
        await asyncio.wait_for(started.wait(), 2)
        with patch("app.services.alert_service.SHUTDOWN_DRAIN_SECONDS", 0), self.assertLogs(level="WARNING"):
            await self.alerts.stop()
        event, = await self.events()
        self.assertEqual((event.notification_status, event.send_attempts, event.failure_category),
                         ("interrupted", 1, "shutdown"))
        self.telegram.close.assert_awaited_once()
        await self.packet(2, device="other")
        self.assertEqual(len(await self.events()), 1)

    async def test_lifespan_preserves_startup_and_shutdown_when_telegram_is_disabled(self):
        import main

        order = Mock()
        service = AlertService(AlertSettings(), sessions=self.sessions)
        with patch.multiple(
            main,
            initialize_database=AsyncMock(side_effect=lambda: order.database()),
            classification_service=Mock(initialize=order.model),
            mqtt_service=Mock(start=order.mqtt_start, stop=order.mqtt_stop),
            alert_settings_from_env=Mock(return_value=AlertSettings()),
            AlertService=Mock(return_value=service),
            TelegramService=Mock(),
        ):
            async with main.lifespan(main.app):
                self.assertIs(main.telemetry_service.alert_service, service)
                main.TelegramService.assert_not_called()
                self.assertIsNone(service._worker)
                self.assertIsNone(service._poller)
            self.assertIsNone(main.telemetry_service.alert_service)
        self.assertEqual([call[0] for call in order.mock_calls], ["database", "model", "mqtt_start", "mqtt_stop"])
