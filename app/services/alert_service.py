import asyncio
import logging
import time
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from enum import Enum, auto
from uuid import uuid4

from sqlalchemy import update
from sqlalchemy.exc import SQLAlchemyError

from app.core.config import AlertSettings
from app.database.database import async_session
from app.database.models import AlertEvent
from app.services.alert_formatter import format_alert
from app.services.classification_service import Classification
from app.services.telegram_service import TelegramService

logger = logging.getLogger(__name__)
QUEUE_CAPACITY = 32
SHUTDOWN_DRAIN_SECONDS = 3
UNFINISHED_STATUSES = ("queued", "sending")


class AlertState(Enum):
    UNKNOWN = auto()
    NORMAL = auto()
    CRITICAL_ACTIVE = auto()


@dataclass
class DeviceState:
    state: AlertState = AlertState.UNKNOWN
    candidate: int | None = None
    count: int = 0
    first_at: datetime | None = None
    first_tick: float | None = None
    sequence: int | None = None
    uptime_ms: int | None = None
    critical_event_id: str | None = None
    recent_packets: tuple[tuple[int, int], ...] = ()

    def interrupt_streak(self):
        self.candidate = None
        self.count = 0
        self.first_at = None
        self.first_tick = None

    def accept_packet(self, sequence: int, uptime_ms: int) -> bool:
        packet = (sequence, uptime_ms)
        if packet in self.recent_packets:
            return False
        if self.sequence is not None:
            # Early sequence plus a reset in both counters is the firmware's reboot signal.
            reboot = sequence <= 3 and sequence < self.sequence and uptime_ms < self.uptime_ms
            wrap = self.sequence == 0xFFFFFFFF and sequence == 0
            uptime_wrapped = self.uptime_ms > 0xFFFF0000 and uptime_ms < 0x10000
            if not reboot and not wrap and (sequence <= self.sequence or (uptime_ms <= self.uptime_ms and not uptime_wrapped)):
                return False
            if reboot or (not wrap and sequence != self.sequence + 1):
                self.interrupt_streak()
        self.sequence, self.uptime_ms = sequence, uptime_ms
        self.recent_packets = (*self.recent_packets[-15:], packet)
        return True


class AlertService:
    def __init__(self, settings: AlertSettings, telegram: TelegramService | None = None, *,
                 sessions=async_session, clock=time.monotonic,
                 utc_now=lambda: datetime.now(timezone.utc), queue_size=QUEUE_CAPACITY):
        self.settings = settings
        self.telegram = telegram
        self._sessions = sessions
        self._clock = clock
        self._utc_now = utc_now
        self._runtime_id = uuid4().hex
        self._devices: dict[str, DeviceState] = {}
        self._queue: asyncio.Queue[tuple[AlertEvent, bool]] = asyncio.Queue(maxsize=queue_size)
        self._lock = asyncio.Lock()
        self._accepting = False
        self._closed = False
        self._worker: asyncio.Task | None = None
        self._poller: asyncio.Task | None = None
        self._sending: tuple[str, asyncio.Event] | None = None

    async def start(self):
        if self._closed:
            raise RuntimeError("Cannot restart a closed alert service")
        if self._accepting:
            return
        # The API has no sendMessage idempotency key. Never replay work of unknown outcome.
        await self._interrupt_pending("previous_process_exit")
        self._accepting = True
        if self.telegram is not None:
            self._worker = asyncio.create_task(self._work())
            if self.settings.ack_enabled:
                self._poller = asyncio.create_task(self.telegram.poll_acknowledgments(self._acknowledge))

    async def stop(self):
        if self._closed:
            return
        self._closed = True
        self._accepting = False
        async with self._lock:
            pass  # Let a transition that already began finish recording and queueing.
        try:
            if self._worker is not None:
                try:
                    await asyncio.wait_for(self._queue.join(), SHUTDOWN_DRAIN_SECONDS)
                except TimeoutError:
                    logger.warning("Telegram shutdown drain deadline reached")
        finally:
            tasks = [task for task in (self._worker, self._poller) if task is not None]
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            while not self._queue.empty():
                self._queue.get_nowait()
                self._queue.task_done()
            try:
                if self.telegram is not None:
                    await self.telegram.close()
            finally:
                await self._interrupt_pending("shutdown")

    async def _interrupt_pending(self, category: str):
        async with self._sessions() as session:
            await session.execute(update(AlertEvent).where(AlertEvent.notification_status.in_(UNFINISHED_STATUSES))
                                  .values(notification_status="interrupted", failure_category=category))
            await session.commit()

    async def observe(self, device: str, sequence: int, uptime_ms: int, raw: int, filtered: float,
                      classification: Classification):
        if not self._accepting:
            return
        async with self._lock:
            if not self._accepting:
                return
            current = replace(self._devices.get(device, DeviceState()))
            if not current.accept_packet(sequence, uptime_ms):
                return
            initial = current.state == AlertState.UNKNOWN
            event = self._transition(current, device, sequence, raw, filtered, classification)
            if event is not None:
                # Commit before changing in-memory state or exposing the event to the worker.
                # A failed write leaves the previous state intact.
                async with self._sessions() as session:
                    session.add(event)
                    if event.critical_event_id is not None:
                        await session.execute(
                            update(AlertEvent).where(AlertEvent.event_id == event.critical_event_id)
                            .values(recovered_at=event.confirmed_at)
                        )
                    await session.commit()
                if event.notification_status == "queued":
                    self._queue.put_nowait((event, initial))
                logger.info("Alert transition event_id=%s type=%s notification_status=%s",
                            event.event_id, event.event_type, event.notification_status)
            self._devices[device] = current

    def _transition(self, state: DeviceState, device: str, sequence: int, raw: int, filtered: float,
                    classification: Classification) -> AlertEvent | None:
        class_id = classification["class_id"] if classification["available"] else None
        active = state.state == AlertState.CRITICAL_ACTIVE
        confirmed_class = {AlertState.NORMAL: 0, AlertState.CRITICAL_ACTIVE: 1}.get(state.state)
        if type(class_id) is not int or class_id not in (0, 1) or class_id == confirmed_class:
            state.interrupt_streak()
            return None
        now, tick = self._utc_now(), self._clock()
        if state.candidate != class_id:
            state.interrupt_streak()
            state.candidate = class_id
            state.first_at, state.first_tick = now, tick
        state.count += 1
        threshold = self.settings.recovery_confirmations if class_id == 0 else self.settings.critical_confirmations
        if state.count < threshold:
            return None
        if state.state == AlertState.UNKNOWN and class_id == 0:
            state.interrupt_streak()
            state.state = AlertState.NORMAL
            return None

        event = AlertEvent(
            event_id=uuid4().hex, device_id=device, event_type="recovery" if active else "critical",
            critical_event_id=state.critical_event_id if active else None, class_id=class_id,
            classification="Agua limpia" if active else "Agua turbia",
            sequence_id=sequence, turbidity_raw=raw, turbidity_filtered=filtered, send_attempts=0,
            detected_at=state.first_at, confirmed_at=now, confirmed_tick=tick, runtime_id=self._runtime_id,
            detection_latency_ms=(tick - state.first_tick) * 1000,
            notification_status="disabled",
        )
        if self.telegram is not None:
            if self._queue.full():
                event.notification_status = "dropped"
                event.failure_category = "queue_full"
            else:
                event.notification_status = "queued"
                event.enqueued_at = self._utc_now()
                event.telegram_chat_id = self.settings.chat_id
        state.interrupt_streak()
        state.state = AlertState.NORMAL if active else AlertState.CRITICAL_ACTIVE
        state.critical_event_id = None if active else event.event_id
        return event

    async def _update_event(self, event_id: str, **fields):
        async with self._sessions() as session:
            await session.execute(update(AlertEvent).where(AlertEvent.event_id == event_id).values(**fields))
            await session.commit()

    async def _work(self):
        while True:
            event, initial = await self._queue.get()
            finished = asyncio.Event()
            self._sending = (event.event_id, finished)
            try:
                await self._deliver(event, initial=initial)
            except Exception:
                logger.error("Alert worker could not finish recording event_id=%s", event.event_id)
            finally:
                self._sending = None
                finished.set()
                self._queue.task_done()

    async def _deliver(self, event: AlertEvent, *, initial: bool):
        tick = self._clock()
        await self._update_event(
            event.event_id, notification_status="sending", processing_at=self._utc_now(),
            queue_latency_ms=(tick - event.confirmed_tick) * 1000,
        )

        async def record_attempt(attempt: int):
            await self._update_event(event.event_id, send_attempts=attempt)

        result = await self.telegram.send(event.event_id, format_alert(event, initial=initial), record_attempt)
        await self._update_event(
            event.event_id, notification_status="accepted" if result.accepted_at else "failed",
            send_attempts=result.attempts, request_latency_ms=result.request_latency_ms,
            accepted_at=result.accepted_at, telegram_message_id=result.message_id,
            failure_category=result.failure_category,
            acceptance_latency_ms=((result.accepted_tick - event.confirmed_tick) * 1000
                                   if result.accepted_tick is not None else None),
        )
        logger.info("Telegram outcome event_id=%s attempts=%d category=%s",
                    event.event_id, result.attempts, result.failure_category or "accepted")

    async def _acknowledge(self, event_id: str, chat_id: int, message_id: int) -> bool:
        if not self.settings.ack_enabled or chat_id != self.settings.chat_id:
            return False
        now, tick = self._utc_now(), self._clock()
        try:
            if (sending := self._sending) is not None and sending[0] == event_id:
                # A fast operator can press the button before the send result commits.
                await asyncio.wait_for(sending[1].wait(), timeout=2)
            return await self._record_acknowledgment(event_id, chat_id, message_id, now, tick)
        except TimeoutError:
            logger.warning("Operator acknowledgment arrived before send recording finished event_id=%s", event_id)
            return False
        except SQLAlchemyError:
            logger.error("Could not record operator acknowledgment event_id=%s", event_id)
            return False

    async def _record_acknowledgment(self, event_id: str, chat_id: int, message_id: int,
                                     now: datetime, tick: float) -> bool:
        async with self._sessions() as session:
            event = await session.get(AlertEvent, event_id)
            if (event is None or event.event_type not in {"critical", "recovery"} or event.notification_status != "accepted"
                    or event.telegram_chat_id != chat_id or event.telegram_message_id != message_id):
                return False
            if event.acknowledged_at is None:
                elapsed = (tick - event.confirmed_tick if event.runtime_id == self._runtime_id
                           else (now - event.confirmed_at).total_seconds())
                await session.execute(update(AlertEvent).where(
                    AlertEvent.event_id == event_id, AlertEvent.acknowledged_at.is_(None)
                ).values(acknowledged_at=now, acknowledgment_latency_ms=max(0.0, elapsed * 1000)))
                await session.commit()
            return True
