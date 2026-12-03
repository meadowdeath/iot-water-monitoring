from datetime import datetime, timezone

from sqlalchemy import Boolean, DateTime, Float, ForeignKey, Integer, String
from sqlalchemy.orm import Mapped, mapped_column
from sqlalchemy.types import TypeDecorator

from app.database.database import Base


class LecturaIntegradorIoT(Base):
    __tablename__ = "lecturas_integrador_iot"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    sequence_id: Mapped[int] = mapped_column(Integer, nullable=False)
    latencia: Mapped[float] = mapped_column(Float, nullable=False)
    fecha_registro: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    temperature_c: Mapped[float | None] = mapped_column(Float, nullable=True)
    temperature_valid: Mapped[bool] = mapped_column(Boolean, nullable=False)
    turbidity_raw: Mapped[int] = mapped_column(Integer, nullable=False)
    turbidity_filtered: Mapped[float] = mapped_column(Float, nullable=False)
    ultrasonic_distance_cm: Mapped[float | None] = mapped_column(Float, nullable=True)
    ultrasonic_valid: Mapped[bool] = mapped_column(Boolean, nullable=False)
    heap_free: Mapped[int | None] = mapped_column(Integer, nullable=True)


class UTCDateTime(TypeDecorator):
    """Keep UTC semantics across SQLite's timezone-naive datetime storage."""

    impl = DateTime
    cache_ok = True

    def process_bind_param(self, value, dialect):
        if value is None:
            return None
        if value.utcoffset() is None:
            raise ValueError("Expected timezone-aware alert timestamp")
        return value.astimezone(timezone.utc).replace(tzinfo=None)

    def process_result_value(self, value, dialect):
        return value.replace(tzinfo=timezone.utc) if value is not None else None


class AlertEvent(Base):
    __tablename__ = "alert_events"

    event_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    device_id: Mapped[str] = mapped_column(String, index=True)
    event_type: Mapped[str] = mapped_column(String)
    critical_event_id: Mapped[str | None] = mapped_column(ForeignKey("alert_events.event_id"), unique=True)
    class_id: Mapped[int] = mapped_column(Integer)
    classification: Mapped[str] = mapped_column(String)
    sequence_id: Mapped[int] = mapped_column(Integer)
    turbidity_raw: Mapped[int] = mapped_column(Integer)
    turbidity_filtered: Mapped[float] = mapped_column(Float)
    detected_at: Mapped[datetime] = mapped_column(UTCDateTime)
    confirmed_at: Mapped[datetime] = mapped_column(UTCDateTime)
    enqueued_at: Mapped[datetime | None] = mapped_column(UTCDateTime)
    processing_at: Mapped[datetime | None] = mapped_column(UTCDateTime)
    accepted_at: Mapped[datetime | None] = mapped_column(UTCDateTime)
    recovered_at: Mapped[datetime | None] = mapped_column(UTCDateTime)
    acknowledged_at: Mapped[datetime | None] = mapped_column(UTCDateTime)
    telegram_message_id: Mapped[int | None] = mapped_column(Integer)
    telegram_chat_id: Mapped[int | None] = mapped_column(Integer)
    notification_status: Mapped[str] = mapped_column(String)
    send_attempts: Mapped[int] = mapped_column(Integer, default=0)
    failure_category: Mapped[str | None] = mapped_column(String)
    detection_latency_ms: Mapped[float] = mapped_column(Float)
    queue_latency_ms: Mapped[float | None] = mapped_column(Float)
    request_latency_ms: Mapped[float | None] = mapped_column(Float)
    acceptance_latency_ms: Mapped[float | None] = mapped_column(Float)
    acknowledgment_latency_ms: Mapped[float | None] = mapped_column(Float)
    runtime_id: Mapped[str] = mapped_column(String(32))
    confirmed_tick: Mapped[float] = mapped_column(Float)
