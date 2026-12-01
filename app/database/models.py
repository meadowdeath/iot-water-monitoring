from datetime import datetime

from sqlalchemy import Boolean, DateTime, Float, Integer
from sqlalchemy.orm import Mapped, mapped_column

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
