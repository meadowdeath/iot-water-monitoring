import json
import logging
import math
from datetime import datetime
from typing import Any

from app.api.websocket import manager
from app.database.database import async_session
from app.database.models import LecturaIntegradorIoT
from app.services.alert_service import AlertService
from app.services.classification_service import classification_service
from app.services.metrics_service import metrics

logger = logging.getLogger(__name__)
alert_service: AlertService | None = None


def _number(value: Any, field_name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError(f"{field_name} must be a finite number")
    return float(value)


def _adc_source(payload: dict[str, Any], source_name: str) -> tuple[int, float]:
    source = payload.get(source_name)
    if not isinstance(source, dict):
        raise ValueError(f"{source_name} must be an object")
    raw = _number(source.get("raw"), f"{source_name}.raw")
    filtered = _number(source.get("filtered"), f"{source_name}.filtered")
    if raw < 0 or raw > 4095 or not raw.is_integer():
        raise ValueError(f"{source_name}.raw must be an ADC integer from 0 to 4095")
    return int(raw), filtered


async def process_telemetry(raw_payload: bytes) -> None:
    try:
        payload = json.loads(raw_payload.decode("utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("Telemetry root must be an object")
        for field in ("node_id", "sequence_id", "timestamp_ms", "temperature", "turbidity", "ultrasonic"):
            if field not in payload:
                raise ValueError(f"Missing required field: {field}")
        if not isinstance(payload["node_id"], str) or not payload["node_id"]:
            raise ValueError("node_id must be a non-empty string")

        sequence_number = _number(payload["sequence_id"], "sequence_id")
        timestamp_number = _number(payload["timestamp_ms"], "timestamp_ms")
        if not sequence_number.is_integer() or sequence_number < 0 or not timestamp_number.is_integer() or timestamp_number < 0:
            raise ValueError("sequence_id and timestamp_ms must be non-negative integers")
        sequence_id, timestamp_ms = int(sequence_number), int(timestamp_number)
        temperature = payload["temperature"]
        if not isinstance(temperature, dict) or not isinstance(temperature.get("valid"), bool):
            raise ValueError("temperature.valid must be a boolean")
        temperature_valid = temperature["valid"]
        temperature_c = None
        if temperature_valid:
            temperature_c = _number(temperature.get("temperature_c"), "temperature.temperature_c")
            if not -55 <= temperature_c <= 125:
                raise ValueError("temperature.temperature_c must be between -55 and 125")
        elif temperature.get("temperature_c") is not None:
            raise ValueError("Invalid temperature must have a null temperature_c")
        turbidity_raw, turbidity_filtered = _adc_source(payload, "turbidity")

        ultrasonic = payload["ultrasonic"]
        if not isinstance(ultrasonic, dict) or not isinstance(ultrasonic.get("valid"), bool):
            raise ValueError("ultrasonic.valid must be a boolean")
        ultrasonic_valid = ultrasonic["valid"]
        distance_value = ultrasonic.get("distance_cm")
        ultrasonic_distance_cm: float | None = None
        if ultrasonic_valid:
            ultrasonic_distance_cm = _number(distance_value, "ultrasonic.distance_cm")
        elif distance_value is not None:
            _number(distance_value, "ultrasonic.distance_cm")

        heap_free = payload.get("heap_free")
        if heap_free is not None:
            heap_number = _number(heap_free, "heap_free")
            if not heap_number.is_integer() or heap_number < 0:
                raise ValueError("heap_free must be a non-negative integer")
            heap_free = int(heap_number)

        latency_ms = metrics.relative_latency_ms(timestamp_ms)
        packet_loss_percent = metrics.packet_loss_percent(sequence_id, timestamp_ms)
        registered_at = datetime.now()
        processed = {
            **payload,
            "latency_ms": round(latency_ms, 2),
            "packet_loss_percent": round(packet_loss_percent, 2),
            "server_timestamp": registered_at.isoformat(timespec="seconds"),
        }

        async with async_session() as session:
            session.add(LecturaIntegradorIoT(
                sequence_id=sequence_id,
                latencia=latency_ms,
                fecha_registro=registered_at,
                temperature_c=temperature_c,
                temperature_valid=temperature_valid,
                turbidity_raw=turbidity_raw,
                turbidity_filtered=turbidity_filtered,
                ultrasonic_distance_cm=ultrasonic_distance_cm,
                ultrasonic_valid=ultrasonic_valid,
                heap_free=heap_free,
            ))
            await session.commit()
        processed["classification"] = await classification_service.classify(turbidity_raw, turbidity_filtered)
        if (alerts := alert_service) is not None:
            try:
                await alerts.observe(payload["node_id"], sequence_id, timestamp_ms, turbidity_raw,
                                     turbidity_filtered, processed["classification"])
            except Exception:
                logger.exception("Alert evaluation failed for sequence_id=%d", sequence_id)
        await manager.broadcast(processed)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as error:
        logger.warning("Ignoring invalid telemetry payload: %s", error)
    except Exception:
        logger.exception("Unexpected telemetry processing error")
