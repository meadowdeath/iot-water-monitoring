import logging
import os
import re
from dataclasses import dataclass, field
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CLASSIFICATION_MODEL_PATH = PROJECT_ROOT / "models" / "modelo_random_forest_iot.pkl"
MQTT_BROKER = "192.168.137.1"
MQTT_PORT = 8883
MQTT_CA_CERT = PROJECT_ROOT / "certs" / "ca.crt"
MQTT_TELEMETRY_TOPIC = "sensores/esp32/telemetria"
MQTT_CONTROL_TOPIC = "dispositivos/esp32/control"
DATABASE_URL = "sqlite+aiosqlite:///./project_integrator_iot.db"

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class AlertSettings:
    telegram_enabled: bool = False
    bot_token: str = field(default="", repr=False)
    chat_id: int | None = field(default=None, repr=False)
    critical_confirmations: int = 3
    recovery_confirmations: int = 5
    request_timeout_seconds: int = 5
    max_retries: int = 3
    ack_enabled: bool = False


def alert_settings_from_env() -> AlertSettings:
    def flag(name: str) -> bool:
        value = os.getenv(name, "false").strip().lower()
        if value not in {"true", "false"}:
            raise ValueError(name)
        return value == "true"

    def integer(name: str, default: int, minimum: int, maximum: int) -> int:
        try:
            value = int(os.getenv(name, str(default)))
        except ValueError:
            raise ValueError(name) from None
        if not minimum <= value <= maximum:
            raise ValueError(name)
        return value

    try:
        load_dotenv(PROJECT_ROOT / ".env", override=False, interpolate=False, encoding="utf-8-sig")
        enabled = flag("TELEGRAM_ENABLED")
        ack = flag("TELEGRAM_ACK_ENABLED")
        critical = integer("ALERT_CRITICAL_CONFIRMATIONS", 3, 1, 1000)
        recovery = integer("ALERT_RECOVERY_CONFIRMATIONS", 5, 1, 1000)
        timeout = integer("TELEGRAM_REQUEST_TIMEOUT_SECONDS", 5, 1, 60)
        retries = integer("TELEGRAM_MAX_RETRIES", 3, 0, 10)
    except (OSError, UnicodeError, ValueError):
        logger.warning("Invalid alert settings; using default detection policy with Telegram disabled")
        return AlertSettings()

    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip() if enabled else ""
    chat = os.getenv("TELEGRAM_CHAT_ID", "").strip() if enabled else ""
    chat_id = int(chat) if re.fullmatch(r"-?[1-9][0-9]{0,15}", chat) else None
    if enabled and (not re.fullmatch(r"[0-9]{1,20}:[A-Za-z0-9_-]{20,100}", token)
                    or chat_id is None or abs(chat_id) >= 2**52):
        logger.warning("Telegram disabled: missing or invalid bot token or numeric chat ID")
        enabled, token, chat_id = False, "", None
    return AlertSettings(
        telegram_enabled=enabled, bot_token=token, chat_id=chat_id,
        critical_confirmations=critical, recovery_confirmations=recovery,
        request_timeout_seconds=timeout, max_retries=retries, ack_enabled=ack and enabled,
    )
