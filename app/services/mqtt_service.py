import asyncio
import json
import logging
import ssl
from typing import Any

import paho.mqtt.client as mqtt

from app.core.config import MQTT_BROKER, MQTT_CA_CERT, MQTT_CONTROL_TOPIC, MQTT_PORT, MQTT_TELEMETRY_TOPIC

logger = logging.getLogger(__name__)


class MqttService:
    def __init__(self) -> None:
        self._client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        if not MQTT_CA_CERT.is_file():
            raise FileNotFoundError(f"MQTT CA certificate not found: {MQTT_CA_CERT}")
        # Authenticate the broker with the project CA, including its hostname/IP.
        # No client certificate is used: this is server authentication, not mTLS.
        self._client.tls_set(
            ca_certs=str(MQTT_CA_CERT),
            cert_reqs=ssl.CERT_REQUIRED,
            tls_version=ssl.PROTOCOL_TLS_CLIENT,
        )
        self._client.on_connect = self._on_connect
        self._client.on_message = self._on_message
        self._loop: asyncio.AbstractEventLoop | None = None

    def start(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._client.connect_async(MQTT_BROKER, MQTT_PORT)
        self._client.loop_start()

    def stop(self) -> None:
        self._client.loop_stop()
        self._client.disconnect()

    def _on_connect(self, client: mqtt.Client, _: Any, __: Any, reason_code: Any, ___: Any) -> None:
        if reason_code.is_failure:
            logger.error("MQTT connection failed: %s", reason_code)
            return
        client.subscribe(MQTT_TELEMETRY_TOPIC)
        logger.info("Subscribed to %s", MQTT_TELEMETRY_TOPIC)

    def _on_message(self, _: mqtt.Client, __: Any, message: mqtt.MQTTMessage) -> None:
        if self._loop is None:
            return
        from app.services.telemetry_service import process_telemetry

        asyncio.run_coroutine_threadsafe(process_telemetry(message.payload), self._loop)

    def publish_control(self, action: str) -> None:
        self._client.publish(MQTT_CONTROL_TOPIC, json.dumps({"action": action}))


mqtt_service = MqttService()
