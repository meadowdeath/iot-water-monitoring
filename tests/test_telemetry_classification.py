import json
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.database.database import Base
from app.database.models import LecturaIntegradorIoT
from app.services import telemetry_service
from app.services.classification_service import ClassificationService
from app.services.metrics_service import CommunicationMetrics


class TelemetryClassificationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        self.addAsyncCleanup(engine.dispose)
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        self.sessions = async_sessionmaker(engine, expire_on_commit=False)
        self.broadcast = AsyncMock()
        self.estimator = Mock(n_features_in_=2)
        self.estimator.feature_names_in_ = ["turbidity_raw", "turbidity_filtered"]
        self.estimator.predict.return_value = [1]
        classifier = ClassificationService(Path(__file__))
        with patch("joblib.load", return_value=self.estimator):
            classifier.initialize()
        self.enterContext(patch.multiple(
            telemetry_service,
            async_session=self.sessions,
            classification_service=classifier,
            metrics=CommunicationMetrics(),
            manager=Mock(broadcast=self.broadcast),
        ))
        self.packet = {
            "node_id": "ESP32_EDGE_01", "sequence_id": 7, "timestamp_ms": 3500,
            "temperature": {"valid": True, "temperature_c": 25.375},
            "turbidity": {"raw": 1600, "filtered": 1605.5},
            "ultrasonic": {
                "valid": True, "acquisition_valid": True, "consecutive_failures": 0,
                "raw_distance_cm": 33.8, "distance_cm": 34.26,
            },
            "heap_free": 218704,
        }

    async def process_packet(self):
        await telemetry_service.process_telemetry(json.dumps(self.packet).encode())

    async def persisted_rows(self):
        async with self.sessions() as session:
            return (await session.scalars(select(LecturaIntegradorIoT))).all()

    async def test_valid_packet_persists_and_broadcasts_without_changing_existing_fields(self):
        await self.process_packet()
        row, = await self.persisted_rows()
        self.assertEqual(row.sequence_id, 7)
        self.assertEqual((row.turbidity_raw, row.turbidity_filtered), (1600, 1605.5))
        self.assertEqual(row.temperature_c, 25.375)
        self.assertTrue(row.temperature_valid)
        self.assertEqual(row.ultrasonic_distance_cm, 34.26)
        self.assertTrue(row.ultrasonic_valid)
        self.broadcast.assert_awaited_once()
        message = self.broadcast.await_args.args[0]
        self.assertEqual({key: message[key] for key in self.packet}, self.packet)
        self.assertEqual(set(message) - set(self.packet), {
            "latency_ms", "packet_loss_percent", "server_timestamp", "classification",
        })
        self.assertEqual(message["classification"], {
            "available": True, "class_id": 1, "label": "Agua turbia",
        })

    async def test_inference_failure_preserves_persistence_and_broadcast(self):
        self.estimator.predict.side_effect = RuntimeError("prediction failed")
        with self.assertLogs(level="ERROR"):
            await self.process_packet()
        self.assertEqual(len(await self.persisted_rows()), 1)
        self.broadcast.assert_awaited_once()
        self.assertEqual(self.broadcast.await_args.args[0]["classification"], {
            "available": False, "class_id": None, "label": None,
        })

    async def test_invalid_telemetry_is_still_rejected(self):
        self.packet["turbidity"]["raw"] = 2073.85
        with self.assertLogs(level="WARNING"):
            await self.process_packet()
        self.assertFalse(await self.persisted_rows())
        self.estimator.predict.assert_not_called()
        self.broadcast.assert_not_awaited()

    async def test_alert_error_preserves_persistence_and_broadcast(self):
        observe = AsyncMock(side_effect=RuntimeError("alert storage failed"))
        with patch.object(telemetry_service, "alert_service", Mock(observe=observe)), self.assertLogs(level="ERROR"):
            await self.process_packet()
        self.assertEqual(len(await self.persisted_rows()), 1)
        self.broadcast.assert_awaited_once()
        classification = self.broadcast.await_args.args[0]["classification"]
        observe.assert_awaited_once_with("ESP32_EDGE_01", 7, 3500, 1600, 1605.5, classification)
        self.assertEqual(classification["class_id"], 1)
