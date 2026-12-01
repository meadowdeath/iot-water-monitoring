import asyncio
import unittest
from pathlib import Path
from threading import Event
from unittest.mock import Mock, patch

from app.services.classification_service import ClassificationService

UNAVAILABLE = {"available": False, "class_id": None, "label": None}


class ClassificationServiceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.estimator = Mock(n_features_in_=2)
        self.estimator.feature_names_in_ = ["turbidity_raw", "turbidity_filtered"]
        self.estimator.predict.return_value = [0]
        # Stub deserialization completely. This existing path is only checked for presence.
        self.service = ClassificationService(Path(__file__))

    def load_estimator(self):
        with patch("joblib.load", return_value=self.estimator) as load:
            self.service.initialize()
            self.service.initialize()
            load.assert_called_once_with(Path(__file__))

    async def test_predictions_keep_feature_order_names_and_types(self):
        self.load_estimator()
        for class_id, label in [(0, "Agua limpia"), (1, "Agua turbia")]:
            with self.subTest(class_id=class_id):
                self.estimator.predict.return_value = [class_id]
                self.assertEqual(await self.service.classify(1600, 1605.5), {
                    "available": True, "class_id": class_id, "label": label,
                })
                frame = self.estimator.predict.call_args.args[0]
                self.assertEqual(list(frame.columns), ["turbidity_raw", "turbidity_filtered"])
                self.assertEqual(frame.to_dict("records"), [{"turbidity_raw": 1600, "turbidity_filtered": 1605.5}])
                self.assertEqual(frame.dtypes.iloc[0].kind, "i")
                self.assertEqual(frame.dtypes.iloc[1].kind, "f")

    async def test_invalid_or_missing_features_are_not_predicted(self):
        self.load_estimator()
        for invalid in [None, float("nan"), float("inf"), float("-inf"), True, "1600"]:
            self.assertEqual(await self.service.classify(invalid, 1605.5), UNAVAILABLE)
            self.assertEqual(await self.service.classify(1600, invalid), UNAVAILABLE)
        self.estimator.predict.assert_not_called()

    async def test_unexpected_predictions_are_unavailable(self):
        self.load_estimator()
        for prediction in [[], [0, 1], [2], ["0"], [True]]:
            with self.subTest(prediction=prediction), self.assertLogs(level="ERROR"):
                self.estimator.predict.return_value = prediction
                self.assertEqual(await self.service.classify(1600, 1605.5), UNAVAILABLE)

    async def test_missing_model_file(self):
        service = ClassificationService(Path(__file__) / "missing.pkl")
        with patch("joblib.load") as load, self.assertLogs(level="WARNING"):
            service.initialize()
            load.assert_not_called()
        self.assertEqual(await service.classify(1600, 1605.5), UNAVAILABLE)

    async def test_loading_failure(self):
        with patch("joblib.load", side_effect=ValueError("incompatible")), self.assertLogs(level="WARNING"):
            self.service.initialize()
        self.assertEqual(await self.service.classify(1600, 1605.5), UNAVAILABLE)

    async def test_incompatible_estimator_contract(self):
        for estimator in [
            object(),
            Mock(n_features_in_=3),
            Mock(n_features_in_=2, feature_names_in_=["turbidity_filtered", "turbidity_raw"]),
        ]:
            service = ClassificationService(Path(__file__))
            with patch("joblib.load", return_value=estimator), self.assertLogs(level="WARNING"):
                service.initialize()
            self.assertEqual(await service.classify(1600, 1605.5), UNAVAILABLE)

    async def test_prediction_exception(self):
        self.load_estimator()
        self.estimator.predict.side_effect = RuntimeError("prediction failed")
        with self.assertLogs(level="ERROR"):
            self.assertEqual(await self.service.classify(1600, 1605.5), UNAVAILABLE)

    async def test_timeout_keeps_worker_slot_occupied(self):
        self.load_estimator()
        release = Event()

        def slow_predict(_):
            release.wait(3)
            return [0]

        self.estimator.predict.side_effect = slow_predict
        try:
            with self.assertLogs(level="WARNING"):
                self.assertEqual(await self.service.classify(1600, 1605.5), UNAVAILABLE)
            self.assertEqual(await self.service.classify(2074, 2073.99), UNAVAILABLE)
        finally:
            release.set()
            await asyncio.wait_for(self.service._pending, 3)
        self.estimator.predict.assert_called_once()
