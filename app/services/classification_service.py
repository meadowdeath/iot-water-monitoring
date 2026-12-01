import asyncio
import logging
import math
import warnings
from numbers import Integral, Real
from pathlib import Path
from typing import Any, TypedDict

from app.core.config import CLASSIFICATION_MODEL_PATH

logger = logging.getLogger(__name__)

FEATURE_NAMES = ("turbidity_raw", "turbidity_filtered")
CLASS_LABELS = {0: "Agua limpia", 1: "Agua turbia"}
PREDICTION_TIMEOUT_SECONDS = 0.25


class Classification(TypedDict):
    available: bool
    class_id: int | None
    label: str | None


def _unavailable() -> Classification:
    return {"available": False, "class_id": None, "label": None}


class ClassificationService:
    def __init__(self, model_path: Path = CLASSIFICATION_MODEL_PATH) -> None:
        self._model_path = model_path
        self._initialized = False
        self._model: Any = None
        self._dataframe: Any = None
        self._pending: asyncio.Task[Classification] | None = None

    def initialize(self) -> None:
        if self._initialized:
            return
        self._initialized = True

        if not self._model_path.is_file():
            logger.warning("Water classification unavailable: model missing at %s", self._model_path)
            return

        try:
            import joblib
            from pandas import DataFrame
            from sklearn.exceptions import InconsistentVersionWarning

            # Joblib loads executable pickle data. Use only the locally provisioned, trusted file.
            with warnings.catch_warnings():
                warnings.simplefilter("error", InconsistentVersionWarning)
                model = joblib.load(self._model_path)
            if not callable(getattr(model, "predict", None)):
                raise ValueError("model does not expose predict()")
            if getattr(model, "n_features_in_", None) != len(FEATURE_NAMES):
                raise ValueError("model must accept exactly two features")
            names = getattr(model, "feature_names_in_", None)
            if names is not None and tuple(names) != FEATURE_NAMES:
                raise ValueError(f"model features must be ordered as {FEATURE_NAMES}")
            self._model = model
            self._dataframe = DataFrame
        except Exception as error:
            logger.warning("Water classification unavailable: could not load %s: %s", self._model_path, error)
        else:
            logger.info("Loaded water classification model from %s", self._model_path)

    def _predict(self, raw: Real, filtered: Real) -> Classification:
        try:
            features = self._dataframe(
                {FEATURE_NAMES[0]: [raw], FEATURE_NAMES[1]: [filtered]},
                columns=FEATURE_NAMES,
            )
            predictions = self._model.predict(features)
            if len(predictions) != 1:
                raise ValueError("expected exactly one prediction")
            value = predictions[0]
            if isinstance(value, bool) or not isinstance(value, Integral) or value not in CLASS_LABELS:
                raise ValueError("expected class ID 0 or 1")
            class_id = int(value)
            return {"available": True, "class_id": class_id, "label": CLASS_LABELS[class_id]}
        except Exception:
            logger.exception("Water classification prediction failed")
            return _unavailable()

    async def classify(self, raw: Real, filtered: Real) -> Classification:
        if self._model is None:
            return _unavailable()
        if any(
            isinstance(value, bool) or not isinstance(value, Real) or not math.isfinite(value)
            for value in (raw, filtered)
        ):
            return _unavailable()

        # Admit one prediction at a time, without queueing packets under load.
        if self._pending is not None and not self._pending.done():
            return _unavailable()
        self._pending = asyncio.create_task(asyncio.to_thread(self._predict, raw, filtered))
        try:
            return await asyncio.wait_for(asyncio.shield(self._pending), PREDICTION_TIMEOUT_SECONDS)
        except TimeoutError:
            # Keep the slot occupied until the worker actually finishes.
            logger.warning("Water classification exceeded its prediction deadline")
            return _unavailable()


classification_service = ClassificationService()
