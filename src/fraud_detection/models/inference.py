"""Bounded B11 inference on the driver, shared by streaming and backfill."""

from datetime import datetime, timezone
import json
import logging
import os
import time

import numpy as np
import pandas as pd

from fraud_detection.features import EXPERIMENT, FEATURE_VERSION, GOLD_FIELDS, feature_names
from fraud_detection.models.model_loader import load_model

LOG = logging.getLogger(__name__)


def classify(probabilities, threshold):
    return (probabilities >= threshold).astype("int32")


class Inference:
    def __init__(self, metadata):
        started = time.monotonic()
        self.batch_size = int(os.getenv("INFERENCE_BATCH_SIZE", "1000"))
        jobs = int(os.getenv("INFERENCE_N_JOBS", "1"))
        if self.batch_size < 1 or jobs < 1:
            raise ValueError("INFERENCE_BATCH_SIZE and INFERENCE_N_JOBS must be positive")
        if metadata.name != "metadata.json":
            raise ValueError("Inference requires metadata.json next to model.joblib")
        meta = json.loads(metadata.read_text(encoding="utf-8"))
        # The original export identifies its contract by feature_set alone.
        if (meta.get("feature_version", FEATURE_VERSION) != FEATURE_VERSION
                or meta.get("decision_rule") != "fraud_probability >= threshold"
                or meta.get("positive_class") != 1):
            raise ValueError("Incompatible B11 feature version, positive class or decision rule")
        names = feature_names(metadata)
        self.model = load_model(metadata.parent)
        if (self.model.feature_set != EXPERIMENT or self.model.features != names
                or self.model.model_version != meta["model_version"]
                or self.model.threshold != meta["threshold"]):
            raise ValueError("Export differs from loaded B11 model")
        self.model.model.n_jobs = jobs
        LOG.info("model_version=%s feature_version=%s feature_set=%s inputs=%d threshold=%s "
                 "n_jobs=%d model_load_s=%.4f", self.model.model_version, FEATURE_VERSION,
                 EXPERIMENT, len(names), self.model.threshold, jobs, time.monotonic() - started)

    def validate(self, frame, run_id, day):
        required = GOLD_FIELDS + self.model.features
        missing = set(required).difference(frame.columns)
        if missing or not frame.columns.is_unique:
            raise ValueError(f"Missing features/fields {sorted(missing)} or duplicate columns")
        if not frame.feature_version.eq(FEATURE_VERSION).fillna(False).all():
            raise ValueError(f"Expected feature_version={FEATURE_VERSION}")
        valid = frame.run_id.eq(run_id)
        for field in ("transaction_id", "customer_id", "terminal_id"):
            valid &= frame[field].str.fullmatch(r"0|[1-9][0-9]*", na=False)
        valid &= frame.event_id.str.strip().str.len().gt(0)
        for field in ("transaction_time", "emitted_at", "feature_computed_at"):
            frame[field] = pd.to_datetime(frame[field], utc=True, errors="coerce")
        valid &= frame.transaction_time.dt.date.eq(day)
        for field in ("amount", *self.model.features):
            if not pd.api.types.is_numeric_dtype(frame[field]) or pd.api.types.is_bool_dtype(frame[field]):
                raise ValueError(f"Expected numeric input: {field}")
            valid &= np.isfinite(frame[field])
        valid &= frame.amount.ge(0)
        invalid = len(frame) - int(valid.fillna(False).sum())
        if invalid:
            raise ValueError(f"run_id={run_id} date={day} invalid={invalid} feature records")

    def predict(self, frame, mode, run_id, day):
        """Score prepared records in positional order, including partial batches."""
        if mode not in ("streaming", "backfill"):
            raise ValueError(f"Invalid inference mode: {mode}")
        frame = frame.copy()
        self.validate(frame, run_id, day)
        result = frame.loc[:, list(GOLD_FIELDS)].copy().reset_index(drop=True)
        probabilities = np.empty(len(frame), dtype=np.float64)
        completed = []
        for start in range(0, len(frame), self.batch_size):
            chunk = frame.iloc[start:start + self.batch_size]
            values = self.model.predict_proba(chunk).to_numpy()
            if not (np.isfinite(values) & (values >= 0) & (values <= 1)).all():
                raise ValueError("Invalid fraud probabilities")
            probabilities[start:start + len(chunk)] = values
            completed.extend([datetime.now(timezone.utc)] * len(chunk))
        result["fraud_probability"] = probabilities
        result["predicted_label"] = classify(probabilities, self.model.threshold)
        result["threshold"] = self.model.threshold
        result["model_version"] = self.model.model_version
        result["inference_mode"] = mode
        result["predicted_at"] = pd.to_datetime(completed, utc=True)
        result["latency_ms"] = np.nan
        if mode == "streaming":
            emitted, computed = result.emitted_at, result.feature_computed_at
            valid = emitted.le(result.predicted_at) & (computed.isna() |
                    (emitted.le(computed) & computed.le(result.predicted_at)))
            result["latency_ms"] = (result.predicted_at - emitted.where(valid)).dt.total_seconds() * 1000
        return result
