"""Driver inference and commit tests, with isolated SQLite and object storage."""

from contextlib import closing, redirect_stdout
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
import hashlib
from io import BytesIO, StringIO
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from botocore.exceptions import ClientError
import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from fraud_detection.evaluation.evaluate_predictions import verify
from fraud_detection.features import FEATURE_VERSION, GOLD_FIELDS
from fraud_detection.features.b11_state import ReplayState, START
from fraud_detection.models.inference import Inference
from fraud_detection.storage.prediction_writer import PredictionWriter
from fraud_detection.streaming.gold_job import GoldWriter

METADATA = Path(__file__).resolve().parents[1] / "artifacts/models/metadata.json"
DAY = date(2018, 6, 1)


class Store:
    def __init__(self):
        self.objects = {}

    def put_object(self, Bucket, Key, Body, IfNoneMatch):
        assert Bucket == "gold" and IfNoneMatch == "*"
        if Key in self.objects:
            raise ClientError({"ResponseMetadata": {"HTTPStatusCode": 412}}, "PutObject")
        self.objects[Key] = Body

    def head_object(self, Bucket, Key):
        return {"ETag": hashlib.md5(self.objects[Key]).hexdigest()}

    def read(self):
        return pd.concat([pq.ParquetFile(BytesIO(blob)).read().to_pandas()
                          for blob in self.objects.values()], ignore_index=True)


class InferenceTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.engine = Inference(METADATA)
        self.engine.batch_size = 2
        self.store = Store()
        self.names = self.engine.model.features
        now = datetime.now(timezone.utc)
        self.frame = pd.DataFrame([
            (f"e-{i}", "run", str(i), "0", "1", datetime(2018, 6, 1), float(i),
             now - timedelta(seconds=1), now, FEATURE_VERSION, *([i] * len(self.names)))
            for i in (9, 1, 3)
        ], columns=GOLD_FIELDS + self.names, index=[8, 4, 0])

    def writer(self):
        return PredictionWriter(self.root, "run", self.engine, self.store)

    def test_order_threshold_precision_and_latency(self):
        threshold = self.engine.model.threshold
        below = np.nextafter(threshold, 0)
        frame = self.frame.iloc[:, ::-1].copy()
        frame["TX_FRAUD"] = 1
        frame.loc[4, "emitted_at"] = pd.NaT
        frame.loc[0, "emitted_at"] = datetime.now(timezone.utc) + timedelta(days=1)
        def predict(data):
            self.assertEqual(tuple(data.columns), self.names)
            probability = np.array([{9: below, 1: threshold, 3: 1.}[v] for v in data.iloc[:, 0]])
            return np.column_stack((1 - probability, probability))
        with patch.object(self.engine.model.model, "predict_proba", side_effect=predict) as call:
            out = self.engine.predict(frame, "streaming", "run", DAY)
            self.assertEqual(call.call_count, 2)
        self.assertEqual(out.transaction_id.tolist(), ["9", "1", "3"])
        self.assertEqual(out.predicted_label.tolist(), [0, 1, 1])
        self.assertEqual(out.fraud_probability[0], below)
        self.assertNotIn("TX_FRAUD", out)
        self.assertAlmostEqual(out.latency_ms[0], (out.predicted_at[0]-out.emitted_at[0]).total_seconds()*1000)
        self.assertTrue(out.latency_ms[1:].isna().all())

    def test_bad_features_rejected(self):
        for bad in (self.frame.drop(columns=self.names[0]), self.frame.assign(feature_version="wrong"),
                    self.frame.assign(**{self.names[-1]: np.inf}), self.frame.assign(amount=np.nan),
                    self.frame.assign(run_id="other"), self.frame.assign(transaction_time=pd.NaT)):
            with self.assertRaises(ValueError):
                self.engine.predict(bad, "backfill", "run", DAY)

    def test_crash_after_put_then_retry_and_verify(self):
        with closing(self.writer()) as writer:
            with patch.object(self.store, "head_object", side_effect=TimeoutError):
                with self.assertRaises(TimeoutError):
                    writer.write(self.frame, DAY, "backfill")
        original = self.store.objects.copy()
        with closing(self.writer()) as writer:
            with patch.object(self.engine.model.model, "predict_proba") as predict:
                self.assertEqual(writer.write(self.frame, DAY, "streaming", 4), 0)
                predict.assert_not_called()
        self.assertEqual(self.store.objects, original)
        out = self.store.read()
        self.assertTrue(out.latency_ms.isna().all())
        with redirect_stdout(StringIO()):
            self.assertTrue(verify(self.frame, out.iloc[::-1], self.engine))
            for bad in (out.iloc[1:], pd.concat([out, out]), out.assign(fraud_probability=np.nan),
                        out.assign(event_id="wrong"),
                        out.assign(predicted_label=1-out.predicted_label), out.assign(model_version="x")):
                self.assertFalse(verify(self.frame, bad, self.engine))

    def test_partial_backfill_and_duplicate_ids(self):
        with closing(self.writer()) as writer:
            self.assertEqual(writer.write(self.frame.iloc[:1], DAY, "streaming", 1), 1)
            self.assertEqual(writer.write(pd.concat([self.frame]*2), DAY, "backfill"), 2)
        out = self.store.read()
        self.assertTrue(out.transaction_id.is_unique)
        self.assertEqual(out.inference_mode.tolist(), ["streaming", "backfill", "backfill"])

    def test_other_model_versions_and_replays_keep_separate_identities(self):
        with closing(self.writer()) as writer:
            self.assertEqual(writer.write(self.frame, DAY, "backfill"), 3)
        other = replace(self.engine.model, model_version="fixture-v2")
        with patch.object(self.engine, "model", other), closing(self.writer()) as writer:
            self.assertEqual(writer.write(self.frame, DAY, "backfill"), 3)
        root = self.root / "other"
        root.mkdir()
        with closing(PredictionWriter(root, "other", self.engine, self.store)) as writer:
            self.assertEqual(writer.write(self.frame.assign(run_id="other"), DAY, "backfill"), 3)
        output = self.store.read()
        self.assertEqual(len(output), 9)
        self.assertFalse(output.duplicated(["run_id", "transaction_id", "feature_version", "model_version"]).any())

    def test_backfill_indexes_committed_objects_before_scoring_missing_rows(self):
        prior = self.engine.predict(self.frame.iloc[:2], "backfill", "run", DAY)
        with closing(self.writer()) as writer:
            with self.assertRaisesRegex(ValueError, "duplicate"):
                writer.reconcile(self.frame, pd.concat([prior, prior]))
            writer.reconcile(self.frame, prior)
            self.assertEqual(writer.write(self.frame, DAY, "backfill"), 1)
            self.assertEqual(self.store.read().transaction_id.tolist(), ["3"])

    def test_failed_put_keeps_reservation_and_byte_identical_retry(self):
        with closing(self.writer()) as writer:
            with patch.object(self.store, "put_object", side_effect=TimeoutError) as put:
                with self.assertRaises(TimeoutError):
                    writer.write(self.frame, DAY, "streaming", 1)
                pending = put.call_args.kwargs
        with closing(self.writer()) as writer:
            with self.assertRaisesRegex(ValueError, "interrupted"):
                writer.publish(DAY + timedelta(days=1))
            self.assertFalse(self.store.objects)
            self.assertEqual(writer.write(self.frame, DAY, "backfill"), 0)
            self.assertEqual(self.store.objects, {pending["Key"]: pending["Body"]})

    def test_feature_commit_and_retry_from_local_stage(self):
        db = sqlite3.connect(self.root / "state.db")
        self.addCleanup(db.close)
        state = ReplayState(db, "run", self.names)
        state.bootstrap([], [], {}, {})
        local = self.root / f"event_date={DAY}" / "part.parquet"
        local.parent.mkdir()
        def stage(rows, batch, chunk):
            pd.DataFrame(rows, columns=GOLD_FIELDS + self.names).to_parquet(local, index=False)
            db.execute("INSERT INTO uploads VALUES(?,?,?)", (str(local), "key", "digest"))
        source = Mock()
        source.toLocalIterator.return_value = iter([
            ("transaction", 0, START, 1, 2, 7., "event", START, None, None)] * 2)
        fs = Mock()
        fs.getFileStatus.return_value.getETag.return_value = "digest"
        with patch("fraud_detection.streaming.gold_job.hadoop_path", return_value=("key", fs)):
            with closing(self.writer()) as predictions:
                writer = GoldWriter(None, state, self.root, predictions)
                with patch.object(writer, "stage", stage), patch.object(
                        self.engine, "predict", side_effect=RuntimeError("crash")):
                    with self.assertRaisesRegex(RuntimeError, "crash"):
                        writer.process(source, 0)
            state.check_end(1)
            self.assertIsNotNone(db.execute("SELECT * FROM uploads").fetchone())
            with closing(self.writer()) as predictions:
                GoldWriter(None, state, self.root, predictions).process(source, 0)
            state.check_end(1)
            self.assertEqual(source.toLocalIterator.call_count, 1)
            self.assertEqual(self.store.read().transaction_id.tolist(), ["0"])
            self.assertIsNone(db.execute("SELECT * FROM uploads").fetchone())
