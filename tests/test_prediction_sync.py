"""Run in the sync container against the initialized DB. All writes go to temp tables."""

from contextlib import nullcontext
from datetime import date, datetime, timezone
import hashlib
from io import BytesIO
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import Mock, patch


@unittest.skipUnless(os.getenv("TEST_PREDICTION_SYNC") == "1", "requires the predictions Docker image")
class SyncTests(unittest.TestCase):
    def setUp(self):
        import psycopg
        from fraud_detection.storage import prediction_sync as sync

        self.sync = sync
        self.conn = psycopg.connect(autocommit=True)
        self.addCleanup(self.conn.close)
        for name in ("predictions", "prediction_sources", "prediction_totals"):
            self.conn.execute(f"CREATE TEMP TABLE {name} (LIKE public.{name} INCLUDING ALL)")
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        self.enterContext(patch.object(sync, "ROOT", root))
        self.run = "test-run"
        self.day = date(2018, 6, 1)
        self.token = sync.run_token(self.run)
        path = root / self.token
        path.mkdir()
        self.db = sqlite3.connect(path / "predictions.db")
        self.addCleanup(self.db.close)
        self.db.executescript("""
            CREATE TABLE destination(prefix);
            CREATE TABLE scored(model,id);
            CREATE TABLE outbox(path);
        """)
        self.db.execute("INSERT INTO destination VALUES(?)", (sync.predictions_prefix(),))
        self.db.commit()
        self.objects = {}
        self.client = Mock()
        self.client.get_object.side_effect = lambda **kw: {"Body": BytesIO(self.objects[kw["Key"]])}
        self.client.get_paginator.return_value.paginate.side_effect = lambda **kw: [
            {"Contents": [{"Key": k, "ETag": hashlib.md5(v).hexdigest()} for k, v in self.objects.items()
                           if k.startswith(kw["Prefix"])]}]

    def part(self, ids, amount=12.):
        import pyarrow as pa
        import pyarrow.parquet as pq

        model = "fixture"
        version = hashlib.sha256(model.encode()).hexdigest()
        digest = hashlib.sha256(",".join(sorted(ids)).encode()).hexdigest()
        key = f"{self.sync.predictions_prefix()}/event_date={self.day}/part-{self.token}-{version}-{digest}.parquet"
        stamp = datetime(2018, 6, 1, tzinfo=timezone.utc)
        rows = [dict(run_id=self.run, transaction_id=i, feature_version=self.sync.FEATURE_VERSION,
                     event_id="event-" + i, model_version=model, customer_id="2", terminal_id="1",
                     amount=amount, predicted_at=stamp, transaction_time=stamp, predicted_label=1,
                     threshold=.5, fraud_probability=.8, inference_mode="streaming", latency_ms=10.,
                     emitted_at=stamp, feature_computed_at=stamp) for i in ids]
        target = BytesIO()
        pq.write_table(pa.Table.from_pylist(rows, schema=self.sync.SCHEMA), target)
        self.objects[key] = target.getvalue()
        with self.db:
            self.db.executemany("INSERT INTO scored VALUES(?,?)", [(model, i) for i in ids])
        return key

    def scan(self):
        return self.sync.scan(self.conn, self.client, self.day, self.run)

    def test_commit_gate_retry_and_new_file(self):
        key = self.part(["1", "2"])
        with self.db:
            self.db.execute("INSERT INTO outbox VALUES(?)", (key,))
        self.assertEqual(self.scan()["pending"], 1)
        self.client.get_object.assert_not_called()
        with self.db:
            self.db.execute("DELETE FROM outbox")
        self.assertEqual(self.scan()["inserted"], 2)
        self.assertEqual(self.scan()["skipped"], 1)
        self.part(["2", "3"])
        result = self.sync.scan(self.conn, self.client, continuous=True)
        self.assertEqual((result["inserted"], result["duplicates"]), (1, 1))
        self.assertEqual(self.conn.execute("SELECT scored,alerts FROM prediction_totals").fetchone(), (3, 3))
        self.assertEqual(self.conn.execute("SELECT count(*) FROM predictions").fetchone()[0], 3)

    def test_conflicting_file_rollback(self):
        self.part(["1"])
        self.scan()
        self.part(["1", "2"], amount=99.)
        with self.assertLogs(self.sync.LOG, "ERROR"), self.assertRaisesRegex(ValueError, "Conflicting payload"):
            self.scan()
        self.assertEqual(self.conn.execute("SELECT amount FROM predictions").fetchall(), [(12.,)])
        self.assertEqual(self.conn.execute("SELECT scored FROM prediction_totals").fetchone(), (1,))
        self.assertEqual(self.conn.execute("SELECT count(*) FROM prediction_sources").fetchone(), (1,))
        self.part(["1", "2"])
        self.assertEqual(self.scan()["inserted"], 1)

    def test_dashboard_filters_and_recovery(self):
        import psycopg
        from streamlit.testing.v1 import AppTest

        self.part(["1", "2"])
        self.scan()
        # Only temporary tables are visible to this connection.
        self.conn.execute("""
            INSERT INTO prediction_totals VALUES
              ('other','a','backfill',1,0,0,0,now()),
              ('other','b','backfill',1,1,0,0,now());
            INSERT INTO predictions
            SELECT event_id,'other',transaction_id,customer_id,terminal_id,transaction_time,
                   amount,emitted_at,feature_computed_at,feature_version,0.1,0,threshold,'a',
                   predicted_at,NULL,'backfill',event_date FROM predictions WHERE transaction_id='1';
            INSERT INTO predictions
            SELECT event_id,'other',transaction_id,customer_id,terminal_id,transaction_time,
                   amount,emitted_at,feature_computed_at,feature_version,0.9,1,threshold,'b',
                   predicted_at,NULL,'backfill',event_date FROM predictions
                   WHERE transaction_id='2' AND run_id='test-run'
        """)
        with patch.object(psycopg, "connect", return_value=nullcontext(self.conn)) as connect:
            app = AppTest.from_file("dashboard/app.py").run()
            self.assertFalse(app.exception)
            self.assertEqual([m.value for m in app.metric], ["1", "0", "0.000%"])
            app.selectbox[1].select("b").run()
            self.assertEqual(app.metric[1].value, "1")
            self.assertEqual(app.dataframe[0].value.iloc[0, 0], "2")
            app.selectbox[0].select(self.run).run()
            self.assertEqual(app.metric[3].value, "10.0 ms")
            connect.side_effect = psycopg.OperationalError("offline")
            with self.assertLogs(level="ERROR"):
                app.run()
            self.assertTrue(app.warning)
            connect.side_effect = None
            app.run()
            self.assertEqual(app.selectbox[0].value, self.run)
            self.part(["3"])
            self.sync.scan(self.conn, self.client, continuous=True)
            app.run()
            self.assertEqual(app.metric[0].value, "3")
