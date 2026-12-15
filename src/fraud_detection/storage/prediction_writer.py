"""Immutable MinIO prediction files and a per-replay SQLite outbox."""

import hashlib
from io import BytesIO
import logging
import os
import sqlite3
import time
from urllib.parse import urlsplit

import boto3
from botocore.exceptions import ClientError
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from fraud_detection.features import FEATURE_VERSION, GOLD_FIELDS

LOG = logging.getLogger(__name__)
TIMESTAMP = pa.timestamp("us", tz="UTC")
SCHEMA = pa.schema([
    (name, TIMESTAMP if name in ("transaction_time", "emitted_at", "feature_computed_at")
     else pa.float64() if name == "amount" else pa.string()) for name in GOLD_FIELDS
] + [
    ("fraud_probability", pa.float64()), ("predicted_label", pa.int32()),
    ("threshold", pa.float64()), ("model_version", pa.string()), ("predicted_at", TIMESTAMP),
    ("latency_ms", pa.float64()), ("inference_mode", pa.string()),
])


def minio():
    return boto3.client("s3", endpoint_url=os.getenv("MINIO_ENDPOINT_URL", "http://minio:9000"))


def predictions_prefix():
    location = urlsplit(os.getenv("GOLD_PREDICTIONS_PATH", "s3a://gold/predictions/"))
    prefix = location.path.strip("/")
    if (location.scheme != "s3a" or location.netloc != "gold" or not prefix
            or location.query or location.fragment or prefix.split("/")[0] == "features"
            or any(part in ("", ".", "..") for part in prefix.split("/"))):
        raise ValueError("Expected a separate s3a://gold/ prediction prefix")
    return prefix


def model_token(model):
    return hashlib.sha256(model.model_version.encode()).hexdigest()


class PredictionWriter:
    """Both entry points hold the same driver.lock for the entire replay.

    The DB lives under the run/feature token. Reserve identities and exact
    Parquet bytes atomically. Always finish an interrupted PUT before using
    the index, including when an upload succeeded but its response was lost.
    """

    def __init__(self, root, run_id, inference, client):
        self.run_id, self.inference, self.client = run_id, inference, client
        self.model = inference.model
        self.prefix = predictions_prefix()
        self.part = f"part-{root.name}-{model_token(self.model)}"
        self.db = sqlite3.connect(root / "predictions.db", check_same_thread=False)
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS scored(
                model TEXT, id TEXT, PRIMARY KEY(model,id)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS outbox(path TEXT PRIMARY KEY, body BLOB);
            CREATE TABLE IF NOT EXISTS destination(prefix TEXT PRIMARY KEY);
        """)
        with self.db:
            previous = self.db.execute("SELECT prefix FROM destination").fetchone()
            if previous and previous[0] != self.prefix:
                raise ValueError("GOLD_PREDICTIONS_PATH changed for this run")
            self.db.execute("INSERT OR IGNORE INTO destination VALUES(?)", (self.prefix,))

    def close(self):
        self.db.close()

    def publish(self, day=None):
        for path, body in self.db.execute("SELECT * FROM outbox").fetchall():
            if day is not None and not path.startswith(f"{self.prefix}/event_date={day}/{self.part}-"):
                raise ValueError(f"Recover the interrupted prediction write first: {path}")
            try:
                self.client.put_object(Bucket="gold", Key=path, Body=body, IfNoneMatch="*")
            except ClientError as exc:
                if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                    raise
            actual = self.client.head_object(Bucket="gold", Key=path)["ETag"].strip('"')
            if actual != hashlib.md5(body).hexdigest():
                raise ValueError(f"Conflicting prediction object: {path}")
            with self.db:
                self.db.execute("DELETE FROM outbox WHERE path=?", (path,))

    def reconcile(self, frame, existing):
        """Backfill only. Restore index entries from this immutable run/day/model."""
        if (not existing.transaction_id.is_unique
                or not existing.transaction_id.isin(frame.transaction_id).all()
                or not existing.run_id.eq(self.run_id).all()
                or not existing.model_version.eq(self.model.model_version).all()
                or not existing.threshold.eq(self.model.threshold).all()
                or not existing.feature_version.eq(FEATURE_VERSION).all()):
            raise ValueError("Conflicting or duplicate existing prediction identities")
        with self.db:
            self.db.executemany("INSERT OR IGNORE INTO scored VALUES(?,?)",
                                ((self.model.model_version, tx) for tx in existing.transaction_id))

    def write(self, frame, day, mode, batch=None):
        started = time.monotonic()
        self.publish(day)
        version = self.model.model_version
        unique = frame.drop_duplicates("transaction_id")
        seen = set()
        ids = unique.transaction_id.tolist()
        for start in range(0, len(ids), 500):
            group = ids[start:start + 500]
            placeholders = ",".join("?" for _ in group)
            rows = self.db.execute(f"SELECT id FROM scored WHERE model=? AND id IN ({placeholders})",
                                   (version, *group))
            seen.update(row[0] for row in rows)
        selected = unique.loc[~unique.transaction_id.isin(seen)]
        before = time.monotonic()
        try:
            result = self.inference.predict(selected, mode, self.run_id, day)
        except ValueError:
            LOG.exception("run_id=%s batch=%s mode=%s input=%d invalid feature batch",
                          self.run_id, batch, mode, len(frame))
            raise
        predicted = time.monotonic()
        if len(result):
            buffer = BytesIO()
            table = pa.Table.from_pandas(result, schema=SCHEMA, preserve_index=False)
            pq.write_table(table, buffer, compression="snappy")
            token = hashlib.sha256(",".join(sorted(result.transaction_id)).encode()).hexdigest()
            path = f"{self.prefix}/event_date={day}/{self.part}-{token}.parquet"
            with self.db:
                self.db.executemany("INSERT INTO scored VALUES(?,?)",
                                    ((version, tx) for tx in result.transaction_id))
                self.db.execute("INSERT INTO outbox VALUES(?,?)", (path, buffer.getvalue()))
            self.publish()
        finished = time.monotonic()
        fraud = int(result.predicted_label.sum())
        latency = ""
        if mode == "streaming" and len(result):
            valid = result.latency_ms.dropna()
            latency = f" missing_latency={len(result)-len(valid)}"
            if len(valid):
                latency += (" latency_ms mean=%.3f p50=%.3f p95=%.3f p99=%.3f max=%.3f" %
                            (valid.mean(), *valid.quantile([.5, .95, .99]), valid.max()))
        LOG.info("run_id=%s model_version=%s feature_version=%s mode=%s batch=%s date=%s "
                 "input=%d success=%d suspected=%d legitimate=%d invalid=0 skipped_duplicates=%d "
                 "inference_s=%.4f write_s=%.4f tx/s=%.2f%s", self.run_id, version, FEATURE_VERSION,
                 mode, batch, day, len(frame), len(result), fraud, len(result)-fraud,
                 len(frame)-len(result), predicted-before, finished-predicted,
                 len(result)/max(finished-started, 1e-9), latency)
        return len(result)

    def streaming(self, local, prepared, batch):
        day = pd.Timestamp(local.parent.name.split("=")[1]).date()
        if prepared is None:
            # Restart or overflow from a very large release of buffered rows.
            frame = pq.ParquetFile(local).read().to_pandas()
        else:
            frame = pd.DataFrame.from_records(prepared, columns=GOLD_FIELDS + self.model.features)
        self.write(frame, day, "streaming", batch)
