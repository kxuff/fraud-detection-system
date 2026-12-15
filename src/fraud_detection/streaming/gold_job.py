"""Incremental B11 features from committed Silver, one FDH replay per query."""

import argparse
from collections import Counter
from contextlib import closing, contextmanager, ExitStack
from datetime import date
import hashlib
from itertools import islice
import json
import logging
import math
import os
from pathlib import Path
import shutil
import sqlite3
import tempfile
import time

from fraud_detection.features import FEATURE_VERSION, GOLD_FIELDS, feature_names, is_count
from fraud_detection.features.b11_state import DAY, FIRST, START, ReplayState, instant
from fraud_detection.features.terminal_features import RETENTION

APP = "fraud-silver-to-gold"
LOG = logging.getLogger(APP)
ROOT = Path("/opt/spark/checkpoints") / APP / FEATURE_VERSION
SILVER = "s3a://silver"
GOLD = "s3a://gold/features"
FEATURE_CHUNK = 12000
BASE = """event_id STRING, event_type STRING, run_id STRING, transaction_id STRING,
          customer_id STRING, terminal_id STRING, transaction_time TIMESTAMP, emitted_at TIMESTAMP"""
SCHEMAS = {"transaction": BASE + ", amount DOUBLE", "feedback": BASE + ", tx_fraud INT, available_at TIMESTAMP"}


def run_token(run_id):
    return hashlib.sha256(json.dumps([FEATURE_VERSION, run_id]).encode()).hexdigest()


@contextmanager
def locked_run(run_id):
    import fcntl  # shared Linux checkpoint volume

    root = ROOT / run_token(run_id)
    root.mkdir(parents=True, exist_ok=True)
    with (root / "driver.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError(f"Gold writer already active for run_id={run_id}") from exc
        yield root


def project(frame):
    return frame.selectExpr("cast(transaction_id as bigint) as id", "unix_micros(transaction_time) as t",
                            "cast(customer_id as bigint) as c", "cast(terminal_id as bigint) as m",
                            *[name for name in frame.columns if name not in
                              ("transaction_id", "transaction_time", "customer_id", "terminal_id")])


def bootstrap(spark, state):
    from pyspark.sql import functions as F

    begin = time.monotonic()
    roots = [f"{SILVER}/historical/{kind}" for kind in SCHEMAS]
    # Read explicit, committed daily files. Never list raw partitions as a fallback.
    counts, frames = [], []
    for root, start in zip(roots, (FIRST, START - 30 * DAY)):
        key = root.replace("s3a://", "")
        days = [instant(t).date().isoformat() for t in range(start, START, DAY)]
        markers = spark.read.json([f"{root}/_commits/{day}.json" for day in days])
        expected = Counter()
        for marker in markers.select("day", F.col("counts").getField(key).alias("rows")).collect():
            if marker.day not in days or not marker.rows:
                raise ValueError(f"Missing Silver commit for {root} {marker.day}")
            expected[(date.fromisoformat(marker.day) - date(1970, 1, 1)).days] = marker.rows
        if len(expected) != len(days):
            raise ValueError(f"Incomplete Silver commits for {root}")
        counts.append(expected)
        frames.append(project(spark.read.parquet(*[
            f"{root}/event_date={day}/part-00000.parquet" for day in days])))
    tx = frames[0].select("id", "t", "c", "m", "amount").orderBy("t", "id")
    fb = frames[1].selectExpr("id", "t", "c", "m", "tx_fraud", "unix_micros(available_at)")
    state.bootstrap(tx.toLocalIterator(), fb.toLocalIterator(), *counts)
    LOG.info("%s run_id=%s bootstrap_s=%.3f transactions=%d feedback=%d retained_days=%d",
             APP, state.run_id, time.monotonic() - begin, sum(counts[0].values()), sum(counts[1].values()),
             RETENTION // DAY)


def hadoop_path(spark, uri):
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return path, path.getFileSystem(spark._jsc.hadoopConfiguration())


def sources(spark, run_id):
    from pyspark.sql import functions as F

    streams = []
    for kind, schema in SCHEMAS.items():
        root = f"{SILVER}/{kind}"
        metadata, fs = hadoop_path(spark, root + "/_spark_metadata")
        if not fs.isDirectory(metadata):
            raise ValueError(f"Start the committed Silver sink first: {root}")
        frame = (spark.readStream.schema(schema).option("maxFilesPerTrigger", 32)
                 .option("maxFileAge", "36500d").parquet(root)
                 .where(F.col("run_id") == run_id))
        streams.append(project(frame).selectExpr(
            "event_type", "id", "t", "c", "m", "amount" if kind == "transaction" else "null as amount",
            "event_id", "unix_micros(emitted_at) as emitted",
            "tx_fraud" if kind == "feedback" else "null as tx_fraud",
            "unix_micros(available_at) as available" if kind == "feedback" else "null as available"))
    return streams[0].unionByName(streams[1])


def gold_schema(names):
    types = {"transaction_time": "timestamp", "amount": "double", "emitted_at": "timestamp",
             "feature_computed_at": "timestamp"}
    types.update({name: "bigint" if is_count(name) else "double" for name in names})
    return ", ".join(f"{name} {types.get(name, 'string')}" for name in (*GOLD_FIELDS, *names))


class GoldWriter:
    """Prepare Parquet on the shared volume, commit the upload queue with state.

    File names are deterministic within one run/version. On retry, verify bytes
    already in MinIO, never append another copy or replace an unrelated object.
    """

    def __init__(self, spark, state, root, predictions=None):
        self.spark, self.state, self.root = spark, state, root
        self.db = state.db
        self.predictions = predictions
        self.prepared = {}

    def stage(self, rows, batch, chunk):
        from pyspark.sql import functions as F

        folder = Path(tempfile.mkdtemp(dir=self.root, prefix="stage-")) / "parts"
        frame = self.spark.createDataFrame(rows, gold_schema(self.state.names))
        (frame.withColumn("event_date", F.to_date("transaction_time")).coalesce(1)
         .write.partitionBy("event_date").parquet(folder.as_uri()))
        parts = list(folder.glob("event_date=*/*.parquet"))
        if len(parts) != len({row[5].date() for row in rows}):
            raise ValueError("Expected one staged file per event date")
        # Keep at most one feature chunk alive across the state commit.
        prepared = {}
        if self.predictions and chunk == 0:
            for row in rows:
                prepared.setdefault(f"event_date={row[5].date()}", []).append(row)
        for part in parts:
            suffix = f"-{chunk:05d}" if chunk else ""
            key = f"{GOLD}/{part.parent.name}/part-{self.root.name}-{batch:020d}{suffix}.parquet"
            digest = hashlib.md5(part.read_bytes()).hexdigest()
            self.db.execute("INSERT INTO uploads VALUES(?,?,?)", (str(part), key, digest))
            if prepared:
                self.prepared[str(part)] = prepared[part.parent.name]

    def publish(self):
        if self.predictions:
            self.predictions.publish()
        # S3A uses atomic single-object PUT for these small files. A failed copy
        # leaves the local file and queue intact, including on Spark driver death.
        for local, uri, digest in self.db.execute("SELECT * FROM uploads").fetchall():
            path, fs = hadoop_path(self.spark, uri)
            if not fs.exists(path):
                # Hadoop Path(String) expects the literal '=' of event_date=...
                source, _ = hadoop_path(self.spark, "file:" + local)
                fs.copyFromLocalFile(False, False, source, path)
            if fs.getFileStatus(path).getETag().strip('"') != digest:
                raise ValueError(f"Conflicting or incomplete Gold object {uri}")
            # Leave the staged input in the durable queue until both commits
            # succeed. A retry can score it without touching the rolling state.
            if self.predictions:
                self.predictions.streaming(Path(local), self.prepared.pop(local, None),
                                           self.state.progress()[3])
            with self.db:
                self.db.execute("DELETE FROM uploads WHERE path=?", (local,))
        self.prepared.clear()
        # Only this run's private scratch directories, under the exclusive lock.
        # No outstanding upload references them after a successful flush.
        for stage in self.root.glob("stage-*"):
            if stage.resolve().parent == self.root and stage.is_dir() and not stage.is_symlink():
                shutil.rmtree(stage)

    def process(self, frame, batch):
        begin = time.monotonic()
        self.publish()
        previous = self.state.progress()[3]
        if batch == previous:
            LOG.info("%s run_id=%s batch=%s already committed", APP, self.state.run_id, batch)
            return
        if batch < previous:
            raise ValueError("Spark checkpoint is behind B11 state")
        # No partition-order dependency. The DB orders both sources and only
        # releases complete transactions, including those buffered by earlier batches.
        with self.db:
            try:
                counts = self.state.accept(frame.toLocalIterator())
            except ValueError:
                LOG.error("%s run_id=%s batch=%d invalid=1 stopping at first invalid record",
                          APP, self.state.run_id, batch)
                raise
            # A delayed label can release many batches at once.
            stream = self.state.drain(batch)
            generated = chunk = 0
            computed = 0.0
            while True:
                started = time.monotonic()
                rows = list(islice(stream, FEATURE_CHUNK))
                computed += time.monotonic() - started
                if not rows:
                    break
                self.stage(rows, batch, chunk)
                generated += len(rows)
                chunk += 1
        self.publish()
        buffered = self.db.execute("SELECT count(*) FROM pending").fetchone()[0]
        size = self.db.execute("PRAGMA page_count").fetchone()[0] * self.db.execute("PRAGMA page_size").fetchone()[0]
        _, _, latest, _ = self.state.progress()
        elapsed = time.monotonic() - begin
        LOG.info("%s run_id=%s batch=%d tx=%d feedback=%d generated=%d buffered=%d duplicates=%d "
                 "expired=%d invalid=0 latest=%s compute_s=%.3f batch_s=%.3f tx/s=%.2f state_bytes=%d",
                 APP, self.state.run_id, batch, counts["transaction"], counts["feedback"], generated,
                 buffered, counts["duplicates"], counts["expired"], instant(latest), computed, elapsed,
                 generated / max(elapsed, 1e-9), size)

    def __call__(self, frame, batch):
        try:
            self.process(frame, batch)
        except Exception:
            LOG.exception("%s run_id=%s batch=%s rejected batch; checkpoint retained", APP,
                          self.state.run_id, batch)
            raise


def run(spark, args, db, root, predictions=None):
    state = ReplayState(db, args.run_id, feature_names(args.metadata))
    checkpoint = root / "stream"
    stream = sources(spark, args.run_id)
    if not state.initialized:
        if checkpoint.exists():
            raise ValueError("Spark checkpoint exists without B11 state")
        # Recreating state after losing the entire volume could yield different
        # batch boundaries and duplicate a previously published run.
        pattern, fs = hadoop_path(spark, f"{GOLD}/event_date=*/part-{root.name}-*.parquet")
        if fs.globStatus(pattern):
            raise ValueError("Gold already exists for this run; restore its B11 checkpoint volume")
        bootstrap(spark, state)
    elif state.progress()[3] >= 0 and not (checkpoint / "metadata").exists():
        raise ValueError("Missing Spark checkpoint for initialized B11 state")
    writer = GoldWriter(spark, state, root, predictions)
    writer.publish()
    trigger = ({"availableNow": True} if args.available_now else
               {"processingTime": f"{args.trigger_seconds} seconds"})
    query = (stream.writeStream.queryName(APP).option("checkpointLocation", checkpoint.as_uri())
             .foreachBatch(writer).trigger(**trigger).start())
    query.awaitTermination()
    if args.available_now:
        state.check_end(args.expected_transactions)
        LOG.info("%s run_id=%s complete: %d transactions", APP, args.run_id, args.expected_transactions)


def main(argv=None):
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    default_model = Path(os.getenv("FRAUD_MODEL_DIR", "/opt/artifacts/models"))
    parser.add_argument("--metadata", type=Path, default=default_model / "metadata.json")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--inference", action="store_true", default=None)
    mode.add_argument("--no-inference", dest="inference", action="store_false")
    parser.add_argument("--trigger-seconds", type=float, default=2)
    parser.add_argument("--available-now", action="store_true", help="Drain a completed Silver replay and exit")
    parser.add_argument("--expected-transactions", type=int, help="Required final replay count for --available-now")
    args = parser.parse_args(argv)
    if args.inference is None:
        enabled = os.getenv("INFERENCE_ENABLED", "true").lower()
        if enabled not in ("true", "false"):
            parser.error("INFERENCE_ENABLED must be true or false")
        args.inference = enabled == "true"
    if not args.run_id.strip() or not math.isfinite(args.trigger_seconds) or args.trigger_seconds <= 0:
        parser.error("Expected a nonempty run ID and a finite positive trigger")
    if args.available_now != (args.expected_transactions is not None) or (args.expected_transactions or 0) < 0:
        parser.error("Use --available-now together with --expected-transactions N")
    if int(os.getenv("FEEDBACK_DELAY_DAYS", "7")) != 7:
        parser.error("B11 requires seven-day feedback")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    with locked_run(args.run_id) as root, ExitStack() as stack:
        predictions = None
        if args.inference:
            from fraud_detection.models.inference import Inference
            from fraud_detection.storage.prediction_writer import PredictionWriter, minio

            predictions = stack.enter_context(closing(PredictionWriter(
                root, args.run_id, Inference(args.metadata), minio())))
        spark = (SparkSession.builder.appName(APP).config("spark.cores.max", "2")
                 .config("spark.executor.cores", "2").config("spark.executor.memory", "3g")
                 .config("spark.sql.shuffle.partitions", "4").config("spark.sql.session.timeZone", "UTC")
                 .config("spark.sql.streaming.fileSource.ignoreMetadata", "false")
                 .config("spark.sql.files.ignoreMissingFiles", "false")
                 .config("spark.sql.files.ignoreCorruptFiles", "false")
                 .config("spark.sql.ansi.enabled", "true").getOrCreate())
        spark.sparkContext.setLogLevel("WARN")
        try:
            with closing(sqlite3.connect(root / "state.db", check_same_thread=False)) as db:
                run(spark, args, db, root, predictions)
        finally:
            spark.stop()
    return 0
