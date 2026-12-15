"""Import trusted local FDH days; immutable single-object daily commits on MinIO."""

import argparse
from datetime import date, datetime, timedelta, timezone
import hashlib
import io
import json
import logging
import os
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

import pandas as pd


LOGGER = logging.getLogger(__name__)
VERSION = "fdh-history-v1"
# Siblings of the Spark file sinks, never children of their watched roots.
BRONZE_PREFIX = "historical/transaction"
SILVER_PREFIX = "historical/transaction"
QUARANTINE_PREFIX = "historical/quarantine/transaction"
SOURCE_COLUMNS = ("TRANSACTION_ID", "TX_DATETIME", "CUSTOMER_ID", "TERMINAL_ID", "TX_AMOUNT")


def source_days(root: Path, start: date, end: date):
    if start > end:
        raise ValueError("start_date must be <= end_date (inclusive)")
    if end >= date(2018, 6, 1):
        raise ValueError("Historical end_date must precede streaming start 2018-06-01")
    root = root.resolve(strict=True)
    if not root.is_dir():
        raise ValueError("Trusted dataset path must be a local directory")
    sources = []
    day = start
    while day <= end:
        path = root / f"{day.isoformat()}.pkl"
        if not path.is_file() or path.is_symlink() or path.resolve().parent != root:
            raise FileNotFoundError(f"Required trusted FDH daily pickle missing/unsafe: {path}")
        sources.append((day, path))
        day += timedelta(days=1)
    return sources


def read_day(path: Path, day: date, *, feedback=False):
    """Only call for explicitly trusted FDH pickles; pickle can execute code."""
    content = path.read_bytes()
    digest = hashlib.sha256(content).hexdigest()
    frame = pd.read_pickle(io.BytesIO(content))
    if not isinstance(frame, pd.DataFrame):
        raise ValueError(f"Expected a DataFrame in {path}")
    columns = (*SOURCE_COLUMNS[:-1], "TX_FRAUD") if feedback else SOURCE_COLUMNS
    missing = set(columns) - set(frame.columns)
    if missing:
        raise ValueError(f"Missing FDH columns in {path}: {sorted(missing)}")
    frame = frame.loc[:, list(columns)].copy()
    frame.TX_DATETIME = pd.to_datetime(frame.TX_DATETIME, errors="raise", utc=feedback)
    if feedback:
        frame.TX_DATETIME = frame.TX_DATETIME.dt.tz_localize(None)
    if frame.empty or frame.TX_DATETIME.isna().any() or not (frame.TX_DATETIME.dt.date == day).all():
        raise ValueError(f"{path} must contain only transactions dated {day}")
    if feedback:
        return frame, digest
    for name in ("TRANSACTION_ID", "CUSTOMER_ID", "TERMINAL_ID"):
        values = pd.to_numeric(frame[name], errors="raise")
        if (values.isna() | (values < 0) | (values >= 2**63) | (values % 1 != 0)).any():
            raise ValueError(f"{path}: {name} must contain nonnegative int64 identifiers")
        frame[name] = values.astype("int64")
    frame.TX_AMOUNT = pd.to_numeric(frame.TX_AMOUNT, errors="raise")
    frame = frame.drop_duplicates()
    if frame.TRANSACTION_ID.duplicated().any():
        raise ValueError(f"Conflicting duplicate TRANSACTION_ID in {path}")
    return frame.sort_values(["TX_DATETIME", "TRANSACTION_ID"]), digest


def bronze_rows(frame, ingested_at):
    for row in frame.itertuples(index=False):
        payload = {
            "event_id": str(uuid5(NAMESPACE_URL, f"{VERSION}:transaction:{int(row.TRANSACTION_ID)}")),
            "event_type": "transaction", "run_id": VERSION,
            "transaction_id": int(row.TRANSACTION_ID), "customer_id": int(row.CUSTOMER_ID),
            "terminal_id": int(row.TERMINAL_ID), "transaction_time": row.TX_DATETIME.isoformat(),
            "amount": float(row.TX_AMOUNT), "emitted_at": None,
        }
        yield dict(payload, raw_payload=json.dumps(payload), kafka_value=None, kafka_key=None,
                   topic=None, partition=None, offset=None, kafka_timestamp=None,
                   ingested_at=ingested_at, event_date=row.TX_DATETIME.date())


class DayStore:
    """Conditional atomic PUTs, with no append, overwrite or deletion.

    A day has one Parquet object per output (quarantine only when nonempty),
    then a completion marker. A failed
    upload is invisible on S3; a retry fills absent objects and reuses existing
    ones with the same source/version fingerprint. Even concurrent retries cannot
    publish a second file. Plans freeze ingestion time and reject changed sources.
    """

    def __init__(self, client):
        self.client = client

    def get_json(self, bucket, key):
        try:
            return json.loads(self.client.get_object(Bucket=bucket, Key=key)["Body"].read())
        except self.client.exceptions.NoSuchKey:
            return None

    def create(self, bucket, key, body, fingerprint):
        from botocore.exceptions import ClientError

        try:
            self.client.put_object(Bucket=bucket, Key=key, Body=body,
                                   Metadata={"history-fingerprint": fingerprint}, IfNoneMatch="*")
        except ClientError as error:
            if error.response["Error"]["Code"] not in ("PreconditionFailed", "412", "ConditionalRequestConflict", "409"):
                raise
            self.verify(bucket, key, fingerprint)

    def verify(self, bucket, key, fingerprint):
        head = self.client.head_object(Bucket=bucket, Key=key)
        if head.get("Metadata", {}).get("history-fingerprint") != fingerprint:
            raise ValueError(f"Refusing to replace existing or changed historical object: s3a://{bucket}/{key}")

    def plan(self, day, digest, filename, *, prefix=BRONZE_PREFIX):
        key = f"{prefix}/_plans/{day}.json"
        fingerprint = f"{VERSION}:{day}:{digest}"
        plan = {"version": VERSION, "day": day, "source_file": filename, "source_sha256": digest,
                "fingerprint": fingerprint, "ingested_at": datetime.now(timezone.utc).isoformat()}
        self.create("bronze", key, json.dumps(plan).encode(), fingerprint)
        saved = self.get_json("bronze", key)
        if saved is None or saved["fingerprint"] != fingerprint:
            raise ValueError(f"Historical source changed for {day}")
        return saved

    def publish(self, plan, outputs, *, layer="silver", prerequisites=(), prefix=None,
                quarantine=QUARANTINE_PREFIX):
        day, fingerprint = plan["day"], plan["fingerprint"]
        marker_bucket = "bronze" if layer == "bronze" else "silver"
        marker_prefix = prefix or (BRONZE_PREFIX if layer == "bronze" else SILVER_PREFIX)
        marker = f"{marker_prefix}/_commits/{day}.json"
        completed = self.get_json(marker_bucket, marker)
        if completed is not None:
            if completed["fingerprint"] != fingerprint:
                raise ValueError(f"Historical source changed for committed {day}")
            for bucket, key in completed["objects"]:
                self.verify(bucket, key, fingerprint)
            return False
        objects, counts = [], {}
        for bucket, key, count in prerequisites:
            self.verify(bucket, key, fingerprint)
            objects.append([bucket, key])
            counts[f"{bucket}/{key.split('/event_date=')[0]}"] = count
        # Producers are lazy: a completed day does not rerun Spark transformations.
        for bucket, prefix, produce in outputs:
            key = f"{prefix}/event_date={day}/part-00000.parquet"
            body, count = produce()
            counts[f"{bucket}/{prefix}"] = count
            # Zero rejects is a completed outcome, recorded in the marker without
            # a Parquet object. Retries verify only objects actually published.
            if bucket == "silver" and prefix == quarantine and count == 0:
                continue
            self.create(bucket, key, body, fingerprint)
            objects.append([bucket, key])
        manifest = dict(plan, objects=objects, counts=counts,
                        completed_at=datetime.now(timezone.utc).isoformat())
        self.create(marker_bucket, marker, json.dumps(manifest).encode(), fingerprint)
        return True


def parquet_bytes(frame):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from pyspark.sql.pandas.types import to_arrow_schema

    # One FDH day fits in driver memory. Atomic daily objects contain thousands of
    # transactions, rather than one object per transaction. Preserve typed nulls.
    table = pa.Table.from_pandas(frame.toPandas(), schema=to_arrow_schema(frame.schema), preserve_index=False)
    sink = io.BytesIO()
    pq.write_table(table, sink, compression="snappy", use_deprecated_int96_timestamps=True)
    return sink.getvalue(), table.num_rows


def run(spark, store, sources, *, stage="all"):
    from pyspark.sql import functions as F
    from fraud_detection.streaming.silver_job import BRONZE_SCHEMA, SILVER_COLUMNS, normalize_transactions

    for day, path in sources:
        if stage in ("all", "bronze"):
            frame, digest = read_day(path, day)
            plan = store.plan(day.isoformat(), digest, path.name)
        else:
            plan = store.get_json("bronze", f"{BRONZE_PREFIX}/_plans/{day}.json")
            if plan is None or plan["version"] != VERSION:
                raise ValueError(f"Missing or incompatible Bronze plan for {day}; run ingest_bronze first")
        # Arrow creates a JVM frame without Python worker tasks, so the original
        # streaming Spark workers need no Python packages or image changes.
        spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
        spark.conf.set("spark.sql.execution.arrow.pyspark.fallback.enabled", "false")
        if stage in ("all", "bronze"):
            bronze = spark.createDataFrame(pd.DataFrame(bronze_rows(
                frame, datetime.fromisoformat(plan["ingested_at"]))), BRONZE_SCHEMA)
            written = store.publish(plan, [
                ("bronze", BRONZE_PREFIX, lambda: parquet_bytes(bronze.drop("event_date"))),
            ], layer="bronze")
            LOGGER.info("Bronze %s: %s", day, "committed" if written else "already committed; skipped")
            if stage == "bronze":
                continue

        bronze_commit = store.get_json("bronze", f"{BRONZE_PREFIX}/_commits/{day}.json")
        if bronze_commit is None or bronze_commit["fingerprint"] != plan["fingerprint"]:
            raise ValueError(f"Bronze day {day} is not committed; run ingest_bronze first")
        bronze_key = f"{BRONZE_PREFIX}/event_date={day}/part-00000.parquet"
        def normalized_bronze():
            # Read the immutable committed Bronze object, including on retries.
            # Never bypass Spark's streaming file-sink metadata at transaction/.
            source = f"s3a://bronze/{BRONZE_PREFIX}/event_date={day}/part-00000.parquet"
            committed = (spark.read.schema(BRONZE_SCHEMA).parquet(source)
                         .withColumn("event_date", F.to_date("transaction_time")))
            return normalize_transactions(committed, require_emitted_at=False)

        def silver_bytes():
            valid = normalized_bronze().where(F.col("rejection_reason") == "").select(*SILVER_COLUMNS)
            return parquet_bytes(valid.drop("event_date"))

        def quarantine_bytes():
            rejects = normalized_bronze().where(F.col("rejection_reason") != "").select("original", "rejection_reason")
            return parquet_bytes(rejects)

        written = store.publish(plan, [
            ("silver", SILVER_PREFIX, silver_bytes),
            ("silver", QUARANTINE_PREFIX, quarantine_bytes),
        ], prerequisites=[("bronze", bronze_key, bronze_commit["counts"][f"bronze/{BRONZE_PREFIX}"])])
        LOGGER.info("%s: %s", day, "committed" if written else "already committed; skipped")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset-path", type=Path, required=True)
    parser.add_argument("--trusted-pickles", action="store_true", required=True,
                        help="Acknowledge that these local dataset pickle files are trusted")
    parser.add_argument("--start-date", type=date.fromisoformat, default="2018-04-01")
    parser.add_argument("--end-date", type=date.fromisoformat, default="2018-05-31")
    parser.add_argument("--stage", choices=("validate", "bronze", "silver", "all",
                        "feedback_bronze", "feedback_silver", "check"), default="all")
    parser.add_argument("--mode", choices=("transactions_only", "feedback_only", "all"),
                        default="transactions_only")
    parser.add_argument("--delay-days", type=int, default=7)
    parser.add_argument("--cutoff", type=datetime.fromisoformat, default="2018-06-01T00:00:00")
    args = parser.parse_args(argv)
    if args.delay_days < 0:
        parser.error("Feedback delay cannot be negative")
    if args.cutoff.tzinfo:
        args.cutoff = args.cutoff.astimezone(timezone.utc).replace(tzinfo=None)
    sources = source_days(args.dataset_path, args.start_date, args.end_date)
    logging.basicConfig(level=logging.INFO)
    if args.stage == "validate":
        for day, path in sources:
            if args.mode != "feedback_only":
                frame, _ = read_day(path, day)
                LOGGER.info("Validated %s: %d transactions", path.name, len(frame))
            if args.mode != "transactions_only":
                frame, _ = read_day(path, day, feedback=True)
                LOGGER.info("Validated %s: %d feedback sources", path.name, len(frame))
        return 0
    import boto3
    from pyspark.sql import SparkSession

    logging.basicConfig(level=logging.INFO)
    client = boto3.client("s3", endpoint_url=os.getenv("MINIO_ENDPOINT_URL", "http://minio:9000"))
    spark = (SparkSession.builder.appName(VERSION).config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.timestampType", "TIMESTAMP_LTZ").getOrCreate())
    try:
        # Refuse a file-sink-owned prefix even if someone repoints a stream here.
        from fraud_detection.batch import historical_feedback as feedback

        prefixes = [("bronze", BRONZE_PREFIX), ("silver", SILVER_PREFIX), ("silver", QUARANTINE_PREFIX)]
        if args.stage.startswith("feedback_"):
            prefixes = [("bronze", feedback.PREFIX), ("silver", feedback.PREFIX)]
        for bucket, prefix in prefixes:
            listing = client.list_objects_v2(Bucket=bucket, Prefix=f"{prefix}/_spark_metadata/", MaxKeys=1)
            if listing.get("KeyCount", 0):
                raise ValueError(f"Historical prefix is owned by a Spark file sink: {bucket}/{prefix}")
        store = DayStore(client)
        if args.stage == "check":
            if args.mode != "feedback_only":
                for day, _ in sources:
                    for layer, prefix in (("bronze", BRONZE_PREFIX), ("silver", SILVER_PREFIX)):
                        commit = store.get_json(layer, f"{prefix}/_commits/{day}.json")
                        if not commit:
                            raise ValueError(f"Missing {layer} transaction commit for {day}")
                        for bucket, key in commit["objects"]:
                            store.verify(bucket, key, commit["fingerprint"])
            if args.mode != "transactions_only":
                feedback.run(spark, store, sources, args)
        elif args.stage.startswith("feedback_"):
            feedback.run(spark, store, sources, args)
        else:
            run(spark, store, sources, stage=args.stage)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
