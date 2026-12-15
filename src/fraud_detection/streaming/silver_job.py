"""Normalize committed Bronze transactions into Silver and quarantine rejects."""

import argparse
from datetime import datetime
from fraud_detection.streaming.feedback import normalize_feedback
import logging
import math
import os
from pathlib import Path, PurePosixPath
from urllib.parse import urlsplit

from pyspark.sql import DataFrame, SparkSession, functions as F


LOGGER = logging.getLogger(__name__)
# Inspected from s3a://bronze/transaction/ on Spark 3.5.0, including the
# directory partition event_date. Read the sink root to honor _spark_metadata.
BRONZE_SCHEMA = """
    event_id STRING, event_type STRING, run_id STRING,
    transaction_id BIGINT, customer_id BIGINT, terminal_id BIGINT,
    transaction_time STRING, amount DOUBLE, emitted_at STRING,
    raw_payload STRING, kafka_value BINARY, kafka_key BINARY,
    topic STRING, partition INT, offset BIGINT,
    kafka_timestamp TIMESTAMP, ingested_at TIMESTAMP, event_date DATE
"""
IDENTIFIERS = ("event_id", "run_id", "transaction_id", "customer_id", "terminal_id")
SILVER_COLUMNS = (
    "event_id", "event_type", "run_id", "transaction_id", "customer_id", "terminal_id",
    "transaction_time", "amount", "emitted_at", "topic", "partition", "offset",
    "kafka_timestamp", "ingested_at", "event_date",
)


def normalize_transactions(bronze: DataFrame, *, require_emitted_at: bool = True) -> DataFrame:
    """Retain the original Bronze record alongside normalized fields and errors.

    The session uses UTC: naive FDH times keep their wall time, while explicit
    timestamp offsets are honored. String casts preserve every BIGINT ID digit.
    """
    normalized = bronze.where(F.col("event_type") == "transaction").select(
        "*", F.struct(*[F.col(name) for name in bronze.columns]).alias("original"),
    )
    for name in IDENTIFIERS:
        normalized = normalized.withColumn(name, F.col(name).cast("string"))
    normalized = (normalized
                  .withColumn("transaction_time", F.try_to_timestamp("transaction_time"))
                  .withColumn("emitted_at", F.try_to_timestamp("emitted_at"))
                  .withColumn("amount", F.col("amount").cast("double"))
                  .withColumn("event_date", F.to_date("transaction_time")))
    problems = [F.when(F.col(name).isNull() | (F.trim(F.col(name)) == ""),
                       F.lit(f"missing {name}")) for name in IDENTIFIERS]
    problems.extend([
        F.when(F.col("transaction_time").isNull(), F.lit("invalid transaction_time")),
    ])
    # Local historical files have no producer emission time. Keep it null while
    # applying the same business-field and quarantine rules as the stream.
    if require_emitted_at:
        problems.append(F.when(F.col("emitted_at").isNull(), F.lit("invalid emitted_at")))
    problems.extend([
        F.when(F.col("amount").isNull() | F.isnan("amount")
               | (F.abs(F.col("amount")) == F.lit(float("inf"))),
               F.lit("invalid amount: expected a finite number")),
    ])
    return normalized.withColumn("rejection_reason", F.concat_ws("; ", *problems))


def validate_paths(source: str, output: str, quarantine: str, checkpoint: str):
    """Prevent feedback loops and checkpoints inside watched data directories."""
    def location(value, data=False):
        parsed = urlsplit(value)
        if (not value.strip() or parsed.query or parsed.fragment
                or any(char in value for char in "*?[]{}")
                or ".." in PurePosixPath(parsed.path).parts):
            raise ValueError("Paths must be nonempty roots without globs, queries or '..'")
        if data and (parsed.scheme != "s3a" or not parsed.netloc):
            raise ValueError("Source, output and quarantine must use s3a:// bucket paths")
        if parsed.scheme == "s3a":
            if not parsed.netloc:
                raise ValueError("s3a:// paths must specify a bucket")
            return ("s3a", parsed.netloc, str(PurePosixPath("/" + parsed.path.lstrip("/"))))
        if parsed.scheme not in ("", "file"):
            raise ValueError("Checkpoint must use an absolute local/file or s3a:// path")
        local = Path(parsed.path if parsed.scheme == "file" else value)
        if parsed.netloc or not local.is_absolute():
            raise ValueError("Local checkpoint must be an absolute persistent path")
        return ("file", "", local.resolve().as_posix().rstrip("/"))

    def overlaps(left, right):
        if left[:2] != right[:2]:
            return False
        a, b = left[2].rstrip("/"), right[2].rstrip("/")
        return a == b or a.startswith(b + "/") or b.startswith(a + "/")

    paths = [location(value, data=True) for value in (source, output, quarantine)]
    paths.append(location(checkpoint))
    for index, path in enumerate(paths):
        if any(overlaps(path, other) for other in paths[index + 1:]):
            raise ValueError("Source, output, quarantine and checkpoint must not overlap")
    bronze_checkpoint = location(os.getenv(
        "BRONZE_CHECKPOINT_PATH", "/opt/spark/checkpoints/bronze-transaction"))
    if any(overlaps(path, bronze_checkpoint) for path in paths):
        raise ValueError("Silver paths must not overlap the Bronze ingestion checkpoint")


FEEDBACK_SCHEMA = BRONZE_SCHEMA.replace("amount DOUBLE", "tx_fraud INT, available_at STRING")


def feedback_outputs(bronze, delay):
    rows = normalize_feedback(bronze, delay, datetime(2018, 6, 1), streaming=True)
    keys = ["run_id", "event_id"]
    good = rows.where(F.col("rejection_reason") == "")
    valid = (good.select("event_id", "event_type", "run_id", "transaction_id", "customer_id",
                         "terminal_id", "transaction_time", "tx_fraud", "available_at", "emitted_at",
                         "topic", "partition", "offset", "kafka_timestamp", "ingested_at", "event_date")
             .dropDuplicates(keys))
    invalid = rows.where(F.col("rejection_reason") != "").select("original", "rejection_reason")
    # Append-only Silver keeps the first observation. A stateful inner join
    # flags opposing labels even when they arrive in different batches.
    zero = good.where("tx_fraud = 0").select(*keys, F.col("original").alias("zero"))
    one = good.where("tx_fraud = 1").select(*keys, F.col("original").alias("one"))
    conflicts = zero.join(one, keys).dropDuplicates(keys).select(
        F.explode(F.array("zero", "one")).alias("original"),
        F.lit("conflicting labels").alias("rejection_reason"))
    return valid, invalid.unionByName(conflicts)


def start_queries(spark: SparkSession, *, source: str, output: str,
                  quarantine: str, checkpoint: str, trigger: dict, delay=None):
    validate_paths(source, output, quarantine, checkpoint)
    # Fail closed if pointed at a partition/glob or an uninitialized Bronze sink.
    # Otherwise Spark can fall back to listing orphaned, uncommitted Parquet files.
    root = spark._jvm.org.apache.hadoop.fs.Path(source)
    fs = root.getFileSystem(spark._jsc.hadoopConfiguration())
    metadata = spark._jvm.org.apache.hadoop.fs.Path(root, "_spark_metadata")
    if not fs.isDirectory(metadata):
        raise ValueError("Bronze source must be the committed Spark sink root with _spark_metadata")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.timestampType", "TIMESTAMP_LTZ")
    spark.conf.set("spark.sql.streaming.fileSource.ignoreMetadata", "false")
    bronze = (spark.readStream.schema(BRONZE_SCHEMA if delay is None else FEEDBACK_SCHEMA).format("parquet")
              .option("ignoreCorruptFiles", "false").option("ignoreMissingFiles", "false")
              .load(source))
    if delay is not None:
        valid, rejected = feedback_outputs(bronze, delay)
        names = ("silver_feedback", "silver_feedback_quarantine")
    else:
        names = ("silver_transactions", "silver_quarantine")
        normalized = normalize_transactions(bronze)
        # Producer UUID5 includes the replay run and transaction ID. State deliberately
        # has no watermark/expiry: historical replays must not be silently dropped.
        # This keeps one payload per key; it does not detect conflicting payloads.
        valid = (normalized.where(F.col("rejection_reason") == "").select(*SILVER_COLUMNS)
                 .dropDuplicates(["run_id", "event_id"]))
        rejected = normalized.where(F.col("rejection_reason") != "").select(
            "original", "rejection_reason")
    queries = []
    try:
        # Native file sinks have independent commit logs and checkpoints, allowing
        # each branch to resume safely even if the other branch fails mid-batch.
        for name, frame, destination, partitions in (
            (names[0], valid, output, ["event_date"]),
            (names[1], rejected, quarantine, []),
        ):
            writer = (frame.writeStream.format("parquet").queryName(name)
                      .outputMode("append").option("path", destination)
                      .option("checkpointLocation", checkpoint.rstrip("/") + "/" + name)
                      .trigger(**trigger))
            if partitions:
                writer = writer.partitionBy(*partitions)
            queries.append(writer.start())
        return queries
    except Exception:
        for query in queries:
            query.stop()
        raise


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", default=os.getenv(
        "BRONZE_TRANSACTION_PATH", "s3a://bronze/transaction/"))
    parser.add_argument("--output", default=os.getenv(
        "SILVER_TRANSACTION_PATH", "s3a://silver/transaction/"))
    parser.add_argument("--quarantine", default=os.getenv(
        "SILVER_QUARANTINE_PATH", "s3a://silver/quarantine/transaction/"))
    parser.add_argument("--checkpoint", default=os.getenv(
        "SILVER_CHECKPOINT_PATH", "/opt/spark/checkpoints/silver-transaction"))
    parser.add_argument("--trigger-seconds", type=float,
                        default=os.getenv("SILVER_TRIGGER_SECONDS", "5"))
    parser.add_argument("--delay-days", type=int, default=os.getenv("FEEDBACK_DELAY_DAYS", "7"))
    args = parser.parse_args(argv)
    if args.delay_days < 0:
        parser.error("Negative feedback delay")
    if not math.isfinite(args.trigger_seconds) or args.trigger_seconds <= 0:
        parser.error("--trigger-seconds must be finite and positive")
    try:
        validate_paths(args.source, args.output, args.quarantine, args.checkpoint)
    except ValueError as error:
        parser.error(str(error))
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = (SparkSession.builder.appName("fraud-bronze-to-silver")
             .config("spark.cores.max", "1")
             .config("spark.executor.cores", "1")
             .config("spark.executor.memory", "1g")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    queries = []
    try:
        LOGGER.info("Reading %s -> %s; quarantine=%s; checkpoint=%s; UTC; "
                    "deduplication state retains all run/event keys without expiry",
                    args.source, args.output, args.quarantine, args.checkpoint)
        queries = start_queries(spark, source=args.source, output=args.output,
                                quarantine=args.quarantine, checkpoint=args.checkpoint,
                                trigger={"processingTime": f"{args.trigger_seconds} seconds"})
        queries.extend(start_queries(
            spark, source="s3a://bronze/feedback/", output="s3a://silver/feedback/",
            quarantine="s3a://silver/quarantine/feedback/", checkpoint="/opt/spark/checkpoints/silver-feedback",
            trigger={"processingTime": f"{args.trigger_seconds} seconds"}, delay=args.delay_days))
        spark.streams.awaitAnyTermination()
    except Exception:
        LOGGER.exception("Silver processing stopped; checkpoints retained at %s", args.checkpoint)
        raise
    finally:
        for query in queries:
            query.stop()
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
