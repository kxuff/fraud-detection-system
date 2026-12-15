"""Delayed FDH labels, committed by UTC availability day."""

from datetime import datetime, timedelta
import hashlib
import logging
from uuid import NAMESPACE_URL, uuid5

from pyspark.sql import functions as F
from fraud_detection.streaming.feedback import IDS, normalize_feedback

from fraud_detection.batch.ingest_history import SILVER_PREFIX, VERSION, parquet_bytes, read_day

LOGGER = logging.getLogger(__name__)
PREFIX = "historical/feedback"
# Hidden from Spark partition discovery, separate from streaming quarantine.
QUARANTINE = f"{PREFIX}/_quarantine"
SCHEMA = """
    event_id STRING, event_type STRING, transaction_id BIGINT, customer_id BIGINT,
    terminal_id BIGINT, transaction_time TIMESTAMP, tx_fraud INT,
    available_at TIMESTAMP, ingested_at TIMESTAMP
"""


def eligible_rows(frame, delay, cutoff):
    rows = frame.rename(columns=str.lower).rename(columns={"tx_datetime": "transaction_time"})
    rows["available_at"] = rows.transaction_time + timedelta(days=delay)
    return rows.loc[rows.available_at < cutoff].copy()


def bronze_bytes(spark, rows, ingested_at):
    # Parse without rounding fractional IDs or labels into valid integers.
    # Nulls and out-of-range labels go through Silver rejection handling.
    for name in (*IDS, "tx_fraud"):
        dtype, limit = ("Int32", 2**31) if name == "tx_fraud" else ("Int64", 2**63)
        values = rows[name].astype("string").str.replace(r"^([0-9]+)\.0+$", r"\1", regex=True)
        valid = values.map(lambda v: isinstance(v, str) and v.isascii() and v.isdigit()
                           and len(v) <= 19 and int(v) < limit)
        rows[name] = values.where(valid).astype(dtype)
    rows["event_type"] = "feedback"
    rows["event_id"] = rows.transaction_id.map(
        lambda value: str(uuid5(NAMESPACE_URL, f"{VERSION}:feedback:{value}")))
    rows["ingested_at"] = datetime.fromisoformat(ingested_at)
    columns = [field.split()[0] for field in SCHEMA.split(",")]
    return parquet_bytes(spark.createDataFrame(rows[columns], SCHEMA))


def key(day):
    return f"{PREFIX}/event_date={day}/part-00000.parquet"


def committed(store, layer, plan):
    day = plan["day"]
    manifest = store.get_json(layer, f"{PREFIX}/_commits/{day}.json")
    if not manifest or manifest["fingerprint"] != plan["fingerprint"]:
        raise ValueError(f"Missing or incompatible {layer} feedback commit for {day}")
    for bucket, path in manifest["objects"]:
        store.verify(bucket, path, plan["fingerprint"])
    return manifest["counts"]


def read_partitions(spark, layer, plans):
    root = f"s3a://{layer}/{PREFIX}"
    paths = [f"s3a://{layer}/{key(plan['day'])}" for plan in plans]
    return spark.read.option("basePath", root).parquet(*paths)


def validate_links(spark, rows):
    transactions = spark.read.parquet(f"s3a://silver/{SILVER_PREFIX}/")
    fields = [*IDS, "transaction_time"]
    if rows.join(transactions.select(*fields), fields, "left_anti").take(1):
        raise ValueError("Feedback has no matching historical Silver transaction")


def run(spark, store, sources, args):
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    spark.conf.set("spark.sql.execution.arrow.pyspark.fallback.enabled", "false")
    delay, cutoff = args.delay_days, args.cutoff
    plans = []
    eligible = pending = 0
    for day, path in sources:
        frame, digest = read_day(path, day, feedback=True)
        rows = eligible_rows(frame, delay, cutoff)
        pending += len(frame) - len(rows)
        if rows.empty:
            continue
        if args.stage == "feedback_bronze" and eligible == 0:
            # A different delay would publish the same event IDs in other partitions.
            store.create("bronze", f"{PREFIX}/_plans/delay.json", str(delay).encode(),
                         f"{VERSION}:feedback-delay:{delay}")
        eligible += len(rows)
        partition = (day + timedelta(days=delay)).isoformat()
        # Freeze the effective portion of this day, allowing later full days to be added.
        bound = min(cutoff, datetime.fromisoformat(partition) + timedelta(days=1))
        fingerprint = hashlib.sha256(f"{digest}:{delay}:{bound}".encode()).hexdigest()
        if args.stage == "feedback_bronze":
            plan = store.plan(partition, fingerprint, path.name, prefix=PREFIX)
            store.publish(plan, [
                ("bronze", PREFIX, lambda: bronze_bytes(spark, rows, plan["ingested_at"])),
            ], layer="bronze", prefix=PREFIX)
        else:
            plan = store.get_json("bronze", f"{PREFIX}/_plans/{partition}.json")
            if not plan or plan["source_sha256"] != fingerprint or plan["version"] != VERSION:
                raise ValueError(f"Missing or incompatible feedback plan for {partition}")
            committed(store, "bronze", plan)
            plans.append(plan)
    LOGGER.info("Feedback eligible=%d pending=%d cutoff=%s UTC", eligible, pending, cutoff)
    if not eligible:
        LOGGER.info("No eligible feedback: legitimate=0 fraudulent=0 duplicates=0 invalid=0")
        return
    if not plans:
        return

    bronze = read_partitions(spark, "bronze", plans)
    normalized = normalize_feedback(bronze, delay, cutoff).persist()
    valid = normalized.where("rejection_reason = '' AND NOT duplicate").drop(
        "original", "duplicate", "rejection_reason")
    rejects = normalized.where("rejection_reason != ''")
    try:
        stats = normalized.agg(
            F.count("*").alias("total"),
            F.count_if("duplicate").alias("duplicates"),
            F.count_if(F.col("rejection_reason") != "").alias("invalid"),
            F.count_if(F.col("rejection_reason").contains("conflicting labels")).alias("conflicts"),
            F.count_if(F.col("available_at").isNull() | (F.col("available_at") >=
                       F.lit(cutoff.isoformat()).cast("timestamp"))).alias("leaks"),
        ).first()
        LOGGER.info("Bronze feedback %s", stats.asDict())
        if stats.total != eligible or stats.leaks:
            raise ValueError("Bronze feedback count or cutoff mismatch")
        validate_links(spark, valid)
        if args.stage == "feedback_silver":
            for plan in plans:
                day = plan["day"]
                match = F.col("event_date") == day
                count = committed(store, "bronze", plan)[f"bronze/{PREFIX}"]
                store.publish(plan, [
                    ("silver", PREFIX, lambda: parquet_bytes(valid.where(match).drop("event_date"))),
                    ("silver", QUARANTINE, lambda: parquet_bytes(
                        rejects.where(match).select("original", "rejection_reason"))),
                ], prefix=PREFIX, quarantine=QUARANTINE, prerequisites=[("bronze", key(day), count)])
            return

        invalid = sum(committed(store, "silver", plan)[f"silver/{QUARANTINE}"] for plan in plans)
        silver = read_partitions(spark, "silver", plans).select(*valid.columns)
        summary = silver.agg(
            F.count("*").alias("total"), F.countDistinct("event_id").alias("unique_ids"),
            F.count_if(F.col("tx_fraud") == 0).alias("legitimate"),
            F.count_if(F.col("tx_fraud") == 1).alias("fraudulent"),
            F.min("transaction_time"), F.max("transaction_time"),
            F.min("available_at"), F.max("available_at"),
        ).first()
        LOGGER.info("Silver feedback %s", summary.asDict())
        if (invalid != stats.invalid or summary.total != summary.unique_ids
                or summary.total != valid.count() or silver.exceptAll(valid).take(1)):
            raise ValueError("Silver feedback differs from validated Bronze rows")
    finally:
        normalized.unpersist()
