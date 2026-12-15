"""Append Kafka transaction and feedback events and source metadata to MinIO Bronze."""

import argparse
import logging
import math
import os
from pathlib import Path
from urllib.parse import urlsplit

from pyspark.sql import DataFrame, SparkSession, functions as F


LOGGER = logging.getLogger(__name__)
EVENT_SCHEMA = """
    event_id STRING, event_type STRING, run_id STRING,
    transaction_id BIGINT, customer_id BIGINT, terminal_id BIGINT,
    transaction_time STRING, amount DOUBLE, emitted_at STRING,
    _corrupt_record STRING
"""


FEEDBACK_SCHEMA = EVENT_SCHEMA.replace("amount DOUBLE", "tx_fraud INT, available_at STRING")


def bronze_transactions(kafka: DataFrame) -> DataFrame:
    return route(kafka, "transaction")


def bronze_feedback(kafka: DataFrame) -> DataFrame:
    return route(kafka, "feedback")


def route(kafka, kind):
    schema = EVENT_SCHEMA if kind == "transaction" else FEEDBACK_SCHEMA
    parsed = kafka.select(
        F.col("value").alias("kafka_value"),
        F.col("value").cast("string").alias("raw_payload"),
        F.col("key").alias("kafka_key"),
        "topic", "partition", "offset",
        F.col("timestamp").alias("kafka_timestamp"),
    ).withColumn("event", F.from_json("raw_payload", schema, {
        "mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record",
    })).withColumn("transaction_timestamp", F.try_to_timestamp("event.transaction_time"))

    envelope_error = (
        F.when(F.col("raw_payload").isNull(), F.lit("null Kafka value"))
        .when(F.col("event").isNull() | F.col("event._corrupt_record").isNotNull(),
              F.lit("invalid JSON or incompatible event field types"))
        .when(F.col("event.event_type").isNull() | ~F.col("event.event_type").isin("transaction", "feedback"),
              F.lit("missing or unknown event_type"))
    )
    problems = []
    for name in ("event_id", "run_id"):
        problems.append(F.when(
            F.col(f"event.{name}").isNull() | (F.trim(f"event.{name}") == ""),
            F.lit(f"missing {name}")))
    for name in ("transaction_id", "customer_id", "terminal_id"):
        problems.append(F.when(
            F.col(f"event.{name}").isNull() | (F.col(f"event.{name}") < 0),
            F.lit(f"invalid {name}")))
    problems.extend([
        F.when(F.col("transaction_timestamp").isNull(), F.lit("invalid transaction_time")),
        F.when(F.try_to_timestamp("event.emitted_at").isNull(), F.lit("invalid emitted_at")),
        F.when(F.col("event.amount").isNull() | F.isnan("event.amount")
               | (F.abs(F.col("event.amount")) == F.lit(float("inf")))
               | (F.col("event.amount") < 0), F.lit("invalid amount")),
    ])
    transaction_error = F.concat_ws("; ", *problems)
    reason = envelope_error if kind == "feedback" else F.coalesce(envelope_error, transaction_error)
    failure = F.raise_error(F.concat(
        F.lit("Malformed fraud event at "), F.col("topic"), F.lit("["),
        F.col("partition").cast("string"), F.lit("] offset="),
        F.col("offset").cast("string"), F.lit(": "), reason,
    )).cast("boolean")
    # Keep validation and routing in one CASE expression so invalid records cannot
    # disappear through a separate event_type filter. A failure stops the batch;
    # Spark does not advance its checkpoint past the malformed event.
    if kind == "feedback":
        # Route business errors to Silver, including missing or invalid availability.
        return parsed.where(F.when(envelope_error.isNotNull(), failure)
                            .otherwise(F.col("event.event_type") == "feedback")).select(
            "event.event_id", "event.event_type", "event.run_id", "event.transaction_id",
            "event.customer_id", "event.terminal_id", "event.transaction_time", "event.tx_fraud",
            "event.available_at", "event.emitted_at", "raw_payload", "kafka_value", "kafka_key",
            "topic", "partition", "offset", "kafka_timestamp", F.current_timestamp().alias("ingested_at"),
            F.to_date(F.try_to_timestamp("event.available_at")).alias("event_date"))
    accepted = (F.when(envelope_error.isNotNull(), failure)
                .when(F.col("event.event_type") != "transaction", F.lit(False))
                .when(transaction_error != "", failure)
                .otherwise(F.lit(True)))
    return parsed.where(accepted).select(
        "event.event_id", "event.event_type", "event.run_id",
        "event.transaction_id", "event.customer_id", "event.terminal_id",
        "event.transaction_time", "event.amount", "event.emitted_at",
        "raw_payload", "kafka_value", "kafka_key", "topic", "partition", "offset",
        "kafka_timestamp", F.current_timestamp().alias("ingested_at"),
        F.to_date("transaction_timestamp").alias("event_date"),
    )


def validate_paths(output: str, checkpoint: str):
    data = urlsplit(output.rstrip("/"))
    state = urlsplit(checkpoint.rstrip("/"))
    if data.scheme != "s3a" or not data.netloc:
        raise ValueError("Bronze output must be an s3a:// bucket path")
    if state.scheme not in ("", "file", "s3a"):
        raise ValueError("Checkpoint must be a persistent local/file or s3a:// path")
    if state.scheme == "" and not Path(checkpoint).is_absolute():
        raise ValueError("Local checkpoint must be an absolute persistent path")
    if data.scheme == state.scheme and data.netloc == state.netloc:
        data_prefix = data.path.rstrip("/")
        state_prefix = state.path.rstrip("/")
        if (state_prefix == data_prefix or state_prefix.startswith(data_prefix + "/")
                or data_prefix.startswith(state_prefix + "/")):
            raise ValueError("Checkpoint and output prefixes must not overlap")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default=os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", "broker:29092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_EVENTS_TOPIC", "fraud.events"))
    parser.add_argument("--output", default=os.getenv("BRONZE_TRANSACTION_PATH", "s3a://bronze/transaction/"))
    parser.add_argument("--checkpoint", default=os.getenv(
        "BRONZE_CHECKPOINT_PATH", "/opt/spark/checkpoints/bronze-transaction"))
    parser.add_argument("--trigger-seconds", type=float,
                        default=os.getenv("BRONZE_TRIGGER_SECONDS", "5"))
    parser.add_argument("--starting-offsets", choices=("earliest", "latest"),
                        default=os.getenv("KAFKA_STARTING_OFFSETS", "earliest"),
                        help="Applies only to a new checkpoint; restarts resume saved offsets")
    parser.add_argument("--feedback-output", default="s3a://bronze/feedback/")
    parser.add_argument("--feedback-checkpoint", default="/opt/spark/checkpoints/bronze-feedback")
    args = parser.parse_args(argv)
    if not math.isfinite(args.trigger_seconds) or args.trigger_seconds <= 0:
        parser.error("--trigger-seconds must be finite and positive")
    if not args.bootstrap_servers.strip() or not args.topic.strip():
        parser.error("bootstrap servers and topic cannot be empty")
    try:
        validate_paths(args.output, args.checkpoint)
        validate_paths(args.feedback_output, args.feedback_checkpoint)
        for a, b in ((args.output, args.feedback_output), (args.checkpoint, args.feedback_checkpoint)):
            a, b = a.rstrip("/") + "/", b.rstrip("/") + "/"
            if a.startswith(b) or b.startswith(a):
                raise ValueError("Transaction and feedback paths must be separate")
    except ValueError as error:
        parser.error(str(error))
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = (SparkSession.builder.appName("fraud-kafka-to-bronze")
             .config("spark.cores.max", "1")
             .config("spark.executor.cores", "1")
             .config("spark.executor.memory", "1g")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        for name, transform, output, checkpoint, offsets in (
            ("bronze_transactions", bronze_transactions, args.output, args.checkpoint, args.starting_offsets),
            ("bronze_feedback", bronze_feedback, args.feedback_output, args.feedback_checkpoint, "earliest"),
        ):
            source = (spark.readStream.format("kafka")
                      .option("kafka.bootstrap.servers", args.bootstrap_servers)
                      .option("subscribe", args.topic)
                      .option("kafka.allow.auto.create.topics", "false")
                      .option("startingOffsets", offsets)
                      .option("failOnDataLoss", "true").load())
            LOGGER.info("%s -> %s checkpoint=%s initial offsets=%s", args.topic, output, checkpoint, offsets)
            (transform(source).writeStream.format("parquet").queryName(name).outputMode("append")
             .partitionBy("event_date").option("path", output).option("checkpointLocation", checkpoint)
             .trigger(processingTime=f"{args.trigger_seconds} seconds").start())
        spark.streams.awaitAnyTermination()
    except Exception:
        LOGGER.exception("Bronze ingestion stopped; checkpoint retained at %s", args.checkpoint)
        raise
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
