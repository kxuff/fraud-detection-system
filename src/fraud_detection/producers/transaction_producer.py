"""Replay one FDH daily pickle as label-free Kafka transaction events."""

import argparse
from datetime import date, datetime, timezone
import json
import logging
import math
import os
from pathlib import Path
import time
from uuid import NAMESPACE_URL, uuid4, uuid5

import pandas as pd
from dotenv import load_dotenv


LOGGER = logging.getLogger(__name__)
SOURCE_COLUMNS = (
    "TRANSACTION_ID", "TX_DATETIME", "CUSTOMER_ID", "TERMINAL_ID", "TX_AMOUNT",
)


def load_transactions(dataset_path: Path, replay_date: date, limit: int | None = None):
    """Read the requested day and sort before applying the optional record limit."""
    source = dataset_path / f"{replay_date.isoformat()}.pkl"
    if not source.is_file():
        raise FileNotFoundError(f"FDH daily pickle not found: {source}")
    frame = pd.read_pickle(source)
    if not isinstance(frame, pd.DataFrame):
        raise ValueError(f"Expected a pandas DataFrame in {source}")
    LOGGER.info("Dataset %s: rows=%d, schema=%s", source, len(frame),
                {name: str(dtype) for name, dtype in frame.dtypes.items()})
    missing = set(SOURCE_COLUMNS) - set(frame.columns)
    if missing:
        raise ValueError(f"Missing FDH columns in {source}: {sorted(missing)}")
    frame = frame.loc[:, list(SOURCE_COLUMNS)].copy()
    frame["TX_DATETIME"] = pd.to_datetime(frame["TX_DATETIME"], errors="raise")
    if frame["TX_DATETIME"].isna().any():
        raise ValueError(f"Null TX_DATETIME in {source}")
    frame = frame.loc[frame["TX_DATETIME"].dt.date == replay_date].copy()
    if frame.empty:
        raise ValueError(f"No transactions for {replay_date} in {source}")
    for name in ("TRANSACTION_ID", "CUSTOMER_ID", "TERMINAL_ID"):
        values = pd.to_numeric(frame[name], errors="raise")
        if (values.isna() | (values < 0) | (values >= 2**63) | (values % 1 != 0)).any():
            raise ValueError(f"{name} must contain nonnegative int64 identifiers")
        frame[name] = values.astype("int64")
    frame["TX_AMOUNT"] = pd.to_numeric(frame["TX_AMOUNT"], errors="raise")
    if not frame["TX_AMOUNT"].map(lambda value: math.isfinite(value) and value >= 0).all():
        raise ValueError("TX_AMOUNT must contain finite, nonnegative amounts")
    frame = frame.sort_values(["TX_DATETIME", "TRANSACTION_ID"], kind="stable")
    return frame if limit is None else frame.head(limit)


def transaction_event(row, run_id: str) -> dict:
    transaction_id = int(row.TRANSACTION_ID)
    return {
        "event_id": str(uuid5(NAMESPACE_URL, f"{run_id}:transaction:{transaction_id}")),
        "event_type": "transaction",
        "run_id": run_id,
        "transaction_id": transaction_id,
        "customer_id": int(row.CUSTOMER_ID),
        "terminal_id": int(row.TERMINAL_ID),
        # FDH timestamps are naive; retain their original wall time without shifting it.
        "transaction_time": row.TX_DATETIME.isoformat(),
        "amount": float(row.TX_AMOUNT),
        "emitted_at": datetime.now(timezone.utc).isoformat(),
    }


def publish_transactions(frame, *, bootstrap_servers: str, topic: str,
                         run_id: str, rate: float) -> int:
    from confluent_kafka import Producer

    producer = Producer({
        "bootstrap.servers": bootstrap_servers,
        "client.id": f"fdh-transactions-{run_id}",
        "enable.idempotence": True,
        "acks": "all",
        "allow.auto.create.topics": False,
        "delivery.timeout.ms": 30000,
        "request.timeout.ms": 10000,
    })
    acknowledged = 0
    failures = 0

    def delivered(error, message):
        nonlocal acknowledged, failures
        if error is not None:
            failures += 1
            LOGGER.error("Delivery failed: topic=%s key=%r error=%s",
                         message.topic(), message.key(), error)
        else:
            acknowledged += 1
            LOGGER.debug("Acknowledged %s[%s] offset=%s", message.topic(),
                         message.partition(), message.offset())

    next_send = time.monotonic()
    remaining = 0
    try:
        for row in frame.itertuples(index=False):
            while time.monotonic() < next_send and not failures:
                producer.poll(min(0.1, max(0, next_send - time.monotonic())))
            if failures:
                raise RuntimeError("Kafka delivery failed; stopping replay")
            event = transaction_event(row, run_id)
            payload = json.dumps(event, allow_nan=False, separators=(",", ":")).encode("utf-8")
            deadline = time.monotonic() + 30
            while True:
                try:
                    producer.produce(topic, key=str(event["terminal_id"]).encode("utf-8"),
                                     value=payload, on_delivery=delivered)
                    break
                except BufferError:
                    producer.poll(0.1)
                    if failures or time.monotonic() >= deadline:
                        raise RuntimeError("Kafka delivery queue remained full or delivery failed")
            producer.poll(0)
            next_send = max(next_send, time.monotonic()) + (1 / rate if rate else 0)
    finally:
        # Also drain queued events after an error or Ctrl+C.
        remaining = producer.flush(35)
        LOGGER.info("run_id=%s acknowledged=%d failed=%d undelivered=%d",
                    run_id, acknowledged, failures, remaining)
        if remaining:
            LOGGER.error("Kafka flush timed out with %d undelivered events", remaining)
    if failures or remaining:
        raise RuntimeError(f"Kafka delivery incomplete: failed={failures}, undelivered={remaining}")
    return acknowledged


def main(argv=None) -> int:
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset-path", type=Path, default=os.getenv(
        "FDH_DATASET_PATH", "data/raw/simulated-data-raw"))
    parser.add_argument("--date", type=date.fromisoformat,
                        default=os.getenv("FDH_REPLAY_DATE", "2018-06-01"))
    parser.add_argument("--rate", type=float, default=os.getenv("FDH_PUBLISH_RATE", "100"),
                        help="Maximum records per second; 0 publishes without throttling")
    parser.add_argument("--limit", type=int, default=os.getenv("FDH_RECORD_LIMIT") or None)
    parser.add_argument("--run-id", default=os.getenv("FDH_RUN_ID") or str(uuid4()))
    parser.add_argument("--bootstrap-servers", default=os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_EVENTS_TOPIC", "fraud.events"))
    args = parser.parse_args(argv)
    if not math.isfinite(args.rate) or args.rate < 0:
        parser.error("--rate must be finite and nonnegative")
    if args.limit is not None and args.limit < 0:
        parser.error("--limit must be nonnegative")
    if not all(value.strip() for value in (args.run_id, args.topic, args.bootstrap_servers)):
        parser.error("run ID, topic, and bootstrap servers cannot be empty")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        frame = load_transactions(args.dataset_path, args.date, args.limit)
        LOGGER.info("Publishing %d transactions to %s; run_id=%s", len(frame), args.topic, args.run_id)
        publish_transactions(frame, bootstrap_servers=args.bootstrap_servers, topic=args.topic,
                             run_id=args.run_id, rate=args.rate)
    except KeyboardInterrupt:
        LOGGER.warning("Replay interrupted")
        return 130
    except Exception:
        LOGGER.exception("Transaction replay failed")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
