"""Replay FDH transactions with optional delayed feedback."""

import argparse
from datetime import date, datetime, timedelta, timezone
from heapq import merge
from collections import Counter
import json
import logging
import math
import os
from pathlib import Path
import sys
import time
from uuid import NAMESPACE_URL, uuid4, uuid5

import pandas as pd
from dotenv import load_dotenv

# Keep direct script invocation working in a checkout without an editable install.
if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from fraud_detection.producers.feedback_producer import feedback_rows, feedback_event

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


def replay_rows(args, start, end):
    day = start.date()
    remaining = args.limit
    while day < end.date():
        frame = load_transactions(args.dataset_path, day, remaining)
        tx = ((r.TX_DATETIME, "transaction", r) for r in frame.itertuples(index=False))
        labels = feedback_rows(args.dataset_path, day, args.delay_days) if args.with_feedback else ()
        # Stable merge gives transactions priority on ties, then feedback, each sorted by ID.
        yield from merge(tx, labels, key=lambda item: item[0])
        if remaining is not None:
            remaining -= len(frame)
            if not remaining:
                return
        day += timedelta(days=1)


def publish_transactions(frame, *, bootstrap_servers, topic, run_id, rate):
    rows = ((r.TX_DATETIME, "transaction", r) for r in frame.itertuples(index=False))
    return publish(rows, bootstrap_servers, topic, run_id, rate, "fixed_rate", 450, None, None)


def publish(rows, bootstrap_servers, topic, run_id, rate, mode, speed, start, end):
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
    queued, delivered = Counter(), Counter()
    failures = 0
    origin = next_send = time.monotonic()
    next_log = origin + 10
    simulated = start
    lag = peak = 0.0

    def report(final=False):
        nonlocal next_log
        now = time.monotonic()
        elapsed = max(now - origin, 1e-9)
        current = min(end, start + timedelta(seconds=elapsed * speed)) if mode == "event_time" else simulated
        LOGGER.info("%s mode=%s speed=%s rate=%s run_id=%s interval=[%s,%s) simulated_time=%s "
                    "queued_tx=%d queued_feedback=%d delivered_tx=%d delivered_feedback=%d "
                    "tx/s=%.2f feedback/s=%.2f lag_s=%.4f peak_lag_s=%.4f errors=%d",
                    "summary" if final else "progress", mode, speed if mode == "event_time" else "-",
                    rate if mode == "fixed_rate" else "-", run_id, start, end, current,
                    queued["transaction"], queued["feedback"], delivered["transaction"], delivered["feedback"],
                    delivered["transaction"]/elapsed, delivered["feedback"]/elapsed, lag, peak, failures)
        next_log = now + 10

    def acknowledge(kind, error, message):
        nonlocal failures
        if error is not None:
            failures += 1
            LOGGER.error("Delivery failed: topic=%s key=%r error=%s", message.topic(), message.key(), error)
        else:
            delivered[kind] += 1

    remaining = 0
    try:
        for timestamp, kind, row in rows:
            target = (origin + (timestamp - start).total_seconds() / speed
                      if mode == "event_time" else next_send)
            while not failures:
                now = time.monotonic()
                if now >= next_log:
                    report()
                if now >= target:
                    break
                time.sleep(min(0.1, target - now))
                producer.poll(0)
            if failures:
                raise RuntimeError("Kafka delivery failed; stopping replay")
            simulated = timestamp
            event = (transaction_event(row, run_id) if kind == "transaction"
                     else feedback_event(row, run_id, timestamp))
            payload = json.dumps(event, allow_nan=False, separators=(",", ":")).encode("utf-8")
            deadline = time.monotonic() + 30
            while True:
                try:
                    producer.produce(topic, key=str(event["terminal_id"]).encode("utf-8"),
                                     value=payload, on_delivery=lambda e, m, k=kind: acknowledge(k, e, m))
                    break
                except BufferError:
                    producer.poll(0.1)
                    if failures or time.monotonic() >= deadline:
                        raise RuntimeError("Kafka delivery queue remained full or delivery failed")
                    event["emitted_at"] = datetime.now(timezone.utc).isoformat()
                    payload = json.dumps(event, allow_nan=False, separators=(",", ":")).encode("utf-8")
            producer.poll(0)
            queued[kind] += 1
            lag = max(0.0, time.monotonic() - target)
            peak = max(peak, lag)
            if mode == "fixed_rate" and kind == "transaction":
                next_send = time.monotonic() + (1 / rate if rate else 0)
    finally:
        remaining = producer.flush(35)
        report(final=True)
    if failures or remaining:
        raise RuntimeError(f"Kafka delivery incomplete: failed={failures}, undelivered={remaining}")
    return delivered["transaction"]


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
    parser.add_argument("--end-date", type=date.fromisoformat, default=os.getenv("FDH_REPLAY_END_DATE") or None)
    parser.add_argument("--mode", choices=("fixed_rate", "event_time"), default=os.getenv("REPLAY_MODE", "fixed_rate"))
    parser.add_argument("--speed-factor", type=float, default=os.getenv("REPLAY_SPEED_FACTOR", "450"))
    parser.add_argument("--delay-days", type=int, default=os.getenv("FEEDBACK_DELAY_DAYS", "7"))
    parser.add_argument("--with-feedback", action="store_true")
    args = parser.parse_args(argv)
    start = datetime.combine(args.date, datetime.min.time())
    end = datetime.combine(args.end_date or args.date, datetime.min.time()) + timedelta(days=1)
    if args.mode not in ("fixed_rate", "event_time") or end <= start or args.delay_days < 0:
        parser.error("Invalid replay mode, date range or delay")
    if not math.isfinite(args.speed_factor) or args.speed_factor <= 0:
        parser.error("--speed-factor must be finite and positive")
    if args.with_feedback and (args.limit is not None or "transformed" in args.dataset_path.resolve().name):
        parser.error("Coordinated replay requires full raw FDH days without --limit")
    if not math.isfinite(args.rate) or args.rate < 0:
        parser.error("--rate must be finite and nonnegative")
    if args.limit is not None and args.limit < 0:
        parser.error("--limit must be nonnegative")
    if not all(value.strip() for value in (args.run_id, args.topic, args.bootstrap_servers)):
        parser.error("run ID, topic, and bootstrap servers cannot be empty")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        LOGGER.info("Starting %s run_id=%s topic=%s interval=[%s,%s)", args.mode, args.run_id, args.topic, start, end)
        publish(replay_rows(args, start, end), args.bootstrap_servers, args.topic, args.run_id,
                args.rate, args.mode, args.speed_factor, start, end)
    except KeyboardInterrupt:
        LOGGER.warning("Replay interrupted")
        return 130
    except Exception:
        LOGGER.exception("Transaction replay failed")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
