"""Delayed labels for the shared transaction replay loop."""

from datetime import datetime, timedelta, timezone
from uuid import NAMESPACE_URL, uuid5

from fraud_detection.batch.ingest_history import read_day


def feedback_rows(root, day, delay):
    source_day = day - timedelta(days=delay)
    frame, _ = read_day(root / f"{source_day}.pkl", source_day, feedback=True)
    for name in ("TRANSACTION_ID", "CUSTOMER_ID", "TERMINAL_ID", "TX_FRAUD"):
        values = frame[name].astype("int64")
        if (values < 0).any() or not (values == frame[name]).all():
            raise ValueError(f"Invalid {name} on {source_day}")
        frame[name] = values
    if not frame.TX_FRAUD.isin([0, 1]).all():
        raise ValueError(f"Invalid feedback label on {source_day}")
    for row in frame.sort_values(["TX_DATETIME", "TRANSACTION_ID"]).itertuples(index=False):
        available = row.TX_DATETIME + timedelta(days=delay)
        if available >= datetime(2018, 6, 1):
            yield available, "feedback", row


def feedback_event(row, run_id, available):
    return {
        "event_id": str(uuid5(NAMESPACE_URL, f"{run_id}:feedback:{int(row.TRANSACTION_ID)}")),
        "event_type": "feedback", "run_id": run_id,
        "transaction_id": int(row.TRANSACTION_ID), "customer_id": int(row.CUSTOMER_ID),
        "terminal_id": int(row.TERMINAL_ID), "transaction_time": row.TX_DATETIME.isoformat(),
        "tx_fraud": int(row.TX_FRAUD), "available_at": available.isoformat(),
        "emitted_at": datetime.now(timezone.utc).isoformat(),
    }
