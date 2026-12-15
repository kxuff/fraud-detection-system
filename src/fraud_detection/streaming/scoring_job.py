"""List, backfill or verify committed B11 Gold partitions, one FDH day at a time."""

import argparse
from collections import Counter
from contextlib import closing, nullcontext
from datetime import date, timedelta
from io import BytesIO
import logging
import os
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from fraud_detection.evaluation.evaluate_predictions import verify
from fraud_detection.features import GOLD_FIELDS
from fraud_detection.models.inference import Inference
from fraud_detection.storage.prediction_writer import (
    SCHEMA, PredictionWriter, minio, model_token, predictions_prefix,
)
from fraud_detection.streaming.gold_job import FEATURE_CHUNK, locked_run, run_token


def parts(client, prefix, day, token="", columns=None):
    directory = f"{prefix}/event_date={day}/part-{token}"
    for page in client.get_paginator("list_objects_v2").paginate(Bucket="gold", Prefix=directory):
        for item in page.get("Contents", []):
            key = item["Key"]
            if key.endswith(".parquet"):
                with closing(client.get_object(Bucket="gold", Key=key)["Body"]) as body:
                    file = pq.ParquetFile(BytesIO(body.read()))
                if columns and set(columns).difference(file.schema_arrow.names):
                    raise ValueError(f"Missing fields in {key}: {set(columns)-set(file.schema_arrow.names)}")
                yield file.read(columns=columns).to_pandas()


def list_runs(client, day):
    counts = Counter()
    for frame in parts(client, "features", day, columns=["run_id", "feature_version"]):
        counts.update(frame.itertuples(index=False, name=None))
    if not counts:
        print(f"date={day} features=0")
    for (run, version), count in sorted(counts.items()):
        print(f"date={day} run_id={run} feature_version={version} features={count}")


def read_predictions(client, token, day, model):
    output = list(parts(client, predictions_prefix(), day, token + model_token(model) + "-"))
    return pd.concat(output, ignore_index=True) if output else pd.DataFrame(columns=SCHEMA.names)


def process_day(client, args, day, inference, writer):
    token = run_token(args.run_id) + "-"
    columns = list(GOLD_FIELDS + inference.model.features)
    frames = list(parts(client, "features", day, token, columns))
    if not frames or not any(map(len, frames)):
        raise ValueError(f"No Gold features for run_id={args.run_id} date={day}")
    frame = pd.concat(frames, ignore_index=True)
    inference.validate(frame, args.run_id, day)
    ids = sorted(set(map(int, frame.transaction_id)))
    duplicates = len(frame) - len(ids)
    # ReplayState only releases a contiguous prefix of the FDH transaction IDs.
    gaps = ids[-1] - ids[0] + 1 - len(ids)
    expected = args.expected_transactions
    missing = max(gaps, (expected or 0) - len(ids))
    print(f"date={day} run_id={args.run_id} features={len(frame)} unique={len(ids)} "
          f"duplicate_features={duplicates} invalid=0 missing_features={missing} "
          f"expected={expected if expected else 'unknown (internal gaps only)'}", flush=True)
    if duplicates or missing or (expected and expected != len(ids)):
        raise ValueError("Incomplete or duplicate Gold features; refusing to publish")
    if writer:
        writer.publish(day)
        existing = read_predictions(client, token, day, inference.model)
        writer.reconcile(frame, existing)
        written = 0
        for start in range(0, len(frame), FEATURE_CHUNK):
            written += writer.write(frame.iloc[start:start + FEATURE_CHUNK], day, "backfill")
        if len(existing) + written != len(frame):
            raise ValueError("Prediction index disagrees with MinIO; check for lost files or cross-day IDs")
        print(f"date={day} written={written} skipped={len(frame)-written}", flush=True)
    if args.verify or args.verify_only:
        predictions = read_predictions(client, token, day, inference.model)
        if not verify(frame, predictions, inference):
            raise ValueError(f"Inference verification failed for {day}")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--list-runs", action="store_true")
    action.add_argument("--run-id")
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    parser.add_argument("--end-date", type=date.fromisoformat, help="Inclusive")
    parser.add_argument("--expected-transactions", type=int, help="Require a complete single date")
    checks = parser.add_mutually_exclusive_group()
    checks.add_argument("--verify", action="store_true", help="Compare after backfill")
    checks.add_argument("--verify-only", action="store_true", help="Read only")
    args = parser.parse_args(argv)
    end = args.end_date or args.date
    if end < args.date or (args.run_id is not None and not args.run_id.strip()):
        parser.error("Invalid date range or run_id")
    if args.expected_transactions is not None and (end != args.date or args.expected_transactions <= 0):
        parser.error("--expected-transactions requires a positive count and a single day")
    if args.list_runs and (args.verify or args.verify_only or args.expected_transactions):
        parser.error("Select --run-id for verification or backfill")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    client = minio()
    days = (args.date + timedelta(days=i) for i in range((end - args.date).days + 1))
    if args.list_runs:
        for day in days:
            list_runs(client, day)
        return 0
    inference = Inference(Path(os.getenv("FRAUD_MODEL_DIR", "/opt/artifacts/models")) / "metadata.json")
    with locked_run(args.run_id) as root:
        context = nullcontext() if args.verify_only else closing(PredictionWriter(
            root, args.run_id, inference, client))
        with context as writer:
            for day in days:
                process_day(client, args, day, inference, writer)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
