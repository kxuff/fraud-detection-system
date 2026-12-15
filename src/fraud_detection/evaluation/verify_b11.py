"""Compare the complete June 1 replay to trusted FDH transformed pickles and notebook."""

import argparse
from datetime import date, timedelta
import io
import os
from pathlib import Path

from dotenv import load_dotenv
import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from fraud_detection.batch.export_b11 import notebook_definitions
from fraud_detection.features import EXPERIMENT, FEATURE_VERSION, GOLD_FIELDS, feature_names

TARGET = date(2018, 6, 1)
EXPECTED = 9558


def offline_reference(root, notebook, names):
    ns, _, _ = notebook_definitions(notebook)
    if tuple(ns["FEATURE_SETS"][EXPERIMENT]) != names:
        raise ValueError("Notebook B11 feature names/count/order differ from metadata")
    day = date.fromisoformat(ns["LOAD_START"])
    frames = []
    while day <= TARGET:
        files = [root / f"{day}{suffix}" for suffix in (".pkl", ".pickle")]
        found = [p for p in files if p.is_file()]
        if len(found) != 1:
            raise ValueError(f"Expected one trusted transformed pickle for {day} in {root}")
        frame = pd.read_pickle(found[0])
        frame = frame[["TRANSACTION_ID", "TX_DATETIME", "CUSTOMER_ID", "TERMINAL_ID",
                       *ns["BASELINE_FEATURES"]]].copy()
        frame.TX_DATETIME = pd.to_datetime(frame.TX_DATETIME).astype("datetime64[ns]")
        if frame.empty or not frame.TX_DATETIME.dt.date.eq(day).all():
            raise ValueError(f"Invalid transformed dates in {found[0]}")
        frames.append(frame)
        day += timedelta(days=1)
    all_days = pd.concat(frames, ignore_index=True)
    all_days.TRANSACTION_ID = all_days.TRANSACTION_ID.astype("int64")
    if not all_days.TRANSACTION_ID.is_unique:
        raise ValueError("Duplicate reference transaction IDs")
    # The two functions are compiled unchanged by the existing export helper.
    # Never call make_split or any model training/evaluation step.
    result = ns["add_behavior_features"](ns["add_features"](all_days))
    target = result.loc[result.TX_DATETIME.dt.date == TARGET].set_index("TRANSACTION_ID")
    if len(target) != EXPECTED:
        raise ValueError(f"Expected {EXPECTED} reference rows, got {len(target)}")
    return target.loc[:, list(names)]


def gold_objects(local):
    prefix = f"features/event_date={TARGET}/"
    if local:
        for file in sorted((local / f"event_date={TARGET}").glob("*.parquet")):
            yield file
        return
    import boto3

    load_dotenv()
    client = boto3.client("s3", endpoint_url=os.getenv("MINIO_ENDPOINT_URL") or
                          "http://localhost:" + os.environ["MINIO_API_PORT"],
                          aws_access_key_id=os.environ["MINIO_ROOT_USER"],
                          aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"], region_name="us-east-1")
    for page in client.get_paginator("list_objects_v2").paginate(Bucket="gold", Prefix=prefix):
        for item in page.get("Contents", []):
            if item["Key"].endswith(".parquet"):
                yield io.BytesIO(client.get_object(Bucket="gold", Key=item["Key"])["Body"].read())


def read_gold(local, run_id, names):
    frames = []
    for source in gold_objects(local):
        table = pq.ParquetFile(source).read()
        frame = table.to_pandas()
        selected = frame.loc[frame.run_id.eq(run_id)]
        if selected.empty:
            continue
        actual = tuple(name for name in table.column_names if name not in GOLD_FIELDS)
        if actual != names or set(GOLD_FIELDS) - set(table.column_names):
            raise ValueError(f"Wrong Gold fields or feature count/order: {table.column_names}")
        if not selected.feature_version.eq(FEATURE_VERSION).all():
            raise ValueError("Unexpected feature version for this replay")
        if not selected.transaction_time.dt.date.eq(TARGET).all():
            raise ValueError("Wrong transaction date in Gold partition")
        frames.append(selected.set_index("transaction_id")[list(names)])
    if not frames:
        raise ValueError(f"No Gold records for run_id={run_id} on {TARGET}")
    gold = pd.concat(frames)
    gold.index = gold.index.astype("int64")
    return gold


def compare(reference, gold):
    if list(reference.columns) != list(gold.columns):
        raise ValueError("Feature names, count or order differ")
    missing = reference.index.difference(gold.index)
    unexpected = gold.index.difference(reference.index)
    duplicate = gold.index[gold.index.duplicated()]
    for label, ids in (("missing", missing), ("unexpected", unexpected), ("duplicate", duplicate)):
        print(f"{label} IDs={len(ids)} examples={list(ids[:5])}")
    ok = not (len(missing) or len(unexpected) or len(duplicate))
    # Per-feature statistics cover aligned transactions. Absent IDs are reported separately.
    aligned = gold.loc[~gold.index.duplicated()]
    ids = reference.index.intersection(aligned.index)
    summaries, examples = [], []
    for name in reference:
        ref = reference.loc[ids, name]
        left = ref.to_numpy(dtype="float64", na_value=np.nan)
        right = aligned.loc[ids, name].to_numpy(dtype="float64", na_value=np.nan)
        valid = np.isfinite(left) & np.isfinite(right)
        error = np.full(len(ids), np.nan)
        error[valid] = np.abs(left[valid] - right[valid])
        # FDH stores counts as float64 and the notebook stores outlier counts as float32.
        exact = (name.startswith(("TX_DURING_", "CUSTOMER_PREVIOUS_TX_")) or "_NB_TX_" in name
                 or name == "TERMINAL_PRIOR_AMOUNT_OUTLIERS_6H")
        if exact:
            matched = valid & (error == 0)
        elif ref.dtype == np.float32:
            matched = valid & (error <= np.abs(np.spacing(left.astype("float32"))))
        else:
            matched = valid & (error <= 1e-12 + 1e-12 * np.abs(left))
        finite = error[valid]
        summaries.append([name, len(ids), matched.sum(), (~matched).sum(),
                          (np.isnan(left) | np.isnan(right)).sum(), (np.isinf(left) | np.isinf(right)).sum(),
                          finite.max() if finite.size else np.nan, finite.mean() if finite.size else np.nan,
                          matched.mean() * 100 if len(ids) else 0])
        for i in np.flatnonzero(~matched)[:3]:
            examples.append([ids[i], name, left[i], right[i], error[i]])
        ok = ok and len(ids) > 0 and bool(matched.all())
    print(pd.DataFrame(summaries, columns=["Feature", "Compared", "Matched", "Mismatched", "Missing",
                                          "Inf", "MaxAbs", "MeanAbs", "Match%"]).to_string(index=False))
    if examples:
        print(pd.DataFrame(examples, columns=["transaction_id", "Feature", "Reference", "Gold", "AbsError"])
              .to_string(index=False, float_format=lambda x: f"{x:.17g}"))
    return ok


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--reference", required=True, type=Path, help="Trusted transformed daily pickle directory")
    parser.add_argument("--trusted-pickles", action="store_true", required=True)
    parser.add_argument("--gold", type=Path, help="Optional local copy of the features/ root")
    parser.add_argument("--notebook", type=Path, default=Path("notebooks/fraud-detection-fe.ipynb"))
    parser.add_argument("--metadata", type=Path, default=Path("artifacts/models/metadata.json"))
    args = parser.parse_args(argv)
    names = feature_names(args.metadata)
    gold = read_gold(args.gold, args.run_id, names)
    ref = offline_reference(args.reference, args.notebook, names)
    print(f"run_id={args.run_id} date={TARGET} reference={len(ref)} gold={len(gold)} "
          f"ordered_features={len(names)} experiment={EXPERIMENT}")
    return 0 if compare(ref, gold) else 1


if __name__ == "__main__":
    raise SystemExit(main())
