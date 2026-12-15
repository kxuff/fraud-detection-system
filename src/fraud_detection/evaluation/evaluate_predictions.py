"""Verify persisted inference against direct forest calls without ground truth."""

import numpy as np
import pandas as pd

from fraud_detection.features import FEATURE_VERSION, GOLD_FIELDS
from fraud_detection.models.inference import classify


def verify(features, predictions, inference):
    model = inference.model
    threshold = model.threshold
    boundary = np.array([np.nextafter(threshold, -np.inf), threshold, np.nextafter(threshold, np.inf)])
    if list(classify(boundary, threshold)) != [0, 1, 1]:
        raise ValueError("Threshold boundary check failed")

    # Independent of the pipeline's probability selector and label logic.
    positive = list(model.model.classes_).index(1)
    reference = np.empty(len(features), dtype=np.float64)
    for start in range(0, len(features), inference.batch_size):
        batch = features.iloc[start:start + inference.batch_size]
        values = model.model.predict_proba(batch.loc[:, list(model.features)])[:, positive]
        reference[start:start + len(batch)] = values

    keys = ["run_id", "transaction_id"]
    source = features.set_index(keys)
    expected = pd.Series(reference, index=source.index)
    actual = predictions.set_index(keys)
    duplicate = actual.index[actual.index.duplicated()].unique()
    missing = expected.index.difference(actual.index)
    unexpected = actual.index.difference(expected.index)
    ids = expected.index.intersection(actual.index)
    aligned = actual.loc[~actual.index.duplicated()].reindex(ids)
    provenance = pd.Series(True, index=ids)
    for name in GOLD_FIELDS:
        if name in keys:
            continue
        left, right = source.loc[ids, name], aligned[name]
        if name in ("transaction_time", "emitted_at", "feature_computed_at"):
            left, right = pd.to_datetime(left, utc=True), pd.to_datetime(right, utc=True)
        provenance &= left.eq(right).fillna(False) | (left.isna() & right.isna())
    probabilities = aligned.fraud_probability.to_numpy(dtype=float)
    direct = expected.loc[ids].to_numpy()
    delta = np.abs(probabilities - direct)
    matches = int((delta <= 1e-12).sum())
    labels = int((aligned.predicted_label.to_numpy() == (direct >= threshold)).sum())
    valid = (predictions.fraud_probability.between(0, 1)
             & predictions.predicted_label.isin([0, 1])
             & predictions.predicted_label.eq(predictions.fraud_probability >= threshold)
             & predictions.model_version.eq(model.model_version)
             & predictions.feature_version.eq(FEATURE_VERSION)
             & predictions.threshold.eq(threshold)
             & predictions.predicted_at.notna()
             & predictions.inference_mode.isin(["backfill", "streaming"])
             & (predictions.inference_mode.eq("streaming") | predictions.latency_ms.isna()))
    fraud = int(predictions.predicted_label.eq(1).sum())
    legitimate = int(predictions.predicted_label.eq(0).sum())
    invalid = len(predictions) - int(valid.fillna(False).sum())
    print(f"features={len(features)} predictions={len(predictions)} unique={actual.index.nunique()} "
          f"probability_matches={matches} probability_mismatches={len(ids)-matches} "
          f"max_abs_diff={delta.max() if len(delta) else None} "
          f"label_matches={labels} label_mismatches={len(ids)-labels} "
          f"missing={len(missing)} missing_examples={list(missing[:5])} unexpected={len(unexpected)} "
          f"duplicate_identities={len(duplicate)} invalid={invalid} "
          f"provenance_mismatches={(~provenance).sum()} legitimate={legitimate} "
          f"suspected={fraud} fraud_rate={fraud/max(len(predictions), 1):.6%} boundary=ok")
    return (expected.index.is_unique and len(features) > 0 and not invalid and provenance.all()
            and not (len(duplicate) or len(missing) or len(unexpected))
            and matches == labels == len(features))
