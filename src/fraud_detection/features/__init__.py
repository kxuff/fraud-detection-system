"""Model input contract shared by the B11 job and offline verification."""

import json
from pathlib import Path

EXPERIMENT = "B11_profile_outliers"
FEATURE_VERSION = "fdh-b11-profile-outliers-v1"
GOLD_FIELDS = ("event_id", "run_id", "transaction_id", "customer_id", "terminal_id",
               "transaction_time", "amount", "emitted_at", "feature_computed_at", "feature_version")


def feature_names(metadata):
    meta = json.loads(Path(metadata).read_text(encoding="utf-8"))
    names = tuple(meta["features"])
    if (meta["feature_set"] != EXPERIMENT or len(set(names)) != len(names)
            or not names or set(names) & {"TX_FRAUD", "TX_FRAUD_SCENARIO"}):
        raise ValueError("Expected unique B11_profile_outliers inputs")
    return names


def is_count(name):
    return (name.startswith(("TX_DURING_", "CUSTOMER_PREVIOUS_TX_")) or "_NB_TX_" in name
            or name == "TERMINAL_PRIOR_AMOUNT_OUTLIERS_6H")
