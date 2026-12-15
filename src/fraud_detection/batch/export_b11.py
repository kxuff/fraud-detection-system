"""Explicit opt-in B11 training/export using definitions from the original notebook."""

import argparse
import ast
import datetime
import hashlib
from html.parser import HTMLParser
import json
from pathlib import Path
import platform
import tempfile
import time

import joblib
import numpy as np
import pandas as pd
import sklearn
from sklearn import metrics
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import precision_score, recall_score, f1_score, precision_recall_curve

from fraud_detection.batch.ingest_history import source_days


EXPERIMENT = "B11_profile_outliers"
MODEL_VERSION = "rf_b11_may_v1"
FEATURE_VERSION = "fdh-b11-profile-outliers-v1"
FUNCTIONS = {
    "add_features", "add_behavior_features", "get_train_test_set", "make_split",
    "card_precision_top_k_day", "card_precision_top_k", "performance_assessment",
    "fit_predict", "best_f1_threshold", "evaluate",
}
CONSTANTS = {
    "SEED", "HOUR_NS", "FEATURE_SETS", "MODEL_PARAMS", "LOAD_START", "LOAD_END",
    "DEV_START", "FINAL_START", "DELTA_TRAIN", "DELTA_DELAY", "DELTA_EVAL",
}


class ResultTable(HTMLParser):
    """Read the notebook's saved display tables without lxml/IPython dependencies."""

    def __init__(self):
        super().__init__()
        self.rows, self.row, self.cell = [], [], None

    def handle_starttag(self, tag, attrs):
        if tag == "tr":
            self.row = []
        if tag in ("td", "th"):
            self.cell = []

    def handle_data(self, data):
        if self.cell is not None:
            self.cell.append(data)

    def handle_endtag(self, tag):
        if tag in ("td", "th") and self.cell is not None:
            self.row.append("".join(self.cell).strip())
            self.cell = None
        if tag == "tr":
            self.rows.append(self.row)


def saved_results(notebook):
    result = {}
    for cell in notebook["cells"]:
        source = "".join(cell.get("source", []))
        split = ("validation" if "validation_results.to_csv" in source else
                 "test" if "final_results.to_csv" in source else None)
        if split is None:
            continue
        for output in cell.get("outputs", []):
            html = output.get("data", {}).get("text/html")
            if not html:
                continue
            parser = ResultTable()
            parser.feed("".join(html))
            if not parser.rows or "Experiment" not in parser.rows[0]:
                continue
            rows = []
            for values in parser.rows[1:]:
                row = {}
                for key, value in zip(parser.rows[0], values):
                    if not key:
                        continue
                    try:
                        row[key] = float(value)
                    except ValueError:
                        row[key] = value
                rows.append(row)
            result[split] = {"source": "saved notebook display; rounded to 4 decimal places", "rows": rows}
    return result


def notebook_definitions(path):
    """Reuse only named definitions, excluding downloads, experiment loops and I/O.

    The notebook is trusted repository code. Its original FE, metric, threshold,
    fit and temporal-split function bodies are compiled unchanged, not copied.
    """
    content = path.read_bytes()
    notebook = json.loads(content)
    namespace = dict(globals())
    found = set()
    for index, cell in enumerate(notebook["cells"]):
        if cell["cell_type"] != "code":
            continue
        tree = ast.parse("".join(cell["source"]), filename=str(path))
        for node in tree.body:
            names = set()
            if isinstance(node, ast.FunctionDef) and node.name in FUNCTIONS:
                names.add(node.name)
            elif isinstance(node, ast.Assign):
                targets = {target.id for target in node.targets if isinstance(target, ast.Name)}
                if targets and all(name in CONSTANTS or name.endswith("_FEATURES") for name in targets):
                    names = targets
            if names:
                if found & names:
                    raise ValueError(f"Ambiguous notebook definitions: {found & names}")
                exec(compile(ast.Module(body=[node], type_ignores=[]), f"{path}:cell{index}", "exec"), namespace)
                found.update(names)
    required = FUNCTIONS | CONSTANTS
    if required - found:
        raise ValueError(f"Notebook definitions missing: {sorted(required - found)}")
    features = namespace["FEATURE_SETS"][EXPERIMENT]
    if len(features) != 25 or len(set(features)) != len(features):
        raise ValueError("Inspected B11 contract requires 25 distinct ordered features")
    if namespace["SEED"] != 0 or namespace["MODEL_PARAMS"] != dict(random_state=0, n_jobs=-1, n_estimators=100):
        raise ValueError("Notebook model parameters changed; review a distinct deployment version")
    expected = {
        "LOAD_START": "2018-04-01", "LOAD_END": "2018-05-28",
        "DEV_START": datetime.datetime(2018, 5, 1), "FINAL_START": datetime.datetime(2018, 5, 8),
        "DELTA_TRAIN": 7, "DELTA_DELAY": 7, "DELTA_EVAL": 7,
    }
    if any(namespace[key] != value for key, value in expected.items()):
        raise ValueError("Notebook temporal split changed; review before exporting")
    return namespace, saved_results(notebook), hashlib.sha256(content).hexdigest()


def load_dataset(root, namespace):
    sources = source_days(root, datetime.date(2018, 4, 1), datetime.date(2018, 5, 28))
    required = set(namespace["BASELINE_FEATURES"]) | {
        "TRANSACTION_ID", "TX_DATETIME", "CUSTOMER_ID", "TERMINAL_ID", "TX_FRAUD", "TX_TIME_DAYS",
    }
    frames = []
    for day, path in sources:
        frame = pd.read_pickle(path)
        if not isinstance(frame, pd.DataFrame) or required - set(frame.columns):
            missing = sorted(required - set(frame.columns)) if isinstance(frame, pd.DataFrame) else sorted(required)
            raise ValueError(f"{path}: missing notebook baseline/input columns {missing}. "
                             "Supply the trusted FDH transformed dataset used by the notebook; raw transactions are insufficient.")
        frame = frame.copy()
        frame.TX_DATETIME = pd.to_datetime(frame.TX_DATETIME, errors="raise")
        if frame.empty or frame.TX_DATETIME.isna().any() or not (frame.TX_DATETIME.dt.date == day).all():
            raise ValueError(f"Invalid daily dates in {path}")
        if frame.TX_FRAUD.isna().any() or not frame.TX_FRAUD.isin([0, 1]).all():
            raise ValueError(f"{path}: TX_FRAUD must use classes 0 and 1")
        frames.append(frame)
    transactions = pd.concat(frames, ignore_index=True).sort_values(
        ["TX_DATETIME", "TRANSACTION_ID"]).reset_index(drop=True)
    if not transactions.TRANSACTION_ID.is_unique:
        raise ValueError("TRANSACTION_ID must be unique across the training/context dataset")
    return transactions


def export_model(model, sample, features, threshold, metadata, output):
    if output.exists():
        raise FileExistsError(f"Refusing to replace model artifacts: {output}; choose a distinct version")
    if list(model.feature_names_in_) != features or model.n_features_in_ != len(features):
        raise ValueError("Model feature count/order does not match B11")
    if list(model.classes_) != [0, 1] or not np.isfinite(threshold) or not 0 <= threshold <= 1:
        raise ValueError("Expected classes [0, 1] and a finite validation probability threshold")
    if list(sample.columns) != features:
        raise ValueError("Reload sample must use the exact ordered B11 feature names")
    before = model.predict_proba(sample)
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".b11-export-", dir=output.parent) as temporary:
        stage = Path(temporary)
        joblib.dump(model, stage / "model.joblib")
        reloaded = joblib.load(stage / "model.joblib")
        np.testing.assert_array_equal(before, reloaded.predict_proba(sample))
        if list(reloaded.feature_names_in_) != features or list(reloaded.classes_) != [0, 1]:
            raise ValueError("Serialized feature/class contract changed")
        metadata = dict(metadata, model_version=output.name, feature_version=FEATURE_VERSION,
                        experiment_key=EXPERIMENT, ordered_feature_names=features,
                        validation_threshold=float(threshold), probability_to_label_rule="probability >= threshold",
                        positive_class=1, probability_column_mapping={"0": 0, "1": 1},
                        hyperparameters=model.get_params(deep=False), random_seed=model.random_state,
                        versions={"python": platform.python_version(), "scikit-learn": sklearn.__version__,
                                  "pandas": pd.__version__, "numpy": np.__version__, "joblib": joblib.__version__},
                        exported_at=datetime.datetime.now(datetime.timezone.utc).isoformat(),
                        reload_check={"sample_rows": len(sample), "probabilities_identical": True})
        (stage / "metadata.json").write_text(json.dumps(metadata, indent=2, allow_nan=False), encoding="utf8")
        stage.rename(output)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--notebook", type=Path, default=Path("notebooks/fraud-detection-fe.ipynb"))
    parser.add_argument("--dataset-path", type=Path, required=True)
    parser.add_argument("--trusted-pickles", action="store_true", required=True)
    parser.add_argument("--output", type=Path, default=Path("artifacts/models") / MODEL_VERSION)
    parser.add_argument("--check-only", action="store_true", help="Check notebook and all input schemas without FE or training")
    args = parser.parse_args(argv)
    if args.output.exists() and not args.check_only:
        raise FileExistsError(f"Refusing to replace existing artifacts: {args.output}")
    ns, saved, notebook_hash = notebook_definitions(args.notebook)
    rows = saved.get("validation", {}).get("rows", [])
    winner = rows[0]["Experiment"] if rows else None
    print(f"Saved notebook validation winner: {winner}; deployment candidate: {EXPERIMENT}")
    if winner != EXPERIMENT:
        print("Discrepancy: B11 is the requested deployment candidate, not a verified saved validation winner.")
    transactions = load_dataset(args.dataset_path, ns)
    if args.check_only:
        print(f"Input checks passed: {len(transactions)} rows, 25 ordered B11 features; no training performed")
        return 0
    ns["transactions_df"] = ns["add_behavior_features"](ns["add_features"](transactions))
    features = ns["FEATURE_SETS"][EXPERIMENT]
    if not np.isfinite(ns["transactions_df"][features].to_numpy()).all():
        raise ValueError("B11 features must be finite")
    train_dev, validation = ns["make_split"](ns["DEV_START"])
    train_final, test = ns["make_split"](ns["FINAL_START"])
    _, validation_probabilities, _, _ = ns["fit_predict"](train_dev, validation, features)
    threshold = ns["best_f1_threshold"](validation.TX_FRAUD, validation_probabilities)
    validation_metrics = ns["evaluate"](validation, validation_probabilities, threshold)
    # Capture B11 at its own final training step; there is no ambient loop model.
    b11_model, test_probabilities, _, _ = ns["fit_predict"](train_final, test, features)
    test_metrics = ns["evaluate"](test, test_probabilities, threshold)
    metadata = {
        "notebook": {"path": str(args.notebook), "sha256": notebook_hash},
        "validation_selection": {"criterion": "Average precision descending; Number of features ascending",
                                 "saved_winner": winner, "candidate_is_saved_winner": winner == EXPERIMENT},
        "threshold_selection": "Development model on validation: first threshold maximizing F1 from precision_recall_curve",
        "dates": {"development_train": ["2018-05-01", "2018-05-07"],
                  "validation": ["2018-05-15", "2018-05-21"], "final_train": ["2018-05-08", "2018-05-14"],
                  "test": ["2018-05-22", "2018-05-28"], "historical_context": ["2018-04-01", "2018-04-30"]},
        "feedback_delay_days": 7,
        "metrics": {"validation": validation_metrics, "test": test_metrics},
        "saved_notebook_results": saved,
        "baseline_source": "Trusted transformed FDH files; precomputed baseline features used unchanged, as in notebook",
        "future_feature_dependency": "B11 terminal risk features require delayed historical fraud labels; transaction bootstrap does not ingest these labels",
    }
    export_model(b11_model, train_final[features].head(128), features, threshold, metadata, args.output)
    print(f"Exported final-training B11 model and metadata to {args.output}; validation threshold={threshold}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
