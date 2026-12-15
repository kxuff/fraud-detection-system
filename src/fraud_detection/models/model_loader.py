"""Load trusted, versioned Random Forest exports for pandas inference."""

from dataclasses import dataclass
from functools import lru_cache
import json
import os
from pathlib import Path
import warnings

import joblib
import pandas as pd
import sklearn
from sklearn.ensemble import RandomForestClassifier
from sklearn.exceptions import InconsistentVersionWarning
from sklearn.utils.validation import check_is_fitted


@dataclass(frozen=True)
class FraudModel:
    model: RandomForestClassifier
    model_version: str
    feature_set: str
    features: tuple[str, ...]
    threshold: float
    positive_index: int

    def predict_proba(self, frame: pd.DataFrame) -> pd.Series:
        if not frame.columns.is_unique:
            raise ValueError("Input contains duplicate column names")
        missing = [name for name in self.features if name not in frame]
        if missing:
            raise ValueError(f"Missing required features: {missing}")
        values = self.model.predict_proba(frame.loc[:, list(self.features)])
        return pd.Series(values[:, self.positive_index], index=frame.index, name="fraud_probability")

    def predict(self, frame: pd.DataFrame) -> pd.Series:
        return self.predict_proba(frame).ge(self.threshold).astype("int8").rename("tx_fraud")


def load_model(model_dir: str | Path | None = None) -> FraudModel:
    """Reuse one loaded export per resolved directory in this process."""
    default = Path(__file__).resolve().parents[3] / "artifacts" / "models"
    return _load(Path(model_dir or os.getenv("FRAUD_MODEL_DIR", default)).resolve())


@lru_cache(maxsize=None)
def _load(directory: Path) -> FraudModel:
    meta = json.loads((directory / "metadata.json").read_text(encoding="utf-8"))
    if meta["sklearn_version"] != sklearn.__version__:
        raise ValueError(f"Expected scikit-learn {meta['sklearn_version']}, found {sklearn.__version__}")
    for key in ("model_version", "feature_set"):
        if not isinstance(meta[key], str) or not meta[key].strip():
            raise ValueError(f"Invalid {key}")
    features = tuple(meta["features"])
    threshold = meta["threshold"]
    if type(threshold) not in (int, float) or not 0 <= threshold <= 1:
        raise ValueError("Expected a probability threshold in [0, 1]")
    with warnings.catch_warnings():
        warnings.simplefilter("error", InconsistentVersionWarning)
        model = joblib.load(directory / "model.joblib")
    if not isinstance(model, RandomForestClassifier) or meta["algorithm"] != type(model).__name__:
        raise ValueError("Expected a RandomForestClassifier matching metadata")
    check_is_fitted(model, ["estimators_", "classes_", "n_features_in_"])
    if (len(features) != model.n_features_in_ or len(set(features)) != len(features)
            or features != tuple(getattr(model, "feature_names_in_", ()))):
        raise ValueError("Metadata feature count, names or order differ from fitted model")
    classes = list(model.classes_)
    if len(classes) != 2 or meta["positive_class"] not in classes:
        raise ValueError("Expected binary classes including metadata positive_class")
    return FraudModel(model, meta["model_version"], meta["feature_set"], features,
                      threshold, classes.index(meta["positive_class"]))
