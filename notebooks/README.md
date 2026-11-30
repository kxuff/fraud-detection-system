# Offline experiments

Use notebooks for exploratory analysis, representation comparison, and offline feature selection. Preserve existing notebooks and keep reusable implementation in `src/fraud_detection/`.

Respect the configured training and validation dates and seven-day label availability. Weekly retraining initially reuses the selected feature set while feature values continue to update. Keep generated datasets and model binaries in ignored data and artifact directories.
