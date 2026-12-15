"""Terminal windows over previously finalized transactions only."""

from fraud_detection.features.customer_features import DAY, HOUR, WINDOWS, float32

DELAY = 7 * DAY
RETENTION = DELAY + 30 * DAY


def terminal_features(db, terminal, t):
    # FDH subtracts rolling(delay) from rolling(delay + window) for BOTH
    # counts and fraud sums. Join from transactions, so missing labels block.
    eligible = db.execute("""
        SELECT h.t, f.label FROM history h LEFT JOIN feedback f
          ON f.id=h.id AND f.t=h.t AND f.c=h.c AND f.m=h.m
        WHERE h.m=? AND h.t>? AND h.t<=?
    """, (terminal, t - RETENTION, t - DELAY)).fetchall()
    if any(label is None for _, label in eligible):
        return None

    values = {}
    for days in WINDOWS:
        labels = [label for time, label in eligible if time > t - DELAY - days * DAY]
        values[f"TERMINAL_ID_NB_TX_{days}DAY_WINDOW"] = len(labels)
        values[f"TERMINAL_ID_RISK_{days}DAY_WINDOW"] = sum(labels) / len(labels) if labels else 0.0

    prior = db.execute("SELECT t, high FROM history WHERE m=? AND t>=?",
                       (terminal, t - DAY)).fetchall()
    values["TERMINAL_PRIOR_AMOUNT_OUTLIERS_6H"] = sum(
        flag for time, flag in prior if time >= t - 6 * HOUR)
    values["TERMINAL_PRIOR_AMOUNT_OUTLIER_SHARE_24H"] = float32(
        sum(flag for _, flag in prior) / max(len(prior), 1))
    return values
