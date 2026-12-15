"""FDH spending and notebook prior-only features, using integer UTC microseconds."""

from bisect import bisect_left, bisect_right
from math import fsum, sqrt
from struct import pack, unpack

HOUR = 3_600_000_000
DAY = 24 * HOUR
WINDOWS = (1, 7, 30)


def float32(value):
    # Same rounding as assignment to the notebook's np.float32 arrays.
    return unpack("f", pack("f", value))[0]


def customer_features(history, t, amount, total, squares):
    """history contains earlier (time, amount, prefix, squared_prefix) in ID tie order.

    Prefixes are cumulative *before* each row, starting on April 1. Keeping them
    after eviction preserves the notebook's float64 cumsum subtraction order.
    """
    times = [row[0] for row in history]
    values = {"TX_AMOUNT": amount}
    for days in WINDOWS:
        start = t - days * DAY
        left = bisect_right(times, start)  # FDH rolling: (start, t], including current
        count = len(history) - left + 1
        avg = fsum([row[1] for row in history[left:]] + [amount]) / count
        values[f"CUSTOMER_ID_NB_TX_{days}DAY_WINDOW"] = count
        values[f"CUSTOMER_ID_AVG_AMOUNT_{days}DAY_WINDOW"] = avg
        values[f"AMOUNT_RATIO_{days}D"] = amount / (avg + 1e-6)

    for hours in (1, 6):
        values[f"CUSTOMER_PREVIOUS_TX_{hours}H"] = len(history) - bisect_left(times, t - hours * HOUR)

    for days in (7, 30):
        left = bisect_left(times, t - days * DAY)
        n = len(history) - left
        mean = (total - history[left][2]) / n if n else 0.0
        z = 0.0
        if n >= 2:
            variance = (squares - history[left][3]) / n - mean * mean
            z = (amount - mean) / max(sqrt(max(variance, 0.0)), 1.0)
        values[f"AMOUNT_Z_{days}D"] = float32(z)
        if days == 30:
            values["AMOUNT_TO_PRIOR_MEAN_30D"] = float32((amount + 1) / (mean + 1)) if n else 0.0
            high = n >= 5 and values["AMOUNT_Z_30D"] >= 3
    return values, int(high)
