"""Spark feedback rules shared by batch and streaming."""

from pyspark.sql import Window, functions as F

IDS = ("transaction_id", "customer_id", "terminal_id")


def normalize_feedback(bronze, delay, cutoff, *, streaming=False):
    col = F.col
    rows = bronze.select("*", F.struct("*").alias("original"))
    for name in IDS:
        rows = rows.withColumn(name, col(name).cast("string"))
    for name in ("transaction_time", "available_at", "ingested_at"):
        rows = rows.withColumn(name, F.try_to_timestamp(name))
    boundary = F.lit(cutoff.isoformat()).cast("timestamp")
    checks = {
        "event_id": col("event_id").rlike("^[0-9a-f]{8}-[0-9a-f]{4}-5[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"),
        "event_type": col("event_type") == "feedback",
        "transaction_time": col("transaction_time").isNotNull(),
        "ingested_at": col("ingested_at").isNotNull(),
        "tx_fraud": col("tx_fraud").isin(0, 1),
        "available_at": (col("available_at") == col("transaction_time") + F.expr(f"INTERVAL {delay} DAYS"))
                        & ((col("available_at") >= boundary) if streaming else (col("available_at") < boundary)),
        "event_date": col("event_date") == F.to_date("available_at"),
    }
    for name in IDS:
        checks[name] = col(name).rlike("^(0|[1-9][0-9]*)$") & F.expr(f"try_cast({name} as bigint) is not null")
    if streaming:
        rows = rows.withColumn("emitted_at", F.try_to_timestamp("emitted_at"))
        checks["emitted_at"] = col("emitted_at").isNotNull()
        checks["run_id"] = F.length(F.trim("run_id")) > 0
    errors = [F.when(~F.coalesce(ok, F.lit(False)), F.lit(f"invalid {name}"))
              for name, ok in checks.items()]
    if streaming:
        return rows.withColumn("rejection_reason", F.concat_ws("; ", *errors))
    group = Window.partitionBy("event_id")
    label = F.when(checks["tx_fraud"], col("tx_fraud"))
    errors.append(F.when(F.min(label).over(group) != F.max(label).over(group),
                         F.lit("conflicting labels")))
    rows = rows.withColumn("rejection_reason", F.concat_ws("; ", *errors))
    order = group.orderBy("rejection_reason", "transaction_time", "customer_id", "terminal_id", "ingested_at")
    return rows.withColumn("duplicate", F.row_number().over(order) > 1)
