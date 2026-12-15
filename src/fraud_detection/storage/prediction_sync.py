"""Project committed, immutable Gold objects into PostgreSQL."""

import argparse
from collections import Counter
from contextlib import closing
from datetime import date
import hashlib
import logging
import math
import os
import re
import sqlite3
from tempfile import SpooledTemporaryFile
import time

import psycopg
import pyarrow.parquet as pq

from fraud_detection.features import FEATURE_VERSION
from fraud_detection.storage.prediction_writer import SCHEMA, minio, predictions_prefix
from fraud_detection.streaming.gold_job import FEATURE_CHUNK, ROOT, run_token

LOG = logging.getLogger(__name__)
PART = re.compile(r"event_date=(\d{4}-\d{2}-\d{2})/part-([0-9a-f]{64})-([0-9a-f]{64})-([0-9a-f]{64})\.parquet")
BATCH = 1000
COLUMNS = ", ".join([*SCHEMA.names, "event_date"])
IDENTITY = "run_id, transaction_id, feature_version, model_version"

MERGE = f"""
WITH added AS (
    INSERT INTO predictions ({COLUMNS})
    SELECT {COLUMNS} FROM incoming ORDER BY {IDENTITY}
    ON CONFLICT ({IDENTITY}) DO NOTHING
    RETURNING run_id, model_version, inference_mode, predicted_label, latency_ms, predicted_at
), totals AS (
    INSERT INTO prediction_totals AS t
    SELECT run_id, model_version, inference_mode, count(*), sum(predicted_label),
           coalesce(sum(latency_ms), 0), count(latency_ms), max(predicted_at)
    FROM added GROUP BY run_id, model_version, inference_mode
    ON CONFLICT (run_id, model_version, inference_mode) DO UPDATE SET
        scored = t.scored + excluded.scored, alerts = t.alerts + excluded.alerts,
        latency_sum = t.latency_sum + excluded.latency_sum,
        latency_count = t.latency_count + excluded.latency_count,
        latest = greatest(t.latest, excluded.latest)
)
SELECT count(*), coalesce(sum(predicted_label),0) FROM added
"""


def committed(db, key, prefix):
    # The writer reserves scored IDs BEFORE putting the object. Only removal
    # of this exact key from outbox confirms its successful ETag check.
    if db.execute("SELECT prefix FROM destination").fetchone() != (prefix,):
        raise ValueError(f"Unexpected prediction destination for {key}")
    return db.execute("SELECT 1 FROM outbox WHERE path=?", (key,)).fetchone() is None


def load_file(client, key, etag, target):
    response = client.get_object(Bucket="gold", Key=key, IfMatch=f'"{etag}"')
    digest = hashlib.md5()
    with closing(response["Body"]) as body:
        while block := body.read(256 * 1024):
            target.write(block)
            digest.update(block)
    if digest.hexdigest() != etag:
        raise ValueError(f"Gold ETag mismatch: {key}")
    target.seek(0)
    return pq.ParquetFile(target)


def copy_rows(conn, db, file, match, run_id):
    day, token, model_hash, id_hash = match.groups()
    day = date.fromisoformat(day)
    if not 0 < file.metadata.num_rows <= FEATURE_CHUNK or not file.schema_arrow.equals(SCHEMA, check_metadata=False):
        raise ValueError("Empty or incompatible Gold prediction schema")
    ids = []
    source = None
    with conn.cursor().copy(f"COPY incoming ({COLUMNS}) FROM STDIN") as copy:
        for batch in file.iter_batches(batch_size=BATCH):
            rows = batch.to_pylist()
            if source is None:
                source = rows[0]["run_id"], rows[0]["model_version"]
                if (not all(source) or (run_id and source[0] != run_id)
                        or run_token(source[0]) != token
                        or hashlib.sha256(source[1].encode()).hexdigest() != model_hash):
                    raise ValueError("Gold run/model does not match its object key")
            batch_ids = [row["transaction_id"] for row in rows]
            placeholders = ",".join("?" for _ in batch_ids)
            reserved = db.execute(f"SELECT id FROM scored WHERE model=? AND id IN ({placeholders})",
                                  (source[1], *batch_ids))
            missing = set(batch_ids).difference(item[0] for item in reserved)
            if missing:
                raise ValueError(f"Unreserved prediction {source} transaction_id={next(iter(missing))}")
            for row in rows:
                if ((row["run_id"], row["model_version"]) != source
                        or row["feature_version"] != FEATURE_VERSION):
                    raise ValueError("Mixed or incompatible Gold versions")
                ids.append(row["transaction_id"])
                copy.write_row((*[row[name] for name in SCHEMA.names], day))
    # Gold bounds each part to one feature chunk. Verify its identity digest.
    if hashlib.sha256(",".join(sorted(ids)).encode()).hexdigest() != id_hash:
        raise ValueError("Gold transaction IDs do not match the object key")
    return len(ids)


def ingest(conn, client, key, etag, match, run_id):
    path = ROOT / match[2] / "predictions.db"
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        # Never hold a SQLite read transaction through network I/O. Once
        # published, a Gold part and its reserved identities are immutable.
        if not committed(db, key, predictions_prefix()):
            return Counter(pending=1)
        with SpooledTemporaryFile(max_size=4 * 1024 * 1024) as target:
            file = load_file(client, key, etag, target)
            with conn.transaction():
                conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (key,))
                old = conn.execute("SELECT etag FROM prediction_sources WHERE object_key=%s",
                                   (key,)).fetchone()
                if old:
                    if old[0] != etag:
                        raise ValueError(f"Committed object changed: {key}")
                    return Counter(skipped=1)
                conn.execute("CREATE TEMP TABLE incoming (LIKE predictions) ON COMMIT DROP")
                count = copy_rows(conn, db, file, match, run_id)
                added, alerts = conn.execute(MERGE).fetchone()
                conflict = conn.execute(f"""
                    SELECT {IDENTITY} FROM incoming i JOIN predictions p USING ({IDENTITY})
                    WHERE ROW(i.*) IS DISTINCT FROM ROW(p.*) LIMIT 1
                """).fetchone()
                if conflict:
                    raise ValueError(f"Conflicting payload for {conflict} in {key}")
                conn.execute("INSERT INTO prediction_sources(object_key,etag,source_rows) VALUES(%s,%s,%s)",
                             (key, etag, count))
    LOG.info("key=%s rows=%d inserted=%d alerts=%d", key, count, added, alerts)
    return Counter(files=1, inserted=added, alerts=alerts, duplicates=count-added)


def scan(conn, client, day=None, run_id=None, continuous=False):
    base = predictions_prefix() + "/"
    prefix = base + (f"event_date={day}/part-{run_token(run_id)}-" if day else "")
    totals = Counter()
    # Hash suffixes are unordered. Revisit listings, never use an object-key
    # high-water mark. Only fetch Parquet for keys absent from the ledger.
    pages = client.get_paginator("list_objects_v2").paginate(
        Bucket="gold", Prefix=prefix, PaginationConfig={"PageSize": 256})
    for page in pages:
        objects = {item["Key"]: item["ETag"].strip('"') for item in page.get("Contents", [])}
        if not objects:
            continue
        previous = dict(conn.execute(
            "SELECT object_key, etag FROM prediction_sources WHERE object_key=ANY(%s)", (list(objects),)))
        for key, etag in objects.items():
            match = PART.fullmatch(key[len(base):])
            if not match:
                continue
            try:
                if key in previous:
                    if previous[key] != etag:
                        raise ValueError(f"Committed object changed: {key}")
                    totals["skipped"] += 1
                    continue
                totals.update(ingest(conn, client, key, etag, match, run_id))
            except Exception:
                LOG.exception("Failed to sync %s", key)
                if not continuous or conn.broken:
                    raise
                totals["failed"] += 1
    return totals


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat)
    parser.add_argument("--run-id")
    parser.add_argument("--continuous", action="store_true")
    args = parser.parse_args(argv)
    if args.continuous and (args.date or args.run_id is not None):
        parser.error("--continuous monitors all committed predictions")
    if not args.continuous and not (args.date and args.run_id and args.run_id.strip()):
        parser.error("Specify --date and --run-id, or --continuous")
    seconds = float(os.getenv("PREDICTION_SYNC_SECONDS", "1"))
    if not math.isfinite(seconds) or seconds <= 0:
        parser.error("PREDICTION_SYNC_SECONDS must be positive")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    client = minio()
    while True:
        try:
            with psycopg.connect(autocommit=True, connect_timeout=4) as conn:
                while True:
                    totals = scan(conn, client, args.date, args.run_id, args.continuous)
                    if not args.continuous or totals["files"]:
                        LOG.info("sync %s", dict(totals))
                    if not args.continuous:
                        if totals["pending"] or not totals:
                            raise RuntimeError("No matching files or unpublished predictions; retry after commit")
                        return
                    time.sleep(seconds)
        except Exception:
            if not args.continuous:
                raise
            LOG.exception("Sync unavailable; retrying")
            time.sleep(max(seconds, 3))


if __name__ == "__main__":
    main()
