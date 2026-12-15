"""Transactional driver state on the shared Spark checkpoint volume (one DB per run)."""

from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
import json
import math

from fraud_detection.features import FEATURE_VERSION
from fraud_detection.features.customer_features import DAY, customer_features
from fraud_detection.features.terminal_features import DELAY, RETENTION, terminal_features

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
START = (datetime(2018, 6, 1, tzinfo=timezone.utc) - EPOCH).days * DAY
FIRST = START - 61 * DAY

SCHEMA = """
CREATE TABLE IF NOT EXISTS progress(
    contract TEXT, first_id INTEGER, next_id INTEGER, latest INTEGER, batch INTEGER);
CREATE TABLE IF NOT EXISTS history(
    id INTEGER PRIMARY KEY, t INTEGER, c INTEGER, m INTEGER, amount REAL,
    prior REAL, squares REAL, high INTEGER);
CREATE INDEX IF NOT EXISTS customer_time ON history(c,t,id);
CREATE INDEX IF NOT EXISTS terminal_time ON history(m,t);
CREATE INDEX IF NOT EXISTS expiry ON history(t);
CREATE TABLE IF NOT EXISTS totals(c INTEGER PRIMARY KEY, amount REAL, squares REAL);
CREATE TABLE IF NOT EXISTS feedback(id INTEGER PRIMARY KEY, t INTEGER, c INTEGER, m INTEGER, label INTEGER);
CREATE INDEX IF NOT EXISTS feedback_expiry ON feedback(t);
CREATE TABLE IF NOT EXISTS pending(
    id INTEGER PRIMARY KEY, t INTEGER, c INTEGER, m INTEGER, amount REAL, event TEXT, emitted INTEGER);
CREATE TABLE IF NOT EXISTS uploads(path TEXT PRIMARY KEY, destination TEXT, digest TEXT);
"""


def instant(micros):
    return EPOCH + timedelta(microseconds=micros)


def validate_amount(amount):
    if amount is None or amount < 0 or not math.isfinite(amount):
        raise ValueError("Invalid FDH amount")


class ReplayState:
    def __init__(self, db, run_id, names):
        self.db, self.run_id, self.names = db, run_id, names
        self.contract = json.dumps([1, run_id, FEATURE_VERSION, names, START, DELAY])
        db.executescript(SCHEMA)
        saved = db.execute("SELECT contract FROM progress").fetchone()
        if saved and saved[0] != self.contract:
            raise ValueError("Incompatible B11 state or replay")
        self.initialized = bool(saved)

    def customer(self, c, t, amount, total, squares):
        history = self.db.execute("""
            SELECT t, amount, prior, squares FROM history
            WHERE c=? AND t>=? ORDER BY t,id
        """, (c, t - 30 * DAY)).fetchall()
        return customer_features(history, t, amount, total, squares)

    def bootstrap(self, transactions, labels, expected_tx, expected_fb):
        """Consume sorted Silver once. Only retain the rolling horizon plus cumsums."""
        if self.initialized:
            raise ValueError("History already initialized")
        totals = defaultdict(lambda: (0.0, 0.0))
        tx_counts, fb_counts = Counter(), Counter()
        next_id, latest = 0, FIRST
        with self.db:
            for i, t, c, m, amount in transactions:
                if i != next_id or not latest <= t < START:
                    raise ValueError(f"Historical FDH gap or disorder at {next_id}")
                validate_amount(amount)
                tx_counts[t // DAY] += 1
                next_id, latest = i + 1, t
                total, squares = totals[c]
                totals[c] = total + amount, squares + amount * amount
                if t >= START - RETENTION:
                    # Only flags from the final day can affect a streaming row.
                    high = self.customer(c, t, amount, total, squares)[1] if t >= START - DAY else 0
                    self.db.execute("INSERT INTO history VALUES(?,?,?,?,?,?,?,?)",
                                    (i, t, c, m, amount, total, squares, high))
            if tx_counts != expected_tx:
                raise ValueError("Historical transactions differ from Silver commits")
            self.db.executemany("INSERT INTO totals VALUES(?,?,?)",
                                ((c, *pair) for c, pair in totals.items()))
            for i, t, c, m, label, available in labels:
                if available != t + DELAY or available >= START or label not in (0, 1):
                    raise ValueError(f"Invalid historical feedback {i}")
                fb_counts[available // DAY] += 1
                self.db.execute("INSERT INTO feedback VALUES(?,?,?,?,?)", (i, t, c, m, label))
            missing = self.db.execute("""
                SELECT h.id FROM history h LEFT JOIN feedback f
                ON h.id=f.id AND h.c=f.c AND h.m=f.m AND h.t=f.t
                WHERE h.t<? AND f.id IS NULL LIMIT 1
            """, (START - DELAY,)).fetchone()
            if missing or fb_counts != expected_fb or sum(fb_counts.values()) != self.db.execute(
                    "SELECT count(*) FROM history WHERE t<?", (START - DELAY,)).fetchone()[0]:
                raise ValueError(f"Incomplete historical feedback, first missing={missing}")
            self.db.execute("INSERT INTO progress VALUES(?,?,?,?,?)",
                            (self.contract, next_id, next_id, latest, -1))
        self.initialized = True

    def progress(self):
        return self.db.execute("SELECT first_id,next_id,latest,batch FROM progress").fetchone()

    def accept(self, rows):
        """Insert either side in any arrival order. Missing input never implies a zero label."""
        _, next_id, latest, _ = self.progress()
        counts = Counter()
        for kind, i, t, c, m, amount, event, emitted, label, available in rows:
            counts[kind] += 1
            if min(i, c, m) < 0 or not event or emitted is None:
                raise ValueError("Invalid Silver identifiers or emission time")
            if kind == "feedback":
                if available != t + DELAY or available < START or label not in (0, 1):
                    raise ValueError(f"Invalid delayed feedback {i}")
                if t <= latest - RETENTION:
                    counts["expired"] += 1
                    continue
                recorded = self.db.execute("SELECT t,c,m,label FROM feedback WHERE id=?", (i,)).fetchone()
                if recorded and recorded != (t, c, m, label):
                    raise ValueError(f"Conflicting feedback {i}")
                self.db.execute("INSERT OR IGNORE INTO feedback VALUES(?,?,?,?,?)", (i, t, c, m, label))
            elif kind == "transaction":
                if t < START:
                    raise ValueError("Historical transaction in replay")
                validate_amount(amount)
                table = "pending" if i >= next_id else "history"
                recorded = self.db.execute(f"SELECT t,c,m,amount FROM {table} WHERE id=?", (i,)).fetchone()
                if recorded and recorded != (t, c, m, amount):
                    raise ValueError(f"Conflicting transaction {i}")
                if i >= next_id:
                    self.db.execute("INSERT OR IGNORE INTO pending VALUES(?,?,?,?,?,?,?)",
                                    (i, t, c, m, amount, event, emitted))
                elif not recorded:
                    counts["expired"] += 1
            else:
                raise ValueError(f"Invalid event type {kind}")
            counts["duplicates"] += int(bool(recorded))
        return counts

    def drain(self, batch):
        """FDH IDs enumerate the complete (transaction_time, numeric ID) order from 0.

        Only a contiguous prefix is safe. A label is required exactly when its
        transaction enters this terminal's delayed window, even at equality.
        """
        _, next_id, latest, previous = self.progress()
        if batch != previous + 1:
            raise ValueError("Checkpoint batch gap")
        db = self.db
        while True:
            row = db.execute("SELECT * FROM pending WHERE id=?", (next_id,)).fetchone()
            if row is None:
                break
            i, t, c, m, amount, event, emitted = row
            if t < latest:
                raise ValueError(f"FDH time decreased at transaction {i}")
            values = terminal_features(db, m, t)
            if values is None:
                break
            total, squares = db.execute("SELECT amount,squares FROM totals WHERE c=?", (c,)).fetchone() or (0., 0.)
            customer, high = self.customer(c, t, amount, total, squares)
            when = instant(t)
            values.update(customer, TX_DURING_WEEKEND=int(when.weekday() >= 5),
                          TX_DURING_NIGHT=int(when.hour <= 6))
            if values.keys() != set(self.names) or not all(map(math.isfinite, values.values())):
                raise ValueError("Invalid B11 values or metadata feature set")
            db.execute("INSERT INTO history VALUES(?,?,?,?,?,?,?,?)",
                       (i, t, c, m, amount, total, squares, high))
            db.execute("INSERT OR REPLACE INTO totals VALUES(?,?,?)",
                       (c, total + amount, squares + amount * amount))
            db.execute("DELETE FROM pending WHERE id=?", (i,))
            next_id, latest = i + 1, t
            yield (event, self.run_id, str(i), str(c), str(m), when, amount, instant(emitted),
                   datetime.now(timezone.utc), FEATURE_VERSION, *(values[name] for name in self.names))
        db.execute("DELETE FROM history WHERE t<=?", (latest - RETENTION,))
        db.execute("DELETE FROM feedback WHERE t<=?", (latest - RETENTION,))
        db.execute("UPDATE progress SET next_id=?, latest=?, batch=?", (next_id, latest, batch))

    def check_end(self, expected):
        first, next_id, _, _ = self.progress()
        buffered = self.db.execute("SELECT count(*) FROM pending").fetchone()[0]
        if buffered or next_id - first != expected:
            raise ValueError(f"Incomplete replay: finalized={next_id-first}, expected={expected}, "
                             f"buffered={buffered}, need transaction {next_id} or its eligible feedback")
