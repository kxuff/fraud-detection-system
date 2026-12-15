"""Isolated event-time, recovery and comparison fixtures. No live services required."""

from collections import Counter
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

import pandas as pd

from fraud_detection.evaluation.verify_b11 import compare
from fraud_detection.features import GOLD_FIELDS, feature_names
from fraud_detection.features.b11_state import DAY, START, ReplayState
from fraud_detection.features.customer_features import HOUR
from fraud_detection.features.terminal_features import DELAY
from fraud_detection.streaming.gold_job import GoldWriter

NAMES = feature_names(Path(__file__).resolve().parents[1] / "artifacts/models/metadata.json")


def tx(i, at=START, amount=10., customer=1, terminal=2, emitted=START):
    return "transaction", i, at, customer, terminal, float(amount), f"tx-{i}", emitted, None, None


def feedback(row, label=1):
    return "feedback", *row[1:5], None, f"fb-{row[1]}", START, label, row[2] + DELAY


class ReplayTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def replay(self, history=(), labels=(), run="r"):
        db = sqlite3.connect(self.root / (run + ".db"))
        self.addCleanup(db.close)
        state = ReplayState(db, run, NAMES)
        if not state.initialized:
            transactions = [r[1:6] for r in history]
            delayed = [(*r[1:5], *r[8:]) for r in labels]
            state.bootstrap(transactions, delayed, Counter(r[2] // DAY for r in history),
                            Counter(r[-1] // DAY for r in labels))
        return state

    def process(self, state, *events):
        with state.db:
            state.accept(events)
            return [dict(zip(GOLD_FIELDS + NAMES, row))
                    for row in state.drain(state.progress()[3] + 1)]

    def test_first_transaction_and_zero_amount(self):
        row, = self.process(self.replay(), tx(0, amount=0))
        self.assertEqual(row["CUSTOMER_ID_NB_TX_1DAY_WINDOW"], 1)
        for name in ("AMOUNT_RATIO_1D", "CUSTOMER_PREVIOUS_TX_1H", "AMOUNT_Z_7D",
                     "AMOUNT_TO_PRIOR_MEAN_30D", "TERMINAL_ID_RISK_30DAY_WINDOW",
                     "TERMINAL_ID_NB_TX_30DAY_WINDOW", "TERMINAL_PRIOR_AMOUNT_OUTLIER_SHARE_24H"):
            self.assertEqual(row[name], 0)

    def test_same_timestamp_numeric_order_gap_and_duplicates(self):
        state = self.replay()
        self.assertEqual(self.process(state, tx(10, amount=100), tx(9)), [])
        rows = self.process(state, *[tx(i) for i in reversed(range(9))], tx(9))
        self.assertEqual([int(row["transaction_id"]) for row in rows], list(range(11)))
        self.assertEqual(rows[-1]["CUSTOMER_PREVIOUS_TX_1H"], 10)
        self.assertEqual(rows[-1]["AMOUNT_Z_7D"], 90)
        self.assertEqual(self.process(state, tx(10, amount=100)), [])
        with self.assertRaisesRegex(ValueError, "Conflicting"):
            self.process(state, tx(10, amount=101))

    def test_running_profiles_population_std_and_outliers(self):
        state = self.replay()
        rows = self.process(state, tx(0, amount=8), tx(1, amount=12), tx(2, amount=16))
        self.assertEqual(rows[1]["AMOUNT_Z_7D"], 0)
        self.assertEqual(rows[2]["AMOUNT_Z_7D"], 3)
        self.assertAlmostEqual(rows[2]["AMOUNT_TO_PRIOR_MEAN_30D"], 17/11, places=6)
        self.assertEqual(self.process(state, tx(3))[0]["TERMINAL_PRIOR_AMOUNT_OUTLIERS_6H"], 0)

    def test_outlier_threshold_and_prior_boundaries(self):
        state = self.replay()
        self.process(state, *[tx(i, terminal=9) for i in range(5)])
        flag, at6, after6, at24, after24 = self.process(
            state, tx(5, amount=13), tx(6, START + 6 * HOUR), tx(7, START + 6 * HOUR + 1),
            tx(8, START + DAY), tx(9, START + DAY + 1))
        self.assertEqual(flag["TERMINAL_PRIOR_AMOUNT_OUTLIERS_6H"], 0)
        self.assertEqual(at6["TERMINAL_PRIOR_AMOUNT_OUTLIERS_6H"], 1)
        self.assertEqual(after6["TERMINAL_PRIOR_AMOUNT_OUTLIERS_6H"], 0)
        self.assertAlmostEqual(at24["TERMINAL_PRIOR_AMOUNT_OUTLIER_SHARE_24H"], 1/3)
        self.assertEqual(after24["TERMINAL_PRIOR_AMOUNT_OUTLIER_SHARE_24H"], 0)

    def test_exact_spending_profile_and_velocity_boundaries(self):
        for days in (1, 7, 30):
            with self.subTest(days=days):
                state = self.replay(run=str(days))
                self.process(state, tx(0, terminal=3), tx(1, terminal=3))
                row, = self.process(state, tx(2, START + days * DAY, amount=20))
                self.assertEqual(row[f"CUSTOMER_ID_NB_TX_{days}DAY_WINDOW"], 1)
                self.assertEqual(row[f"CUSTOMER_ID_AVG_AMOUNT_{days}DAY_WINDOW"], 20)
                if days != 1:
                    self.assertEqual(row[f"AMOUNT_Z_{days}D"], 10)
        for h in (1, 6):
            state = self.replay(run=f"h{h}")
            rows = self.process(state, tx(0), tx(1), tx(2, START + h * HOUR), tx(3, START + h * HOUR + 1))
            self.assertEqual([r[f"CUSTOMER_PREVIOUS_TX_{h}H"] for r in rows], [0, 1, 2, 1])

    def test_midnight_weekend_and_hour_six(self):
        state = self.replay()
        self.process(state, tx(0, START + DAY - 1))
        rows = self.process(state, tx(1, START + DAY), tx(2, START + DAY + 7 * HOUR - 1),
                            tx(3, START + DAY + 7 * HOUR))
        self.assertEqual(rows[0]["CUSTOMER_PREVIOUS_TX_1H"], 1)
        self.assertEqual(rows[0]["TX_DURING_WEEKEND"], 1)
        self.assertEqual([r["TX_DURING_NIGHT"] for r in rows], [1, 1, 0])

    def test_historical_nested_dependency_no_history_output(self):
        history = [tx(i, START - 31 * DAY, terminal=3) for i in range(5)]
        state = self.replay(history + [tx(5, START - DAY, amount=13)], list(map(feedback, history)))
        state.check_end(0)
        row, = self.process(state, tx(6))
        self.assertEqual(row["TERMINAL_PRIOR_AMOUNT_OUTLIER_SHARE_24H"], 1)
        self.assertEqual(row["CUSTOMER_ID_NB_TX_30DAY_WINDOW"], 2)

    def test_terminal_lag_both_edges_and_expiry(self):
        history = [tx(i, START - days * DAY) for i, days in enumerate((37, 14, 8, 7))]
        state = self.replay(history, [feedback(history[i], int(i != 2)) for i in range(3)])
        self.assertFalse(self.process(state, tx(4)))
        with self.assertRaisesRegex(ValueError, "Incomplete"):
            state.check_end(1)
        row, = self.process(state, feedback(history[3]))
        for days, count, risk in ((1, 1, 1), (7, 2, .5), (30, 3, 2/3)):
            self.assertEqual(row[f"TERMINAL_ID_NB_TX_{days}DAY_WINDOW"], count)
            self.assertAlmostEqual(row[f"TERMINAL_ID_RISK_{days}DAY_WINDOW"], risk)
        self.assertIsNone(state.db.execute("SELECT id FROM history WHERE id=0").fetchone())
        self.assertFalse(self.process(state, feedback(history[3])))

    def test_early_feedback_future_transactions_and_speed_independence(self):
        slow, fast = self.replay(run="slow"), self.replay(run="fast")
        self.assertEqual(self.process(fast, feedback(tx(0))), [])
        times = (START, START + DELAY - 1, START + DELAY)
        burst = self.process(fast, *[tx(i, t, emitted=t // 450) for i, t in reversed(list(enumerate(times)))])
        single = [self.process(slow, tx(i, t, emitted=t))[0] for i, t in enumerate(times[:2])]
        self.assertFalse(self.process(slow, tx(2, times[2])))
        single += self.process(slow, feedback(tx(0)))
        for left, right in zip(burst, single):
            self.assertEqual([left[n] for n in NAMES], [right[n] for n in NAMES])
        self.assertEqual([r["TERMINAL_ID_RISK_1DAY_WINDOW"] for r in burst], [0, 0, 1])
        self.assertEqual(len(burst), 3)
        self.assertEqual(single[0]["run_id"], "slow")
        self.assertEqual(burst[0]["run_id"], "fast")

    def test_incomplete_history_fails_closed(self):
        with self.assertRaisesRegex(ValueError, "historical feedback"):
            self.replay([tx(0, START - 10 * DAY)])

    def test_restart_and_transactional_retry(self):
        state = self.replay()
        self.process(state, tx(0), tx(2))
        state.db.close()
        state = self.replay()
        self.assertTrue(state.initialized)
        writer = GoldWriter(None, state, self.root)
        frame = Mock()
        frame.toLocalIterator.side_effect = lambda: iter([tx(1)])
        with patch.object(writer, "stage", side_effect=OSError("staging failed")):
            with self.assertRaises(OSError):
                writer.process(frame, 1)
        self.assertEqual(state.progress()[1], 1)
        with patch.object(writer, "stage") as stage:
            writer.process(frame, 1)
            writer.process(frame, 1)
            stage.assert_called_once()
            self.assertEqual([r[2] for r in stage.call_args.args[0]], ["1", "2"])
        state.check_end(3)

    def test_recover_upload_already_present(self):
        state = self.replay()
        with state.db:
            state.db.execute("INSERT INTO uploads VALUES('part','gold','expected')")
        fs = Mock()
        fs.exists.return_value = True
        etag = fs.getFileStatus.return_value.getETag
        with patch("fraud_detection.streaming.gold_job.hadoop_path", return_value=("gold", fs)):
            writer = GoldWriter(None, state, self.root)
            etag.return_value = "other"
            with self.assertRaises(ValueError):
                writer.publish()
            etag.return_value = "expected"
            writer.publish()
            self.assertFalse(state.db.execute("SELECT * FROM uploads").fetchall())
            fs.copyFromLocalFile.assert_not_called()

    def test_comparison_rejects_errors(self):
        ref = pd.DataFrame({"TX_DURING_NIGHT": [0, 1], "TX_AMOUNT": [4., 7.]})
        with redirect_stdout(StringIO()):
            self.assertTrue(compare(ref, ref))
            for bad in (ref.iloc[:1], pd.concat([ref, ref]), ref.rename(index={1: 3}),
                        ref.assign(TX_DURING_NIGHT=[1e-14, 1]),
                        ref.assign(TX_AMOUNT=[float("nan"), float("inf")])):
                self.assertFalse(compare(ref, bad))
            with self.assertRaises(ValueError):
                compare(ref, ref.iloc[:, ::-1])
