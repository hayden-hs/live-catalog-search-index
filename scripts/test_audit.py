"""Adversarial checks for the offline verifier using small in-memory examples."""

import json
import unittest
from pathlib import Path
from unittest.mock import patch

import audit
import report


class EvidenceChecks(unittest.TestCase):
    def test_nearest_rank(self):
        got = audit.distribution(list(range(1000, 101000, 1000)))
        self.assertEqual(
            got, {"observations": 100, "max_ms": 100, "p50_ms": 50, "p95_ms": 95, "p99_ms": 99}
        )
        with self.assertRaises(audit.InvalidRun):
            audit.distribution([-1, 1])

    def test_wrong_summary(self):
        with self.assertRaisesRegex(audit.InvalidRun, "reported"):
            audit.compare({"count": 129}, {"count": 128})

    def test_two_stores_agree_but_both_are_stale(self):
        # A one-row catalog would change from 536 to 572 cents on the first update.
        stale = "1 536 17 1 0 536 17 1 0 1".split()
        correct = "1 572 19 2 1 572 19 2 1 2".split()
        with patch.object(audit, "rows", return_value=[stale]):
            with self.assertRaisesRegex(audit.InvalidRun, "listing mismatch"):
                audit.final_state(None, 1, 1)
        with patch.object(audit, "rows", return_value=[correct]):
            self.assertEqual(audit.final_state(None, 1, 1), 1)

    def test_unaccounted_redelivery(self):
        t = {
            "old_pid": 5,
            "new_pid": 6,
            "exit_observed_us": 4,
            "relaunch_us": 8,
            "stale_sent": 1000,
        }
        data = [
            r.split() for r in ["1 5 3 10 0 0 true", "2 6 10 10 9 0 false", "3 6 11 0 0 1000 false"]
        ]
        with patch.object(audit, "rows", return_value=data):
            with self.assertRaisesRegex(audit.InvalidRun, "redelivery"):
                audit.catalog_batches(None, t, 20)

    def test_published_table_matches_saved_runs(self):
        root = Path(__file__).resolve().parents[1]
        runs = json.loads((root / "results/reference.json").read_text(encoding="utf-8"))
        self.assertIn(report.table(runs), (root / "README.md").read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
