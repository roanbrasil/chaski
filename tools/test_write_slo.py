"""Regression checks for offered-load accounting."""

import unittest

from check_write_slo import score


class WriteSlo(unittest.TestCase):
    def setUp(self):
        self.row = {
            "arrival": 0,
            "status": 202,
            "sequence": 1,
            "total_ms": 1,
            "dispatch_lag_ms": 0,
        }

    def test_streams_have_independent_sequences(self):
        rows = [self.row, {**self.row, "stream": "second", "arrival": 1}]
        self.assertTrue(score(rows, 2, 10, 1)["pass"])
        rows[1]["sequence"] = 2
        with self.assertRaises(ValueError):
            score(rows, 2, 10, 1)

    def test_deadline_and_errors(self):
        rows = [
            self.row,
            {**self.row, "arrival": 1, "status": 429, "sequence": 0},
            {**self.row, "arrival": 2, "status": 0, "sequence": 0},
            {**self.row, "arrival": 3, "total_ms": 2, "sequence": 2},
        ]
        result = score(rows, 4, 1, 0.99)
        self.assertFalse(result["pass"])
        self.assertEqual(result["fraction"], 0.25)
        self.assertEqual(result["refused"], 1)
        self.assertEqual(result["errors"], 1)
        self.assertTrue(score(rows, 4, 2, 0.5)["pass"])

    def test_dispatch_wait_is_included_in_deadline(self):
        result = score(
            [{**self.row, "total_ms": 105, "dispatch_lag_ms": 100}], 1, 10, 1
        )
        self.assertFalse(result["pass"])
        self.assertEqual(result["p99_dispatch_lag_ms"], 100)
        self.assertEqual(result["p99_accepted_call_ms"], 5)
        self.assertEqual(result["max_accepted_ms"], 105)

    def test_refusals_have_no_success_percentile(self):
        result = score([{**self.row, "status": 429, "sequence": 0}], 1, 10, 1)
        self.assertIsNone(result["p99_accepted_call_ms"])
        self.assertIsNone(result["max_accepted_ms"])
        self.assertFalse(result["pass"])

    def test_misses_follow_scheduled_order_including_refusals(self):
        rows = [
            {**self.row, "arrival": 2, "status": 429, "sequence": 0},
            self.row,
            {**self.row, "arrival": 3, "status": 0, "sequence": 0},
            {**self.row, "arrival": 1, "sequence": 2, "total_ms": 11},
            {**self.row, "arrival": 4, "sequence": 3},
        ]
        result = score(rows, 5, 10, 0.99)
        self.assertEqual(result["longest_miss_streak"], 3)
        self.assertEqual(result["p999_accepted_ms"], 11)

    def test_one_late_success_in_a_thousand(self):
        rows = [{**self.row, "arrival": i, "sequence": i + 1} for i in range(1000)]
        rows[-1]["total_ms"] = 500
        result = score(rows, 1000, 100, 0.999)
        self.assertTrue(result["pass"])
        self.assertEqual(result["max_accepted_ms"], 500)
        self.assertEqual(result["p999_accepted_ms"], 1)

    def test_incomplete_or_invalid_trace(self):
        for rows in (
            [self.row],
            [self.row, self.row],
            [self.row, {**self.row, "arrival": 1}],
            [self.row, {**self.row, "arrival": 1, "sequence": 3}],
            [self.row, {**self.row, "arrival": 1, "sequence": 2, "total_ms": "nan"}],
        ):
            with self.assertRaises(ValueError):
                score(rows, 2, 1, 0.9)


if __name__ == "__main__":
    unittest.main()
