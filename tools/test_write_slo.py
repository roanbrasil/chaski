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
