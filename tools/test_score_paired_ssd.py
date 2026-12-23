"""Comparative gate accounting."""

import unittest

from score_paired_ssd import compare


class Paired(unittest.TestCase):
    def test_requires_both_repeats_and_tail_metrics(self):
        fast = {
            "accepted": 100,
            "offered": 100,
            "p99_accepted_ms": 1,
            "p999_accepted_ms": 2,
            "fraction": 1,
        }
        fast["pass"] = True
        slow = dict(fast, p99_accepted_ms=3, p999_accepted_ms=4)
        self.assertEqual(compare([fast] * 2, [slow] * 2), "candidate")
        self.assertEqual(compare([fast, slow], [slow] * 2), "no clear lead")
        self.assertEqual(
            compare([dict(fast, p999_accepted_ms=5)] * 2, [slow] * 2), "no clear lead"
        )
        with self.assertRaises(ValueError):
            compare([fast], [slow] * 2)
        self.assertEqual(
            compare([dict(fast, accepted=99)] * 2, [slow] * 2), "incomplete"
        )
        self.assertEqual(
            compare([dict(fast, **{"pass": False})] * 2, [slow] * 2), "deadline missed"
        )
