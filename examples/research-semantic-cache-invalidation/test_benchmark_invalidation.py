"""Unit tests verifying reproducibility and scientific guarantees of the
Montreal YUL Event-Driven Semantic Cache Invalidation benchmark."""

import unittest

from benchmark_invalidation import run_benchmark


class BenchmarkInvalidationTests(unittest.TestCase):
    def test_chaski_achieves_zero_stale_rate_and_lowest_total_cost(self) -> None:
        results = run_benchmark(seed=42, steps=600)
        by_name = {r["strategy"]: r for r in results}

        chaski_bbox = by_name["Chaski Event-Driven (Static BBox)"]
        chaski_rk = by_name["Chaski Event-Driven (Dynamic R_k)"]
        ttl = by_name["SemanticCache+TTL"]
        explicit = by_name["ExplicitDepInvalidation"]
        nocache = by_name["NoCache"]

        # Both Chaski modes must eliminate stale answers completely
        self.assertEqual(chaski_bbox["stale_answer_rate_pct"], 0.0)
        self.assertEqual(chaski_rk["stale_answer_rate_pct"], 0.0)
        # Dynamic R_k must eliminate all false spatial invalidations (0!)
        self.assertEqual(chaski_rk["false_invalidations"], 0)
        self.assertLess(chaski_rk["false_invalidations"], chaski_bbox["false_invalidations"])
        # Dynamic R_k must achieve >95% token reduction and lowest total cost J
        self.assertGreater(chaski_rk["token_reduction_pct"], 95.0)
        self.assertGreater(ttl["stale_answer_rate_pct"], 0.0)
        self.assertGreater(explicit["stale_answer_rate_pct"], 0.0)
        self.assertLess(chaski_rk["total_cost_j"], chaski_bbox["total_cost_j"])
        self.assertLess(chaski_rk["total_cost_j"], ttl["total_cost_j"])
        self.assertLess(chaski_rk["total_cost_j"], explicit["total_cost_j"])
        self.assertLess(chaski_rk["total_cost_j"], nocache["total_cost_j"])


if __name__ == "__main__":
    unittest.main()
