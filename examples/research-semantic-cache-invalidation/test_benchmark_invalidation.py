"""Unit tests verifying reproducibility and scientific guarantees of the
Montreal YUL Event-Driven Semantic Cache Invalidation benchmark."""

import unittest

from benchmark_invalidation import run_benchmark


class BenchmarkInvalidationTests(unittest.TestCase):
    def test_chaski_achieves_zero_stale_rate_and_lowest_total_cost(self) -> None:
        results = run_benchmark(seed=42, steps=600)
        by_name = {r["strategy"]: r for r in results}

        chaski = by_name["Chaski Event-Driven"]
        ttl = by_name["SemanticCache+TTL"]
        explicit = by_name["ExplicitDepInvalidation"]
        nocache = by_name["NoCache"]

        # Chaski must eliminate stale answers caused by new YUL hotels & category changes
        self.assertEqual(chaski["stale_answer_rate_pct"], 0.0)
        # Chaski must achieve >90% token reduction vs NoCache
        self.assertGreater(chaski["token_reduction_pct"], 90.0)
        # Baselines must suffer stale answers or far higher total cost J
        self.assertGreater(ttl["stale_answer_rate_pct"], 0.0)
        self.assertGreater(explicit["stale_answer_rate_pct"], 0.0)
        self.assertLess(chaski["total_cost_j"], ttl["total_cost_j"])
        self.assertLess(chaski["total_cost_j"], explicit["total_cost_j"])
        self.assertLess(chaski["total_cost_j"], nocache["total_cost_j"])


if __name__ == "__main__":
    unittest.main()
