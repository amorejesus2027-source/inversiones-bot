import unittest

from evolution import _rate, _profit, _candidate_threshold


class EvolutionValidationTests(unittest.TestCase):
    def test_rate_uses_only_rows_at_or_above_threshold(self):
        rows = [
            ("GBPUSD-OTC", "call", 20.0, "win", 1.0, None),
            ("GBPUSD-OTC", "call", 45.0, "loss", -1.0, None),
            ("GBPUSD-OTC", "call", 70.0, "win", 1.0, None),
        ]
        result = _rate(rows, 40.0)
        self.assertEqual(result["n"], 2)
        self.assertEqual(result["wins"], 1)
        self.assertAlmostEqual(result["rate"], 0.5)

    def test_profit_uses_only_rows_at_or_above_threshold(self):
        rows = [
            ("GBPUSD-OTC", "call", 20.0, "win", 5.0, None),
            ("GBPUSD-OTC", "call", 45.0, "loss", -3.0, None),
            ("GBPUSD-OTC", "call", 70.0, "win", 7.0, None),
        ]
        self.assertEqual(_profit(rows, 40.0), 4.0)

    def test_candidate_threshold_is_bounded_to_five_points(self):
        rows = [
            ("GBPUSD-OTC", "call", float(i), "win" if i % 2 else "loss", 0.0, None)
            for i in range(1, 101)
        ]
        candidate = _candidate_threshold(rows, 40.0)
        self.assertIsNotNone(candidate)
        self.assertGreaterEqual(candidate[1], 35.0)
        self.assertLessEqual(candidate[1], 45.0)

    def test_candidate_requires_sufficient_training_volume(self):
        rows = [
            ("USDCHF-OTC", "put", float(i), "win", 1.0, None)
            for i in range(1, 20)
        ]
        self.assertIsNone(_candidate_threshold(rows, 40.0))

    def test_candidate_respects_active_strategy_score_floor(self):
        rows = [
            ("GBPUSD-OTC", "call", 45.0 + (i - 1) * 0.55, "win" if i % 3 else "loss", 1.0, None)
            for i in range(1, 101)
        ]
        candidate = _candidate_threshold(rows, 53.5, min_threshold=53.5)
        self.assertIsNotNone(candidate)
        self.assertGreaterEqual(candidate[1], 53.5)
        self.assertLessEqual(candidate[1], 58.5)

    def test_candidate_returns_none_when_floor_exceeds_upper_bound(self):
        rows = [
            ("GBPUSD-OTC", "put", float(i), "win", 1.0, None)
            for i in range(1, 101)
        ]
        self.assertIsNone(_candidate_threshold(rows, 95.0, min_threshold=95.1))


if __name__ == "__main__":
    unittest.main()
