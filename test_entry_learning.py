import unittest

from evolution import _entry_learning_adjustment, apply_entry_learning


class RealOutcomeEntryLearningTests(unittest.TestCase):
    def test_insufficient_samples_do_not_change_entry_score(self):
        result = _entry_learning_adjustment(["win", "loss", "win"], min_samples=8)
        self.assertEqual(result["status"], "INSUFFICIENT_SAMPLE")
        self.assertEqual(result["adjustment"], 0.0)

    def test_winning_history_gives_bounded_positive_adjustment(self):
        result = _entry_learning_adjustment(["win"] * 12 + ["loss"] * 4, min_samples=8)
        self.assertEqual(result["status"], "APPLIED")
        self.assertGreater(result["adjustment"], 0.0)
        self.assertLessEqual(result["adjustment"], 4.0)

    def test_losing_history_gives_bounded_negative_adjustment(self):
        result = _entry_learning_adjustment(["win"] * 4 + ["loss"] * 12, min_samples=8)
        self.assertEqual(result["status"], "APPLIED")
        self.assertLess(result["adjustment"], 0.0)
        self.assertGreaterEqual(result["adjustment"], -4.0)

    def test_invalid_outcomes_are_ignored(self):
        result = _entry_learning_adjustment(["win", "loss", "pending", None], min_samples=2)
        self.assertEqual(result["samples"], 2)
        self.assertEqual(result["wins"], 1)
        self.assertEqual(result["losses"], 1)
        self.assertEqual(result["adjustment"], 0.0)


    def test_active_score_threshold_is_preserved_after_learning(self):
        class Cursor:
            def __enter__(self): return self
            def __exit__(self, *args): return False
            def execute(self, *args): pass
            def fetchall(self):
                return [("call", "PRESION_5_VELAS", 60.0, "win")] * 12 + [
                    ("call", "PRESION_5_VELAS", 60.0, "loss")
                ] * 4
        class Connection:
            closed = 0
            def cursor(self): return Cursor()
            def rollback(self): pass
        diagnostics = {
            "candidates": [{"direction": "call", "logic": "PRESION_5_VELAS", "score": 60.0}],
            "reasons": [],
        }
        result = apply_entry_learning(
            Connection(), "GBPUSD-OTC", diagnostics,
            config={"adaptive_min_score": 70.0, "adaptive_min_margin": 5.0}
        )
        self.assertIsNone(result.get("signal"))
        self.assertIn("score>=70.0", result["reasons"][-1])


if __name__ == "__main__":
    unittest.main()
