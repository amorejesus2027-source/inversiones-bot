import math
import unittest

import pandas as pd

from ai_model import FEATURES, _sigmoid, _validation_metrics, extract_features


class AIModelFeatureTests(unittest.TestCase):
    def make_candles(self, count=60):
        rows = []
        price = 1.2500
        for i in range(count):
            open_price = price
            close_price = price + (0.0002 if i % 3 else -0.0001)
            rows.append({
                "from": 1_800_000_000 + i * 60,
                "open": open_price,
                "high": max(open_price, close_price) + 0.0001,
                "low": min(open_price, close_price) - 0.0001,
                "close": close_price,
                "volume": 10,
            })
            price = close_price
        return pd.DataFrame(rows)

    def test_feature_vector_is_complete_and_finite(self):
        features = extract_features(self.make_candles())
        self.assertEqual(set(features), set(FEATURES))
        self.assertEqual(len(features), len(FEATURES))
        self.assertTrue(all(math.isfinite(value) for value in features.values()))

    def test_insufficient_candles_returns_empty(self):
        self.assertEqual(extract_features(self.make_candles(50)), {})

    def test_features_change_when_a_candle_in_the_context_changes(self):
        candles = self.make_candles()
        baseline = extract_features(candles)
        changed = candles.copy()
        index = changed.index[-40]
        changed.loc[index, "close"] += 0.0005
        changed.loc[index, "high"] += 0.0005
        self.assertNotEqual(baseline, extract_features(changed))

    def test_invalid_ohlc_is_rejected(self):
        candles = self.make_candles()
        candles.loc[candles.index[-1], "high"] = 0.1
        self.assertEqual(extract_features(candles), {})

    def test_sigmoid_is_bounded_and_monotonic(self):
        values = [_sigmoid(value) for value in (-100, -2, 0, 2, 100)]
        self.assertTrue(all(0.0 < value < 1.0 for value in values))
        self.assertEqual(values, sorted(values))
        self.assertAlmostEqual(values[2], 0.5)


    def test_validation_requires_improvement_over_train_only_baseline(self):
        better = _validation_metrics([0.9, 0.8, 0.2, 0.1], [1, 1, 0, 0], 0.5)
        self.assertTrue(better["valid"])
        self.assertLess(better["brier"], better["baseline_brier"])

    def test_validation_rejects_model_that_does_not_beat_baseline(self):
        worse = _validation_metrics([0.1, 0.2, 0.8, 0.9], [1, 1, 0, 0], 0.5)
        self.assertFalse(worse["valid"])

    def test_validation_rejects_empty_or_mismatched_data(self):
        result = _validation_metrics([0.8], [], 0.5)
        self.assertFalse(result["valid"])


if __name__ == "__main__":
    unittest.main()
