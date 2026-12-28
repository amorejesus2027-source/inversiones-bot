import unittest
import pandas as pd
from ai_model import FEATURES, MIN_TRAINING_SAMPLES, _validation_metrics, extract_features, _summarize_entry_context

class AIModeFeatureTests(unittest.TestCase):
    def candles(self, n=60):
        rows=[]
        price=1.2500
        for i in range(n):
            o=price
            c=o+(0.0002 if i%3 != 0 else -0.0001)
            rows.append({"from": 1800000000+i*60, "open":o, "high":max(o,c)+0.0001,
                         "low":min(o,c)-0.0001, "close":c, "volume":10})
            price=c
        return pd.DataFrame(rows)

    def test_feature_vector_is_complete_and_finite(self):
        f=extract_features(self.candles())
        self.assertEqual(set(f),set(FEATURES))
        self.assertTrue(all(abs(v)<1e9 for v in f.values()))

    def test_insufficient_candles_returns_empty(self):
        self.assertEqual(extract_features(self.candles(50)),{})

    def test_uses_50_bar_context(self):
        df=self.candles(60)
        base=extract_features(df)
        changed=df.copy()
        changed.loc[changed.index[-40], "close"] += 0.0005
        changed.loc[changed.index[-40], "high"] += 0.0005
        self.assertNotEqual(base, extract_features(changed))

    def test_invalid_ohlc_is_rejected(self):
        df=self.candles()
        df.loc[df.index[-1],"high"]=0.1
        self.assertEqual(extract_features(df),{})


    def test_holdout_model_must_beat_train_only_baseline(self):
        good = _validation_metrics([0.9, 0.8, 0.2, 0.1], [1, 1, 0, 0], 0.5)
        self.assertTrue(good["valid"])
        self.assertLess(good["brier"], good["baseline_brier"])

    def test_holdout_model_is_rejected_when_baseline_is_better(self):
        bad = _validation_metrics([0.1, 0.2, 0.8, 0.9], [1, 1, 0, 0], 0.5)
        self.assertFalse(bad["valid"])

    def test_empty_or_mismatched_holdout_is_rejected(self):
        result = _validation_metrics([0.8], [], 0.5)
        self.assertFalse(result["valid"])


    def test_entry_context_report_groups_only_settled_win_loss_labels(self):
        rows = [("call", {"body_ratio": 0.82}, "win")] * 4
        rows += [("call", {"body_ratio": 0.82}, "loss")] * 2
        rows += [("put", {"body_ratio": 0.82}, "pending")]
        report = _summarize_entry_context(rows, min_samples=5)
        groups = [x for x in report if x["feature"] == "body_ratio"]
        self.assertEqual(len(groups), 1)
        self.assertEqual(groups[0]["direction"], "call")
        self.assertEqual(groups[0]["samples"], 6)
        self.assertEqual(groups[0]["wins"], 4)
        self.assertEqual(groups[0]["losses"], 2)

    def test_entry_context_report_omits_small_groups(self):
        rows = [("put", {"close_position": 0.9}, "win")] * 4
        self.assertEqual(_summarize_entry_context(rows, min_samples=5), [])

if __name__ == "__main__": unittest.main()
