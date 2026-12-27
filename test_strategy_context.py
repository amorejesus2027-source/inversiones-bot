import unittest
import pandas as pd
from strategy import get_reversal_diagnostics

class StrategyContextTests(unittest.TestCase):
    def candles(self, n=60):
        rows=[]
        price=1.2500
        for i in range(n):
            # Stable drift with alternating pullbacks and a clear final body.
            delta = 0.00018 if i % 4 != 0 else -0.00006
            if i == n-1:
                delta = 0.00030
            o=price; c=o+delta
            rows.append({"from":1800000000+i*60,"open":o,
                         "high":max(o,c)+0.00004,"low":min(o,c)-0.00004,"close":c})
            price=c
        return pd.DataFrame(rows)

    def test_context_20_and_50_are_reported(self):
        d=get_reversal_diagnostics(self.candles())
        self.assertTrue(d.get("context_ready"))
        self.assertIn(d.get("context_20_direction"), ("ALCISTA","BAJISTA","NEUTRAL"))
        self.assertIn(d.get("context_50_direction"), ("ALCISTA","BAJISTA","NEUTRAL"))

    def test_requires_50_closed_candles(self):
        d=get_reversal_diagnostics(self.candles(49))
        self.assertFalse(d.get("context_ready", False))
        self.assertIn("50 velas", d["reasons"][0])

    def test_candidates_expose_soft_context_adjustments(self):
        d = get_reversal_diagnostics(self.candles())
        self.assertTrue(d.get("candidates"))
        for candidate in d["candidates"]:
            self.assertIn("raw_score", candidate)
            self.assertIn("zone_room_penalty", candidate)
            self.assertIn("rebound_risk_penalty", candidate)
            self.assertIn("previous_counter_candle_ratio", candidate)
            self.assertIn("countertrend_penalty", candidate)
            self.assertLessEqual(candidate["score"], candidate["raw_score"])

if __name__ == "__main__": unittest.main()
