"""Regression checks for the USDSGD-only deployment profile."""
from pathlib import Path
import unittest


class USDSGDProfileTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.source = Path(__file__).with_name("bot.py").read_text(encoding="utf-8")

    def test_usdsgd_and_xauusd_are_preferred(self):
        self.assertIn('PARES_PREFERIDOS = ["USDSGD-OTC", "XAUUSD-OTC"]', self.source)
        self.assertIn('MAX_PARES = 2', self.source)

    def test_execution_has_second_pair_guard(self):
        self.assertIn('if pair not in {"USDSGD-OTC", "XAUUSD-OTC"}:', self.source)
        self.assertNotIn('if pair != "GBPUSD-OTC":', self.source)

    def test_fixed_risk_profile_is_preserved(self):
        self.assertIn('BASE_AMOUNT = 500.0', self.source)
        self.assertIn('EXPIRATION = 1', self.source)
        self.assertIn('MAX_TRADES_PER_MINUTE = 1', self.source)
        self.assertIn('candidate.change_balance("PRACTICE")', self.source)


if __name__ == "__main__":
    unittest.main()
