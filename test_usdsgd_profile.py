"""Regression checks for the seven-pair PRACTICE deployment profile."""
from pathlib import Path
import unittest


class SevenPairProfileTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.source = Path(__file__).with_name("bot.py").read_text(encoding="utf-8")

    def test_first_seven_screen_pairs_are_preferred(self):
        expected = ["XAUUSD-OTC", "EURGBP-OTC", "USDCHF-OTC", "AUDCAD-OTC", "GOOGLE/MSFT-OTC", "USDZAR-OTC", "USDSGD-OTC"]
        start = self.source.index("PARES_PREFERIDOS = [")
        end = self.source.index("]", start)
        block = self.source[start:end]
        for pair in expected:
            self.assertIn(f'"{pair}"', block)
        self.assertIn("MAX_PARES = 7", self.source)

    def test_execution_has_second_pair_guard(self):
        self.assertIn("if pair not in set(PARES_PREFERIDOS):", self.source)
        self.assertNotIn('if pair != "GBPUSD-OTC":', self.source)

    def test_fixed_risk_profile_is_preserved(self):
        self.assertIn('BASE_AMOUNT = 500.0', self.source)
        self.assertIn('EXPIRATION = 1', self.source)
        self.assertIn('MAX_TRADES_PER_MINUTE = 1', self.source)
        self.assertIn('candidate.change_balance("PRACTICE")', self.source)


if __name__ == "__main__":
    unittest.main()
