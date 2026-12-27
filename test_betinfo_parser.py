import unittest
import sys
import types

# Railway instala iqoptionapi desde GitHub; en tests unitarios aislamos
# la importación porque el parser no necesita una conexión real.
try:
    import iqoptionapi.stable_api  # noqa: F401
except ImportError:
    package = types.ModuleType("iqoptionapi")
    stable = types.ModuleType("iqoptionapi.stable_api")
    stable.IQ_Option = type("IQ_Option", (), {})
    package.stable_api = stable
    sys.modules["iqoptionapi"] = package
    sys.modules["iqoptionapi.stable_api"] = stable

from bot import _extract_betinfo_profit

class BetinfoParserTests(unittest.TestCase):
    def payload(self, order_id, state, profit, deposit=500):
        return (True, {"result": {"data": {str(order_id): {
            "id": order_id, "win": state, "profit": profit, "deposit": deposit
        }}}})

    def test_explicit_loss_is_never_converted_to_win_by_payout(self):
        # Reproduce the dangerous shape: loose + payout 930 + deposit 500.
        self.assertEqual(_extract_betinfo_profit(self.payload(14576823497, "loose", 930), 14576823497), -500)

    def test_win_uses_net_payout(self):
        self.assertEqual(_extract_betinfo_profit(self.payload(12, "win", 930), 12), 430)

    def test_draw_is_zero(self):
        self.assertEqual(_extract_betinfo_profit(self.payload(13, "equal", 500), 13), 0)

    def test_wrong_order_id_is_not_accepted(self):
        self.assertIsNone(_extract_betinfo_profit(self.payload(14, "loose", 930), 15))

if __name__ == "__main__":
    unittest.main()
