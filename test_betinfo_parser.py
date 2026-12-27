import ast
import logging
import math
import pathlib
import unittest

# Load only the pure parser from bot.py: no bot startup, broker, database,
# or unrelated third-party dependencies are imported by these unit tests.
BOT_SOURCE = pathlib.Path(__file__).with_name("bot.py").read_text(encoding="utf-8")
TREE = ast.parse(BOT_SOURCE)
PARSER_NODE = next(
    node for node in TREE.body
    if isinstance(node, ast.FunctionDef) and node.name == "_extract_betinfo_profit"
)
NAMESPACE = {"math": math, "logging": logging}
exec(compile(ast.Module(body=[PARSER_NODE], type_ignores=[]), "bot.py", "exec"), NAMESPACE)
_extract_betinfo_profit = NAMESPACE["_extract_betinfo_profit"]


class BetinfoParserTests(unittest.TestCase):
    def payload(self, order_id, state, profit, deposit=500):
        return (True, {"result": {"data": {str(order_id): {
            "id": order_id, "win": state, "profit": profit, "deposit": deposit
        }}}})

    def test_explicit_loss_is_never_converted_to_win_by_payout(self):
        self.assertEqual(_extract_betinfo_profit(self.payload(14576823497, "loose", 930), 14576823497), -500)

    def test_win_uses_net_payout(self):
        self.assertEqual(_extract_betinfo_profit(self.payload(12, "win", 930), 12), 430)

    def test_draw_is_zero(self):
        self.assertEqual(_extract_betinfo_profit(self.payload(13, "equal", 500), 13), 0)

    def test_wrong_order_id_is_not_accepted(self):
        self.assertIsNone(_extract_betinfo_profit(self.payload(14, "loose", 930), 15))


if __name__ == "__main__":
    unittest.main()
