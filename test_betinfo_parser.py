import ast
import logging
import math
import pathlib
import unittest

BOT_SOURCE = pathlib.Path(__file__).with_name("bot.py").read_text(encoding="utf-8")
TREE = ast.parse(BOT_SOURCE)
PARSER_NODE = next(node for node in TREE.body
                   if isinstance(node, ast.FunctionDef) and node.name == "_extract_betinfo_profit")
NAMESPACE = {"math": math, "logging": logging}
exec(compile(ast.Module(body=[PARSER_NODE], type_ignores=[]), "bot.py", "exec"), NAMESPACE)
extract_profit = NAMESPACE["_extract_betinfo_profit"]


def history(order_id, state, amount=500, payout=0):
    return {"name": "api_game_getoptions_result", "msg": {
        "isSuccessful": True, "statusCode": 200, "result": {
            "closed_options": [{
                "id": [order_id], "active": "USDCHF-OTC", "amount": amount,
                "win_amount": payout, "win": state, "option_type": "turbo"
            }],
            "open_options": []
        }
    }}


class ClosedOptionsParserTests(unittest.TestCase):
    def test_win_uses_observed_gross_payout_minus_stake(self):
        self.assertEqual(extract_profit(history(14578977643, "win", 500, 890), 14578977643), 390)

    def test_loss_is_negative_stake(self):
        self.assertEqual(extract_profit(history(14578973514, "loose", 500, 0), 14578973514), -500)

    def test_draw_is_zero(self):
        self.assertEqual(extract_profit(history(13, "equal", 500, 500), 13), 0)

    def test_requires_exact_id(self):
        self.assertIsNone(extract_profit(history(14, "win", 500, 890), 15))

    def test_rejects_unknown_or_open_state(self):
        self.assertIsNone(extract_profit(history(14, "pending", 500, 890), 14))

    def test_rejects_duplicate_id(self):
        response = history(14, "win", 500, 890)
        response["msg"]["result"]["closed_options"].append(response["msg"]["result"]["closed_options"][0])
        self.assertIsNone(extract_profit(response, 14))

    def test_rejects_failed_envelope(self):
        response = history(14, "win", 500, 890)
        response["msg"]["isSuccessful"] = False
        self.assertIsNone(extract_profit(response, 14))

    def test_rejects_missing_or_nonfinite_payout(self):
        self.assertIsNone(extract_profit(history(14, "win", 500, float("nan")), 14))
        self.assertIsNone(extract_profit(history(14, "win", 500, 0), 14))


class SettlementPathTests(unittest.TestCase):
    def test_uses_one_bounded_history_request_and_no_individual_betinfo(self):
        node = next(n for n in TREE.body if isinstance(n, ast.FunctionDef)
                    and n.name == "settle_pending_trades")
        source = ast.get_source_segment(BOT_SOURCE, node)
        self.assertIn("_get_recent_options_history_bounded(", source)
        self.assertIn("_extract_betinfo_profit(history_payload, order_id)", source)
        self.assertNotIn("_get_betinfo_bounded(", source)

    def test_update_remains_scoped_and_idempotent(self):
        node = next(n for n in TREE.body if isinstance(n, ast.FunctionDef)
                    and n.name == "settle_pending_trades")
        source = ast.get_source_segment(BOT_SOURCE, node)
        self.assertIn("AND outcome IS NULL", source)
        self.assertIn("AND iq_order_id=%s", source)


if __name__ == "__main__":
    unittest.main()
