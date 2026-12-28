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

    def legacy_history(self, order_id, state, amount=500, win_amount=0):
        return {
            "name": "api_game_getoptions_result",
            "msg": {
                "isSuccessful": True,
                "statusCode": 200,
                "result": {
                    "closed_options": [{
                        "id": [order_id],
                        "active": "USDCHF-OTC",
                        "amount": amount,
                        "win_amount": win_amount,
                        "win": state,
                        "option_type": "turbo",
                    }],
                    "open_options": [],
                },
            },
        }

    def test_explicit_loss_is_never_converted_to_win_by_payout(self):
        self.assertEqual(_extract_betinfo_profit(self.payload(14576823497, "loose", 930), 14576823497), -500)

    def test_win_uses_net_payout(self):
        self.assertEqual(_extract_betinfo_profit(self.payload(12, "win", 930), 12), 430)

    def test_draw_is_zero(self):
        self.assertEqual(_extract_betinfo_profit(self.payload(13, "equal", 500), 13), 0)

    def test_wrong_order_id_is_not_accepted(self):
        self.assertIsNone(_extract_betinfo_profit(self.payload(14, "loose", 930), 15))

    def test_observed_legacy_history_win_amount_is_gross_payout(self):
        self.assertEqual(_extract_betinfo_profit(self.legacy_history(14578977643, "win", 500, 890), 14578977643), 390)

    def test_observed_legacy_history_loss_is_negative_stake(self):
        self.assertEqual(_extract_betinfo_profit(self.legacy_history(14578973514, "loose", 500, 0), 14578973514), -500)

    def test_legacy_history_requires_exact_id(self):
        self.assertIsNone(_extract_betinfo_profit(self.legacy_history(14578977643, "win", 500, 890), 14578977644))

    def test_legacy_history_does_not_accept_unknown_state(self):
        self.assertIsNone(_extract_betinfo_profit(self.legacy_history(14578977643, "pending", 500, 890), 14578977643))


if __name__ == "__main__":
    unittest.main()class BetinfoParserTests(unittest.TestCase):
    def history(self, order_id, state, amount=500, payout=0):
        return {"name":"api_game_getoptions_result","msg":{
            "isSuccessful":True,"statusCode":200,"result":{"closed_options":[{
                "id":[order_id],"active":"USDCHF-OTC","amount":amount,
                "win_amount":payout,"win":state,"option_type":"turbo"
            }],"open_options":[]}}}

    def test_observed_history_win_is_gross_payout_minus_stake(self):
        self.assertEqual(_extract_betinfo_profit(self.history(14578977643,"win",500,890),14578977643),390)

    def test_observed_history_loss_is_negative_stake(self):
        self.assertEqual(_extract_betinfo_profit(self.history(14578973514,"loose",500,0),14578973514),-500)

    def test_draw_is_zero(self):
        self.assertEqual(_extract_betinfo_profit(self.history(13,"equal",500,500),13),0)

    def test_requires_exact_order_id(self):
        self.assertIsNone(_extract_betinfo_profit(self.history(14,"loose"),15))

    def test_rejects_unknown_or_open_state(self):
        self.assertIsNone(_extract_betinfo_profit(self.history(14,"pending",500,890),14))

    def test_rejects_duplicate_order_id_records(self):
        response=self.history(14,"win",500,890)
        response["msg"]["result"]["closed_options"].append(response["msg"]["result"]["closed_options"][0])
        self.assertIsNone(_extract_betinfo_profit(response,14))

    def test_rejects_failed_envelope(self):
        response=self.history(14,"win",500,890)
        response["msg"]["isSuccessful"]=False
        self.assertIsNone(_extract_betinfo_profit(response,14))

    def test_rejects_non_finite_or_missing_payout(self):
        self.assertIsNone(_extract_betinfo_profit(self.history(14,"win",500,float("nan")),14))
        response=self.history(14,"win",500,0)
        self.assertIsNone(_extract_betinfo_profit(response,14))


if __name__ == "__main__":
    unittest.main()
