"""Regression tests for safe IQ Option settlement recovery.

The parser is loaded from bot.py's AST so these tests do not import the live
trading bot or connect to IQ Option/PostgreSQL.
"""
import ast
import logging
import math
import pathlib
import unittest


BOT_SOURCE = pathlib.Path(__file__).with_name("bot.py").read_text(encoding="utf-8")
TREE = ast.parse(BOT_SOURCE)
PARSER_NODE = next(
    node for node in TREE.body
    if isinstance(node, ast.FunctionDef) and node.name == "_extract_betinfo_profit"
)
NAMESPACE = {"math": math, "logging": logging}
exec(compile(ast.Module(body=[PARSER_NODE], type_ignores=[]), "bot.py", "exec"), NAMESPACE)
extract_profit = NAMESPACE["_extract_betinfo_profit"]


class BetinfoProfitTests(unittest.TestCase):
    def test_accepts_matching_terminal_win_and_converts_payout_to_net(self):
        response = (True, {"result": {"data": {"123": {
            "id": 123, "win": "win", "deposit": 500, "profit": 900
        }}}})
        self.assertEqual(extract_profit(response, 123), 400.0)

    def test_accepts_matching_terminal_loss_as_negative_deposit(self):
        response = (True, {"result": {"data": {"123": {
            "id": 123, "win": "loose", "deposit": 500, "profit": 0
        }}}})
        self.assertEqual(extract_profit(response, 123), -500.0)

    def test_accepts_draw_as_zero(self):
        response = (True, {"result": {"data": {"123": {
            "id": 123, "win": "equal", "deposit": 500
        }}}})
        self.assertEqual(extract_profit(response, 123), 0.0)

    def test_rejects_response_for_another_order_id(self):
        response = (True, {"result": {"data": {"456": {
            "id": 456, "win": "win", "deposit": 500, "profit": 900
        }}}})
        self.assertIsNone(extract_profit(response, 123))

    def test_rejects_mismatched_internal_id_even_when_outer_key_matches(self):
        response = (True, {"result": {"data": {"123": {
            "id": 456, "win": "win", "deposit": 500, "profit": 900
        }}}})
        self.assertIsNone(extract_profit(response, 123))

    def test_rejects_missing_internal_id(self):
        response = (True, {"result": {"data": {"123": {
            "win": "win", "deposit": 500, "profit": 900
        }}}})
        self.assertIsNone(extract_profit(response, 123))

    def test_accepts_matching_internal_id_as_string(self):
        response = (True, {"result": {"data": {"123": {
            "id": "123", "win": "win", "deposit": 500, "profit": 900
        }}}})
        self.assertEqual(extract_profit(response, 123), 400.0)

    def test_rejects_nonterminal_or_unknown_state(self):
        response = (True, {"result": {"data": {"123": {
            "id": 123, "win": "pending", "deposit": 500, "profit": 0
        }}}})
        self.assertIsNone(extract_profit(response, 123))

    def test_rejects_failed_or_missing_betinfo_response(self):
        self.assertIsNone(extract_profit((False, None), 123))
        self.assertIsNone(extract_profit(None, 123))

    def test_rejects_non_finite_win_profit(self):
        response = (True, {"result": {"data": {"123": {
            "id": 123, "win": "win", "deposit": 500, "profit": float("nan")
        }}}})
        self.assertIsNone(extract_profit(response, 123))


class OldOrderRecoveryPathTests(unittest.TestCase):
    def test_old_uncached_orders_reach_bounded_betinfo_lookup(self):
        settle = next(
            node for node in TREE.body
            if isinstance(node, ast.FunctionDef) and node.name == "settle_pending_trades"
        )
        source = ast.get_source_segment(BOT_SOURCE, settle)
        self.assertIn("_extract_betinfo_profit(history_payload, order_id)", source)
        self.assertIn("_get_recent_options_history_bounded(", source)
        self.assertNotIn("_get_betinfo_bounded(int(order_id))", source)

    def test_database_update_remains_idempotent(self):
        settle = next(
            node for node in TREE.body
            if isinstance(node, ast.FunctionDef) and node.name == "settle_pending_trades"
        )
        source = ast.get_source_segment(BOT_SOURCE, settle)
        self.assertIn("AND outcome IS NULL", source)
        self.assertIn("AND iq_order_id=%s", source)


if __name__ == "__main__":
    unittest.main()
