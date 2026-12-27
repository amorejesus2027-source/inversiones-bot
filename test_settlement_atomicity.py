"""Regression tests for atomic, idempotent trade settlement.

These tests inspect the production settlement function without importing the
bot or connecting to IQ Option/PostgreSQL.
"""
import ast
import pathlib
import unittest

BOT_SOURCE = pathlib.Path(__file__).with_name("bot.py").read_text(encoding="utf-8")
TREE = ast.parse(BOT_SOURCE)
SETTLE_NODE = next(
    node for node in TREE.body
    if isinstance(node, ast.FunctionDef) and node.name == "settle_pending_trades"
)
SETTLE_SOURCE = ast.get_source_segment(BOT_SOURCE, SETTLE_NODE)


class SettlementAtomicityTests(unittest.TestCase):
    def test_update_is_scoped_to_exact_order_and_unsettled_row(self):
        updates = [
            node for node in ast.walk(SETTLE_NODE)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "execute"
            and node.args
            and isinstance(node.args[0], ast.Constant)
            and isinstance(node.args[0].value, str)
            and "UPDATE trade_history" in node.args[0].value
        ]
        self.assertEqual(len(updates), 1, "expected one guarded settlement UPDATE")
        sql = " ".join(updates[0].args[0].value.lower().split())
        self.assertIn("where id=%s and iq_order_id=%s and outcome is null", sql)
        self.assertIn("set outcome=%s, result_profit=%s, closed_at=%s", sql)

    def test_ai_training_is_after_confirmed_single_row_update(self):
        update_call = SETTLE_SOURCE.index("cur.execute(")
        rowcount_check = SETTLE_SOURCE.index("if updated_rows != 1:")
        continue_after_check = SETTLE_SOURCE.index("continue", rowcount_check)
        commit = SETTLE_SOURCE.index("settle_conn.commit()", update_call)
        ai_label = SETTLE_SOURCE.index("settle_ai_sample(")
        self.assertLess(update_call, commit)
        self.assertLess(commit, rowcount_check)
        self.assertLess(rowcount_check, continue_after_check)
        self.assertLess(continue_after_check, ai_label)

    def test_result_update_does_not_overwrite_existing_outcome(self):
        self.assertIn("AND outcome IS NULL", SETTLE_SOURCE)
        self.assertIn("updated_rows = cur.rowcount", SETTLE_SOURCE)
        self.assertIn("if updated_rows != 1:", SETTLE_SOURCE)

    def test_settlement_transaction_rolls_back_on_exception(self):
        self.assertIn("settle_conn.rollback()", SETTLE_SOURCE)


if __name__ == "__main__":
    unittest.main()
