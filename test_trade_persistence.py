"""Tests for accepted-order persistence failure handling; no DB/broker access."""
import ast
import logging
import pathlib
import unittest
from decimal import Decimal

SOURCE = pathlib.Path(__file__).with_name("bot.py").read_text(encoding="utf-8")
TREE = ast.parse(SOURCE)
NODE = next(
    node for node in TREE.body
    if isinstance(node, ast.FunctionDef) and node.name == "save_trade"
)


class SaveTradePersistenceTests(unittest.TestCase):
    def run_save(self, db_result):
        calls = []
        def fake_db_execute(query, params):
            calls.append((query, params))
            return db_result

        namespace = {
            "db_execute": fake_db_execute,
            "Decimal": Decimal,
            "BASE_AMOUNT": 500.0,
            "EXPIRATION": 1,
            "logging": logging,
        }
        exec(compile(ast.Module(body=[NODE], type_ignores=[]), "bot.py", "exec"), namespace)
        result = namespace["save_trade"](
            98765, "GBPUSD-OTC", "call", "call", 72.0, "test", True
        )
        return result, calls

    def test_successful_commit_returns_true(self):
        result, calls = self.run_save(True)
        self.assertTrue(result)
        self.assertEqual(len(calls), 1)
        self.assertIn("ON CONFLICT (iq_order_id) DO NOTHING", calls[0][0])
        self.assertEqual(calls[0][1][0], "98765")

    def test_failed_commit_returns_false_and_does_not_retry_purchase(self):
        result, calls = self.run_save(False)
        self.assertFalse(result)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][1][0], "98765")


if __name__ == "__main__":
    unittest.main()
