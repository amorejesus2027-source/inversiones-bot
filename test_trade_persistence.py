"""Tests for write-ahead order intent persistence and crash-gap prevention."""
import ast
import logging
import pathlib
import unittest
import uuid
from decimal import Decimal

SOURCE = pathlib.Path(__file__).with_name("bot.py").read_text(encoding="utf-8")
TREE = ast.parse(SOURCE)


def node(name):
    return next(n for n in TREE.body if isinstance(n, ast.FunctionDef) and n.name == name)


class IntentPersistenceTests(unittest.TestCase):
    def run_create(self, db_result):
        calls = []
        def db_execute(query, params):
            calls.append((query, params))
            return db_result
        ns = {"db_execute": db_execute, "uuid": uuid, "Decimal": Decimal,
              "BASE_AMOUNT": 500.0, "EXPIRATION": 1, "logging": logging}
        exec(compile(ast.Module(body=[node("create_trade_intent")], type_ignores=[]), "bot.py", "exec"), ns)
        token = ns["create_trade_intent"]("GBPUSD-OTC", "put", "put", 72, "test")
        return token, calls

    def run_finalize(self, accepted, order_id=None, reason=None, db_result=True):
        calls = []
        def db_execute(query, params):
            calls.append((query, params))
            return db_result
        ns = {"db_execute": db_execute, "logging": logging}
        exec(compile(ast.Module(body=[node("finalize_trade_intent")], type_ignores=[]), "bot.py", "exec"), ns)
        result = ns["finalize_trade_intent"]("token-1", order_id, accepted, reason)
        return result, calls

    def test_intent_is_persisted_as_submitting_before_buy(self):
        token, calls = self.run_create(True)
        self.assertTrue(token)
        self.assertEqual(len(calls), 1)
        sql = " ".join(calls[0][0].lower().split())
        self.assertIn("'submitting'", sql)
        self.assertIn("execution_token", sql)
        self.assertEqual(calls[0][1][-1], token)

    def test_failed_intent_persistence_returns_none(self):
        token, calls = self.run_create(False)
        self.assertIsNone(token)
        self.assertEqual(len(calls), 1)

    def test_accepted_order_attaches_id_to_existing_intent(self):
        result, calls = self.run_finalize(True, "998877")
        self.assertTrue(result)
        sql = " ".join(calls[0][0].lower().split())
        self.assertIn("where execution_token=%s and status='submitting'", sql)
        self.assertEqual(calls[0][1][0], "998877")

    def test_transport_exception_is_unknown_not_rejected(self):
        result, calls = self.run_finalize(False, None, "Exception: socket timeout")
        self.assertTrue(result)
        self.assertEqual(calls[0][1][1], "unknown")

    def test_explicit_rejection_is_rejected(self):
        result, calls = self.run_finalize(False, None, "insufficient balance")
        self.assertTrue(result)
        self.assertEqual(calls[0][1][1], "rejected")

    def test_buy_occurs_only_after_durable_intent(self):
        source = ast.get_source_segment(SOURCE, node("ejecutar"))
        self.assertLess(source.index("create_trade_intent("), source.index("iq.buy("))
        self.assertLess(source.index("if intent_token is None:"), source.index("iq.buy("))


if __name__ == "__main__":
    unittest.main()
