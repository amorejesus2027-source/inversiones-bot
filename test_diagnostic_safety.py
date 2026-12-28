"""Safety checks for the read-only PRACTICE history diagnostic."""
import ast
import pathlib
import unittest

SOURCE = pathlib.Path(__file__).with_name("diagnostico_historial_iqoption.py").read_text(encoding="utf-8")
TREE = ast.parse(SOURCE)


class DiagnosticSafetyTests(unittest.TestCase):
    def test_diagnostic_never_calls_order_placement(self):
        forbidden = {"buy", "buy_multi", "buy_digital_spot", "buy_order"}
        calls = {
            node.func.attr for node in ast.walk(TREE)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
        }
        self.assertTrue(forbidden.isdisjoint(calls))

    def test_practice_confirmation_is_required(self):
        self.assertIn('IQ_DIAGNOSTIC_ALLOW_PRACTICE', SOURCE)
        self.assertIn('iq.change_balance("PRACTICE")', SOURCE)

    def test_history_request_has_bounded_wait(self):
        self.assertIn('iq.get_optioninfo(10)', SOURCE)
        self.assertIn('history_done.wait(15.0)', SOURCE)
        self.assertIn('request_history', SOURCE)
        self.assertNotIn('iq.api.get_options_v2(', SOURCE)

    def test_individual_betinfo_request_is_bounded_and_read_only(self):
        self.assertIn("iq.get_betinfo(int(sample_order_id))", SOURCE)
        self.assertIn("betinfo_done.wait(15.0)", SOURCE)
        self.assertIn('"individual_betinfo": individual_result', SOURCE)
        self.assertIn("closed_options", SOURCE)

    def test_connection_and_practice_selection_are_bounded(self):
        self.assertIn("socket.setdefaulttimeout(10.0)", SOURCE)
        self.assertIn("connect_done.wait(20.0)", SOURCE)
        self.assertIn("iq.change_balance(\"PRACTICE\")", SOURCE)

    def test_diagnostic_has_no_database_or_order_path(self):
        tree = ast.parse(SOURCE)
        imported = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split(".")[0])
        self.assertTrue({"psycopg2", "sqlalchemy", "sqlite3"}.isdisjoint(imported))
        forbidden = {"buy", "buy_multi", "buy_digital_spot", "buy_order"}
        called = {node.func.attr for node in ast.walk(tree)
                  if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)}
        self.assertTrue(forbidden.isdisjoint(called))
    def test_sensitive_fields_are_redacted(self):
        redact_node = next(n for n in TREE.body if isinstance(n, ast.FunctionDef) and n.name == "redact")
        namespace = {"SENSITIVE_KEY": __import__("re").compile(
            r"(password|passwd|token|cookie|authorization|email|balance_id|account_id|user_id|ssid|session)",
            __import__("re").IGNORECASE)}
        exec(compile(ast.Module(body=[redact_node], type_ignores=[]), "diagnostic.py", "exec"), namespace)
        clean = namespace["redact"]({
            "msg": {"id": 123, "active": "GBPUSD", "amount": 500},
            "user_id": "private", "ssid": "secret", "token": "secret"
        })
        self.assertEqual(clean["msg"]["id"], 123)
        self.assertEqual(clean["msg"]["active"], "GBPUSD")
        self.assertEqual(clean["user_id"], "[REDACTED]")
        self.assertEqual(clean["ssid"], "[REDACTED]")
        self.assertEqual(clean["token"], "[REDACTED]")


if __name__ == "__main__":
    unittest.main()
