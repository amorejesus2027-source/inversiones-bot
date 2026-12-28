"""Static regression checks for history-based settlement recovery."""
import ast
import pathlib
import unittest

BOT_SOURCE = pathlib.Path(__file__).with_name("bot.py").read_text(encoding="utf-8")
TREE = ast.parse(BOT_SOURCE)


class HistoryRecoveryPathTests(unittest.TestCase):
    def test_settlement_uses_bounded_closed_options_history(self):
        node = next(n for n in TREE.body if isinstance(n, ast.FunctionDef)
                    and n.name == "settle_pending_trades")
        source = ast.get_source_segment(BOT_SOURCE, node)
        self.assertIn("_get_recent_options_history_bounded(", source)
        self.assertIn("_extract_betinfo_profit(history_payload, order_id)", source)
        self.assertNotIn("_get_betinfo_bounded(", source)

    def test_history_request_is_bounded_and_read_only(self):
        node = next(n for n in TREE.body if isinstance(n, ast.FunctionDef)
                    and n.name == "_get_recent_options_history_bounded")
        source = ast.get_source_segment(BOT_SOURCE, node)
        self.assertIn("iq.get_optioninfo(int(limit))", source)
        self.assertIn("completed.wait(float(timeout))", source)
        self.assertNotIn("buy(", source)
        self.assertNotIn("buy_multi", source)

    def test_missing_history_is_kept_pending_without_undefined_result_reference(self):
        node = next(n for n in TREE.body if isinstance(n, ast.FunctionDef)
                    and n.name == "settle_pending_trades")
        source = ast.get_source_segment(BOT_SOURCE, node)
        self.assertIn("type(history_payload).__name__", source)
        self.assertNotIn("type(raw_result).__name__", source)
        self.assertNotIn("socket_option_closed", source)

    def test_database_update_remains_idempotent(self):
        node = next(n for n in TREE.body if isinstance(n, ast.FunctionDef)
                    and n.name == "settle_pending_trades")
        source = ast.get_source_segment(BOT_SOURCE, node)
        self.assertIn("AND outcome IS NULL", source)
        self.assertIn("AND iq_order_id=%s", source)


    def test_connection_fails_closed_without_confirmed_practice_mode(self):
        node = next(n for n in TREE.body if isinstance(n, ast.FunctionDef)
                    and n.name == "_confirm_practice_account")
        source = ast.get_source_segment(BOT_SOURCE, node)
        self.assertIn('getattr(candidate, "get_balance_mode", None)', source)
        self.assertIn('!= "PRACTICE"', source)
        self.assertIn("raise ConnectionError", source)

    def test_connect_confirms_practice_before_enabling_global_iq(self):
        node = next(n for n in TREE.body if isinstance(n, ast.FunctionDef)
                    and n.name == "connect")
        source = ast.get_source_segment(BOT_SOURCE, node)
        self.assertIn("_confirm_practice_account(candidate)", source)
        self.assertLess(source.index("_confirm_practice_account(candidate)"),
                        source.index("iq = candidate"))


if __name__ == "__main__":
    unittest.main()
