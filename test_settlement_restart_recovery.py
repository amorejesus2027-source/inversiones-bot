"""Restart-recovery integration tests using a persistent in-memory PostgreSQL fake.

The settlement function is loaded from bot.py's AST. No real broker, database,
Railway service, or trading account is accessed.
"""
import ast
import datetime as dt
import logging
import math
import pathlib
import time
import unittest

BOT_SOURCE = pathlib.Path(__file__).with_name("bot.py").read_text(encoding="utf-8")
TREE = ast.parse(BOT_SOURCE)
SETTLE_NODE = next(
    node for node in TREE.body
    if isinstance(node, ast.FunctionDef) and node.name == "settle_pending_trades"
)
PARSER_NODE = next(
    node for node in TREE.body
    if isinstance(node, ast.FunctionDef) and node.name == "_extract_betinfo_profit"
)

HISTORY_SHAPE_NODE = next(
    node for node in TREE.body
    if isinstance(node, ast.FunctionDef) and node.name == "_history_payload_shape"
)


class FakeDatabase:
    def __init__(self):
        self.trade = {
            "id": 701,
            "iq_order_id": "8800701",
            "pair": "GBPUSD-OTC",
            "created_at": dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=10),
            "status": "accepted",
            "outcome": None,
            "result_profit": None,
            "closed_at": None,
        }
        self.update_attempts = 0
        self.commits = 0
        self.rollbacks = 0

    def connect(self, *args, **kwargs):
        return FakeConnection(self)


class FakeCursor:
    def __init__(self, db):
        self.db = db
        self.rows = []
        self.rowcount = -1

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, query, params=None):
        normalized = " ".join(query.lower().split())
        self.rowcount = -1
        if "with recent as" in normalized:
            trade = self.db.trade
            if trade["status"] == "accepted" and trade["outcome"] is None:
                self.rows = [(
                    trade["id"], trade["iq_order_id"], trade["pair"], trade["created_at"]
                )]
            else:
                self.rows = []
        elif "select count(*), min(created_at)" in normalized:
            trade = self.db.trade
            count = int(trade["status"] == "accepted" and trade["outcome"] is None)
            self.rows = [(count, trade["created_at"] if count else None)]
        elif "update trade_history" in normalized:
            self.db.update_attempts += 1
            outcome, profit, closed_at, row_id, order_id = params
            trade = self.db.trade
            if (trade["id"] == row_id and trade["iq_order_id"] == order_id
                    and trade["outcome"] is None):
                trade["outcome"] = outcome
                trade["result_profit"] = profit
                trade["closed_at"] = closed_at
                self.rowcount = 1
            else:
                self.rowcount = 0
        else:
            raise AssertionError("Unexpected SQL in settlement test: " + normalized[:160])

    def fetchall(self):
        return list(self.rows)

    def fetchone(self):
        return self.rows[0]


class FakeConnection:
    def __init__(self, db):
        self.db = db
        self.autocommit = True

    def cursor(self):
        return FakeCursor(self.db)

    def commit(self):
        self.db.commits += 1

    def rollback(self):
        self.db.rollbacks += 1

    def close(self):
        pass


class FakePsycopg:
    def __init__(self, db):
        self.db = db

    def connect(self, *args, **kwargs):
        return self.db.connect(*args, **kwargs)


class FakeIQ:
    class API:
        socket_option_closed = {}

    api = API()


def make_settlement(db, broker_response):
    namespace = {
        "time": time,
        "datetime": dt.datetime,
        "timezone": dt.timezone,
        "timedelta": dt.timedelta,
        "os": __import__("os"),
        "logging": logging,
        "math": math,
        "RESULT_CHECK_INTERVAL": 0,
        "LAST_RESULT_CHECK": 0,
        "LAST_SETTLEMENT_ROW_ID": 0,
        "MAX_SETTLEMENTS_PER_PASS": 4,
        # Settlement is read-only; enable the normal bounded-history path in
        # this isolated fixture instead of the observability-only probe branch.
        "TRADING_ENABLED": True,
        "EXPIRATION": 1,
        "DATABASE_URL": "postgresql://fake/test",
        "iq": FakeIQ(),
        "psycopg2": FakePsycopg(db),
        "_get_recent_options_history_bounded": lambda **kwargs: broker_response,
        "_extract_betinfo_profit": None,
        "_extract_iqoption_profit": lambda result: None,
        "settle_ai_sample": lambda *args: False,
        "train_from_settled": lambda *args: None,
    }
    exec(compile(ast.Module(body=[PARSER_NODE, HISTORY_SHAPE_NODE], type_ignores=[]), "bot.py", "exec"), namespace)
    exec(compile(ast.Module(body=[SETTLE_NODE], type_ignores=[]), "bot.py", "exec"), namespace)
    namespace["_extract_betinfo_profit"] = namespace["_extract_betinfo_profit"]
    return namespace["settle_pending_trades"]


def win_response():
    # Match the observed IQ Option legacy history envelope exactly:
    # msg.result.closed_options with the order ID inside a list.
    return (True, {
        "name": "api_game_getoptions_result",
        "msg": {
            "isSuccessful": True,
            "statusCode": 200,
            "result": {
                "closed_options": [{
                    "id": [8800701],
                    "active": "GBPUSD-OTC",
                    "amount": 500,
                    "win_amount": 890,
                    "win": "win",
                    "option_type": "turbo",
                }],
                "open_options": [],
            },
        },
    })


def loss_response():
    return (True, {
        "name": "api_game_getoptions_result",
        "msg": {
            "isSuccessful": True,
            "statusCode": 200,
            "result": {
                "closed_options": [{
                    "id": [8800701],
                    "active": "GBPUSD-OTC",
                    "amount": 500,
                    "win_amount": 0,
                    "win": "loose",
                    "option_type": "turbo",
                }],
                "open_options": [],
            },
        },
    })


class RestartRecoveryTests(unittest.TestCase):
    def test_pending_order_is_recovered_after_process_restart(self):
        db = FakeDatabase()

        # Process A sees the durable pending row but the broker is unavailable.
        first_process = make_settlement(db, None)
        first_process()
        self.assertIsNone(db.trade["outcome"])
        self.assertEqual(db.update_attempts, 0)

        # Simulate a fresh Worker: all Python globals and in-memory caches reset.
        # The only surviving state is the database row.
        second_process = make_settlement(db, win_response())
        second_process()

        self.assertEqual(db.trade["outcome"], "win")
        self.assertEqual(db.trade["result_profit"], 390.0)
        self.assertIsNotNone(db.trade["closed_at"])
        self.assertEqual(db.update_attempts, 1)


    def test_observed_legacy_history_loss_is_settled_as_negative_stake(self):
        db = FakeDatabase()
        settle = make_settlement(db, loss_response())
        settle()
        self.assertEqual(db.trade["outcome"], "loss")
        self.assertEqual(db.trade["result_profit"], -500.0)
        self.assertEqual(db.update_attempts, 1)

    def test_restarted_process_does_not_settle_an_already_closed_order_again(self):
        db = FakeDatabase()
        settle = make_settlement(db, win_response())
        settle()
        self.assertEqual(db.trade["outcome"], "win")
        self.assertEqual(db.update_attempts, 1)

        # A second independent process reads from DB and sees no pending order.
        restarted = make_settlement(db, win_response())
        restarted()
        self.assertEqual(db.update_attempts, 1)
        self.assertEqual(db.trade["result_profit"], 390.0)


if __name__ == "__main__":
    unittest.main()
