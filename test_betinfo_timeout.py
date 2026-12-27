"""Timeout isolation tests for the bounded betinfo request.

Loads only _get_betinfo_bounded from bot.py's AST. No broker, database,
or trading-bot startup is imported or executed.
"""
import ast
import logging
import pathlib
import threading
import time
import unittest

BOT_SOURCE = pathlib.Path(__file__).with_name("bot.py").read_text(encoding="utf-8")
TREE = ast.parse(BOT_SOURCE)
NODE = next(
    node for node in TREE.body
    if isinstance(node, ast.FunctionDef) and node.name == "_get_betinfo_bounded"
)


class FakeGameBetinfo:
    def __init__(self):
        self.isSuccessful = None
        self.dict = None


class FakeAPI:
    def __init__(self, release_event=None, payload=None):
        self.game_betinfo = FakeGameBetinfo()
        self.release_event = release_event
        self.payload = payload
        self.calls = []

    def get_betinfo(self, order_id):
        self.calls.append(order_id)
        if self.release_event is not None:
            self.release_event.wait()
        self.game_betinfo.isSuccessful = True
        self.game_betinfo.dict = self.payload


class FakeIQ:
    def __init__(self, api):
        self.api = api


def make_function(api, lock, timeout=0.04):
    namespace = {
        "threading": threading,
        "logging": logging,
        "iq": FakeIQ(api),
        "BETINFO_REQUEST_LOCK": lock,
        "BETINFO_TIMEOUT_SECONDS": timeout,
    }
    exec(
        compile(ast.Module(body=[NODE], type_ignores=[]), "bot.py", "exec"),
        namespace,
    )
    return namespace["_get_betinfo_bounded"]


class BoundedBetinfoTimeoutTests(unittest.TestCase):
    def test_blocked_broker_call_returns_none_within_timeout(self):
        release = threading.Event()
        api = FakeAPI(release_event=release)
        lock = threading.Lock()
        get_betinfo = make_function(api, lock, timeout=0.04)

        started = time.monotonic()
        result = get_betinfo(101, timeout=0.04)
        elapsed = time.monotonic() - started

        self.assertIsNone(result)
        self.assertLess(elapsed, 0.30)
        self.assertEqual(api.calls, [101])
        # The worker still owns the lock while the broker call is blocked.
        self.assertTrue(lock.locked())
        release.set()
        self.assertTrue(wait_until_unlocked(lock))

    def test_second_request_is_not_started_while_first_is_stuck(self):
        release = threading.Event()
        api = FakeAPI(release_event=release)
        lock = threading.Lock()
        get_betinfo = make_function(api, lock, timeout=0.03)

        self.assertIsNone(get_betinfo(201, timeout=0.03))
        started = time.monotonic()
        self.assertIsNone(get_betinfo(202, timeout=0.03))
        elapsed = time.monotonic() - started

        self.assertLess(elapsed, 0.20)
        self.assertEqual(api.calls, [201])
        release.set()
        self.assertTrue(wait_until_unlocked(lock))

    def test_completed_request_returns_shared_response(self):
        api = FakeAPI(payload={"result": {"data": {"303": {"id": 303}}}})
        lock = threading.Lock()
        get_betinfo = make_function(api, lock, timeout=0.20)

        result = get_betinfo(303, timeout=0.20)

        self.assertEqual(result, (True, {"result": {"data": {"303": {"id": 303}}}}))
        self.assertEqual(api.calls, [303])
        self.assertFalse(lock.locked())


    def test_broker_exception_returns_none_and_releases_lock(self):
        class ErrorAPI(FakeAPI):
            def get_betinfo(self, order_id):
                self.calls.append(order_id)
                raise RuntimeError("simulated broker disconnect")

        api = ErrorAPI()
        lock = threading.Lock()
        get_betinfo = make_function(api, lock, timeout=0.20)

        self.assertIsNone(get_betinfo(404, timeout=0.20))
        self.assertEqual(api.calls, [404])
        self.assertTrue(wait_until_unlocked(lock))

    def test_late_response_does_not_poison_next_recovery_request(self):
        release = threading.Event()
        api = FakeAPI(
            release_event=release,
            payload={"result": {"data": {"505": {"id": 505, "win": "win"}}}},
        )
        lock = threading.Lock()
        get_betinfo = make_function(api, lock, timeout=0.03)

        # First call times out, but its worker retains the lock until the
        # broker response really completes; no second ID can read stale data.
        self.assertIsNone(get_betinfo(505, timeout=0.03))
        self.assertIsNone(get_betinfo(606, timeout=0.03))
        self.assertEqual(api.calls, [505])

        release.set()
        self.assertTrue(wait_until_unlocked(lock))
        result = get_betinfo(505, timeout=0.20)
        self.assertEqual(result, (
            True, {"result": {"data": {"505": {"id": 505, "win": "win"}}}}
        ))
        self.assertEqual(api.calls, [505, 505])


def wait_until_unlocked(lock, timeout=0.5):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not lock.locked():
            return True
        time.sleep(0.005)
    return not lock.locked()


if __name__ == "__main__":
    unittest.main()
