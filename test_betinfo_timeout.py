"""Timeout isolation tests for the bounded closed-options history request."""
import ast
import logging
import pathlib
import threading
import time
import unittest

BOT_SOURCE = pathlib.Path(__file__).with_name("bot.py").read_text(encoding="utf-8")
TREE = ast.parse(BOT_SOURCE)
NODE = next(node for node in TREE.body
            if isinstance(node, ast.FunctionDef) and node.name == "_get_recent_options_history_bounded")


class FakeIQ:
    def __init__(self, release=None, payload=None, error=None):
        self.release = release
        self.payload = payload
        self.error = error
        self.calls = []

    def get_optioninfo(self, limit):
        self.calls.append(limit)
        if self.release is not None:
            self.release.wait()
        if self.error:
            raise self.error
        return self.payload


def make_function(iq, lock, timeout=0.04):
    namespace = {"threading":threading,"logging":logging,"iq":iq,"HISTORY_REQUEST_LOCK":lock}
    exec(compile(ast.Module(body=[NODE], type_ignores=[]), "bot.py", "exec"), namespace)
    return namespace["_get_recent_options_history_bounded"]


def wait_until_unlocked(lock, timeout=0.5):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        if not lock.locked():
            return True
        time.sleep(0.005)
    return not lock.locked()


class BoundedHistoryTimeoutTests(unittest.TestCase):
    def test_blocked_history_returns_none_within_timeout(self):
        release=threading.Event()
        iq=FakeIQ(release=release)
        lock=threading.Lock()
        fetch=make_function(iq,lock)
        started=time.monotonic()
        self.assertIsNone(fetch(limit=10,timeout=0.04))
        self.assertLess(time.monotonic()-started,0.30)
        self.assertEqual(iq.calls,[10])
        self.assertTrue(lock.locked())
        release.set()
        self.assertTrue(wait_until_unlocked(lock))

    def test_second_request_is_not_started_while_first_is_stuck(self):
        release=threading.Event()
        iq=FakeIQ(release=release)
        lock=threading.Lock()
        fetch=make_function(iq,lock)
        self.assertIsNone(fetch(limit=10,timeout=0.03))
        started=time.monotonic()
        self.assertIsNone(fetch(limit=10,timeout=0.03))
        self.assertLess(time.monotonic()-started,0.20)
        self.assertEqual(iq.calls,[10])
        release.set()
        self.assertTrue(wait_until_unlocked(lock))

    def test_completed_request_returns_history_payload(self):
        payload={"msg":{"isSuccessful":True,"statusCode":200,"result":{"closed_options":[]}}}
        iq=FakeIQ(payload=payload)
        lock=threading.Lock()
        fetch=make_function(iq,lock)
        self.assertEqual(fetch(limit=10,timeout=0.20),payload)
        self.assertEqual(iq.calls,[10])
        self.assertFalse(lock.locked())

    def test_broker_exception_returns_none_and_releases_lock(self):
        iq=FakeIQ(error=RuntimeError("simulated disconnect"))
        lock=threading.Lock()
        fetch=make_function(iq,lock)
        self.assertIsNone(fetch(limit=10,timeout=0.20))
        self.assertEqual(iq.calls,[10])
        self.assertTrue(wait_until_unlocked(lock))


if __name__ == "__main__":
    unittest.main()
