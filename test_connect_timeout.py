"""Hard-timeout tests for the IQ Option initial connection handshake.

Loads only _connect_candidate_bounded from bot.py. No broker, credentials,
database, or bot startup is imported or executed.
"""
import ast
import pathlib
import threading
import time
import unittest

BOT_SOURCE = pathlib.Path(__file__).with_name("bot.py").read_text(encoding="utf-8")
TREE = ast.parse(BOT_SOURCE)
NODE = next(
    node for node in TREE.body
    if isinstance(node, ast.FunctionDef) and node.name == "_connect_candidate_bounded"
)


def make_function(lock, default_timeout=0.05):
    namespace = {
        "threading": threading,
        "IQ_CONNECT_LOCK": lock,
        "IQ_CONNECT_TIMEOUT_SECONDS": default_timeout,
    }
    exec(
        compile(ast.Module(body=[NODE], type_ignores=[]), "bot.py", "exec"),
        namespace,
    )
    return namespace["_connect_candidate_bounded"]


class FakeCandidate:
    def __init__(self, release=None, result=(True, None), error=None):
        self.release = release
        self.result = result
        self.error = error
        self.calls = 0

    def connect(self):
        self.calls += 1
        if self.release is not None:
            self.release.wait()
        if self.error is not None:
            raise self.error
        return self.result


def wait_until_unlocked(lock, timeout=0.5):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not lock.locked():
            return True
        time.sleep(0.005)
    return not lock.locked()


class BoundedConnectTests(unittest.TestCase):
    def test_blocked_handshake_raises_timeout_promptly(self):
        release = threading.Event()
        candidate = FakeCandidate(release=release)
        lock = threading.Lock()
        connect = make_function(lock)

        started = time.monotonic()
        with self.assertRaisesRegex(TimeoutError, "CONNECT_TIMEOUT"):
            connect(candidate, timeout=0.05)
        self.assertLess(time.monotonic() - started, 0.30)
        self.assertEqual(candidate.calls, 1)
        self.assertTrue(lock.locked())

        release.set()
        self.assertTrue(wait_until_unlocked(lock))

    def test_second_handshake_is_not_started_while_first_is_stuck(self):
        release = threading.Event()
        first = FakeCandidate(release=release)
        second = FakeCandidate()
        lock = threading.Lock()
        connect = make_function(lock)

        with self.assertRaises(TimeoutError):
            connect(first, timeout=0.04)
        with self.assertRaisesRegex(TimeoutError, "CONNECT_BUSY"):
            connect(second, timeout=0.04)

        self.assertEqual(first.calls, 1)
        self.assertEqual(second.calls, 0)
        release.set()
        self.assertTrue(wait_until_unlocked(lock))

    def test_completed_handshake_returns_original_result(self):
        candidate = FakeCandidate(result=(True, "connected"))
        lock = threading.Lock()
        connect = make_function(lock)

        self.assertEqual(connect(candidate, timeout=0.2), (True, "connected"))
        self.assertEqual(candidate.calls, 1)
        self.assertFalse(lock.locked())

    def test_worker_exception_is_propagated_and_lock_released(self):
        candidate = FakeCandidate(error=ValueError("simulated handshake error"))
        lock = threading.Lock()
        connect = make_function(lock)

        with self.assertRaisesRegex(ValueError, "simulated handshake error"):
            connect(candidate, timeout=0.2)
        self.assertTrue(wait_until_unlocked(lock))


if __name__ == "__main__":
    unittest.main()
