import unittest

from evolution import run_evolution, rollback_evolution


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.query = ""

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, query, params=None):
        self.query = " ".join(query.split())
        self.conn.statements.append((self.query, params))

    def fetchone(self):
        if "SELECT config FROM evolution_config WHERE version=" in self.query:
            return ({"min_force_pct": 0.0},) if self.conn.version_exists else None
        if "SELECT config FROM evolution_config" in self.query:
            return (self.conn.active_config,)
        if "SELECT COALESCE(MAX(version),0)+1" in self.query:
            return (self.conn.next_version,)
        return None

    def fetchall(self):
        if "FROM trade_history" in self.query and "GROUP BY pair, strategy" not in self.query:
            return self.conn.trades
        if "GROUP BY pair, strategy" in self.query:
            return []
        return []


class FakeConnection:
    closed = 0

    def __init__(self, trades=None):
        self.trades = trades or []
        self.active_config = {"min_force_pct": 0.0}
        self.next_version = 2
        self.version_exists = True
        self.statements = []
        self.commits = 0
        self.rollbacks = 0

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


class EvolutionDatabaseFlowTests(unittest.TestCase):
    def test_insufficient_data_does_not_activate_config(self):
        conn = FakeConnection()
        result = run_evolution(conn, min_samples=40)
        self.assertEqual(result["status"], "NO_VALIDATED_CHANGES")
        self.assertFalse(any("INSERT INTO evolution_config" in q for q, _ in conn.statements))
        self.assertEqual(conn.commits, 1)

    def test_rollback_reactivates_existing_version_atomically(self):
        conn = FakeConnection()
        result = rollback_evolution(conn, 1)
        self.assertEqual(result["status"], "ROLLED_BACK")
        self.assertTrue(any("UPDATE evolution_config SET active=FALSE" in q for q, _ in conn.statements))
        self.assertTrue(any("UPDATE evolution_config SET active=TRUE" in q for q, _ in conn.statements))
        self.assertEqual(conn.commits, 1)

    def test_rollback_missing_version_does_not_change_active_config(self):
        conn = FakeConnection()
        conn.version_exists = False
        result = rollback_evolution(conn, 999)
        self.assertEqual(result["status"], "VERSION_NOT_FOUND")
        self.assertFalse(any("UPDATE evolution_config" in q for q, _ in conn.statements))
        self.assertEqual(conn.rollbacks, 1)


if __name__ == "__main__":
    unittest.main()
