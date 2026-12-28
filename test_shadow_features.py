import unittest

from evolution import feature_directions


class ShadowFeatureDirectionTests(unittest.TestCase):
    def test_records_both_call_and_put_candidates(self):
        diag = {
            "candidate_direction": "call",
            "candidates": [
                {"direction": "call", "logic": "IMPULSO"},
                {"direction": "put", "logic": "RECHAZO"},
            ],
        }
        self.assertEqual(feature_directions(None, diag), ["call", "put"])

    def test_includes_executed_signal_even_if_not_in_candidates(self):
        diag = {"candidates": [{"direction": "put"}]}
        self.assertEqual(feature_directions(("call", 64.0, "TEST"), diag), ["call", "put"])

    def test_ignores_unknown_directions_and_duplicates(self):
        diag = {
            "candidate_direction": "CALL",
            "candidates": [
                {"direction": "call"},
                {"direction": "sideways"},
                {"direction": "PUT"},
            ],
        }
        self.assertEqual(feature_directions(None, diag), ["call", "put"])

    def test_empty_diagnostics_returns_empty_list(self):
        self.assertEqual(feature_directions(None, None), [])


if __name__ == "__main__":
    unittest.main()
