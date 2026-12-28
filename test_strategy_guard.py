import ast
import pathlib
import unittest
import pandas as pd

from strategy import (_continuation_extension_guard, _continuation_alignment_guard, _continuation_room_guard, _is_rejection_at_zone, get_reversal_diagnostics, get_reversal_signal)


class OTCUniverseConfigurationTests(unittest.TestCase):
    def test_requested_pairs_are_in_fixed_universe_and_limit_covers_them(self):
        source = pathlib.Path(__file__).with_name("bot.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        values = {}
        for node in tree.body:
            if isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name) and target.id in {"PARES_PREFERIDOS", "MAX_PARES"}:
                        values[target.id] = ast.literal_eval(node.value)
        pairs = values["PARES_PREFERIDOS"]
        self.assertIn("GBPUSD-OTC", pairs)
        self.assertIn("USDCHF-OTC", pairs)
        self.assertEqual(len(pairs), len(set(pairs)))
        self.assertGreaterEqual(values["MAX_PARES"], len(pairs))


class RejectionZoneConsistencyTests(unittest.TestCase):
    def test_support_rejection_uses_low_touch_even_when_close_is_outside_tolerance(self):
        candle = {"low": 0.928645, "close": 0.928835}
        self.assertTrue(_is_rejection_at_zone(candle, 0.928740, 0.0000665, "support"))

    def test_support_rejection_requires_close_recovery(self):
        candle = {"low": 0.928645, "close": 0.928700}
        self.assertFalse(_is_rejection_at_zone(candle, 0.928740, 0.0000665, "support"))

    def test_resistance_rejection_uses_high_touch_and_close_below_level(self):
        candle = {"high": 1.20510, "close": 1.20480}
        self.assertTrue(_is_rejection_at_zone(candle, 1.20500, 0.00005, "resistance"))

    def test_unknown_zone_side_is_rejected(self):
        with self.assertRaises(ValueError):
            _is_rejection_at_zone({"low": 1.0, "close": 1.1}, 1.0, 0.1, "middle")


class ContinuationExtensionGuardTests(unittest.TestCase):
    def test_blocks_overextended_call_impulse_against_long_bear_context(self):
        blocked, reason = _continuation_extension_guard(
            {"logic": "IMPULSO", "direction": "call"},
            {"context_20_direction": "ALCISTA", "context_50_direction": "BAJISTA"},
            {"rsi_14": 75.77, "breakout_up": False},
            {},
        )
        self.assertTrue(blocked)
        self.assertIn("RSI 75.77", reason)

    def test_blocks_second_overextended_call_example(self):
        blocked, _ = _continuation_extension_guard(
            {"logic": "RETROCESO_Y_REANUDACION", "direction": "call"},
            {"context_20_direction": "ALCISTA", "context_50_direction": "BAJISTA"},
            {"rsi_14": 72.13, "breakout_up": False},
            {},
        )
        self.assertTrue(blocked)

    def test_blocks_overextended_put_against_long_bull_context(self):
        blocked, reason = _continuation_extension_guard(
            {"logic": "IMPULSO", "direction": "put"},
            {"context_20_direction": "BAJISTA", "context_50_direction": "ALCISTA"},
            {"rsi_14": 24.0, "breakout_down": False},
            {},
        )
        self.assertTrue(blocked)
        self.assertIn("RSI 24.00 <= 28.0", reason)

    def test_does_not_block_support_rejection_reversal(self):
        blocked, _ = _continuation_extension_guard(
            {"logic": "RECHAZO_EN_SOPORTE", "direction": "call"},
            {"context_20_direction": "ALCISTA", "context_50_direction": "BAJISTA"},
            {"rsi_14": 78.0, "breakout_up": False},
            {},
        )
        self.assertFalse(blocked)

    def test_allows_confirmed_20_candle_breakout(self):
        blocked, _ = _continuation_extension_guard(
            {"logic": "IMPULSO", "direction": "call"},
            {"context_20_direction": "ALCISTA", "context_50_direction": "BAJISTA"},
            {"rsi_14": 78.0, "breakout_up": True},
            {},
        )
        self.assertFalse(blocked)

    def test_full_analyzer_blocks_late_call_continuation(self):
        rows = []
        price = 1.275
        for _ in range(30):
            opening = price
            closing = price - 0.00010
            rows.append({
                "open": opening, "high": opening + 0.00003,
                "low": closing - 0.00003, "close": closing,
            })
            price = closing
        for index in range(20):
            opening = price
            closing = price - 0.00003 if index in {0, 1, 2, 3, 4} else price + 0.00020
            rows.append({
                "open": opening, "high": max(opening, closing) + 0.00002,
                "low": min(opening, closing) - 0.00002, "close": closing,
            })
            price = closing
        # Keep the final close below a previous 20-bar high: no true breakout.
        rows[35]["high"] = rows[-1]["close"] + 0.0005
        frame = pd.DataFrame(rows)
        diag = get_reversal_diagnostics(frame)
        self.assertEqual(diag.get("context_20_direction"), "ALCISTA")
        self.assertEqual(diag.get("context_50_direction"), "BAJISTA")
        self.assertFalse(diag["market_report"]["breakout_up"])
        self.assertTrue(diag.get("continuation_guard"))
        self.assertIsNone(get_reversal_signal(frame))


    def test_blocks_call_continuation_with_only_0_259_ranges_to_resistance(self):
        blocked, reason = _continuation_room_guard(
            {"logic": "IMPULSO", "direction": "call"},
            {"resistance_distance": 0.000145, "typical_recent_range": 0.000560},
            {"breakout_up": False},
            {},
        )
        self.assertTrue(blocked)
        self.assertIn("0.259 rangos típicos", reason)

    def test_allows_call_continuation_with_room_or_confirmed_breakout(self):
        blocked, _ = _continuation_room_guard(
            {"logic": "IMPULSO", "direction": "call"},
            {"resistance_distance": 0.000280, "typical_recent_range": 0.000560},
            {"breakout_up": False},
            {},
        )
        self.assertFalse(blocked)
        blocked_breakout, _ = _continuation_room_guard(
            {"logic": "IMPULSO", "direction": "call"},
            {"resistance_distance": 0.000145, "typical_recent_range": 0.000560},
            {"breakout_up": True},
            {},
        )
        self.assertFalse(blocked_breakout)

    def test_room_guard_does_not_block_reversal_pattern(self):
        blocked, _ = _continuation_room_guard(
            {"logic": "RECHAZO_EN_RESISTENCIA", "direction": "put"},
            {"support_distance": 0.00005, "typical_recent_range": 0.000560},
            {"breakout_down": False},
            {},
        )
        self.assertFalse(blocked)

    def test_config_can_disable_guard(self):
        blocked, _ = _continuation_extension_guard(
            {"logic": "IMPULSO", "direction": "call"},
            {"context_20_direction": "ALCISTA", "context_50_direction": "BAJISTA"},
            {"rsi_14": 78.0, "breakout_up": False},
            {"continuation_extension_guard_enabled": False},
        )
        self.assertFalse(blocked)


if __name__ == "__main__":
    unittest.main()


class ContinuationAlignmentGuardTests(unittest.TestCase):
    def test_blocks_put_when_m5_and_long_context_are_bullish(self):
        blocked, reason = _continuation_alignment_guard(
            {"logic": "RETROCESO_Y_REANUDACION", "direction": "put"},
            {"m5_direction": "ALCISTA", "context_50_direction": "ALCISTA", "last_body_ratio_pct": 55},
            {"breakout_down": False}, {},
        )
        self.assertTrue(blocked)
        self.assertIn("M5", reason)

    def test_blocks_weak_continuation_candle_without_breakout(self):
        blocked, reason = _continuation_alignment_guard(
            {"logic": "PRESION_5_VELAS", "direction": "call"},
            {"m5_direction": "ALCISTA", "context_50_direction": "ALCISTA", "last_body_ratio_pct": 22},
            {"breakout_up": False}, {},
        )
        self.assertTrue(blocked)
        self.assertIn("22.0%", reason)

    def test_does_not_block_reversal_pattern(self):
        blocked, _ = _continuation_alignment_guard(
            {"logic": "RECHAZO_EN_SOPORTE", "direction": "call"},
            {"m5_direction": "BAJISTA", "context_50_direction": "BAJISTA", "last_body_ratio_pct": 10},
            {"breakout_up": False}, {},
        )
        self.assertFalse(blocked)


class MarketFeatureContractTests(unittest.TestCase):
    def test_market_report_exposes_entry_location_features(self):
        import pandas as pd
        from strategy import get_reversal_diagnostics
        rows = []
        price = 1.1000
        for i in range(60):
            opening = price
            closing = opening + (0.0002 if i % 3 else -0.0001)
            rows.append({"open": opening, "high": max(opening, closing) + 0.0001, "low": min(opening, closing) - 0.0001, "close": closing})
            price = closing
        report = get_reversal_diagnostics(pd.DataFrame(rows))["market_report"]
        self.assertIn("close_position", report)
        self.assertIn("range_position_20", report)
        self.assertIn("directional_run", report)
        self.assertGreaterEqual(report["close_position"], 0.0)
        self.assertLessEqual(report["close_position"], 1.0)
        self.assertGreaterEqual(report["range_position_20"], 0.0)
        self.assertLessEqual(report["range_position_20"], 1.0)

    def test_analyze_market_returns_signal_and_diagnostics_together(self):
        import pandas as pd
        from strategy import analyze_market, get_reversal_diagnostics, get_reversal_signal
        rows = []
        price = 1.1000
        for i in range(70):
            opening = price
            closing = opening + (0.0002 if i % 4 else -0.00005)
            rows.append({"open": opening, "high": max(opening, closing) + 0.00008, "low": min(opening, closing) - 0.00008, "close": closing})
            price = closing
        frame = pd.DataFrame(rows)
        combined = analyze_market(frame)
        self.assertIn("market_report", combined)
        self.assertEqual(combined.get("signal"), get_reversal_signal(frame))
        self.assertIn("market_report", get_reversal_diagnostics(frame))
