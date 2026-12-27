import unittest
from pathlib import Path

class SettlementOrderTests(unittest.TestCase):
    def test_pending_settlements_rotate_by_row_id(self):
        source = Path(__file__).resolve().parents[1].joinpath('bot.py').read_text(encoding='utf-8')
        start = source.index('def settle_pending_trades():')
        end = source.index('\ndef _settlement_worker', start)
        block = source[start:end]
        self.assertIn('ORDER BY CASE WHEN id > %s THEN 0 ELSE 1 END, id ASC', block)
        self.assertIn('LAST_SETTLEMENT_ROW_ID = int(trade.get("row_id")', block)
        self.assertNotIn('ORDER BY created_at ASC LIMIT %s', block)
        self.assertIn('FROM recent UNION ALL SELECT * FROM stale', block)
        self.assertIn("created_at >= NOW() - INTERVAL '1 hour'", block)

    def test_unverified_orders_are_not_marked_as_losses(self):
        source = Path(__file__).resolve().parents[1].joinpath('bot.py').read_text(encoding='utf-8')
        start = source.index('def settle_pending_trades():')
        end = source.index('\ndef _settlement_worker', start)
        block = source[start:end]
        self.assertIn('LIQUIDACION_SIN_RESPUESTA_BROKER', block)
        self.assertIn('WHERE id=%s AND iq_order_id=%s AND outcome IS NULL', block)
        self.assertIn('if profit is None:', block)

if __name__ == '__main__': unittest.main()
