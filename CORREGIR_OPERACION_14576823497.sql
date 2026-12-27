-- Corrección manual del registro cuya liquidación fue confirmada en IQ Option.
-- Antes de ejecutar el UPDATE, comprobar que el SELECT devuelve exactamente una fila.
BEGIN;

SELECT id, iq_order_id, pair, execution_direction, amount, created_at,
       outcome, result_profit, closed_at
FROM trade_history
WHERE iq_order_id::text = '14576823497';

-- Ejecutar únicamente si el registro anterior corresponde a la operación
-- GBPUSD-OTC PUT de 500 ejecutada el 2026-12-27 a las 00:06:02 hora Colombia,
-- y confirmada en IQ Option como pérdida total de 500.
UPDATE trade_history
SET outcome = 'loss',
    result_profit = -500,
    closed_at = COALESCE(closed_at, NOW())
WHERE iq_order_id::text = '14576823497'
  AND pair = 'GBPUSD-OTC'
  AND LOWER(execution_direction) = 'put'
  AND amount = 500
  AND created_at >= TIMESTAMPTZ '2026-12-27 05:05:00+00'
  AND created_at <  TIMESTAMPTZ '2026-12-27 05:08:00+00';

-- Verificar que UPDATE 1. Si UPDATE 0, NO ampliar el filtro a ciegas.
SELECT id, iq_order_id, outcome, result_profit, closed_at
FROM trade_history
WHERE iq_order_id::text = '14576823497';

COMMIT;
