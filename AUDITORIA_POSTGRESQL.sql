-- Consultas de solo lectura para comprobar señales, operaciones y liquidaciones.
-- No actualizan ni eliminan registros.

-- 1) Resumen de operaciones reales por estado y resultado.
SELECT COALESCE(outcome, 'PENDIENTE') AS outcome, status, COUNT(*) AS cantidad,
       SUM(result_profit) AS beneficio_total
FROM trade_history
GROUP BY outcome, status
ORDER BY status, outcome;

-- 2) Antigüedad de operaciones aceptadas sin liquidación registrada.
SELECT COUNT(*) AS pendientes,
       COUNT(*) FILTER (WHERE iq_order_id IS NULL) AS sin_order_id,
       COUNT(*) FILTER (WHERE closed_at IS NULL) AS sin_closed_at,
       COUNT(*) FILTER (WHERE result_profit IS NULL) AS sin_profit,
       MIN(created_at) AS mas_antigua,
       MAX(created_at) AS mas_reciente
FROM trade_history
WHERE status='accepted' AND outcome IS NULL;

-- 3) Conteo de muestras IA y modelos candidatos.
SELECT 'ai_trade_samples' AS tabla, COUNT(*) AS registros FROM ai_trade_samples
UNION ALL SELECT 'ai_model_runs', COUNT(*) FROM ai_model_runs;

-- 4) Resultados sombra separados de resultados reales.
SELECT outcome, COUNT(*) AS cantidad
FROM learning_shadow
GROUP BY outcome
ORDER BY outcome;
