-- Auditoria de aprendizaje sombra por par, dirección, lógica y fuerza de vela.
-- Solo lectura: no modifica operaciones, configuración ni umbrales.
-- learning_shadow se resuelve con la vela M1 siguiente; los empates se muestran aparte.

WITH resolved AS (
    SELECT
        ls.pair,
        LOWER(ls.direction) AS direction,
        COALESCE(NULLIF(sf.features->>'candidate_logic', ''), 'SIN_LOGICA_REGISTRADA') AS strategy_logic,
        ls.outcome,
        ls.force AS strategy_score,
        ls.candle_body_pct,
        ls.next_favorable_move,
        ls.next_adverse_move,
        CASE
            WHEN ls.candle_body_pct IS NULL THEN 'SIN_DATO'
            WHEN ls.candle_body_pct < 30 THEN '00-29'
            WHEN ls.candle_body_pct < 50 THEN '30-49'
            WHEN ls.candle_body_pct < 70 THEN '50-69'
            WHEN ls.candle_body_pct < 82 THEN '70-81'
            ELSE '82-100'
        END AS body_range,
        ls.near_support,
        ls.near_resistance,
        ls.broke_recent_level,
        ls.rejected_level
    FROM learning_shadow ls
    LEFT JOIN signal_features sf
        ON sf.pair = ls.pair
       AND sf.candle_from = ls.candle_from
       AND LOWER(sf.direction) = LOWER(ls.direction)
    WHERE ls.status = 'resolved'
      AND ls.outcome IN ('win', 'loss', 'draw')
)
SELECT
    pair,
    direction,
    strategy_logic,
    body_range,
    COUNT(*) AS muestras,
    COUNT(*) FILTER (WHERE outcome = 'win') AS ganadas,
    COUNT(*) FILTER (WHERE outcome = 'loss') AS perdidas,
    COUNT(*) FILTER (WHERE outcome = 'draw') AS empates,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE outcome = 'win')
        / NULLIF(COUNT(*) FILTER (WHERE outcome IN ('win', 'loss')), 0),
        2
    ) AS porcentaje_acierto,
    ROUND(AVG(strategy_score)::numeric, 2) AS fuerza_estrategia_promedio,
    ROUND(AVG(candle_body_pct)::numeric, 2) AS cuerpo_promedio_pct,
    ROUND(AVG(next_favorable_move)::numeric, 8) AS avance_favorable_promedio,
    ROUND(AVG(next_adverse_move)::numeric, 8) AS avance_adverso_promedio,
    COUNT(*) FILTER (WHERE near_support IS TRUE) AS cerca_soporte,
    COUNT(*) FILTER (WHERE near_resistance IS TRUE) AS cerca_resistencia,
    COUNT(*) FILTER (WHERE broke_recent_level IS TRUE) AS ruptura_nivel,
    COUNT(*) FILTER (WHERE rejected_level IS TRUE) AS rechazo_nivel
FROM resolved
GROUP BY pair, direction, strategy_logic, body_range
ORDER BY pair, direction, strategy_logic, body_range;

-- Segunda vista: volumen y resultados por estrategia, sin separar fuerza.
WITH resolved AS (
    SELECT
        ls.pair,
        LOWER(ls.direction) AS direction,
        COALESCE(NULLIF(sf.features->>'candidate_logic', ''), 'SIN_LOGICA_REGISTRADA') AS strategy_logic,
        ls.outcome
    FROM learning_shadow ls
    LEFT JOIN signal_features sf
        ON sf.pair = ls.pair
       AND sf.candle_from = ls.candle_from
       AND LOWER(sf.direction) = LOWER(ls.direction)
    WHERE ls.status = 'resolved'
      AND ls.outcome IN ('win', 'loss', 'draw')
)
SELECT
    pair,
    direction,
    strategy_logic,
    COUNT(*) AS muestras,
    COUNT(*) FILTER (WHERE outcome = 'win') AS ganadas,
    COUNT(*) FILTER (WHERE outcome = 'loss') AS perdidas,
    COUNT(*) FILTER (WHERE outcome = 'draw') AS empates,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE outcome = 'win')
        / NULLIF(COUNT(*) FILTER (WHERE outcome IN ('win', 'loss')), 0),
        2
    ) AS porcentaje_acierto,
    CASE
        WHEN COUNT(*) FILTER (WHERE outcome IN ('win', 'loss')) < 20
            THEN 'MUESTRA_INSUFICIENTE'
        ELSE 'LISTO_PARA_REVISION'
    END AS estado_evidencia
FROM resolved
GROUP BY pair, direction, strategy_logic
ORDER BY pair, direction, muestras DESC;
