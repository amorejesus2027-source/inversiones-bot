-- Auditoria de aprendizaje sombra por par, dirección, lógica y fuerza de vela.
-- Solo lectura: no modifica operaciones, configuración ni umbrales.
-- Desde esta versión se expande signal_features.features.candidates para evaluar
-- cada lógica candidata que apuntó a la misma dirección de la señal sombra.
-- Los registros históricos sin candidates conservan candidate_logic como respaldo.

WITH resolved AS (
    SELECT
        ls.pair,
        LOWER(ls.direction) AS direction,
        COALESCE(
            NULLIF(candidate.item->>'logic', ''),
            NULLIF(sf.features->>'candidate_logic', ''),
            'SIN_LOGICA_REGISTRADA'
        ) AS strategy_logic,
        COALESCE(
            NULLIF(candidate.item->>'score', '')::double precision,
            ls.force
        ) AS strategy_score,
        COALESCE((candidate.item->>'blocked_by_guard')::boolean, FALSE) AS blocked_by_guard,
        ls.outcome,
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
    LEFT JOIN LATERAL (
        SELECT item
        FROM jsonb_array_elements(
            CASE
                WHEN jsonb_typeof(sf.features->'candidates') = 'array'
                    THEN sf.features->'candidates'
                ELSE '[]'::jsonb
            END
        ) AS expanded(item)
        WHERE LOWER(item->>'direction') = LOWER(ls.direction)
    ) candidate ON TRUE
    WHERE ls.status = 'resolved'
      AND ls.outcome IN ('win', 'loss', 'draw')
)
SELECT
    pair,
    direction,
    strategy_logic,
    body_range,
    blocked_by_guard,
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
GROUP BY pair, direction, strategy_logic, body_range, blocked_by_guard
ORDER BY pair, direction, strategy_logic, body_range, blocked_by_guard;

-- Segunda vista: resultados por estrategia y dirección, con tamaño de muestra.
WITH resolved AS (
    SELECT
        ls.pair,
        LOWER(ls.direction) AS direction,
        COALESCE(
            NULLIF(candidate.item->>'logic', ''),
            NULLIF(sf.features->>'candidate_logic', ''),
            'SIN_LOGICA_REGISTRADA'
        ) AS strategy_logic,
        COALESCE((candidate.item->>'blocked_by_guard')::boolean, FALSE) AS blocked_by_guard,
        ls.outcome
    FROM learning_shadow ls
    LEFT JOIN signal_features sf
        ON sf.pair = ls.pair
       AND sf.candle_from = ls.candle_from
       AND LOWER(sf.direction) = LOWER(ls.direction)
    LEFT JOIN LATERAL (
        SELECT item
        FROM jsonb_array_elements(
            CASE
                WHEN jsonb_typeof(sf.features->'candidates') = 'array'
                    THEN sf.features->'candidates'
                ELSE '[]'::jsonb
            END
        ) AS expanded(item)
        WHERE LOWER(item->>'direction') = LOWER(ls.direction)
    ) candidate ON TRUE
    WHERE ls.status = 'resolved'
      AND ls.outcome IN ('win', 'loss', 'draw')
)
SELECT
    pair,
    direction,
    strategy_logic,
    blocked_by_guard,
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
GROUP BY pair, direction, strategy_logic, blocked_by_guard
ORDER BY pair, direction, muestras DESC;
