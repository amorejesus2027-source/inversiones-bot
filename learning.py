"""Aprendizaje estadístico en sombra para el bot IQ Option.

Este módulo usa la conexión PostgreSQL que ya administra bot.py.
No ejecuta órdenes, no cambia umbrales y no modifica strategy.py.
Las señales simuladas se guardan en learning_shadow y se resuelven
con la vela M1 siguiente a la vela de entrada.
"""
from __future__ import annotations

import logging
from typing import Any

import pandas as pd


def _safe_float(value: Any, default: float | None = None) -> float | None:
    try:
        if value is None:
            return default
        result = float(value)
        if pd.isna(result):
            return default
        return result
    except (TypeError, ValueError):
        return default


def _candle_epoch(row: Any) -> int | None:
    value = None
    try:
        value = row.get("from")
        if value is None or pd.isna(value):
            value = row.get("at")
        if value is None or pd.isna(value):
            return None
        return int(value)
    except (AttributeError, TypeError, ValueError):
        return None


def init_learning(db_conn) -> bool:
    """Crea la tabla/índices si faltan; nunca elimina ni reinicia datos."""
    if db_conn is None or getattr(db_conn, "closed", 1):
        logging.error("Aprendizaje sombra: conexión PostgreSQL no disponible.")
        return False

    statements = [
        """
        CREATE TABLE IF NOT EXISTS learning_shadow (
            id BIGSERIAL PRIMARY KEY,
            pair TEXT NOT NULL,
            candle_from BIGINT NOT NULL,
            direction TEXT NOT NULL,
            force DOUBLE PRECISION,
            entry_price DOUBLE PRECISION,
            status TEXT NOT NULL DEFAULT 'pending',
            outcome TEXT,
            exit_price DOUBLE PRECISION,
            resolution_candle BIGINT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            resolved_at TIMESTAMPTZ,
            candle_body_pct DOUBLE PRECISION,
            support_level DOUBLE PRECISION,
            resistance_level DOUBLE PRECISION,
            support_distance DOUBLE PRECISION,
            resistance_distance DOUBLE PRECISION,
            near_support BOOLEAN,
            near_resistance BOOLEAN,
            broke_recent_level BOOLEAN,
            rejected_level BOOLEAN,
            next_favorable_move DOUBLE PRECISION,
            next_adverse_move DOUBLE PRECISION,
            UNIQUE (pair, candle_from, direction)
        )
        """,
        "ALTER TABLE learning_shadow ADD COLUMN IF NOT EXISTS candle_body_pct DOUBLE PRECISION",
        "ALTER TABLE learning_shadow ADD COLUMN IF NOT EXISTS support_level DOUBLE PRECISION",
        "ALTER TABLE learning_shadow ADD COLUMN IF NOT EXISTS resistance_level DOUBLE PRECISION",
        "ALTER TABLE learning_shadow ADD COLUMN IF NOT EXISTS support_distance DOUBLE PRECISION",
        "ALTER TABLE learning_shadow ADD COLUMN IF NOT EXISTS resistance_distance DOUBLE PRECISION",
        "ALTER TABLE learning_shadow ADD COLUMN IF NOT EXISTS near_support BOOLEAN",
        "ALTER TABLE learning_shadow ADD COLUMN IF NOT EXISTS near_resistance BOOLEAN",
        "ALTER TABLE learning_shadow ADD COLUMN IF NOT EXISTS broke_recent_level BOOLEAN",
        "ALTER TABLE learning_shadow ADD COLUMN IF NOT EXISTS rejected_level BOOLEAN",
        "ALTER TABLE learning_shadow ADD COLUMN IF NOT EXISTS next_favorable_move DOUBLE PRECISION",
        "ALTER TABLE learning_shadow ADD COLUMN IF NOT EXISTS next_adverse_move DOUBLE PRECISION",
        "CREATE INDEX IF NOT EXISTS idx_learning_shadow_pending ON learning_shadow (pair, status, candle_from)",
        "CREATE INDEX IF NOT EXISTS idx_learning_shadow_pair_direction ON learning_shadow (pair, direction, status)",
    ]
    try:
        with db_conn.cursor() as cur:
            for statement in statements:
                cur.execute(statement)
        db_conn.commit()
        logging.info("Aprendizaje sombra PostgreSQL inicializado; historial existente conservado.")
        return True
    except Exception:
        try:
            db_conn.rollback()
        except Exception:
            pass
        logging.exception("No se pudo inicializar learning_shadow en PostgreSQL.")
        return False


def record_shadow_signal(
    db_conn,
    pair: str,
    candle_from: int | None,
    direction: str,
    force: float,
    entry_price: float,
    diagnostics: dict | None = None,
) -> bool:
    """Registra una señal como simulación pendiente, sin enviar una orden."""
    if db_conn is None or getattr(db_conn, "closed", 1):
        return False
    if candle_from is None:
        logging.warning("Aprendizaje sombra omitido para %s: candle_from no válido.", pair)
        return False

    diag = diagnostics or {}
    # En strategy.py, last_force_pct representa el cuerpo de la última vela
    # expresado en porcentaje (0-100); force es el índice interno de estrategia.
    body_pct = _safe_float(
        diag.get("candle_body_pct", diag.get("body_pct", diag.get("last_force_pct")))
    )
    body_pct = max(0.0, min(100.0, body_pct)) if body_pct is not None else None

    try:
        with db_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO learning_shadow
                    (pair, candle_from, direction, force, entry_price,
                     status, candle_body_pct, support_level, resistance_level,
                     support_distance, resistance_distance, near_support, near_resistance,
                     broke_recent_level, rejected_level)
                SELECT %s, %s, %s, %s, %s, 'pending', %s, %s, %s, %s, %s, %s, %s, %s, %s
                WHERE NOT EXISTS (
                    SELECT 1 FROM learning_shadow
                    WHERE pair = %s AND candle_from = %s AND direction = %s
                )
                """,
                (
                    str(pair),
                    int(candle_from),
                    str(direction).lower(),
                    _safe_float(force),
                    _safe_float(entry_price),
                    body_pct,
                    _safe_float(diag.get("support_level")),
                    _safe_float(diag.get("resistance_level")),
                    _safe_float(diag.get("support_distance")),
                    _safe_float(diag.get("resistance_distance")),
                    bool(diag.get("near_support", False)),
                    bool(diag.get("near_resistance", False)),
                    bool(diag.get("broke_recent_low" if str(direction).lower()=="put" else "broke_recent_high", False)),
                    bool(diag.get("rejected_support" if str(direction).lower()=="put" else "rejected_resistance", False)),
                    str(pair),
                    int(candle_from),
                    str(direction).lower(),
                ),
            )
            inserted = cur.rowcount > 0
        db_conn.commit()
        return inserted
    except Exception:
        try:
            db_conn.rollback()
        except Exception:
            pass
        logging.exception("No se pudo registrar señal sombra para %s.", pair)
        return False


def resolve_shadow_signals(db_conn, pair: str, df) -> int:
    """Resuelve simulaciones pendientes con el cierre de la vela M1 siguiente."""
    if db_conn is None or getattr(db_conn, "closed", 1) or df is None or df.empty:
        return 0

    candles: dict[int, dict] = {}
    try:
        for _, row in df.iterrows():
            epoch = _candle_epoch(row)
            close = _safe_float(row.get("close"))
            high = _safe_float(row.get("max"))
            if high is None: high = _safe_float(row.get("high"))
            low = _safe_float(row.get("min"))
            if low is None: low = _safe_float(row.get("low"))
            if epoch is not None and close is not None and high is not None and low is not None:
                candles[epoch] = {"close": close, "high": high, "low": low}
    except Exception:
        logging.exception("No se pudieron preparar velas para resolver aprendizaje sombra (%s).", pair)
        return 0

    if len(candles) < 2:
        return 0
    epochs = sorted(candles)
    next_candle = {epochs[i]: epochs[i + 1] for i in range(len(epochs) - 1)}

    try:
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, candle_from, direction, entry_price
                FROM learning_shadow
                WHERE pair = %s AND status = 'pending'
                ORDER BY candle_from
                """,
                (str(pair),),
            )
            pending = cur.fetchall()

            resolved = 0
            for row in pending:
                row_id, candle_from, direction, entry_price = row
                resolution_epoch = next_candle.get(int(candle_from))
                if resolution_epoch is None or entry_price is None:
                    continue

                next_candle_data = candles[resolution_epoch]
                exit_price = next_candle_data["close"]
                entry = float(entry_price)
                side = str(direction).lower()
                if side == "call":
                    favorable = max(0.0, next_candle_data["high"] - entry)
                    adverse = max(0.0, entry - next_candle_data["low"])
                else:
                    favorable = max(0.0, entry - next_candle_data["low"])
                    adverse = max(0.0, next_candle_data["high"] - entry)
                if exit_price == entry:
                    outcome = "draw"
                elif (side == "call" and exit_price > entry) or (
                    side == "put" and exit_price < entry
                ):
                    outcome = "win"
                else:
                    outcome = "loss"

                cur.execute(
                    """
                    UPDATE learning_shadow
                    SET status = 'resolved',
                        outcome = %s,
                        exit_price = %s,
                        resolution_candle = %s,
                        next_favorable_move = %s,
                        next_adverse_move = %s,
                        resolved_at = NOW()
                    WHERE id = %s AND status = 'pending'
                    """,
                    (outcome, exit_price, resolution_epoch, favorable, adverse, row_id),
                )
                resolved += max(cur.rowcount, 0)

        db_conn.commit()
        if resolved:
            logging.info("APRENDIZAJE SOMBRA | %s | resueltas=%s", pair, resolved)
        return resolved
    except Exception:
        try:
            db_conn.rollback()
        except Exception:
            pass
        logging.exception("No se pudieron resolver señales sombra para %s.", pair)
        return 0


def shadow_pair_stats(db_conn, pair: str | None = None) -> dict:
    """Devuelve estadísticas simuladas; no representa operaciones reales."""
    if db_conn is None or getattr(db_conn, "closed", 1):
        return {"samples": 0, "wins": 0, "losses": 0, "draws": 0, "win_rate": 0.0}

    try:
        with db_conn.cursor() as cur:
            if pair is None:
                cur.execute(
                    """
                    SELECT COUNT(*) FILTER (WHERE outcome IN ('win','loss','draw')),
                           COUNT(*) FILTER (WHERE outcome='win'),
                           COUNT(*) FILTER (WHERE outcome='loss'),
                           COUNT(*) FILTER (WHERE outcome='draw')
                    FROM learning_shadow WHERE status='resolved'
                    """
                )
            else:
                cur.execute(
                    """
                    SELECT COUNT(*) FILTER (WHERE outcome IN ('win','loss','draw')),
                           COUNT(*) FILTER (WHERE outcome='win'),
                           COUNT(*) FILTER (WHERE outcome='loss'),
                           COUNT(*) FILTER (WHERE outcome='draw')
                    FROM learning_shadow
                    WHERE status='resolved' AND pair=%s
                    """,
                    (str(pair),),
                )
            samples, wins, losses, draws = cur.fetchone()
        samples, wins, losses, draws = map(lambda x: int(x or 0), (samples, wins, losses, draws))
        decisive = wins + losses
        return {
            "samples": samples,
            "wins": wins,
            "losses": losses,
            "draws": draws,
            "win_rate": round(100.0 * wins / decisive, 2) if decisive else 0.0,
        }
    except Exception:
        try:
            db_conn.rollback()
        except Exception:
            pass
        logging.exception("No se pudieron consultar estadísticas de aprendizaje sombra.")
        return {"samples": 0, "wins": 0, "losses": 0, "draws": 0, "win_rate": 0.0}


def adaptive_trade_decision(
    db_conn,
    pair: str,
    direction: str,
    window: int = 20,
    min_samples: int = 20,
    min_win_rate: float = 65.0,
) -> dict:
    """Autoriza únicamente con historial reciente suficiente y tasa mínima."""
    blocked = {
        "authorized": False, "status": "BLOCKED", "samples": 0,
        "wins": 0, "losses": 0, "win_rate": 0.0,
        "reason": "PostgreSQL no disponible o error de consulta.",
    }
    if db_conn is None or getattr(db_conn, "closed", 1):
        return blocked
    try:
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT outcome
                FROM learning_shadow
                WHERE pair = %s
                  AND LOWER(direction) = LOWER(%s)
                  AND status = 'resolved'
                  AND outcome IN ('win', 'loss')
                ORDER BY resolved_at DESC NULLS LAST, id DESC
                LIMIT %s
                """,
                (str(pair), str(direction).lower(), int(window)),
            )
            outcomes = [str(row[0]).lower() for row in cur.fetchall()]

        wins = sum(x == "win" for x in outcomes)
        losses = sum(x == "loss" for x in outcomes)
        samples = wins + losses
        rate = round(100.0 * wins / samples, 2) if samples else 0.0
        if samples < int(min_samples):
            return {
                "authorized": False, "status": "INSUFFICIENT_SAMPLE",
                "samples": samples, "wins": wins, "losses": losses,
                "win_rate": rate,
                "reason": f"Muestra insuficiente: {samples}/{min_samples}.",
            }
        allowed = rate >= float(min_win_rate)
        return {
            "authorized": allowed,
            "status": "AUTHORIZED" if allowed else "BLOCKED",
            "samples": samples, "wins": wins, "losses": losses,
            "win_rate": rate,
            "reason": (
                f"Acierto {rate:.2f}% alcanza {min_win_rate:.2f}%."
                if allowed else
                f"Acierto {rate:.2f}% inferior a {min_win_rate:.2f}%."
            ),
        }
    except Exception:
        try:
            db_conn.rollback()
        except Exception:
            pass
        logging.exception("Error al evaluar aprendizaje adaptativo: %s %s.", pair, direction)
        return blocked
