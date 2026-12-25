"""Aprendizaje estadístico en sombra para IQ Option M1 usando PostgreSQL.

Registra señales hipotéticas y las resuelve con la primera vela cerrada posterior.
Guarda por separado el índice de fuerza de la estrategia y el porcentaje de cuerpo
real de la última vela. Nunca envía órdenes ni modifica strategy.py.
"""
from datetime import datetime, timezone


def init_learning(conn):
    if conn is None:
        return False
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS learning_shadow (
                    id BIGSERIAL PRIMARY KEY,
                    pair TEXT NOT NULL,
                    candle_from BIGINT NOT NULL,
                    direction TEXT NOT NULL CHECK (direction IN ('call','put')),
                    force DOUBLE PRECISION NOT NULL,
                    candle_body_pct DOUBLE PRECISION,
                    entry_price DOUBLE PRECISION NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    outcome TEXT,
                    exit_price DOUBLE PRECISION,
                    resolution_candle BIGINT,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    resolved_at TIMESTAMPTZ,
                    UNIQUE(pair, candle_from, direction)
                )
            """)
            # Migración compatible con tablas learning_shadow creadas por versiones anteriores.
            cur.execute("ALTER TABLE learning_shadow ADD COLUMN IF NOT EXISTS candle_body_pct DOUBLE PRECISION")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_learning_shadow_pair_status ON learning_shadow(pair, status)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_learning_shadow_pair_direction_body ON learning_shadow(pair, direction, candle_body_pct)")
        conn.commit()
        return True
    except Exception:
        conn.rollback()
        return False


def record_shadow_signal(conn, pair, candle_from, direction, force, entry_price, features=None):
    """Registra señal hipotética, guardando también el cuerpo % de la última vela."""
    if conn is None or candle_from is None:
        return False
    side = str(direction).lower()
    if side not in ("call", "put"):
        return False
    body_pct = None
    if isinstance(features, dict):
        try:
            value = features.get("last_force_pct")
            body_pct = float(value) if value is not None else None
            if body_pct is not None:
                body_pct = max(0.0, min(100.0, body_pct))
        except (TypeError, ValueError):
            body_pct = None
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO learning_shadow
                    (pair, candle_from, direction, force, candle_body_pct, entry_price)
                VALUES (%s,%s,%s,%s,%s,%s)
                ON CONFLICT(pair, candle_from, direction) DO NOTHING
            """, (str(pair), int(candle_from), side, float(force), body_pct, float(entry_price)))
        conn.commit()
        return True
    except Exception:
        conn.rollback()
        return False


def resolve_shadow_signals(conn, pair, candles):
    """Resuelve pendientes con la primera vela cerrada posterior a la señal."""
    if conn is None or candles is None or len(candles) < 2:
        return 0
    resolved = 0
    try:
        with conn.cursor() as cur:
            cur.execute("""SELECT id, candle_from, direction, entry_price
                           FROM learning_shadow WHERE pair=%s AND status='pending'
                           ORDER BY candle_from LIMIT 500""", (str(pair),))
            pending = cur.fetchall()
            rows = []
            for _, candle in candles.tail(100).iterrows():
                try:
                    epoch = int(candle.get("from", candle.get("at", 0)))
                    close = float(candle["close"])
                    if epoch > 0 and close > 0:
                        rows.append((epoch, close))
                except (TypeError, ValueError, KeyError):
                    continue
            for row_id, signal_epoch, direction, entry in pending:
                next_candle = next(((epoch, close) for epoch, close in rows if epoch > int(signal_epoch)), None)
                if next_candle is None:
                    continue
                epoch, close = next_candle
                outcome = "win" if (close > entry if direction == "call" else close < entry) else ("draw" if close == entry else "loss")
                cur.execute("""UPDATE learning_shadow SET status='resolved', outcome=%s,
                               exit_price=%s, resolution_candle=%s, resolved_at=%s
                               WHERE id=%s AND status='pending'""",
                            (outcome, close, epoch, datetime.now(timezone.utc), row_id))
                resolved += cur.rowcount
        conn.commit()
        return resolved
    except Exception:
        conn.rollback()
        return 0


def shadow_pair_stats(conn, pair):
    """Resumen descriptivo de simulaciones por par; nunca cambia el modo operativo."""
    if conn is None:
        return {"samples": 0, "wins": 0, "losses": 0, "draws": 0, "win_rate": None}
    try:
        with conn.cursor() as cur:
            cur.execute("""SELECT COUNT(*),
                       COUNT(*) FILTER (WHERE outcome='win'),
                       COUNT(*) FILTER (WHERE outcome='loss'),
                       COUNT(*) FILTER (WHERE outcome='draw')
                       FROM learning_shadow WHERE pair=%s AND status='resolved'""", (str(pair),))
            n, wins, losses, draws = cur.fetchone()
        n, wins, losses, draws = map(int, (n or 0, wins or 0, losses or 0, draws or 0))
        decided = wins + losses
        return {"samples": n, "wins": wins, "losses": losses, "draws": draws,
                "win_rate": round(100 * wins / decided, 2) if decided else None}
    except Exception:
        conn.rollback()
        return {"samples": 0, "wins": 0, "losses": 0, "draws": 0, "win_rate": None}


def automatic_learning_decision(conn, pair, direction, candle_body_pct,
                                min_samples=30, min_win_rate=50.0):
    """Decide si una combinación par/dirección/rango puede operar.

    Con pocas muestras permite operar (modo exploración). Cuando hay evidencia
    suficiente, pausa automáticamente los rangos cuyo acierto queda bajo el
    mínimo configurado. Solo consulta señales sombra ya resueltas.
    """
    try:
        body = float(candle_body_pct)
        body = max(0.0, min(100.0, body))
    except (TypeError, ValueError):
        return {"allowed": True, "reason": "fuerza no disponible", "samples": 0, "win_rate": None}

    if conn is None:
        return {"allowed": True, "reason": "base de datos no disponible; no se aplica filtro", "samples": 0, "win_rate": None}

    if body < 50:
        band = (0, 49)
    elif body < 60:
        band = (50, 59)
    elif body < 70:
        band = (60, 69)
    elif body < 80:
        band = (70, 79)
    elif body < 90:
        band = (80, 89)
    else:
        band = (90, 100)
    lower, upper = band
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT COUNT(*),
                       COUNT(*) FILTER (WHERE outcome='win'),
                       COUNT(*) FILTER (WHERE outcome='loss')
                FROM learning_shadow
                WHERE pair=%s AND direction=%s AND status='resolved'
                  AND candle_body_pct IS NOT NULL
                  AND candle_body_pct >= %s
                  AND candle_body_pct < %s
            """, (str(pair), str(direction).lower(), float(lower), float(upper + 1)))
            total, wins, losses = cur.fetchone()
        total, wins, losses = int(total or 0), int(wins or 0), int(losses or 0)
        decided = wins + losses
        rate = (100.0 * wins / decided) if decided else None
        if total < int(min_samples) or decided < int(min_samples):
            return {"allowed": True, "reason": "muestras insuficientes; modo exploración",
                    "samples": total, "decided": decided, "wins": wins, "losses": losses,
                    "win_rate": round(rate, 2) if rate is not None else None,
                    "band": f"{lower:02d}-{upper:02d}"}
        allowed = rate >= float(min_win_rate)
        reason = ("rendimiento histórico aceptable" if allowed
                  else "pausado automáticamente por bajo rendimiento histórico")
        return {"allowed": allowed, "reason": reason, "samples": total,
                "decided": decided, "wins": wins, "losses": losses,
                "win_rate": round(rate, 2), "band": f"{lower:02d}-{upper:02d}"}
    except Exception as exc:
        try:
            conn.rollback()
        except Exception:
            pass
        return {"allowed": True, "reason": f"error estadístico; se permite sin filtro ({type(exc).__name__})",
                "samples": 0, "win_rate": None}
