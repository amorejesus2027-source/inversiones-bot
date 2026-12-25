"""Motor adaptativo de aprendizaje para operaciones PRACTICE.

Usa las señales OHLC como candidatas y ajusta el umbral de entrada por par
según resultados cerrados. No opera con la cuenta real.
"""
from __future__ import annotations

import json
import logging
import os
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path

DB_PATH = os.getenv("SQLITE_PATH", "/data/iqbot.sqlite3")
MAX_DAILY_TRADES = max(1, int(os.getenv("LEARNING_MAX_DAILY_TRADES", "20")))
MAX_DAILY_LOSS = abs(float(os.getenv("LEARNING_MAX_DAILY_LOSS", "450")))
MIN_SAMPLES = max(5, int(os.getenv("LEARNING_MIN_SAMPLES", "30")))
RESULT_GRACE_SECONDS = 65


def _connect():
    path = Path(DB_PATH)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def init_learning(db_path: str | None = None):
    global DB_PATH
    if db_path:
        DB_PATH = str(db_path)
    with _connect() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS learning_trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                iq_order_id TEXT NOT NULL UNIQUE,
                pair TEXT NOT NULL,
                direction TEXT NOT NULL,
                amount REAL NOT NULL,
                expiration_minutes INTEGER NOT NULL,
                signal_candle INTEGER,
                features_json TEXT NOT NULL DEFAULT '{}',
                status TEXT NOT NULL DEFAULT 'accepted',
                outcome TEXT,
                profit REAL,
                created_at TEXT NOT NULL,
                closed_at TEXT
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_learning_created ON learning_trades(created_at)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_learning_pair ON learning_trades(pair, outcome)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_learning_pair_created ON learning_trades(pair, created_at)")
    logging.info("Aprendizaje SQLite inicializado en %s", DB_PATH)


def execute_learning_trade(order_id, pair, direction, amount, expiration, candle_from, features=None):
    """Registra una orden de aprendizaje aceptada por IQ Option."""
    with _connect() as conn:
        conn.execute("""
            INSERT OR IGNORE INTO learning_trades
            (iq_order_id,pair,direction,amount,expiration_minutes,signal_candle,
             features_json,status,created_at)
            VALUES(?,?,?,?,?,?,?,?,?)
        """, (
            str(order_id), str(pair), str(direction).lower(), float(amount),
            int(expiration), int(candle_from) if candle_from is not None else None,
            json.dumps(features or {}, ensure_ascii=False, default=str),
            "accepted", datetime.now(timezone.utc).isoformat(),
        ))


def adaptive_threshold(pair: str) -> dict:
    """Calcula un umbral conservador por par a partir de las últimas 30 operaciones cerradas."""
    with _connect() as conn:
        rows = conn.execute(
            "SELECT outcome FROM learning_trades WHERE pair=? AND outcome IN ('win','loss') "
            "ORDER BY closed_at DESC LIMIT 30", (str(pair),)
        ).fetchall()
    n = len(rows)
    wins = sum(1 for row in rows if row["outcome"] == "win")
    rate = (100.0 * wins / n) if n else 0.0
    if n < MIN_SAMPLES:
        threshold, reason = 70.0, f"Muestra insuficiente ({n}/{MIN_SAMPLES}); umbral base"
    elif rate < 50.0:
        threshold, reason = 85.0, "Rendimiento reciente bajo; filtro reforzado"
    elif rate < 57.0:
        threshold, reason = 80.0, "Rendimiento débil; filtro elevado"
    elif rate < 65.0:
        threshold, reason = 75.0, "Rendimiento intermedio; filtro moderado"
    elif rate < 72.0:
        threshold, reason = 70.0, "Rendimiento aceptable; umbral base"
    else:
        threshold, reason = 65.0, "Buen rendimiento reciente; flexibilización limitada"
    return {"threshold": threshold, "samples": n, "win_rate": rate, "reason": reason}


def learning_should_trade(pair: str, force: float) -> tuple[bool, dict]:
    """Decide cada entrada usando el umbral adaptativo y una pausa por racha."""
    model = adaptive_threshold(pair)
    with _connect() as conn:
        recent = conn.execute(
            "SELECT outcome FROM learning_trades WHERE pair=? AND outcome IN ('win','loss') "
            "ORDER BY closed_at DESC LIMIT 3", (str(pair),)
        ).fetchall()
    consecutive_losses = 0
    for row in recent:
        if row["outcome"] == "loss":
            consecutive_losses += 1
        else:
            break
    model["consecutive_losses"] = consecutive_losses
    allowed = float(force) >= float(model["threshold"]) and consecutive_losses < 3
    model["allowed"] = allowed
    if consecutive_losses >= 3:
        model["reason"] = "Pausa temporal: tres pérdidas consecutivas en este par"
    elif float(force) < float(model["threshold"]):
        model["reason"] = f"Fuerza {float(force):.1f} inferior al umbral {model['threshold']:.1f}"
    return allowed, model


def learning_can_trade():
    """Límite independiente: máximo diario de operaciones y pérdida realizada."""
    today = datetime.now(timezone.utc).date().isoformat()
    with _connect() as conn:
        row = conn.execute("""
            SELECT COUNT(*) AS n,
                   COALESCE(SUM(CASE WHEN profit < 0 THEN profit ELSE 0 END),0) AS losses
            FROM learning_trades
            WHERE substr(created_at,1,10)=?
        """, (today,)).fetchone()
    count = int(row["n"] or 0)
    realized_losses = float(row["losses"] or 0)
    if count >= MAX_DAILY_TRADES:
        logging.warning("Aprendizaje: alcanzó el máximo diario de %s operaciones.", MAX_DAILY_TRADES)
        return False
    if realized_losses <= -MAX_DAILY_LOSS:
        logging.warning("Aprendizaje: alcanzó el límite diario de pérdida de %.2f.", MAX_DAILY_LOSS)
        return False
    return True


def settle_learning_trades(iq):
    """Consulta el resultado de las órdenes del aprendiz, sin tocar las originales."""
    now = time.time()
    with _connect() as conn:
        pending = conn.execute("""
            SELECT iq_order_id,created_at,expiration_minutes,pair
            FROM learning_trades WHERE status='accepted' AND outcome IS NULL
            ORDER BY created_at LIMIT 100
        """).fetchall()
        for trade in pending:
            try:
                created = datetime.fromisoformat(trade["created_at"])
                if created.tzinfo is None:
                    created = created.replace(tzinfo=timezone.utc)
                age = (datetime.now(timezone.utc) - created).total_seconds()
                if age < int(trade["expiration_minutes"]) * 60 + 5:
                    continue
                profit = iq.check_win_v4(int(trade["iq_order_id"]))
                if profit is None:
                    continue
                profit = float(profit)
                outcome = "win" if profit > 0 else ("loss" if profit < 0 else "draw")
                conn.execute("""
                    UPDATE learning_trades SET outcome=?,profit=?,status='closed',closed_at=?
                    WHERE iq_order_id=? AND outcome IS NULL
                """, (outcome, profit, datetime.now(timezone.utc).isoformat(), trade["iq_order_id"]))
                logging.info("APRENDIZAJE CERRADO | %s | %s | resultado=%s | profit=%.2f", trade["pair"], trade["iq_order_id"], outcome, profit)
            except Exception:
                logging.exception("No se pudo consultar resultado de aprendizaje ID=%s", trade["iq_order_id"])


def learning_daily_stats():
    today = datetime.now(timezone.utc).date().isoformat()
    with _connect() as conn:
        row = conn.execute("""
            SELECT COUNT(*) AS total,
                   SUM(outcome='win') AS wins,
                   SUM(outcome='loss') AS losses,
                   SUM(outcome='draw') AS draws,
                   COALESCE(SUM(profit),0) AS net
            FROM learning_trades WHERE substr(created_at,1,10)=?
        """, (today,)).fetchone()
    return {"total": int(row["total"] or 0), "wins": int(row["wins"] or 0),
            "losses": int(row["losses"] or 0), "draws": int(row["draws"] or 0),
            "net": float(row["net"] or 0)}


def recommend_learning():
    """Devuelve estadísticas/recomendaciones descriptivas; nunca cambia reglas."""
    with _connect() as conn:
        rows = conn.execute("""
            SELECT COUNT(*) AS n, SUM(outcome='win') AS wins,
                   SUM(outcome='loss') AS losses, COALESCE(SUM(profit),0) AS net
            FROM learning_trades WHERE outcome IN ('win','loss')
        """).fetchone()
        by_pair = conn.execute("""
            SELECT pair,COUNT(*) AS n,SUM(outcome='win') AS wins,
                   SUM(outcome='loss') AS losses,COALESCE(SUM(profit),0) AS net
            FROM learning_trades WHERE outcome IN ('win','loss')
            GROUP BY pair ORDER BY n DESC
        """).fetchall()
    n = int(rows["n"] or 0)
    wins = int(rows["wins"] or 0)
    return {"samples": n, "wins": wins, "losses": int(rows["losses"] or 0),
            "win_rate": (100.0 * wins / n) if n else 0.0,
            "net": float(rows["net"] or 0), "ready": n >= MIN_SAMPLES,
            "by_pair": [dict(r) for r in by_pair],
            "note": "El umbral se adapta por par con muestra mínima; la lógica de velas genera señales candidatas."}
