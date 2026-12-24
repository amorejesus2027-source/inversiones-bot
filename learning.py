"""Aprendizaje estadístico en sombra para IQ Option M1.

Genera operaciones virtuales sobre señales OHLC y las resuelve con la primera
vela M1 cerrada posterior a la vela de señal. No envía órdenes y no modifica
strategy.py. El umbral operativo permanece en 70% salvo activación explícita.
"""
from __future__ import annotations

import os
from datetime import datetime, timezone


def _thresholds():
    raw = os.getenv("LEARNING_THRESHOLDS", "55,60,65,70,75,80,85")
    values = sorted({float(x.strip()) for x in raw.split(",") if x.strip()})
    return tuple(x for x in values if 0 < x <= 100) or (55.0, 60.0, 65.0, 70.0, 75.0, 80.0, 85.0)


THRESHOLDS = _thresholds()
MIN_SAMPLES = max(30, int(os.getenv("LEARNING_MIN_SAMPLES", "100")))
MIN_EDGE = max(0.0, float(os.getenv("LEARNING_MIN_EDGE", "0.02")))
DEFAULT_THRESHOLD = 70.0


def record_shadow_candidates(db, pair, candle_from, direction, force, entry_price, features=None):
    """Guarda una simulación por cada umbral que la fuerza observada alcanza."""
    if db is None or not direction or entry_price is None:
        return 0
    direction = str(direction).lower()
    if direction not in {"call", "put"}:
        return 0
    force = float(force)
    entry_price = float(entry_price)
    if not (0 < entry_price and 0 <= force <= 100):
        return 0

    now = datetime.now(timezone.utc)
    count = 0
    for threshold in THRESHOLDS:
        if force < threshold:
            continue
        doc = {
            "pair": str(pair), "candle_from": int(candle_from),
            "direction": direction, "force": force,
            "threshold": float(threshold), "entry_price": entry_price,
            "features": features or {}, "status": "pending",
            "created_at": now, "mode": "shadow",
        }
        db.learning_simulations.update_one(
            {"pair": doc["pair"], "candle_from": doc["candle_from"],
             "threshold": doc["threshold"], "direction": direction},
            {"$setOnInsert": doc}, upsert=True,
        )
        count += 1
    return count


def resolve_shadow_candidates(db, pair, candles):
    """Resuelve pendientes con la primera vela cerrada posterior a la señal."""
    if db is None or candles is None or len(candles) < 2:
        return 0
    rows = candles.tail(100).to_dict("records") if hasattr(candles, "tail") else list(candles)[-100:]
    resolved = 0
    for row in rows:
        epoch = int(row.get("from", row.get("at", row.get("timestamp", 0))) or 0)
        if not epoch:
            continue
        close = float(row.get("close", 0) or 0)
        if close <= 0:
            continue
        pending = db.learning_simulations.find({
            "pair": pair, "status": "pending", "candle_from": {"$lt": epoch}
        }).limit(500)
        for item in pending:
            # La primera vela posterior es la resolución; no usar velas más lejanas.
            later_epoch = int(item.get("candle_from", 0))
            if later_epoch >= epoch:
                continue
            entry = float(item.get("entry_price", 0) or 0)
            if entry <= 0:
                continue
            direction = str(item.get("direction", "")).lower()
            if direction == "call":
                outcome = "WIN" if close > entry else "LOSS" if close < entry else "DRAW"
            elif direction == "put":
                outcome = "WIN" if close < entry else "LOSS" if close > entry else "DRAW"
            else:
                continue
            db.learning_simulations.update_one(
                {"_id": item["_id"], "status": "pending"},
                {"$set": {"status": "resolved", "outcome": outcome,
                          "won": outcome == "WIN", "exit_price": close,
                          "resolved_at": datetime.now(timezone.utc),
                          "resolution_candle": epoch}},
            )
            resolved += 1
    return resolved


def recommend_threshold(db):
    """Compara um umbral candidato con el 70%; solo recomienda, nunca cambia reglas."""
    if db is None:
        return {"threshold": DEFAULT_THRESHOLD, "samples": 0, "ready": False,
                "reason": "MongoDB no disponible"}
    stats = []
    for threshold in THRESHOLDS:
        docs = list(db.learning_simulations.aggregate([
            {"$match": {"status": "resolved", "threshold": threshold,
                        "outcome": {"$in": ["WIN", "LOSS"]}}},
            {"$group": {"_id": None, "n": {"$sum": 1},
                        "wins": {"$sum": {"$cond": [{"$eq": ["$outcome", "WIN"]}, 1, 0]}}}},
        ]))
        if docs:
            n = int(docs[0]["n"])
            stats.append({"threshold": threshold, "samples": n,
                          "win_rate": float(docs[0]["wins"]) / n if n else 0.0})
    baseline = next((x for x in stats if x["threshold"] == DEFAULT_THRESHOLD), None)
    eligible = [x for x in stats if x["samples"] >= MIN_SAMPLES]
    if not baseline or baseline["samples"] < MIN_SAMPLES or not eligible:
        return {"threshold": DEFAULT_THRESHOLD,
                "samples": baseline["samples"] if baseline else 0,
                "ready": False,
                "reason": f"Se requieren al menos {MIN_SAMPLES} resultados WIN/LOSS por umbral y una base 70%."}
    best = max(eligible, key=lambda x: (x["win_rate"], x["samples"]))
    ready = best["threshold"] == DEFAULT_THRESHOLD or best["win_rate"] >= baseline["win_rate"] + MIN_EDGE
    return {"threshold": best["threshold"] if ready else DEFAULT_THRESHOLD,
            "samples": best["samples"], "win_rate": best["win_rate"],
            "baseline_win_rate": baseline["win_rate"], "ready": ready,
            "reason": "Mejora estadística preliminar; requiere revisión humana" if ready
                      else "No supera suficientemente al umbral original"}


def get_live_threshold(db, enabled=False):
    """Por seguridad devuelve 70% mientras el modo adaptativo no se habilite."""
    if not enabled:
        return DEFAULT_THRESHOLD
    proposal = recommend_threshold(db)
    return float(proposal["threshold"]) if proposal["ready"] else DEFAULT_THRESHOLD
