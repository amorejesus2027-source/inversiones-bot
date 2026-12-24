"""Aprendizaje estadístico en sombra para IQ Option M1.

No envía órdenes y no modifica strategy.py. Registra candidatos virtuales en
MongoDB, los resuelve con la siguiente vela cerrada y propone un umbral. La
activación en operaciones reales requiere ENABLE_ADAPTIVE_LIVE=true.
"""
from __future__ import annotations

import os
from datetime import datetime, timezone

THRESHOLDS = tuple(float(x) for x in os.getenv("LEARNING_THRESHOLDS", "55,60,65,70,75,80,85").split(","))
MIN_SAMPLES = max(30, int(os.getenv("LEARNING_MIN_SAMPLES", "100")))
MIN_EDGE = float(os.getenv("LEARNING_MIN_EDGE", "0.02"))
DEFAULT_THRESHOLD = 70.0


def record_shadow_candidates(db, pair, candle_from, direction, force, entry_price, features=None):
    """Crea operaciones virtuales para umbrales que admite la fuerza observada."""
    if db is None or not direction or entry_price is None:
        return 0
    now = datetime.now(timezone.utc)
    docs = []
    for threshold in THRESHOLDS:
        if float(force) >= threshold:
            docs.append({
                "pair": pair, "candle_from": int(candle_from),
                "direction": str(direction).lower(), "force": float(force),
                "threshold": float(threshold), "entry_price": float(entry_price),
                "features": features or {}, "status": "pending",
                "created_at": now, "mode": "shadow",
            })
    if docs:
        for doc in docs:
            db.learning_simulations.update_one(
                {"pair": doc["pair"], "candle_from": doc["candle_from"],
                 "threshold": doc["threshold"]},
                {"$setOnInsert": doc}, upsert=True,
            )
    return len(docs)


def resolve_shadow_candidates(db, pair, candles):
    """Resuelve simulaciones pendientes con el cierre de la vela posterior."""
    if db is None or candles is None or len(candles) < 2:
        return 0
    rows = candles.tail(3).to_dict("records")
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
            if int(item["candle_from"]) >= epoch:
                continue
            entry = float(item.get("entry_price", 0))
            if entry <= 0:
                continue
            direction = item.get("direction")
            won = close > entry if direction == "call" else close < entry
            db.learning_simulations.update_one(
                {"_id": item["_id"], "status": "pending"},
                {"$set": {"status": "resolved", "won": bool(won),
                          "exit_price": close, "resolved_at": datetime.now(timezone.utc),
                          "resolution_candle": epoch}},
            )
            resolved += 1
    return resolved


def recommend_threshold(db):
    """Devuelve recomendación conservadora; nunca cambia la estrategia."""
    if db is None:
        return {"threshold": DEFAULT_THRESHOLD, "samples": 0, "ready": False,
                "reason": "MongoDB no disponible"}
    stats = []
    for threshold in THRESHOLDS:
        docs = list(db.learning_simulations.aggregate([
            {"$match": {"status": "resolved", "threshold": threshold}},
            {"$group": {"_id": None, "n": {"$sum": 1},
                        "wins": {"$sum": {"$cond": ["$won", 1, 0]}}}},
        ]))
        if docs:
            n = int(docs[0]["n"])
            win_rate = float(docs[0]["wins"]) / n if n else 0.0
            stats.append({"threshold": threshold, "samples": n, "win_rate": win_rate})
    baseline = next((x for x in stats if x["threshold"] == DEFAULT_THRESHOLD), None)
    eligible = [x for x in stats if x["samples"] >= MIN_SAMPLES]
    if not baseline or baseline["samples"] < MIN_SAMPLES or not eligible:
        return {"threshold": DEFAULT_THRESHOLD, "samples": baseline["samples"] if baseline else 0,
                "ready": False, "reason": f"Se requieren al menos {MIN_SAMPLES} resultados por umbral."}
    best = max(eligible, key=lambda x: (x["win_rate"], x["samples"]))
    ready = best["threshold"] == DEFAULT_THRESHOLD or best["win_rate"] >= baseline["win_rate"] + MIN_EDGE
    return {"threshold": best["threshold"] if ready else DEFAULT_THRESHOLD,
            "samples": best["samples"], "win_rate": best["win_rate"],
            "baseline_win_rate": baseline["win_rate"], "ready": ready,
            "reason": "Mejora estadística preliminar" if ready else "No supera suficientemente al umbral original"}


def get_live_threshold(db, enabled=False):
    """El modo real solo usa el umbral propuesto si se habilita explícitamente."""
    if not enabled:
        return DEFAULT_THRESHOLD
    proposal = recommend_threshold(db)
    return float(proposal["threshold"]) if proposal["ready"] else DEFAULT_THRESHOLD
