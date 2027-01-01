"""Aprendizaje descriptivo local basado solo en operaciones IQ Option liquidadas.

No modifica señales, umbrales ni ejecución. Compara grupos de condiciones de entrada
con resultados reales confirmados por el broker y exige una muestra mínima.
"""
from __future__ import annotations
import json
import math
import time

def _number(value):
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError, OverflowError):
        return None

def _bucket(value, cuts):
    number = _number(value)
    if number is None:
        return "unknown"
    for edge, label in cuts:
        if number < edge:
            return label
    return cuts[-1][1] if cuts else "all"

def _conditions(features, direction):
    csi = features.get("csi_metrics") or {}
    structure = features.get("entry_structure") or {}
    last = structure.get("last_candle") or {}
    body = last.get("body_ratio_pct", last.get("body_ratio"))
    upper = last.get("upper_wick_pct", last.get("upper_ratio"))
    lower = last.get("lower_wick_pct", last.get("lower_ratio"))
    bias = str(csi.get("directional_bias") or "unknown").lower()
    aligned = (bias == "bullish" and str(direction).lower() == "call") or (bias == "bearish" and str(direction).lower() == "put")
    return {
        "weakness": "yes" if features.get("weakness_confirmed") is True else "no",
        "reversal": "yes" if features.get("reversal_confirmed") is True else "no",
        "candle_body": _bucket(body, [(20, "lt20"), (40, "20_40"), (60, "40_60"), (101, "gte60")]),
        "upper_wick": _bucket(upper, [(20, "lt20"), (40, "20_40"), (60, "40_60"), (101, "gte60")]),
        "lower_wick": _bucket(lower, [(20, "lt20"), (40, "20_40"), (60, "40_60"), (101, "gte60")]),
        "adxr": _bucket(csi.get("adxr"), [(15, "lt15"), (25, "15_25"), (40, "25_40"), (101, "gte40")]),
        "atr_pct": _bucket(csi.get("atr_pct"), [(0.02, "lt0.02"), (0.05, "0.02_0.05"), (0.10, "0.05_0.10"), (float("inf"), "gte0.10")]),
        "di_alignment": "aligned" if aligned else ("opposed" if bias in {"bullish", "bearish"} else "unknown"),
        "activity": _bucket(csi.get("activity_ratio"), [(0.8, "lt0.8"), (1.2, "0.8_1.2"), (1.8, "1.2_1.8"), (float("inf"), "gte1.8")]),
        "csi_proxy": _bucket(csi.get("csi_proxy"), [(70, "lt70"), (80, "70_80"), (float("inf"), "gt80")]),
        "score": _bucket(features.get("score"), [(85, "lt85"), (90, "85_90"), (95, "90_95"), (float("inf"), "gte95")]),
    }

def report_condition_learning(conn, min_samples=5):
    """Resume tasas por condición con resultados reales; excluye órdenes pendientes."""
    if conn is None:
        return {"status": "unavailable", "reason": "sqlite_unavailable", "samples": 0}
    rows = conn.execute(
        """SELECT id, pair, direction, outcome, result_profit, features_json
           FROM worker_trades
           WHERE status='accepted' AND outcome IN ('win','loss')
             AND result_profit IS NOT NULL AND features_json IS NOT NULL
           ORDER BY closed_at ASC, id ASC"""
    ).fetchall()
    groups = {}
    for row_id, pair, direction, outcome, profit, raw in rows:
        try:
            features = json.loads(raw or "{}")
        except (TypeError, ValueError):
            continue
        if not isinstance(features, dict):
            continue
        conditions = _conditions(features, direction)
        conditions["direction"] = str(direction).lower()
        conditions["pair"] = str(pair)
        for key, value in conditions.items():
            item = groups.setdefault((key, value), {"condition": key, "value": value, "samples": 0, "wins": 0, "losses": 0, "net_profit": 0.0})
            item["samples"] += 1
            item["wins"] += int(outcome == "win")
            item["losses"] += int(outcome == "loss")
            item["net_profit"] += float(profit or 0.0)
    eligible = []
    for item in groups.values():
        if item["samples"] < int(min_samples):
            continue
        item["win_rate_pct"] = round(100.0 * item["wins"] / item["samples"], 2)
        item["net_profit"] = round(item["net_profit"], 2)
        eligible.append(item)
    eligible.sort(key=lambda x: (x["win_rate_pct"], x["net_profit"], x["samples"]), reverse=True)
    report = {
        "status": "ready" if eligible else "collecting_samples",
        "source": "broker_settled_accepted_trades_only",
        "settled_samples": len(rows),
        "minimum_samples_per_condition": int(min_samples),
        "eligible_conditions": len(eligible),
        "best_observed_conditions": eligible[:12],
        "warning": "Aprendizaje por operaciones liquidadas; el grupo CSI 70–80 puede bloquear entradas con historial adverso tras 5 muestras. No garantiza resultados.",
    }
    conn.execute(
        "INSERT INTO condition_learning_reports(created_at,settled_samples,report_json) VALUES (?,?,?)",
        (time.time(), len(rows), json.dumps(report, ensure_ascii=False, separators=(",", ":")))
    )
    conn.commit()
    return report



def csi_history_policy(conn, pair, direction, metrics, min_samples=5):
    """Use only broker-settled trades in the same pair/side/CSI 70–80 bucket.

    A poor group is blocked only after the minimum sample; small groups remain
    observational and never get treated as proof of a profitable edge.
    """
    proxy = _number((metrics or {}).get("csi_proxy"))
    if conn is None or proxy is None or not 70.0 <= proxy <= 80.0:
        return {"blocked": False, "status": "not_applicable", "samples": 0}
    rows = conn.execute(
        """SELECT outcome, result_profit, features_json FROM worker_trades
           WHERE status='accepted' AND outcome IN ('win','loss')
             AND result_profit IS NOT NULL AND pair=? AND LOWER(direction)=LOWER(?)
           ORDER BY closed_at DESC LIMIT 300""",
        (str(pair), str(direction)),
    ).fetchall()
    matching = []
    for outcome, profit, raw in rows:
        try:
            saved = json.loads(raw or "{}")
            old = _number(((saved.get("csi_metrics") or {}).get("csi_proxy")))
        except (TypeError, ValueError, AttributeError):
            continue
        if old is not None and 70.0 <= old <= 80.0:
            matching.append((str(outcome).lower(), float(profit or 0.0)))
    n = len(matching)
    wins = sum(1 for outcome, _ in matching if outcome == "win")
    net = sum(profit for _, profit in matching)
    rate = 100.0 * wins / n if n else 0.0
    blocked = n >= int(min_samples) and (rate < 55.0 or net <= 0.0)
    return {
        "blocked": blocked, "status": "blocked_adverse_history" if blocked else ("evidence_positive" if n >= int(min_samples) else "collecting_samples"),
        "samples": n, "wins": wins, "losses": n-wins,
        "win_rate_pct": round(rate, 2), "net_profit": round(net, 2),
        "minimum_samples": int(min_samples), "band": "70_80",
    }
