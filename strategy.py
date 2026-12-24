"""Estrategia M1 basada en estructura OHLC, continuidad, reversión y zonas.

No utiliza porcentajes, EMA, RSI ni indicadores externos para decidir entradas.
Solo analiza velas cerradas. La puntuación devuelta es un contador de
confirmaciones (1 a 5), no una probabilidad ni un porcentaje.
"""
from __future__ import annotations

from statistics import median
import math

STRATEGY_NAME = "ESTRUCTURA OHLC: CONTINUIDAD, REVERSIÓN Y ZONAS"
LOOKBACK_ZONES = 24


def _num(row, key):
    value = float(row[key])
    if not math.isfinite(value):
        raise ValueError(f"Dato OHLC inválido: {key}")
    return value


def _candle(row):
    o, h, l, c = (_num(row, k) for k in ("open", "high", "low", "close"))
    if h < l or h < max(o, c) or l > min(o, c):
        raise ValueError("Vela OHLC inconsistente")
    rng = h - l
    body = abs(c - o)
    upper = h - max(o, c)
    lower = min(o, c) - l
    color = "bull" if c > o else "bear" if c < o else "doji"
    return {"open": o, "high": h, "low": l, "close": c,
            "range": rng, "body": body, "upper": upper,
            "lower": lower, "color": color}


def _zone_levels(rows):
    """Local swing highs/lows; the last two candles are excluded from zones."""
    history = rows[-(LOOKBACK_ZONES + 2):-2]
    highs, lows = [], []
    for i in range(2, len(history) - 2):
        current = history[i]
        neighbors = history[i - 2:i] + history[i + 1:i + 3]
        if all(current["high"] >= x["high"] for x in neighbors):
            highs.append(current["high"])
        if all(current["low"] <= x["low"] for x in neighbors):
            lows.append(current["low"])
    # Fallback to recent extremes if the history has no confirmed local pivots.
    if not highs and history:
        highs.append(max(x["high"] for x in history))
    if not lows and history:
        lows.append(min(x["low"] for x in history))
    return highs, lows


def _analyze(df):
    result = {
        "signal": None, "score": 0, "force_pct": 0.0,
        "reasons": [], "last_color": None, "previous_color": None,
        "pattern": None, "near_zone": False, "nearest_zone": None,
        "zone_distance": None, "zone_buffer": None,
        "strategy": STRATEGY_NAME,
    }
    if df is None or len(df) < 10:
        result["reasons"].append("Se necesitan al menos 10 velas M1 cerradas para evaluar estructura y zonas.")
        return result
    try:
        rows = [_candle(row) for _, row in df.iterrows()]
        last, prev, prev2 = rows[-1], rows[-2], rows[-3]
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        result["reasons"].append(f"Datos OHLC incompletos o inválidos: {exc}")
        return result

    if last["range"] <= 0 or last["color"] == "doji":
        result["reasons"].append("La última vela cerrada no tiene dirección clara.")
        return result

    # Calculate a descriptive score only; it is never compared to a threshold.
    score = 1
    if last["body"] > prev["body"]:
        score += 1
    if last["color"] == "bull" and last["close"] > prev["close"]:
        score += 1
    elif last["color"] == "bear" and last["close"] < prev["close"]:
        score += 1
    result["score"] = min(score, 5)
    result["force_pct"] = 0.0  # Compatibility only; no percentage is calculated or used.
    result["last_color"] = last["color"]
    result["previous_color"] = prev["color"]

    # Zone proximity filter: avoid opening directly into a recently tested level.
    recent_ranges = [x["range"] for x in rows[-12:-2] if x["range"] > 0]
    typical_range = median(recent_ranges) if recent_ranges else last["range"]
    zone_buffer = max(typical_range * 0.35, last["range"] * 0.20)
    highs, lows = _zone_levels(rows)
    levels = [(x, "resistencia") for x in highs] + [(x, "soporte") for x in lows]
    if levels:
        nearest_level, nearest_kind = min(levels, key=lambda item: abs(last["close"] - item[0]))
        distance = abs(last["close"] - nearest_level)
        result.update({"nearest_zone": {"price": nearest_level, "type": nearest_kind},
                       "zone_distance": distance, "zone_buffer": zone_buffer})
        if distance <= zone_buffer:
            result["near_zone"] = True
            result["reasons"].append(
                f"Entrada bloqueada: precio cerca de zona de {nearest_kind} recientemente testeada."
            )
            return result

    # Reversal patterns: engulfing candle or strong rejection wick with a close
    # back through the previous candle's midpoint.
    bullish_engulf = (
        prev["color"] == "bear" and last["color"] == "bull"
        and last["open"] <= prev["close"] and last["close"] >= prev["open"]
    )
    bearish_engulf = (
        prev["color"] == "bull" and last["color"] == "bear"
        and last["open"] >= prev["close"] and last["close"] <= prev["open"]
    )
    midpoint = (last["high"] + last["low"]) / 2.0
    bullish_rejection = (
        last["color"] == "bull" and last["lower"] > max(last["body"], typical_range * 0.35)
        and last["close"] > midpoint and last["close"] > prev["close"]
    )
    bearish_rejection = (
        last["color"] == "bear" and last["upper"] > max(last["body"], typical_range * 0.35)
        and last["close"] < midpoint and last["close"] < prev["close"]
    )

    if bullish_engulf or bullish_rejection:
        result["signal"] = ("call", result["score"], STRATEGY_NAME + " | REVERSIÓN ALCISTA")
        result["pattern"] = "reversión alcista por envolvente" if bullish_engulf else "reversión alcista por rechazo"
        return result
    if bearish_engulf or bearish_rejection:
        result["signal"] = ("put", result["score"], STRATEGY_NAME + " | REVERSIÓN BAJISTA")
        result["pattern"] = "reversión bajista por envolvente" if bearish_engulf else "reversión bajista por rechazo"
        return result

    # Continuation: directional sequence plus a fresh close beyond the prior
    # candle's extreme, or three progressively closing candles in one direction.
    bullish_break = (
        last["color"] == "bull" and prev["color"] == "bull"
        and last["close"] > prev["high"]
        and last["close"] > last["open"]
        and last["upper"] < last["body"]
    )
    bearish_break = (
        last["color"] == "bear" and prev["color"] == "bear"
        and last["close"] < prev["low"]
        and last["close"] < last["open"]
        and last["lower"] < last["body"]
    )
    bullish_sequence = (
        last["color"] == prev["color"] == prev2["color"] == "bull"
        and last["close"] > prev["close"] > prev2["close"]
        and last["body"] >= prev["body"]
    )
    bearish_sequence = (
        last["color"] == prev["color"] == prev2["color"] == "bear"
        and last["close"] < prev["close"] < prev2["close"]
        and last["body"] >= prev["body"]
    )
    if bullish_break or bullish_sequence:
        result["signal"] = ("call", min(5, result["score"] + 1), STRATEGY_NAME + " | CONTINUIDAD ALCISTA")
        result["pattern"] = "ruptura y continuidad alcista" if bullish_break else "secuencia alcista"
        return result
    if bearish_break or bearish_sequence:
        result["signal"] = ("put", min(5, result["score"] + 1), STRATEGY_NAME + " | CONTINUIDAD BAJISTA")
        result["pattern"] = "ruptura y continuidad bajista" if bearish_break else "secuencia bajista"
        return result

    result["reasons"].append("Las velas anteriores no confirman continuidad ni un patrón claro de reversión.")
    return result


def get_reversal_diagnostics(df, min_force_pct=None):
    """Compatibilidad con bot.py antiguo; min_force_pct se ignora deliberadamente."""
    return _analyze(df)


def get_reversal_signal(df, min_force_pct=None):
    """Devuelve (call/put, puntuación descriptiva 1-5, estrategia) o None."""
    return _analyze(df)["signal"]
