"""Estrategia M1 basada exclusivamente en velas OHLC; sin indicadores técnicos.

La fuerza es cuerpo/rango de la última vela cerrada. La dirección requiere
continuidad de color entre las dos últimas velas cerradas. No usa EMA, RSI,
soportes, resistencias ni datos de velas en formación.
"""
from __future__ import annotations

import math

DEFAULT_MIN_FORCE = 70.0


def _number(row, key):
    value = float(row[key])
    if not math.isfinite(value):
        raise ValueError(f"Valor OHLC no válido: {key}")
    return value


def _metrics(row):
    o = _number(row, "open")
    h = _number(row, "high")
    l = _number(row, "low")
    c = _number(row, "close")
    candle_range = h - l
    body = abs(c - o)
    force = (body / candle_range * 100.0) if candle_range > 0 else 0.0
    if c > o:
        color = "alcista"
    elif c < o:
        color = "bajista"
    else:
        color = "doji"
    return {"open": o, "high": h, "low": l, "close": c,
            "range": candle_range, "body": body, "force_pct": force,
            "color": color}


def _analyze(df, min_force_pct=DEFAULT_MIN_FORCE, exact_force_pct=None):
    result = {"signal": None, "force_pct": 0.0, "reasons": [],
              "last_color": None, "previous_color": None,
              "body_pct": 0.0, "strategy": "CONTINUIDAD DE VELAS OHLC"}
    if df is None or len(df) < 2:
        result["reasons"].append("Se necesitan al menos dos velas M1 cerradas.")
        return result
    try:
        last = _metrics(df.iloc[-1])
        previous = _metrics(df.iloc[-2])
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        result["reasons"].append(f"Datos OHLC incompletos o inválidos: {exc}")
        return result

    result.update({"force_pct": last["force_pct"],
                   "body_pct": last["force_pct"],
                   "last_color": last["color"],
                   "previous_color": previous["color"]})
    if last["range"] <= 0:
        result["reasons"].append("La última vela no tiene rango; no se calcula fuerza.")
        return result
    if last["color"] == "doji":
        result["reasons"].append("La última vela es doji; no tiene dirección.")
        return result
    if exact_force_pct is not None:
        observed = int(round(last["force_pct"]))
        required = int(round(float(exact_force_pct)))
        if observed != required:
            result["reasons"].append(
                f"Fuerza no coincide con payout: cuerpo {observed}% != payout {required}%."
            )
            return result
    elif last["force_pct"] < float(min_force_pct):
        result["reasons"].append(
            f"Fuerza insuficiente: {last['force_pct']:.2f}% < {float(min_force_pct):.2f}%."
        )
        return result
    if previous["color"] != last["color"]:
        result["reasons"].append("Las dos últimas velas no confirman continuidad de color.")
        return result

    direction = "call" if last["color"] == "alcista" else "put"
    result["signal"] = (direction, last["force_pct"], "CONTINUIDAD DE VELAS OHLC")
    return result


def get_reversal_diagnostics(df, min_force_pct=None, exact_force_pct=None):
    """Mantiene la interfaz que espera bot.py; no calcula indicadores."""
    threshold = DEFAULT_MIN_FORCE if min_force_pct is None else float(min_force_pct)
    return _analyze(df, threshold, exact_force_pct)


def get_reversal_signal(df, min_force_pct=None, exact_force_pct=None):
    """Devuelve (call/put, fuerza_pct, estrategia) o None."""
    threshold = DEFAULT_MIN_FORCE if min_force_pct is None else float(min_force_pct)
    return _analyze(df, threshold, exact_force_pct)["signal"]
