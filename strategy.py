"""Estrategia M1 basada en velas cerradas, estructura y zonas de reacción.

No usa porcentajes, EMA ni RSI para decidir. Busca continuidad o reversión
confirmada y bloquea entradas demasiado próximas a niveles testeados.
"""
from __future__ import annotations
from statistics import median
import math

STRATEGY_NAME = "VELAS M1: CONTINUIDAD, REVERSIÓN Y FILTRO DE ZONAS"
LOOKBACK_ZONES = 36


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
    upper, lower = h - max(o, c), min(o, c) - l
    color = "bull" if c > o else "bear" if c < o else "doji"
    return {"open": o, "high": h, "low": l, "close": c, "range": rng,
            "body": body, "upper": upper, "lower": lower, "color": color}


def _zone_levels(rows):
    history = rows[-(LOOKBACK_ZONES + 3):-1]
    highs, lows = [], []
    for i in range(2, len(history) - 2):
        cur = history[i]
        around = history[i-2:i] + history[i+1:i+3]
        if all(cur["high"] >= x["high"] for x in around):
            highs.append(cur["high"])
        if all(cur["low"] <= x["low"] for x in around):
            lows.append(cur["low"])
    # Extremos recientes como respaldo si no hay pivotes claros.
    if not highs and history:
        highs.append(max(x["high"] for x in history))
    if not lows and history:
        lows.append(min(x["low"] for x in history))
    return highs, lows


def _analyze(df):
    out = {"signal": None, "score": 0, "force_pct": 0.0, "reasons": [],
           "last_color": None, "previous_color": None, "pattern": None,
           "near_zone": False, "nearest_zone": None, "zone_distance": None,
           "zone_buffer": None, "strategy": STRATEGY_NAME}
    if df is None or len(df) < 12:
        out["reasons"].append("Se necesitan al menos 12 velas M1 cerradas para leer estructura y zonas.")
        return out
    try:
        rows = [_candle(r) for _, r in df.iterrows()]
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        out["reasons"].append(f"Datos OHLC inválidos: {exc}")
        return out

    a, b, c, d = rows[-1], rows[-2], rows[-3], rows[-4]
    out["last_color"], out["previous_color"] = a["color"], b["color"]
    if a["range"] <= 0 or a["color"] == "doji":
        out["reasons"].append("La última vela cerrada no tiene dirección clara.")
        return out

    recent_ranges = [x["range"] for x in rows[-14:-2] if x["range"] > 0]
    typical = median(recent_ranges) if recent_ranges else a["range"]
    # Zona de seguridad basada en el rango normal de velas, no en porcentaje.
    buffer = max(typical * 0.55, a["range"] * 0.35)
    highs, lows = _zone_levels(rows)
    levels = [(v, "resistencia") for v in highs] + [(v, "soporte") for v in lows]
    if levels:
        level, kind = min(levels, key=lambda x: abs(a["close"] - x[0]))
        distance = abs(a["close"] - level)
        out.update(nearest_zone={"price": level, "type": kind},
                   zone_distance=distance, zone_buffer=buffer)
        if distance <= buffer:
            out["near_zone"] = True
            out["reasons"].append(
                f"Entrada bloqueada: precio a {distance:.6g} de una zona de {kind} testeada; margen requerido {buffer:.6g}."
            )
            return out

    # Evitar entrar tarde: si el impulso ya recorrió varias velas y la última
    # pierde cuerpo o deja una mecha contraria marcada, no perseguir el precio.
    bull_run = all(x["color"] == "bull" for x in (b, c, d)) and b["close"] > c["close"] > d["close"]
    bear_run = all(x["color"] == "bear" for x in (b, c, d)) and b["close"] < c["close"] < d["close"]
    exhaustion_up = bull_run and (a["body"] < b["body"] or a["upper"] > a["body"])
    exhaustion_down = bear_run and (a["body"] < b["body"] or a["lower"] > a["body"])

    # Reversion requiere cambio de color y cierre que recupere/cruce el cuerpo
    # anterior, o rechazo claro acompañado de cierre favorable.
    bull_engulf = b["color"] == "bear" and a["color"] == "bull" and a["open"] <= b["close"] and a["close"] >= b["open"]
    bear_engulf = b["color"] == "bull" and a["color"] == "bear" and a["open"] >= b["close"] and a["close"] <= b["open"]
    bull_reject = (a["color"] == "bull" and a["lower"] > max(a["body"], typical * 0.45)
                   and a["close"] > (a["high"] + a["low"]) / 2 and a["close"] > b["close"]
                   and b["color"] == "bear")
    bear_reject = (a["color"] == "bear" and a["upper"] > max(a["body"], typical * 0.45)
                   and a["close"] < (a["high"] + a["low"]) / 2 and a["close"] < b["close"]
                   and b["color"] == "bull")

    # Continuidad: dos velas a favor y ruptura del extremo anterior, o tres
    # cierres progresivos sin señal visible de agotamiento.
    bull_break = (a["color"] == b["color"] == "bull" and a["close"] > b["high"]
                  and a["body"] >= b["body"] and a["upper"] < a["body"])
    bear_break = (a["color"] == b["color"] == "bear" and a["close"] < b["low"]
                  and a["body"] >= b["body"] and a["lower"] < a["body"])
    bull_sequence = (a["color"] == b["color"] == c["color"] == "bull"
                     and a["close"] > b["close"] > c["close"] and not exhaustion_up)
    bear_sequence = (a["color"] == b["color"] == c["color"] == "bear"
                     and a["close"] < b["close"] < c["close"] and not exhaustion_down)

    # Reversión tiene prioridad solo cuando existe cambio confirmado; si el
    # movimiento previo continúa acelerando, no se toma un rechazo aislado.
    if (bull_engulf or bull_reject) and not bear_run:
        out.update(signal=("call", 4, STRATEGY_NAME + " | REVERSIÓN ALCISTA"),
                   score=4, pattern="envolvente alcista" if bull_engulf else "rechazo alcista confirmado")
        return out
    if (bear_engulf or bear_reject) and not bull_run:
        out.update(signal=("put", 4, STRATEGY_NAME + " | REVERSIÓN BAJISTA"),
                   score=4, pattern="envolvente bajista" if bear_engulf else "rechazo bajista confirmado")
        return out
    if bull_break or bull_sequence:
        out.update(signal=("call", 4, STRATEGY_NAME + " | CONTINUIDAD ALCISTA"),
                   score=4, pattern="ruptura alcista" if bull_break else "secuencia alcista")
        return out
    if bear_break or bear_sequence:
        out.update(signal=("put", 4, STRATEGY_NAME + " | CONTINUIDAD BAJISTA"),
                   score=4, pattern="ruptura bajista" if bear_break else "secuencia bajista")
        return out

    if exhaustion_up or exhaustion_down:
        out["reasons"].append("Posible agotamiento del impulso, pero todavía no hay confirmación de reversión.")
    else:
        out["reasons"].append("Las velas cerradas no confirman continuidad ni reversión; se espera otra oportunidad.")
    return out


def get_reversal_diagnostics(df, min_force_pct=None):
    """Compatibilidad con bot.py; min_force_pct se ignora deliberadamente."""
    return _analyze(df)


def get_reversal_signal(df, min_force_pct=None):
    """Devuelve (call/put, puntuación descriptiva, estrategia) o None."""
    return _analyze(df)["signal"]
