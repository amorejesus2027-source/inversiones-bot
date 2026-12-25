"""Estrategia inteligente M1 basada exclusivamente en las 5 velas cerradas previas.

La señal se calcula al comenzar la sexta vela. No usa indicadores EMA/RSI ni
zonas de soporte/resistencia: evalúa dirección, continuidad, presión del cuerpo,
progreso del cierre, mechas y consistencia de las cinco velas.
"""

WEIGHTS = (1.0, 1.0, 1.25, 1.5, 2.0)  # La vela más reciente tiene mayor peso.
MIN_DIRECTIONAL_CANDLES = 3
MIN_SCORE = 0.18
MIN_NET_PROGRESS = 0.08


def _number(row, key):
    try:
        return float(row[key])
    except (KeyError, TypeError, ValueError):
        return 0.0


def _candle(row):
    o = _number(row, "open")
    h = _number(row, "high")
    low = _number(row, "low")
    c = _number(row, "close")
    rng = max(0.0, h - low)
    body = abs(c - o)
    upper = max(0.0, h - max(o, c))
    lower = max(0.0, min(o, c) - low)
    direction = 1 if c > o else (-1 if c < o else 0)
    return {
        "open": o, "high": h, "low": low, "close": c,
        "range": rng, "body": body, "upper": upper,
        "lower": lower, "direction": direction,
        "body_pct": body / rng if rng > 0 else 0.0,
    }


def _analyze(df):
    result = {
        "signal": None,
        "force_pct": 0.0,
        "score": 0.0,
        "bullish_count": 0,
        "bearish_count": 0,
        "doji_count": 0,
        "reasons": [],
        "last_color": None,
        "previous_color": None,
        "strategy": "INTELIGENTE 5 VELAS M1",
    }
    if df is None or len(df) < 5:
        result["reasons"].append("Se necesitan 5 velas M1 cerradas para decidir la entrada en la sexta.")
        return result

    try:
        candles = [_candle(row) for _, row in df.tail(5).iterrows()]
    except Exception as exc:
        result["reasons"].append(f"No se pudieron analizar las cinco velas: {exc}")
        return result

    directions = [c["direction"] for c in candles]
    bullish_count = directions.count(1)
    bearish_count = directions.count(-1)
    doji_count = directions.count(0)
    result.update({
        "bullish_count": bullish_count,
        "bearish_count": bearish_count,
        "doji_count": doji_count,
        "last_color": "ALCISTA" if directions[-1] == 1 else ("BAJISTA" if directions[-1] == -1 else "DOJI"),
        "previous_color": "ALCISTA" if directions[-2] == 1 else ("BAJISTA" if directions[-2] == -1 else "DOJI"),
    })

    if directions[-1] == 0:
        result["reasons"].append("La quinta vela cerró en doji; no confirma dirección para la sexta.")
        return result

    weighted_pressure = 0.0
    total_weight = sum(WEIGHTS)
    total_range = sum(c["range"] for c in candles)
    total_body = sum(c["body"] for c in candles)
    for candle, weight in zip(candles, WEIGHTS):
        if candle["range"] <= 0:
            continue
        # Cuerpo efectivo, descontando parcialmente la mecha contraria.
        wick_against = candle["upper"] if candle["direction"] > 0 else candle["lower"]
        quality = candle["body"] / candle["range"]
        rejection = wick_against / candle["range"]
        contribution = candle["direction"] * max(-1.0, min(1.0, quality - 0.35 * rejection))
        weighted_pressure += weight * contribution

    score = weighted_pressure / total_weight
    first_open = candles[0]["open"]
    last_close = candles[-1]["close"]
    net_progress = (last_close - first_open) / total_range if total_range > 0 else 0.0
    last = candles[-1]
    last_force = last["body_pct"] * 100.0

    # Alineación entre la presión ponderada y el desplazamiento neto de las cinco velas.
    direction = 1 if score > 0 else -1
    aligned_progress = net_progress * direction
    directional_count = bullish_count if direction > 0 else bearish_count
    opposite_wick = last["upper"] if direction > 0 else last["lower"]
    last_wick_ratio = opposite_wick / last["range"] if last["range"] > 0 else 1.0

    # Confianza descriptiva 0-100; no representa probabilidad estadística de ganar.
    confidence = max(0.0, min(100.0, abs(score) * 65.0 + max(0.0, aligned_progress) * 35.0))
    result.update({"force_pct": confidence, "score": score, "net_progress": net_progress,
                   "last_force_pct": last_force})

    if directional_count < MIN_DIRECTIONAL_CANDLES:
        result["reasons"].append(
            f"Solo {directional_count}/5 velas apoyan la dirección; se requieren al menos {MIN_DIRECTIONAL_CANDLES}."
        )
    if score * direction < MIN_SCORE:
        result["reasons"].append("La presión ponderada de las cinco velas es débil o contradictoria.")
    if aligned_progress < MIN_NET_PROGRESS:
        result["reasons"].append("El cierre de las cinco velas no muestra avance neto suficiente en esa dirección.")
    if last_wick_ratio > 0.65:
        result["reasons"].append("La última vela muestra una mecha de rechazo importante contra la dirección.")
    if last["body_pct"] < 0.12:
        result["reasons"].append("La última vela tiene un cuerpo demasiado pequeño para confirmar el movimiento.")

    if not result["reasons"]:
        side = "call" if direction > 0 else "put"
        label = "CONTINUIDAD ALCISTA" if direction > 0 else "CONTINUIDAD BAJISTA"
        result["signal"] = (side, confidence, f"{label} | análisis inteligente 5 velas")
    return result


def get_reversal_diagnostics(df, min_force_pct=None):
    """Diagnóstico compatible con bot.py. min_force_pct se ignora en modo inteligente."""
    result = _analyze(df)
    result.pop("signal", None)
    return result


def get_reversal_signal(df, min_force_pct=None):
    """Devuelve (call/put, confianza 0-100, estrategia) o None."""
    return _analyze(df)["signal"]
