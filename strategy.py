"""Estrategia OTC M1 basada exclusivamente en las últimas cinco velas cerradas.

No exige confirmaciones adicionales, pivotes, soportes, patrones ni umbrales
mínimos de fuerza. La dirección se obtiene de la presión ponderada de las cinco
velas; si hay empate, se usa el movimiento neto y después la última vela no doji.
La fuerza es un índice descriptivo 0-100, NO una probabilidad de ganar.
"""

WEIGHTS = (1.0, 1.0, 1.25, 1.5, 2.0)


def _num(row, key):
    try:
        value = float(row[key])
        return value if value == value else 0.0
    except (KeyError, TypeError, ValueError):
        return 0.0


def _candle(row):
    o, h, low, c = (_num(row, k) for k in ("open", "high", "low", "close"))
    span = max(0.0, h - low)
    body = abs(c - o)
    upper = max(0.0, h - max(o, c))
    lower = max(0.0, min(o, c) - low)
    direction = 1 if c > o else (-1 if c < o else 0)
    body_ratio = body / span if span > 0 else 0.0
    return {"open": o, "high": h, "low": low, "close": c, "range": span,
            "body": body, "upper": upper, "lower": lower,
            "direction": direction, "body_pct": body_ratio}


def _analyze(df):
    result = {"signal": None, "force_pct": 0.0, "confidence": 0.0,
              "score": 0.0, "net_progress": 0.0, "bullish_count": 0,
              "bearish_count": 0, "doji_count": 0, "last_force_pct": 0.0,
              "last_color": None, "previous_color": None, "reasons": [],
              "strategy": "DIRECCIÓN POR PRESIÓN DE 5 VELAS SIN CONFIRMACIONES"}
    if df is None or len(df) < 5:
        result["reasons"].append("Se requieren cinco velas cerradas con OHLC válido.")
        return result
    candles = [_candle(row) for _, row in df.tail(5).iterrows()]
    if any(c["range"] <= 0 or c["close"] <= 0 for c in candles):
        result["reasons"].append("Datos OHLC incompletos o sin rango.")
        return result

    directions = [c["direction"] for c in candles]
    bullish, bearish, doji = directions.count(1), directions.count(-1), directions.count(0)
    result.update({"bullish_count": bullish, "bearish_count": bearish, "doji_count": doji,
                   "last_color": "ALCISTA" if directions[-1] > 0 else ("BAJISTA" if directions[-1] < 0 else "DOJI"),
                   "previous_color": "ALCISTA" if directions[-2] > 0 else ("BAJISTA" if directions[-2] < 0 else "DOJI")})

    weighted = 0.0
    total_weight = sum(WEIGHTS)
    total_range = sum(c["range"] for c in candles)
    for c, weight in zip(candles, WEIGHTS):
        if c["direction"] == 0:
            continue
        opposing_wick = c["upper"] if c["direction"] > 0 else c["lower"]
        quality = c["body_pct"] - 0.25 * (opposing_wick / c["range"])
        weighted += weight * c["direction"] * quality
    score = weighted / total_weight
    net = (candles[-1]["close"] - candles[0]["open"]) / total_range if total_range else 0.0

    if abs(score) > 1e-9:
        direction = 1 if score > 0 else -1
    elif abs(net) > 1e-12:
        direction = 1 if net > 0 else -1
    else:
        non_doji = [d for d in directions if d]
        if not non_doji:
            result["reasons"].append("Las cinco velas son doji; no hay dirección observable.")
            return result
        direction = non_doji[-1]

    aligned = score * direction
    force = max(0.0, min(100.0, 50.0 + aligned * 50.0))
    last = candles[-1]
    result.update({"score": score, "net_progress": net, "force_pct": force,
                   "confidence": force, "last_force_pct": last["body_pct"] * 100.0,
                   "direction": "call" if direction > 0 else "put"})
    side = "call" if direction > 0 else "put"
    label = "PRESIÓN ALCISTA 5 VELAS" if direction > 0 else "PRESIÓN BAJISTA 5 VELAS"
    result["signal"] = (side, force, label)
    return result


def get_reversal_diagnostics(df, min_force_pct=None):
    """Devuelve métricas informativas; no aplica confirmaciones de entrada."""
    result = _analyze(df)
    result.pop("signal", None)
    return result


def get_reversal_signal(df, min_force_pct=None):
    """Devuelve (call/put, índice 0-100, etiqueta) con cinco velas válidas."""
    return _analyze(df)["signal"]
