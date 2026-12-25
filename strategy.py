"""Estrategia OTC M1: continuidad de 5 velas con filtro de zona de soporte.

- La señal se decide con las 5 velas M1 cerradas más recientes.
- La zona de soporte se calcula con hasta 100 velas cerradas anteriores.
- CALL requiere toque/reacción alcista en soporte; PUT conserva el filtro
  original de continuidad bajista.
- No usa indicadores clásicos. force_pct/confidence es un índice interno,
  NO una probabilidad de acierto ni una garantía de resultado.

Interfaz compatible con bot.py:
    get_reversal_signal(df) -> ("call"/"put", fuerza, nombre) o None
    get_reversal_diagnostics(df) -> dict
"""

WEIGHTS = (1.0, 1.0, 1.25, 1.5, 2.0)
MIN_DIRECTIONAL_CANDLES = 3
MIN_SCORE = 0.18
MIN_NET_PROGRESS = 0.08
MAX_OPPOSITE_WICK_RATIO = 0.65
MIN_LAST_BODY_RATIO = 0.12

# Parámetros de la zona de soporte
SUPPORT_LOOKBACK = 100       # velas cerradas examinadas para localizar soporte
SUPPORT_MIN_TOUCHES = 2      # mínimos independientes próximos entre sí
SUPPORT_PIVOT_SIDE = 2       # pivote: 2 velas a cada lado
SUPPORT_TOLERANCE_FACTOR = 0.40  # tolerancia basada en rango mediano de vela
SUPPORT_MAX_WIDTH_FACTOR = 1.20  # ancho máximo de zona vs rango mediano
SUPPORT_RECENT_BARS = 5      # la reacción debe ocurrir en las últimas 5 velas


def _number(row, key):
    try:
        value = float(row[key])
        return value if value == value else 0.0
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


def _find_support_zone(df, config=None):
    """Calcula una zona por agrupación de mínimos/pivotes; devuelve dict o None."""
    config = config or {}
    lookback = int(config.get("support_lookback", SUPPORT_LOOKBACK))
    pivot_side = SUPPORT_PIVOT_SIDE
    min_touches = int(config.get("support_min_touches", SUPPORT_MIN_TOUCHES))
    tolerance_factor = float(config.get("support_tolerance_factor", SUPPORT_TOLERANCE_FACTOR))
    recent_bars = int(config.get("support_recent_bars", SUPPORT_RECENT_BARS))
    empty = {
        "support_found": False, "support_low": None, "support_high": None,
        "support_touches": 0, "support_recent_touch": False,
        "support_reaction": False,
    }
    if df is None or len(df) < max(15, pivot_side * 2 + 5):
        return empty

    # df contiene velas cerradas. Se usa una ventana amplia para el contexto,
    # independiente de las cinco velas usadas para decidir la dirección.
    data = df.tail(lookback).reset_index(drop=True)
    candles = [_candle(row) for _, row in data.iterrows()]
    valid_ranges = [c["range"] for c in candles if c["range"] > 0]
    if len(valid_ranges) < 10:
        return empty
    sorted_ranges = sorted(valid_ranges)
    median_range = sorted_ranges[len(sorted_ranges) // 2]
    if median_range <= 0:
        return empty

    tolerance = median_range * tolerance_factor
    max_width = median_range * SUPPORT_MAX_WIDTH_FACTOR
    pivots = []
    side = pivot_side

    # Un mínimo pivotante debe ser menor/igual que los mínimos vecinos.
    # Se excluyen las últimas dos velas porque aún no tienen vecinos futuros
    # suficientes para validar un pivote.
    for i in range(side, len(candles) - side):
        low = candles[i]["low"]
        if low <= 0:
            continue
        left = [candles[j]["low"] for j in range(i - side, i)]
        right = [candles[j]["low"] for j in range(i + 1, i + side + 1)]
        if all(low <= x for x in left + right):
            pivots.append((i, low))

    if len(pivots) < min_touches:
        return empty

    # Agrupa pivotes cercanos. El grupo más reciente con mayor número de
    # reacciones tiene prioridad; no se usa un precio fijo predefinido.
    clusters = []
    for idx, price in pivots:
        placed = False
        for cluster in clusters:
            center = sum(p for _, p in cluster) / len(cluster)
            if abs(price - center) <= tolerance:
                candidate_prices = [p for _, p in cluster] + [price]
                if max(candidate_prices) - min(candidate_prices) <= max_width:
                    cluster.append((idx, price))
                    placed = True
                    break
        if not placed:
            clusters.append([(idx, price)])

    eligible = [c for c in clusters if len(c) >= min_touches]
    if not eligible:
        return empty

    # Prioriza número de toques y, en empate, el grupo más reciente.
    cluster = max(eligible, key=lambda c: (len(c), max(i for i, _ in c)))
    prices = [p for _, p in cluster]
    zone_low = min(prices) - tolerance * 0.25
    zone_high = max(prices) + tolerance * 0.75

    # ¿Alguna de las últimas velas ha entrado en la zona y ha cerrado alcista?
    recent = candles[-recent_bars:]
    recent_touch = False
    bullish_reaction = False
    for c in recent:
        touched = c["low"] <= zone_high and c["high"] >= zone_low
        if touched:
            recent_touch = True
            # Reacción alcista: vela verde que cierra por encima de su apertura
            # y termina dentro/por encima de la zona, no debajo de su límite.
            if c["direction"] > 0 and c["close"] >= zone_low:
                bullish_reaction = True

    return {
        "support_found": True,
        "support_low": zone_low,
        "support_high": zone_high,
        "support_touches": len(cluster),
        "support_recent_touch": recent_touch,
        "support_reaction": bullish_reaction,
    }


def _analyze(df, config=None):
    config = config or {}
    min_directional = int(config.get("min_directional_candles", MIN_DIRECTIONAL_CANDLES))
    min_score = float(config.get("min_score", MIN_SCORE))
    min_progress = float(config.get("min_net_progress", MIN_NET_PROGRESS))
    max_wick = float(config.get("max_opposite_wick_ratio", MAX_OPPOSITE_WICK_RATIO))
    min_body = float(config.get("min_last_body_ratio", MIN_LAST_BODY_RATIO))
    min_force = float(config.get("min_force_pct", 0.0))
    result = {
        "signal": None,
        "force_pct": 0.0,
        "confidence": 0.0,
        "score": 0.0,
        "net_progress": 0.0,
        "aligned_progress": 0.0,
        "bullish_count": 0,
        "bearish_count": 0,
        "doji_count": 0,
        "last_force_pct": 0.0,
        "last_opposite_wick_pct": 0.0,
        "exhaustion": False,
        "reasons": [],
        "last_color": None,
        "previous_color": None,
        "strategy": "CONTINUIDAD 5 VELAS + ZONA DE SOPORTE",
    }

    if df is None or len(df) < 5:
        result["reasons"].append(
            "Se necesitan 5 velas M1 cerradas para decidir la entrada en la sexta."
        )
        return result

    # La zona se calcula con el histórico disponible; el impulso se calcula
    # únicamente con las cinco velas más recientes, como en la versión anterior.
    support = _find_support_zone(df, config)
    result.update(support)

    try:
        candles = [_candle(row) for _, row in df.tail(5).iterrows()]
    except Exception as exc:
        result["reasons"].append(f"No se pudieron analizar las cinco velas: {exc}")
        return result

    if any(c["range"] <= 0 for c in candles):
        result["reasons"].append("Hay una vela sin rango válido; se evita operar con datos incompletos.")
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
    for candle, weight in zip(candles, WEIGHTS):
        direction = candle["direction"]
        if direction == 0:
            continue
        wick_against = candle["upper"] if direction > 0 else candle["lower"]
        body_quality = candle["body"] / candle["range"]
        rejection = wick_against / candle["range"]
        contribution = direction * max(-1.0, min(1.0, body_quality - 0.35 * rejection))
        weighted_pressure += weight * contribution

    score = weighted_pressure / total_weight
    net_progress = (candles[-1]["close"] - candles[0]["open"]) / total_range if total_range > 0 else 0.0
    direction = 1 if score > 0 else -1
    aligned_progress = net_progress * direction
    directional_count = bullish_count if direction > 0 else bearish_count
    last = candles[-1]
    opposite_wick = last["upper"] if direction > 0 else last["lower"]
    last_wick_ratio = opposite_wick / last["range"]
    last_force = last["body_pct"] * 100.0

    previous_bodies = [c["body"] for c in candles[:-1]]
    avg_previous_body = sum(previous_bodies) / len(previous_bodies)
    avg_previous_range = sum(c["range"] for c in candles[:-1]) / 4.0
    range_expansion = last["range"] / avg_previous_range if avg_previous_range > 0 else 0.0
    body_deceleration = last["body"] / avg_previous_body if avg_previous_body > 0 else 1.0
    exhaustion = (
        (range_expansion >= 1.8 and last["body_pct"] < 0.55 and last_wick_ratio >= 0.25)
        or (body_deceleration <= 0.45 and last_wick_ratio >= 0.35)
    )

    confidence = max(0.0, min(100.0, abs(score) * 65.0 + max(0.0, aligned_progress) * 35.0))
    result.update({
        "force_pct": confidence,
        "confidence": confidence,
        "score": score,
        "net_progress": net_progress,
        "aligned_progress": aligned_progress,
        "last_force_pct": last_force,
        "last_opposite_wick_pct": last_wick_ratio * 100.0,
        "range_expansion": range_expansion,
        "body_deceleration": body_deceleration,
        "exhaustion": exhaustion,
    })

    if directional_count < min_directional:
        result["reasons"].append(f"Solo {directional_count}/5 velas apoyan la dirección; se requieren al menos {min_directional}.")
    if abs(score) < min_score:
        result["reasons"].append("La presión ponderada de las cinco velas es débil o contradictoria.")
    if aligned_progress < min_progress:
        result["reasons"].append("El cierre de las cinco velas no muestra avance neto suficiente en esa dirección.")
    if last_wick_ratio > max_wick:
        result["reasons"].append("La última vela muestra una mecha de rechazo importante contra la dirección.")
    if last["body_pct"] < min_body:
        result["reasons"].append("La última vela tiene un cuerpo demasiado pequeño para confirmar el movimiento.")
    if exhaustion:
        result["reasons"].append("Posible agotamiento: expansión del rango o pérdida brusca de fuerza acompañada de rechazo contrario.")

    # El filtro de soporte se aplica solo a CALL. PUT conserva la lógica previa.
    # Si no hay soporte claro o no se observa toque + reacción alcista reciente,
    # no se permite CALL aunque el impulso de las cinco velas sea positivo.
    if direction > 0:
        if not support["support_found"]:
            result["reasons"].append("No se encontró una zona de soporte con al menos dos mínimos pivotantes cercanos.")
        elif not support["support_recent_touch"]:
            result["reasons"].append("El precio no ha tocado recientemente la zona de soporte detectada.")
        elif not support["support_reaction"]:
            result["reasons"].append("Hubo contacto con soporte, pero falta una vela de reacción alcista confirmada.")

    if confidence < min_force:
        result["reasons"].append(f"Fuerza {confidence:.1f} inferior al umbral evolutivo {min_force:.1f}.")

    if not result["reasons"]:
        side = "call" if direction > 0 else "put"
        label = "CALL EN REBOTE DE SOPORTE" if direction > 0 else "CONTINUIDAD BAJISTA"
        result["signal"] = (side, confidence, f"{label} | 5 velas + filtro de agotamiento")

    return result


def get_reversal_diagnostics(df, min_force_pct=None, config=None):
    """Interfaz conservada para bot.py; min_force_pct no se usa."""
    result = _analyze(df, config)
    result.pop("signal", None)
    return result


def get_reversal_signal(df, min_force_pct=None, config=None):
    """Devuelve (call/put, índice interno 0-100, estrategia) o None."""
    return _analyze(df, config)["signal"]
