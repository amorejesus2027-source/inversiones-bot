"""Estrategia adaptativa OHLC para IQ Option OTC M1.

Evalúa exclusivamente velas M1 cerradas y selecciona entre varias lógicas:
1) IMPULSO: continuidad con cuerpo dominante y presión reciente.
2) PRESION_5_VELAS: mayoría direccional y continuidad en las últimas velas.
3) RETROCESO: tendencia previa, pausa/corrección y vela de reanudación.
4) RECHAZO_ZONA: rechazo confirmado en soporte/resistencia reciente.
5) BARRIDO_Y_RECUPERACION: falsa ruptura con recuperación del nivel.
6) RUPTURA: cierre claro fuera del rango de las velas previas.

No usa indicadores clásicos ni datos de la vela en formación. Si dos lógicas
fuertes discrepan, o ninguna supera los umbrales, no emite señal.

API compatible con bot.py:
  get_reversal_signal(df, min_force_pct=None, config=None)
  get_reversal_diagnostics(df, min_force_pct=None, config=None)

El índice 0-100 es una puntuación heurística, NO una probabilidad de ganar.
"""
from statistics import median

MIN_CANDLES = 30
DEFAULT_MIN_SCORE = 53.5
DEFAULT_MIN_MARGIN = 5.0
DEFAULT_MIN_BODY_RATIO = 0.28
DEFAULT_ZONE_LOOKBACK = 60
DEFAULT_CONTEXT_SHORT = 20
DEFAULT_CONTEXT_LONG = 50


def _num(row, key):
    try:
        value = float(row[key])
        # Reject NaN and infinities instead of allowing them into candle math.
        if value != value or value in (float("inf"), float("-inf")):
            return 0.0
        return value
    except (KeyError, TypeError, ValueError, OverflowError):
        return 0.0


def _candle(row):
    o, h, low, c = (_num(row, k) for k in ("open", "high", "low", "close"))
    rng = max(0.0, h - low)
    body = abs(c - o)
    upper = max(0.0, h - max(o, c))
    lower = max(0.0, min(o, c) - low)
    return {
        "open": o, "high": h, "low": low, "close": c,
        "range": rng, "body": body, "body_ratio": body / rng if rng else 0.0,
        "upper": upper, "lower": lower,
        "upper_ratio": upper / rng if rng else 0.0,
        "lower_ratio": lower / rng if rng else 0.0,
        "direction": 1 if c > o else (-1 if c < o else 0),
    }


def _zone_levels(candles, lookback):
    """Busca zonas swing confirmadas y devuelve el soporte/resistencia más cercanos.

    Solo usa velas cerradas anteriores a la vela evaluada. Un pivote necesita
    dos velas a cada lado, por lo que no se confunde un extremo aislado con
    una zona estructural. Si no hay pivotes suficientes, usa extremos del rango.
    """
    prior = candles[-(lookback + 1):-1]
    if len(prior) < 8:
        return None, None, 0.0
    ranges = [x["range"] for x in prior if x["range"] > 0]
    if not ranges:
        return None, None, 0.0
    typical = median(ranges)
    current_price = candles[-1]["close"]
    swing_lows = []
    swing_highs = []
    for i in range(2, len(prior) - 2):
        item = prior[i]
        neighbors = prior[i - 2:i] + prior[i + 1:i + 3]
        if all(item["low"] <= x["low"] for x in neighbors):
            swing_lows.append(item["low"])
        if all(item["high"] >= x["high"] for x in neighbors):
            swing_highs.append(item["high"])

    # Un nivel se considera zona si hay más de un toque cercano; se conserva
    # también el pivote individual más próximo para no perder niveles recientes.
    merge_distance = max(typical * 0.18, 1e-12)

    def cluster_levels(values):
        clusters = []
        for value in sorted(values):
            if not clusters or value - clusters[-1][-1] > merge_distance:
                clusters.append([value])
            else:
                clusters[-1].append(value)
        return [(median(group), len(group)) for group in clusters]

    low_levels = cluster_levels(swing_lows)
    high_levels = cluster_levels(swing_highs)
    if not low_levels:
        low_levels = [(min(x["low"] for x in prior), 1)]
    if not high_levels:
        high_levels = [(max(x["high"] for x in prior), 1)]

    supports = [level for level, _ in low_levels if level <= current_price]
    resistances = [level for level, _ in high_levels if level >= current_price]
    # Nunca presentar como obstáculo futuro un nivel que ya quedó detrás del precio.
    support = max(supports) if supports else None
    resistance = min(resistances) if resistances else None
    return support, resistance, typical


def _candidate(name, direction, score, reason):
    return {"logic": name, "direction": direction, "score": round(max(0.0, min(100.0, score)), 1), "reason": reason}

def _is_rejection_at_zone(last, level, tolerance, side):
    """Misma regla para detectar y diagnosticar un rechazo de zona.

    La proximidad se mide con el extremo que toca la zona (low/high), no
    exclusivamente con el cierre. El cierre debe recuperar el nivel.
    """
    if level is None or tolerance < 0:
        return False
    if side == "support":
        return last["low"] <= level + tolerance and last["close"] > level
    if side == "resistance":
        return last["high"] >= level - tolerance and last["close"] < level
    raise ValueError("side debe ser 'support' o 'resistance'")


def _context_stats(candles, window):
    """Resumen de estructura multi-vela; solo usa velas cerradas disponibles."""
    rows = candles[-window:]
    if len(rows) < max(10, window // 2):
        return None
    dirs = [x["direction"] for x in rows]
    signed = sum(x["direction"] * x["body_ratio"] for x in rows)
    total_range = sum(x["range"] for x in rows)
    net = rows[-1]["close"] - rows[0]["open"]
    efficiency = abs(net) / max(total_range, 1e-12)
    ranges = [x["range"] for x in rows if x["range"] > 0]
    bodies = [x["body"] for x in rows]
    return {
        "direction": 1 if signed > 0 else (-1 if signed < 0 else 0),
        "bull": sum(d > 0 for d in dirs), "bear": sum(d < 0 for d in dirs),
        "doji": sum(d == 0 for d in dirs),
        "efficiency": efficiency,
        "net_move": net,
        "high": max(x["high"] for x in rows),
        "low": min(x["low"] for x in rows),
        "median_range": median(ranges) if ranges else 0.0,
        "median_body": median(bodies) if bodies else 0.0,
    }


def _evaluate(candles, config):
    last = candles[-1]
    prev = candles[-2]
    prior5 = candles[-6:-1]
    prior3 = candles[-4:-1]
    candidates = []
    details = {}
    ctx20 = _context_stats(candles, int(config.get("context_short", DEFAULT_CONTEXT_SHORT)))
    ctx50 = _context_stats(candles, int(config.get("context_long", DEFAULT_CONTEXT_LONG)))
    if ctx20 is None or ctx50 is None:
        return candidates, {"context_ready": False}
    # El contexto amplio pesa más que una secuencia corta aislada.
    trend_dir = ctx20["direction"]
    aligned = [x for x in candles[-20:] if x["direction"] == trend_dir]
    alignment = len(aligned) / max(1, len(candles[-20:]))
    recent = candles[-20:]
    avg_body = sum(x["body"] for x in recent[:-1]) / max(1, len(recent) - 1)
    expansion = last["body"] / avg_body if avg_body > 0 else 0.0
    if (last["direction"] == trend_dir and last["body_ratio"] >= 0.50
            and alignment >= 0.55 and ctx20["efficiency"] >= 0.12
            and (ctx50["direction"] == trend_dir or ctx50["efficiency"] < 0.10)):
        score = 48 + alignment * 24 + min(12, max(0, expansion - 1) * 8) + last["body_ratio"] * 10
        candidates.append(_candidate("IMPULSO", "call" if trend_dir > 0 else "put", score,
                                      "Vela cerrada amplia a favor de la presión reciente."))

    # 2) PRESION_5_VELAS: detecta continuidad cuando existe mayoría direccional
    # aunque la última vela no sea excepcionalmente grande. Esto recupera
    # oportunidades M1 que el filtro de impulso puro dejaba fuera.
    last5 = candles[-5:]
    last3 = candles[-3:]
    bullish5 = sum(x["direction"] > 0 for x in last5)
    bearish5 = sum(x["direction"] < 0 for x in last5)
    bullish3 = sum(x["direction"] > 0 for x in last3)
    bearish3 = sum(x["direction"] < 0 for x in last3)
    pressure_dir = 1 if bullish5 >= 4 and bullish3 >= 2 else (
        -1 if bearish5 >= 4 and bearish3 >= 2 else 0
    )
    opposing_strong_context = bool(
        pressure_dir and ctx20["direction"] == -pressure_dir
        and ctx50["direction"] == -pressure_dir
        and ctx20["efficiency"] >= 0.16
        and ctx50["efficiency"] >= 0.12
    )
    if pressure_dir and last["direction"] == pressure_dir and last["body_ratio"] >= 0.28:
        pressure_count = bullish5 if pressure_dir > 0 else bearish5
        aligned_context = ctx20["direction"] == pressure_dir or ctx20["efficiency"] < 0.10
        opposing_strong_context = (
            ctx20["direction"] == -pressure_dir
            and ctx50["direction"] == -pressure_dir
            and ctx20["efficiency"] >= 0.16
            and ctx50["efficiency"] >= 0.12
        )
        if aligned_context and not opposing_strong_context:
            score = 37.0 + pressure_count * 3.0 + last["body_ratio"] * 10.0
            score += min(5.0, ctx20["efficiency"] * 20.0)
            candidates.append(_candidate(
                "PRESION_5_VELAS",
                "call" if pressure_dir > 0 else "put",
                score,
                "Mayoría de 4/5 velas y continuidad en la secuencia reciente de 3 velas."
            ))

    # 3) RETROCESO: impulso de fondo, pequeña corrección y reanudación confirmada.
    prior_dir = ctx20["direction"] if ctx20["direction"] else ctx50["direction"]
    counter = [x for x in prior3 if x["direction"] == -prior_dir]
    prev_body_median = median([x["body"] for x in prior5]) if prior5 else 0.0
    correction_small = (not counter) or all(x["body"] <= max(prev_body_median * 1.15, 1e-12) for x in counter)
    resumed = last["direction"] == prior_dir and last["body_ratio"] >= 0.38
    if (prior_dir and resumed and correction_small
            and len([x for x in candles[-20:-1] if x["direction"] == prior_dir]) >= 10
            and ctx20["efficiency"] >= 0.10
            and (ctx50["direction"] == prior_dir or ctx50["efficiency"] < 0.10)):
        score = 55 + last["body_ratio"] * 18 + (8 if prev["direction"] == -prior_dir else 0)
        candidates.append(_candidate("RETROCESO_Y_REANUDACION", "call" if prior_dir > 0 else "put", score,
                                      "La tendencia previa se reanuda después de una pausa/corrección."))

    # 4) RECHAZO_ZONA: mecha dominante en nivel reciente y cierre alejándose de la zona.
    support, resistance, typical = _zone_levels(candles, int(config.get("zone_lookback", DEFAULT_ZONE_LOOKBACK)))
    tolerance = typical * float(config.get("zone_tolerance_factor", 0.35)) if typical else 0.0
    near_support = _is_rejection_at_zone(last, support, tolerance, "support")
    near_resistance = _is_rejection_at_zone(last, resistance, tolerance, "resistance")
    if near_support and last["direction"] > 0 and last["lower_ratio"] >= 0.35:
        score = 54 + last["lower_ratio"] * 25 + last["body_ratio"] * 12
        candidates.append(_candidate("RECHAZO_EN_SOPORTE", "call", score,
                                      "Mecha inferior y cierre alcista cerca del soporte reciente."))
    if near_resistance and last["direction"] < 0 and last["upper_ratio"] >= 0.35:
        score = 54 + last["upper_ratio"] * 25 + last["body_ratio"] * 12
        candidates.append(_candidate("RECHAZO_EN_RESISTENCIA", "put", score,
                                      "Mecha superior y cierre bajista cerca de la resistencia reciente."))

    # 5) BARRIDO Y RECUPERACION: rompe un extremo reciente y vuelve a cerrar
    # dentro del rango. La señal exige rechazo visible y no usa la vela abierta.
    sweep_window = candles[-21:-1]
    if len(sweep_window) >= 15:
        prior_low = min(x["low"] for x in sweep_window)
        prior_high = max(x["high"] for x in sweep_window)
        sweep_buffer = typical * float(config.get("sweep_buffer_factor", 0.08)) if typical else 0.0
        swept_low = last["low"] < prior_low - sweep_buffer and last["close"] > prior_low
        swept_high = last["high"] > prior_high + sweep_buffer and last["close"] < prior_high
        # Rechazo CALL: mecha inferior y cierre recuperando el soporte.
        if swept_low and last["direction"] > 0 and last["lower_ratio"] >= 0.28:
            trend_bonus = 4.0 if ctx20["direction"] >= 0 or ctx20["efficiency"] < 0.12 else 0.0
            score = 55 + last["lower_ratio"] * 22 + last["body_ratio"] * 10 + trend_bonus
            candidates.append(_candidate("BARRIDO_Y_RECUPERACION_CALL", "call", score,
                                          "Barrió el mínimo reciente y recuperó el nivel con rechazo alcista."))
        # Rechazo PUT: mecha superior y cierre por debajo de la resistencia barrida.
        if swept_high and last["direction"] < 0 and last["upper_ratio"] >= 0.28:
            trend_bonus = 4.0 if ctx20["direction"] <= 0 or ctx20["efficiency"] < 0.12 else 0.0
            score = 55 + last["upper_ratio"] * 22 + last["body_ratio"] * 10 + trend_bonus
            candidates.append(_candidate("BARRIDO_Y_RECHAZO_PUT", "put", score,
                                          "Barrió el máximo reciente y cerró debajo con rechazo bajista."))

    # 6) RUPTURA: cierre fuera del máximo/mínimo de las 20 velas anteriores.
    breakout_window = candles[-21:-1]
    if len(breakout_window) >= 15:
        prior_high = max(x["high"] for x in breakout_window)
        prior_low = min(x["low"] for x in breakout_window)
        if last["close"] > prior_high and last["direction"] > 0 and last["body_ratio"] >= 0.55:
            score = 60 + min(15, last["body_ratio"] * 15) + (5 if last["close"] > prev["high"] else 0)
            candidates.append(_candidate("RUPTURA_ALCISTA", "call", score,
                                          "Cierre alcista por encima del rango de 20 velas previas."))
        if last["close"] < prior_low and last["direction"] < 0 and last["body_ratio"] >= 0.55:
            score = 60 + min(15, last["body_ratio"] * 15) + (5 if last["close"] < prev["low"] else 0)
            candidates.append(_candidate("RUPTURA_BAJISTA", "put", score,
                                          "Cierre bajista por debajo del rango de 20 velas previas."))

    # Diagnosticos explicitos para expiracion de 1 minuto. Todos usan velas cerradas.
    prev3 = candles[-4:-1]
    prior5_ranges = [x["range"] for x in candles[-6:-1] if x["range"] > 0]
    typical_range = median(prior5_ranges) if prior5_ranges else 0.0
    pullback_body = prev["body"]
    prior_trend = 1 if sum(x["direction"] for x in candles[-5:-1]) > 0 else -1
    last_sign = last["direction"]
    support_distance = (last["close"] - support) if support is not None else None
    resistance_distance = (resistance - last["close"]) if resistance is not None else None
    support_tolerance = typical * float(config.get("zone_tolerance_factor", 0.35)) if typical else 0.0
    near_support_context = support_distance is not None and -support_tolerance <= support_distance <= support_tolerance
    near_resistance_context = resistance_distance is not None and -support_tolerance <= resistance_distance <= support_tolerance
    broke_recent_low = last["close"] < min(x["low"] for x in candles[-6:-1])
    broke_recent_high = last["close"] > max(x["high"] for x in candles[-6:-1])
    # Diagnóstico de rechazo usa exactamente la proximidad por extremo
    # empleada por el generador de candidatas, evitando falsos desacuerdos.
    support_rejection_zone = _is_rejection_at_zone(last, support, support_tolerance, "support")
    resistance_rejection_zone = _is_rejection_at_zone(last, resistance, support_tolerance, "resistance")
    rejected_support = support_rejection_zone and last_sign > 0 and last["lower_ratio"] >= 0.25
    rejected_resistance = resistance_rejection_zone and last_sign < 0 and last["upper_ratio"] >= 0.25
    # Exponer por qué cada patrón no generó candidata. Es diagnóstico solamente:
    # no relaja umbrales ni cambia las condiciones de entrada.
    impulse_ok = (
        last["direction"] == trend_dir and last["body_ratio"] >= 0.50
        and alignment >= 0.55 and ctx20["efficiency"] >= 0.12
        and (ctx50["direction"] == trend_dir or ctx50["efficiency"] < 0.10)
    )
    pressure_ok = bool(
        pressure_dir and last["direction"] == pressure_dir
        and last["body_ratio"] >= 0.28
        and (ctx20["direction"] == pressure_dir or ctx20["efficiency"] < 0.10)
        and not opposing_strong_context
    )
    pullback_ok = bool(
        prior_dir and resumed and correction_small
        and len([x for x in candles[-20:-1] if x["direction"] == prior_dir]) >= 10
        and ctx20["efficiency"] >= 0.10
        and (ctx50["direction"] == prior_dir or ctx50["efficiency"] < 0.10)
    )
    sweep_ok = bool(
        (swept_low and last["direction"] > 0 and last["lower_ratio"] >= 0.28)
        or (swept_high and last["direction"] < 0 and last["upper_ratio"] >= 0.28)
    )
    breakout_ok = bool(
        (last["close"] > prior_high and last["direction"] > 0 and last["body_ratio"] >= 0.55)
        or (last["close"] < prior_low and last["direction"] < 0 and last["body_ratio"] >= 0.55)
    )
    details["candidate_checks"] = {
        "impulso": bool(impulse_ok),
        "presion_5_velas": bool(pressure_ok),
        "retroceso_reanudacion": bool(pullback_ok),
        "rechazo_soporte": bool(near_support and last["direction"] > 0 and last["lower_ratio"] >= 0.35),
        "rechazo_resistencia": bool(near_resistance and last["direction"] < 0 and last["upper_ratio"] >= 0.35),
        "barrido_recuperacion": sweep_ok,
        "ruptura": breakout_ok,
        "pressure_direction": "call" if pressure_dir > 0 else ("put" if pressure_dir < 0 else None),
        "trend_direction": "call" if trend_dir > 0 else ("put" if trend_dir < 0 else None),
        "last_body_pct": round(last["body_ratio"] * 100, 1),
        "context20_efficiency": round(ctx20["efficiency"], 4),
        "context50_efficiency": round(ctx50["efficiency"], 4),
    }
    pullback_ratio = pullback_body / max(median([x["body"] for x in candles[-6:-1]]), 1e-12)
    details.update({
        "context_ready": True,
        "context_20_direction": "ALCISTA" if ctx20["direction"] > 0 else ("BAJISTA" if ctx20["direction"] < 0 else "NEUTRAL"),
        "context_50_direction": "ALCISTA" if ctx50["direction"] > 0 else ("BAJISTA" if ctx50["direction"] < 0 else "NEUTRAL"),
        "context_20_efficiency": round(ctx20["efficiency"], 4),
        "context_50_efficiency": round(ctx50["efficiency"], 4),
        "context_20_bull_bear": f"{ctx20['bull']}/{ctx20['bear']}",
        "context_50_bull_bear": f"{ctx50['bull']}/{ctx50['bear']}",
        "context_20_high": ctx20["high"], "context_20_low": ctx20["low"],
        "context_50_high": ctx50["high"], "context_50_low": ctx50["low"],
        "support_level": support, "resistance_level": resistance,
        "support_distance": support_distance, "resistance_distance": resistance_distance,
        "near_support": bool(near_support_context), "near_resistance": bool(near_resistance_context),
        "support_rejection_zone": bool(support_rejection_zone),
        "resistance_rejection_zone": bool(resistance_rejection_zone),
        "broke_recent_low": bool(broke_recent_low), "broke_recent_high": bool(broke_recent_high),
        "rejected_support": bool(rejected_support), "rejected_resistance": bool(rejected_resistance),
        "last_three_directions": [x["direction"] for x in candles[-3:]],
        "last_body_ratio_pct": round(last["body_ratio"] * 100, 1),
        "last_upper_wick_pct": round(last["upper_ratio"] * 100, 1),
        "last_lower_wick_pct": round(last["lower_ratio"] * 100, 1),
        "last_direction": "ALCISTA" if last["direction"] > 0 else ("BAJISTA" if last["direction"] < 0 else "DOJI"),
        "pullback_body_ratio": round(pullback_ratio, 4),
        "typical_recent_range": typical_range,
        "one_minute_context": (
            "OBSERVACION_ZONA" if (near_support_context if last_sign < 0 else near_resistance_context)
            else "CONTINUACION_CONFIRMADA" if (broke_recent_low if last_sign < 0 else broke_recent_high)
            else "CONTINUACION_SIN_RUPTURA"
        ),
    })
    return candidates, details



def _ema(values, period):
    if not values:
        return 0.0
    alpha = 2.0 / (period + 1.0)
    value = float(values[0])
    for item in values[1:]:
        value = alpha * float(item) + (1.0 - alpha) * value
    return value


def _full_market_diagnostics(candles):
    """Indicadores descriptivos sobre velas M1 cerradas; no cambian el score."""
    closes = [x["close"] for x in candles]
    trs = []
    for i, candle in enumerate(candles):
        prev_close = closes[i - 1] if i else candle["close"]
        trs.append(max(candle["high"] - candle["low"],
                       abs(candle["high"] - prev_close),
                       abs(candle["low"] - prev_close)))
    changes = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    last = candles[-1]
    gains = [max(0.0, x) for x in changes[-14:]]
    losses = [max(0.0, -x) for x in changes[-14:]]
    avg_gain = sum(gains) / max(1, len(gains))
    avg_loss = sum(losses) / max(1, len(losses))
    rsi = 100.0 if avg_loss == 0 and avg_gain > 0 else (
        50.0 if avg_loss == 0 else 100.0 - 100.0 / (1.0 + avg_gain / avg_loss))
    ema9, ema21, ema50 = (_ema(closes[-max(period * 3, period):], period)
                          for period in (9, 21, 50))
    # EMA100 is evaluated only on closed candles. A signal exists only on the
    # candle that crosses the EMA, not while price remains on one side.
    ema100 = _ema(closes[-300:], 100)
    ema100_previous = _ema(closes[:-1][-300:], 100) if len(closes) >= 101 else None
    previous_close = closes[-2] if len(closes) >= 2 else closes[-1]
    ema100_cross = None
    if ema100_previous is not None:
        if previous_close <= ema100_previous and last["close"] > ema100:
            ema100_cross = "call"
        elif previous_close >= ema100_previous and last["close"] < ema100:
            ema100_cross = "put"
    macd_fast = _ema(closes[-78:], 12)
    macd_slow = _ema(closes[-78:], 26)
    macd = macd_fast - macd_slow
    atr14 = sum(trs[-14:]) / max(1, len(trs[-14:]))

    def aggregate_context(size):
        # Agrega bloques completos M1 en velas sintéticas; no consulta feeds externos.
        source = candles[-(size * 12):]
        groups = []
        usable = len(source) - (len(source) % size)
        source = source[-usable:] if usable else []
        for start in range(0, len(source), size):
            block = source[start:start + size]
            if len(block) != size:
                continue
            groups.append({"open": block[0]["open"], "close": block[-1]["close"],
                           "high": max(x["high"] for x in block),
                           "low": min(x["low"] for x in block)})
        recent = groups[-6:]
        up = sum(x["close"] > x["open"] for x in recent)
        down = sum(x["close"] < x["open"] for x in recent)
        direction = "ALCISTA" if up > down else ("BAJISTA" if down > up else "NEUTRAL")
        return {"direction": direction, "bullish": up, "bearish": down,
                "bars": len(recent), "high": max((x["high"] for x in recent), default=0.0),
                "low": min((x["low"] for x in recent), default=0.0)}

    recent10 = candles[-10:]
    recent20 = candles[-20:]
    last3 = candles[-3:]
    prior20 = candles[-21:-1]
    recent_high = max(x["high"] for x in prior20) if prior20 else last["high"]
    recent_low = min(x["low"] for x in prior20) if prior20 else last["low"]
    # Normalized location features shared with AI and entry-quality scoring.
    last_range = max(float(last["range"]), 1e-12)
    close_position = max(0.0, min(1.0, (last["close"] - last["low"]) / last_range))
    range20_high = max(x["high"] for x in recent20)
    range20_low = min(x["low"] for x in recent20)
    range20_span = max(range20_high - range20_low, 1e-12)
    range_position_20 = max(0.0, min(1.0, (last["close"] - range20_low) / range20_span))
    directional_run = 0
    for candle in reversed(candles[-10:]):
        direction = int(candle["direction"])
        if direction == 0 or (directional_run and (directional_run > 0) != (direction > 0)):
            break
        directional_run += direction
    return {
        "market_report": {
            "data_source": "OHLC IQ OPTION M1; velas cerradas; M5/M15 sintéticas agregadas desde M1",
            "last_3_directions": ["ALCISTA" if x["direction"] > 0 else ("BAJISTA" if x["direction"] < 0 else "DOJI") for x in last3],
            "last_10_counts": {"bullish": sum(x["direction"] > 0 for x in recent10), "bearish": sum(x["direction"] < 0 for x in recent10), "doji": sum(x["direction"] == 0 for x in recent10)},
            "last_20_counts": {"bullish": sum(x["direction"] > 0 for x in recent20), "bearish": sum(x["direction"] < 0 for x in recent20), "doji": sum(x["direction"] == 0 for x in recent20)},
            "ema_9": round(ema9, 8), "ema_21": round(ema21, 8), "ema_50": round(ema50, 8),
            "ema_100": round(ema100, 8),
            "ema_100_previous": round(ema100_previous, 8) if ema100_previous is not None else None,
            "ema_100_cross_direction": ema100_cross,
            "ema_alignment": "ALCISTA" if ema9 > ema21 > ema50 else ("BAJISTA" if ema9 < ema21 < ema50 else "MIXTA"),
            "rsi_14": round(rsi, 2), "macd_12_26": round(macd, 8), "atr_14": round(atr14, 8),
            "m5_synthetic": aggregate_context(5), "m15_synthetic": aggregate_context(15),
            "recent_20_high": recent_high, "recent_20_low": recent_low,
            "close_position": round(close_position, 4),
            "range_position_20": round(range_position_20, 4),
            "directional_run": directional_run,
            "breakout_up": bool(last["close"] > recent_high), "breakout_down": bool(last["close"] < recent_low),
            "last_candle": {"open": last["open"], "high": last["high"], "low": last["low"], "close": last["close"],
                            "range": last["range"], "body": last["body"], "body_ratio_pct": round(last["body_ratio"] * 100, 2),
                            "upper_wick_pct": round(last["upper_ratio"] * 100, 2), "lower_wick_pct": round(last["lower_ratio"] * 100, 2)},
        }
    }

def _is_continuation_logic(candidate):
    return str(candidate.get("logic", "")).upper() in {
        "IMPULSO", "PRESION_5_VELAS", "RETROCESO_Y_REANUDACION"
    }


def _continuation_extension_guard(candidate, details, market, config):
    """Bloquea continuaciones extendidas contra el contexto largo.

    No afecta a rechazos ni barridos/reversiones.
    """
    enabled = config.get("continuation_extension_guard_enabled", True)
    if isinstance(enabled, str):
        enabled = enabled.strip().lower() in {"1", "true", "yes", "on"}
    if not enabled or not _is_continuation_logic(candidate):
        return False, ""

    side = str(candidate.get("direction", "")).lower()
    rsi = float(market.get("rsi_14", 50.0) or 50.0)
    directional_rsi = rsi if side == "call" else (100.0 - rsi)
    threshold = float(config.get("continuation_extension_guard_rsi", 72.0))
    long_direction = str(details.get("context_50_direction", "NEUTRAL"))
    short_direction = str(details.get("context_20_direction", "NEUTRAL"))
    expected = "ALCISTA" if side == "call" else "BAJISTA"
    opposite = "BAJISTA" if side == "call" else "ALCISTA"
    breakout = bool(market.get("breakout_up" if side == "call" else "breakout_down"))

    if (
        long_direction == opposite
        and short_direction == expected
        and directional_rsi >= threshold
        and not breakout
    ):
        comparison = f"RSI {rsi:.2f} >= {threshold:.1f}" if side == "call" else f"RSI {rsi:.2f} <= {100.0-threshold:.1f}"
        reason = (
            f"{side.upper()} de continuación en observación: {comparison}, "
            f"contexto 50 velas {long_direction.lower()} "
            f"y sin ruptura confirmada de 20 velas."
        )
        return True, reason
    return False, ""


def _continuation_alignment_guard(candidate, details, market, config):
    """Bloquea continuaciones con contexto M5/largo contrario o vela muy débil.
    Los patrones de reversión y rechazo quedan fuera de este filtro.
    """
    enabled = config.get("continuation_alignment_guard_enabled", True)
    if isinstance(enabled, str):
        enabled = enabled.strip().lower() in {"1", "true", "yes", "on"}
    if not enabled or not _is_continuation_logic(candidate):
        return False, ""
    side = str(candidate.get("direction", "")).lower()
    opposite = "BAJISTA" if side == "call" else "ALCISTA"
    m5 = str(details.get("m5_direction", market.get("m5_direction", "NEUTRAL"))).upper()
    long_context = str(details.get("context_50_direction", "NEUTRAL")).upper()
    breakout = bool(market.get("breakout_up" if side == "call" else "breakout_down"))
    if m5 == opposite and long_context == opposite and not breakout:
        return True, f"Continuación {side.upper()} bloqueada: M5 y contexto de 50 velas contradicen la señal, sin ruptura."
    body_pct = float(details.get("last_body_ratio_pct", market.get("last_body_ratio_pct", 100.0)) or 0.0)
    min_body = float(config.get("continuation_min_body_pct", 35.0))
    if body_pct < min_body and not breakout:
        return True, f"Continuación {side.upper()} bloqueada: cuerpo {body_pct:.1f}% inferior al mínimo {min_body:.1f}% y sin ruptura."
    return False, ""


def _continuation_entry_location_guard(candidate, details, market, config):
    """Exige recorrido útil a toda entrada; evita continuaciones tardías en extremos."""
    enabled = config.get("continuation_entry_location_guard_enabled", True)
    if isinstance(enabled, str):
        enabled = enabled.strip().lower() in {"1", "true", "yes", "on"}
    if not enabled:
        return False, ""

    side = str(candidate.get("direction", "")).lower()
    breakout = bool(market.get("breakout_up" if side == "call" else "breakout_down"))
    room_key = "resistance_distance" if side == "call" else "support_distance"
    typical = float(details.get("typical_recent_range") or 0.0)
    room = details.get(room_key)
    min_room = float(config.get("continuation_entry_min_room_ranges", 0.65))
    min_room = max(0.25, min(2.0, min_room))
    if not breakout and (typical <= 0 or room is None):
        missing_zone = "resistencia" if side == "call" else "soporte"
        return True, (
            f"Entrada {side.upper()} bloqueada por ubicación: no hay una "
            f"{missing_zone} válida confirmada delante del precio; recorrido desconocido."
        )
    if typical > 0 and room is not None:
        try:
            room_ranges = float(room) / typical
        except (TypeError, ValueError):
            room_ranges = None
        if room_ranges is None and not breakout:
            return True, (
                f"Entrada {side.upper()} bloqueada por ubicación: no se pudo "
                "calcular el recorrido hasta la zona contraria."
            )
        if room_ranges is not None and room_ranges < 0.0 and not breakout:
            return True, (
                f"Entrada {side.upper()} bloqueada por ubicación: la zona contraria "
                "no está delante del precio y no existe ruptura confirmada."
            )
        if room_ranges is not None and 0.0 <= room_ranges < min_room and not breakout:
            return True, (
                f"Entrada {side.upper()} bloqueada por ubicación: solo "
                f"{room_ranges:.3f} rangos hasta la zona contraria; mínimo {min_room:.2f}."
            )

    # El filtro de entrada tardía se aplica solo a continuaciones: los rechazos
    # genuinos en soporte/resistencia necesitan poder operar desde el extremo.
    if _is_continuation_logic(candidate):
        range_position = float(market.get("range_position_20", 0.5) or 0.5)
        run = int(market.get("directional_run", 0) or 0)
        at_edge = (side == "call" and range_position >= 0.90) or (
            side == "put" and range_position <= 0.10
        )
        if at_edge and abs(run) >= 2 and not breakout:
            return True, (
                f"Entrada {side.upper()} tardía bloqueada: precio en el extremo del "
                f"rango de 20 velas (posición {range_position:.3f}, secuencia {run}); "
                "se espera retroceso o ruptura confirmada."
            )
    return False, ""


def _continuation_room_guard(candidate, details, market, config):
    """Bloquea continuaciones sin recorrido suficiente hasta la zona contraria.

    Se omite si hay ruptura confirmada y no afecta a patrones de reversión.
    La distancia se normaliza por el rango típico reciente para adaptarse a M1.
    """
    enabled = config.get("continuation_room_guard_enabled", True)
    if isinstance(enabled, str):
        enabled = enabled.strip().lower() in {"1", "true", "yes", "on"}
    if not enabled or not _is_continuation_logic(candidate):
        return False, ""

    side = str(candidate.get("direction", "")).lower()
    breakout = bool(market.get("breakout_up" if side == "call" else "breakout_down"))
    if breakout:
        return False, ""

    typical = float(details.get("typical_recent_range") or 0.0)
    room_key = "resistance_distance" if side == "call" else "support_distance"
    room = details.get(room_key)
    if typical <= 0 or room is None:
        return False, ""
    try:
        room = float(room)
    except (TypeError, ValueError):
        return False, ""
    # Un nivel detrás del precio no es un obstáculo delante de la entrada.
    if room < 0:
        return False, ""

    max_ranges = float(config.get("continuation_room_guard_max_ranges", 0.30))
    max_ranges = max(0.05, min(1.50, max_ranges))
    room_ranges = room / typical
    if room_ranges < max_ranges:
        reason = (
            f"{side.upper()} de continuación en observación: recorrido hasta "
            f"{'resistencia' if side == 'call' else 'soporte'} de "
            f"{room_ranges:.3f} rangos típicos, mínimo experimental {max_ranges:.2f}; "
            "sin ruptura confirmada."
        )
        return True, reason
    return False, ""


def _analyze(df, config=None):
    config = config or {}
    min_score = float(config.get("adaptive_min_score", DEFAULT_MIN_SCORE))
    min_margin = float(config.get("adaptive_min_margin", DEFAULT_MIN_MARGIN))
    min_body = float(config.get("adaptive_min_body_ratio", DEFAULT_MIN_BODY_RATIO))
    # evolution.py may propose a minimum force from settled broker trades.
    # It only takes effect after that version is explicitly made active in DB.
    min_force_pct = float(config.get("min_force_pct", 0.0) or 0.0)
    result = {
        "signal": None, "force_pct": 0.0, "confidence": 0.0,
        "strategy": "ADAPTATIVA OHLC M1", "selected_logic": None,
        "candidates": [], "reasons": [], "exhaustion": False,
        "bullish_count": 0, "bearish_count": 0, "doji_count": 0,
        "last_force_pct": 0.0, "last_opposite_wick_pct": 0.0,
        "score": 0.0, "net_progress": 0.0,
    }
    if df is None or len(df) < max(MIN_CANDLES, DEFAULT_CONTEXT_LONG):
        required = max(MIN_CANDLES, DEFAULT_CONTEXT_LONG)
        result["reasons"].append(f"Se requieren al menos {required} velas M1 cerradas para evaluar estructura de 20/50 velas; recibidas: {0 if df is None else len(df)}.")
        return result
    try:
        candles = [_candle(row) for _, row in df.iterrows()]
    except Exception as exc:
        result["reasons"].append(f"No se pudieron leer las velas OHLC: {exc}")
        return result
    result.update(_full_market_diagnostics(candles))
    if any(x["range"] <= 0 for x in candles[-11:]):
        result["reasons"].append("Hay velas recientes sin rango válido; no se genera señal.")
        return result

    recent5 = candles[-5:]
    result["bullish_count"] = sum(x["direction"] > 0 for x in recent5)
    result["bearish_count"] = sum(x["direction"] < 0 for x in recent5)
    result["doji_count"] = sum(x["direction"] == 0 for x in recent5)
    last = candles[-1]
    ctx20 = _context_stats(candles, DEFAULT_CONTEXT_SHORT)
    ctx50 = _context_stats(candles, DEFAULT_CONTEXT_LONG)
    if ctx20 and ctx50:
        result.update({
            "context_ready": True,
            "context_20_direction": "ALCISTA" if ctx20["direction"] > 0 else ("BAJISTA" if ctx20["direction"] < 0 else "NEUTRAL"),
            "context_50_direction": "ALCISTA" if ctx50["direction"] > 0 else ("BAJISTA" if ctx50["direction"] < 0 else "NEUTRAL"),
            "context_20_efficiency": round(ctx20["efficiency"], 4),
            "context_50_efficiency": round(ctx50["efficiency"], 4),
            "context_20_bull_bear": f"{ctx20['bull']}/{ctx20['bear']}",
            "context_50_bull_bear": f"{ctx50['bull']}/{ctx50['bear']}",
        })
    result["last_force_pct"] = round(last["body_ratio"] * 100, 1)
    result["last_color"] = "ALCISTA" if last["direction"] > 0 else ("BAJISTA" if last["direction"] < 0 else "DOJI")

    if last["direction"] == 0:
        result["reasons"].append("La última vela cerró en doji; se espera otra vela cerrada.")
        return result
    # No aplicar el mínimo de cuerpo de forma global: los patrones de rechazo
    # y barrido se validan por mecha, recuperación del nivel y puntuación.
    # Las continuaciones conservan sus umbrales propios en sus reglas y guardias.
    if last["body_ratio"] < min_body:
        result["body_strength_note"] = (
            f"Cuerpo reducido ({last['body_ratio']:.2f} < {min_body:.2f}); "
            "se evaluarán únicamente patrones que cumplan sus condiciones específicas."
        )

    candidates, details = _evaluate(candles, config)
    result.update(details)
    market = result.get("market_report", {})
    result["rsi_14"] = market.get("rsi_14")
    result["ema_alignment"] = market.get("ema_alignment")
    result["m5_direction"] = market.get("m5_synthetic", {}).get("direction")
    result["m15_direction"] = market.get("m15_synthetic", {}).get("direction")

    # Indicadores y contextos aportan ajustes graduales. RSI alto/bajo se trata
    # como extensión, no como señal de giro por sí solo.
    market = result.get("market_report", {})
    for candidate in candidates:
        side = candidate["direction"]
        expected = "ALCISTA" if side == "call" else "BAJISTA"
        adjustment = 0.0
        ema_alignment = market.get("ema_alignment")
        if ema_alignment == expected:
            adjustment += 2.0
        elif ema_alignment in ("ALCISTA", "BAJISTA"):
            adjustment -= 2.0
        for key in ("m5_synthetic", "m15_synthetic"):
            trend = market.get(key, {}).get("direction")
            if trend == expected:
                adjustment += 1.5
            elif trend in ("ALCISTA", "BAJISTA"):
                adjustment -= 1.5
        macd = float(market.get("macd_12_26", 0.0))
        if (side == "call" and macd > 0) or (side == "put" and macd < 0):
            adjustment += 1.0
        elif (side == "call" and macd < 0) or (side == "put" and macd > 0):
            adjustment -= 1.0
        adjustment = max(-8.0, min(8.0, adjustment))
        # Experimental M1 entry-location quality adjustment.
        # Penalize late continuation entries at the edge of the recent range
        # when the candle is already extended and the directional run is mature.
        # This is a soft score adjustment, never a hard pair/direction ban.
        close_pos = float(market.get("close_position", 0.5) or 0.5)
        range_pos = float(market.get("range_position_20", 0.5) or 0.5)
        directional_run = int(market.get("directional_run", 0) or 0)
        # Use candidate side consistently; no outer-loop direction variable exists here.
        run_aligned = (side == "call" and directional_run >= 3) or (
            side == "put" and directional_run <= -3
        )
        at_edge = (side == "call" and range_pos >= 0.90 and close_pos >= 0.85) or (
            side == "put" and range_pos <= 0.10 and close_pos <= 0.15
        )
        breakout = bool(market.get("breakout_up" if side == "call" else "breakout_down"))
        late_entry_penalty = 0.0
        if _is_continuation_logic(candidate) and run_aligned and at_edge and not breakout:
            late_entry_penalty = min(5.0, 2.0 + max(0, abs(directional_run) - 3))
        candidate["entry_location_penalty"] = round(late_entry_penalty, 2)
        adjustment -= late_entry_penalty
        candidate["pre_technical_score"] = candidate["score"]
        candidate["technical_adjustment"] = round(adjustment, 2)
        candidate["score"] = round(max(0.0, min(100.0, candidate["score"] + adjustment)), 1)

    # Ajuste suave por recorrido disponible hasta la zona contraria.
    # No bloquea señales: reduce gradualmente la puntuación cuando el precio
    # está demasiado cerca de la resistencia (CALL) o del soporte (PUT).
    # La escala usa el rango mediano reciente para adaptarse a la volatilidad.
    typical = float(details.get("typical_recent_range") or 0.0)
    support_distance = details.get("support_distance")
    resistance_distance = details.get("resistance_distance")
    room_factor = float(config.get("zone_room_penalty_factor", 1.0))
    room_factor = max(0.0, min(1.5, room_factor))
    trend_penalty = float(config.get("countertrend_penalty", 3.0))
    trend_penalty = max(0.0, min(8.0, trend_penalty))
    for candidate in candidates:
        direction = candidate["direction"]
        # Un nivel ya superado no se considera obstáculo delante del precio.
        room = resistance_distance if direction == "call" else support_distance
        zone_penalty = 0.0
        room_in_ranges = None
        if typical > 0 and room is not None and float(room) >= 0:
            room_in_ranges = float(room) / typical
            if room_in_ranges < 0.25:
                zone_penalty = 8.0
            elif room_in_ranges < 0.50:
                zone_penalty = 5.5
            elif room_in_ranges < 0.75:
                zone_penalty = 3.0
            elif room_in_ranges < 1.00:
                zone_penalty = 1.0

        # Riesgo de rebote tras una vela contraria relativamente amplia.
        # Es una penalización gradual, nunca un bloqueo: conserva señales
        # de continuación cuando el impulso posterior es suficientemente fuerte.
        previous = candles[-2]
        opposite_previous = (direction == "put" and previous["direction"] > 0) or (
            direction == "call" and previous["direction"] < 0
        )
        rebound_ratio = (previous["body"] / typical) if typical > 0 and opposite_previous else 0.0
        rebound_penalty = 0.0
        if rebound_ratio >= 0.70:
            rebound_penalty = min(4.0, (rebound_ratio - 0.70) * 5.0 + 1.0)
        rebound_factor = max(0.0, min(1.5, float(config.get("rebound_risk_penalty_factor", 1.0))))
        rebound_penalty *= rebound_factor

        expected = "ALCISTA" if direction == "call" else "BAJISTA"
        opposite = "BAJISTA" if direction == "call" else "ALCISTA"
        context20 = details.get("context_20_direction")
        context50 = details.get("context_50_direction")
        context20_opposes = context20 == opposite
        context50_opposes = context50 == opposite
        # El contexto largo ya no desaparece cuando el corto intenta girar:
        # se aplica una penalización parcial si solo 50 velas contradicen la señal.
        if context20_opposes and context50_opposes:
            context_penalty = trend_penalty
        elif context50_opposes:
            efficiency50 = float(details.get("context_50_efficiency") or 0.0)
            context_penalty = trend_penalty * (0.75 if efficiency50 >= 0.02 else 0.35)
        elif context20_opposes:
            context_penalty = trend_penalty * 0.50
        else:
            context_penalty = 0.0

        rsi = float(market.get("rsi_14", 50.0) or 50.0)
        rsi_start = float(config.get("rsi_extension_start", 70.0))
        rsi_full = max(rsi_start + 1.0, float(config.get("rsi_extension_full", 80.0)))
        rsi_max_penalty = max(0.0, min(12.0, float(config.get("rsi_extension_penalty_max", 8.0))))
        directional_rsi = rsi if direction == "call" else (100.0 - rsi)
        rsi_extension_penalty = 0.0
        if directional_rsi > rsi_start:
            rsi_extension_penalty = min(
                rsi_max_penalty,
                (directional_rsi - rsi_start) / (rsi_full - rsi_start) * rsi_max_penalty,
            )

        extension_blocked, extension_reason = _continuation_extension_guard(
            candidate, details, market, config
        )
        alignment_blocked, alignment_reason = _continuation_alignment_guard(
            candidate, details, market, config
        )
        room_blocked, room_reason = _continuation_room_guard(
            candidate, details, market, config
        )
        location_blocked, location_reason = _continuation_entry_location_guard(
            candidate, details, market, config
        )
        # Hard entry gate: only the candle that crosses EMA100 may open a trade.
        # CALL requires a close crossing from below to above; PUT from above to below.
        ema100_cross = market.get("ema_100_cross_direction")
        ema100_blocked = ema100_cross != direction
        ema100_reason = (
            f"Entrada {direction.upper()} bloqueada: no hubo cruce confirmado "
            "de EMA100 en esta vela M1 cerrada."
            if ema100_blocked else ""
        )
        blocked_by_guard = (
            extension_blocked or alignment_blocked or room_blocked
            or location_blocked or ema100_blocked
        )
        guard_reason = (
            extension_reason or alignment_reason or room_reason
            or location_reason or ema100_reason
        )
        candidate["room_guard_blocked"] = bool(room_blocked)
        candidate["room_guard_reason"] = room_reason
        candidate["entry_location_guard_blocked"] = bool(location_blocked)
        candidate["entry_location_guard_reason"] = location_reason
        candidate["ema100_guard_blocked"] = bool(ema100_blocked)
        candidate["ema100_guard_reason"] = ema100_reason
        candidate["alignment_guard_blocked"] = bool(alignment_blocked)
        candidate["alignment_guard_reason"] = alignment_reason
        total_penalty = (
            (zone_penalty * room_factor)
            + context_penalty
            + rebound_penalty
            + rsi_extension_penalty
        )
        candidate["raw_score"] = candidate["score"]
        candidate["zone_room_penalty"] = round(zone_penalty * room_factor, 2)
        candidate["rebound_risk_penalty"] = round(rebound_penalty, 2)
        candidate["previous_counter_candle_ratio"] = round(rebound_ratio, 3)
        candidate["countertrend_penalty"] = round(context_penalty, 2)
        candidate["rsi_extension_penalty"] = round(rsi_extension_penalty, 2)
        candidate["blocked_by_guard"] = bool(blocked_by_guard)
        candidate["guard_reason"] = guard_reason
        candidate["score"] = round(max(0.0, candidate["score"] - total_penalty), 1)

    candidates.sort(key=lambda x: x["score"], reverse=True)
    result["candidates"] = candidates
    if candidates:
        top_direction = candidates[0]["direction"]
        result["candidate_count_same_direction"] = sum(
            1 for item in candidates if item["direction"] == top_direction
        )
        result["guarded_candidates"] = sum(
            1 for item in candidates if item.get("blocked_by_guard", False)
        )
    else:
        result["candidate_count_same_direction"] = 0
        result["guarded_candidates"] = 0
    if not candidates:
        result["reasons"].append("Ninguna lógica adaptativa encontró una configuración confirmada.")
        return result

    eligible = [x for x in candidates if not x.get("blocked_by_guard", False)]
    best_diag = eligible[0] if eligible else candidates[0]
    result.update({
        "zone_room_penalty": best_diag.get("zone_room_penalty", 0.0),
        "rebound_risk_penalty": best_diag.get("rebound_risk_penalty", 0.0),
        "previous_counter_candle_ratio": best_diag.get("previous_counter_candle_ratio", 0.0),
        "countertrend_penalty": best_diag.get("countertrend_penalty", 0.0),
        "rsi_extension_penalty": best_diag.get("rsi_extension_penalty", 0.0),
        "score_before_context_adjustment": best_diag.get("raw_score", best_diag["score"]),
        "candidate_direction": best_diag.get("direction"),
        "candidate_logic": best_diag.get("logic"),
        "continuation_guard": bool(not eligible and any(x.get("blocked_by_guard") for x in candidates)),
        "continuation_guard_reason": (
            next((x.get("guard_reason") for x in candidates if x.get("blocked_by_guard")), "")
            if not eligible else ""
        ),
        "available_room_ranges": (
            round(
                max(0.0, float(resistance_distance if best_diag["direction"] == "call" else support_distance)) / typical,
                3
            )
            if typical > 0
            and (resistance_distance if best_diag["direction"] == "call" else support_distance) is not None
            else None
        ),
    })
    if not eligible:
        result["reasons"].append(result["continuation_guard_reason"] or "Todas las candidatas quedaron bloqueadas por filtros experimentales.")
        result["score"] = 0.0
        result["force_pct"] = 0.0
        result["confidence"] = 0.0
        return result

    best = eligible[0]
    opposite = next((x for x in eligible[1:] if x["direction"] != best["direction"]), None)
    margin = best["score"] - opposite["score"] if opposite else 100.0
    result["score"] = best["score"]
    result["force_pct"] = best["score"]
    result["confidence"] = best["score"]
    result["selected_logic"] = best["logic"]
    result["strategy"] = best["logic"]
    result["last_opposite_wick_pct"] = round((last["upper_ratio"] if best["direction"] == "call" else last["lower_ratio"]) * 100, 1)
    result["net_progress"] = (last["close"] - candles[-5]["open"]) / max(sum(x["range"] for x in candles[-5:]), 1e-12)

    # Snapshot descriptivo de la entrada para estudiar después las operaciones ganadoras.
    # No interviene en la puntuación ni modifica los filtros de elegibilidad.
    recent20 = candles[-20:]
    typical_range = sorted(x["range"] for x in candles[-21:-1])[len(candles[-21:-1]) // 2]
    range_low = min(x["low"] for x in recent20)
    range_high = max(x["high"] for x in recent20)
    range_span = max(range_high - range_low, 1e-12)
    directional_run = 0
    expected_candle_direction = 1 if best["direction"] == "call" else -1
    for candle in reversed(candles):
        if candle["direction"] != expected_candle_direction:
            break
        directional_run += 1
    result["entry_context"] = {
        "direction": best["direction"],
        "logic": best["logic"],
        "body_ratio_pct": round(last["body_ratio"] * 100, 2),
        "upper_wick_pct": round(last["upper_ratio"] * 100, 2),
        "lower_wick_pct": round(last["lower_ratio"] * 100, 2),
        "range_vs_typical": round(last["range"] / max(typical_range, 1e-12), 3),
        "close_position_20": round((last["close"] - range_low) / range_span, 3),
        "directional_run": directional_run,
        "trend_20": result.get("context_20_direction"),
        "trend_50": result.get("context_50_direction"),
        "efficiency_20": result.get("context_20_efficiency"),
        "efficiency_50": result.get("context_50_efficiency"),
        "ema_alignment": result.get("ema_alignment"),
        "m5_direction": result.get("m5_direction"),
        "m15_direction": result.get("m15_direction"),
        "available_room_ranges": result.get("available_room_ranges"),
        "support_level": result.get("support_level"),
        "resistance_level": result.get("resistance_level"),
        "support_distance": result.get("support_distance"),
        "resistance_distance": result.get("resistance_distance"),
        "range_position_20": market.get("range_position_20"),
        "entry_location_guard_blocked": best.get("entry_location_guard_blocked", False),
        "entry_location_guard_reason": best.get("entry_location_guard_reason", ""),
        "rsi_14": result.get("rsi_14"),
    }

    if best["score"] < min_score:
        result["reasons"].append(f"Mejor lógica {best['logic']} obtuvo {best['score']:.1f}; mínimo {min_score:.1f}.")
        return result
    if min_force_pct > 0 and best["score"] < min_force_pct:
        result["reasons"].append(
            f"Fuerza {best['score']:.1f} inferior al mínimo evolutivo aprobado {min_force_pct:.1f}."
        )
        return result
    if opposite and margin < min_margin:
        result["reasons"].append(f"Hay conflicto entre lógicas CALL/PUT; diferencia {margin:.1f}, mínimo {min_margin:.1f}.")
        return result

    result["signal"] = (best["direction"], best["score"], f"ADAPTATIVA | {best['logic']}")
    result["reasons"].append(best["reason"])
    return result


def analyze_market(df, config=None):
    """Run one canonical analysis and return diagnostics plus the selected signal."""
    return _analyze(df, config)


def get_reversal_diagnostics(df, min_force_pct=None, config=None):
    result = analyze_market(df, config)
    result.pop("signal", None)
    return result


def get_reversal_signal(df, min_force_pct=None, config=None):
    return analyze_market(df, config).get("signal")
