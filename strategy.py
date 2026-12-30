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
DEFAULT_MIN_SCORE = 60.0
DEFAULT_MIN_MARGIN = 5.0
DEFAULT_MIN_BODY_RATIO = 0.30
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
    """Niveles aproximados con extremos cerrados anteriores, sin usar la vela actual."""
    prior = candles[-(lookback + 1):-1]
    if len(prior) < 8:
        return None, None, 0.0
    ranges = [x["range"] for x in prior if x["range"] > 0]
    if not ranges:
        return None, None, 0.0
    typical = median(ranges)
    # Agrupa extremos cercanos a los mínimos/máximos recientes.
    lows = sorted(x["low"] for x in prior)
    highs = sorted(x["high"] for x in prior)
    support = median(lows[:max(2, min(4, len(lows) // 5))])
    resistance = median(highs[-max(2, min(4, len(highs) // 5)):])
    return support, resistance, typical


def _candidate(name, direction, score, reason):
    return {"logic": name, "direction": direction, "score": round(max(0.0, min(100.0, score)), 1), "reason": reason}

def _five_candle_pressure(candles, config):
    """Mide presión direccional con OHLC completo de las últimas cinco velas M1 cerradas."""
    rows = candles[-5:]
    if len(rows) < 5:
        return {"available": False, "active": False, "reason": "insufficient_closed_candles"}
    bullish = sum(row["direction"] > 0 for row in rows)
    bearish = sum(row["direction"] < 0 for row in rows)
    direction = 1 if bullish >= 4 else (-1 if bearish >= 4 else 0)
    total_range = sum(row["range"] for row in rows)
    net_move = rows[-1]["close"] - rows[0]["open"]
    typical = median([row["range"] for row in rows if row["range"] > 0]) or 0.0
    bodies = [row["body"] for row in rows]
    body_median = median([value for value in bodies if value > 0]) or 0.0
    last_body_expansion = rows[-1]["body"] / max(body_median, 1e-12)
    directional_net = (net_move * direction) if direction else 0.0
    pressure_count = bullish if direction > 0 else (bearish if direction < 0 else max(bullish, bearish))
    net_ranges = abs(net_move) / max(typical, 1e-12)
    min_net_ranges = max(2.0, float(config.get("pressure5_exhaustion_net_ranges", 3.5)))
    min_last_expansion = max(1.0, float(config.get("pressure5_exhaustion_last_body_expansion", 1.35)))
    exhausted = bool(
        direction
        and pressure_count == 5
        and directional_net > 0
        and net_ranges >= min_net_ranges
        and last_body_expansion >= min_last_expansion
    )
    return {
        "available": True,
        "active": bool(direction),
        "direction": "ALCISTA" if direction > 0 else ("BAJISTA" if direction < 0 else "NEUTRAL"),
        "direction_sign": direction,
        "bullish_count": bullish,
        "bearish_count": bearish,
        "doji_count": 5 - bullish - bearish,
        "pressure_count": pressure_count,
        "net_move": round(net_move, 10),
        "net_ranges": round(net_ranges, 3),
        "total_range": round(total_range, 10),
        "last_body_expansion": round(last_body_expansion, 3),
        "body_ratios": [round(row["body_ratio"], 3) for row in rows],
        "directions": [
            "ALCISTA" if row["direction"] > 0 else ("BAJISTA" if row["direction"] < 0 else "DOJI")
            for row in rows
        ],
        "exhausted": exhausted,
        "reason": "five_candle_pressure",
    }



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
    if (last["direction"] == trend_dir and last["body_ratio"] >= 0.44
            and alignment >= 0.50 and ctx20["efficiency"] >= 0.08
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
    if pressure_dir and last["direction"] == pressure_dir and last["body_ratio"] >= 0.32:
        pressure_count = bullish5 if pressure_dir > 0 else bearish5
        aligned_context = ctx20["direction"] == pressure_dir or ctx20["efficiency"] < 0.10
        opposing_strong_context = (
            ctx20["direction"] == -pressure_dir
            and ctx50["direction"] == -pressure_dir
            and ctx20["efficiency"] >= 0.16
            and ctx50["efficiency"] >= 0.12
        )
        if aligned_context and not opposing_strong_context:
            score = 39.0 + pressure_count * 3.0 + last["body_ratio"] * 10.0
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
            and ctx20["efficiency"] >= 0.08
            and (ctx50["direction"] == prior_dir or ctx50["efficiency"] < 0.10)):
        score = 55 + last["body_ratio"] * 18 + (8 if prev["direction"] == -prior_dir else 0)
        candidates.append(_candidate("RETROCESO_Y_REANUDACION", "call" if prior_dir > 0 else "put", score,
                                      "La tendencia previa se reanuda después de una pausa/corrección."))

    # 4) RECHAZO_ZONA: mecha dominante en nivel reciente y cierre alejándose de la zona.
    support, resistance, typical = _zone_levels(candles, int(config.get("zone_lookback", DEFAULT_ZONE_LOOKBACK)))
    tolerance = typical * float(config.get("zone_tolerance_factor", 0.35)) if typical else 0.0
    near_support = support is not None and last["low"] <= support + tolerance and last["close"] > support
    near_resistance = resistance is not None and last["high"] >= resistance - tolerance and last["close"] < resistance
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
        # Confirmación de ruptura usando exclusivamente las dos últimas velas M1 cerradas:
        # la vela previa no puede ser un impulso fuerte en sentido contrario y la vela
        # de ruptura debe cerrar con cuerpo dominante y mecha contraria controlada.
        previous_opposes_call = prev["direction"] < 0 and prev["body_ratio"] >= float(config.get("breakout_previous_opposite_body_max", 0.45))
        previous_opposes_put = prev["direction"] > 0 and prev["body_ratio"] >= float(config.get("breakout_previous_opposite_body_max", 0.45))
        max_opposite_wick = max(0.05, min(0.60, float(config.get("breakout_max_opposite_wick_ratio", 0.35))))
        breakout_body_min = max(0.48, min(0.90, float(config.get("breakout_min_body_ratio", 0.48))))
        # Bonus estructural moderado: la ruptura gana respaldo cuando el contexto
        # corto/largo coincide, hay presión reciente y la mecha contraria muestra
        # rechazo del retroceso. No convierte el patrón en probabilidad de ganar.
        bullish_pressure = sum(x["direction"] > 0 for x in candles[-5:]) >= 4
        bearish_pressure = sum(x["direction"] < 0 for x in candles[-5:]) >= 4
        bullish_context = ctx20["direction"] > 0 and ctx50["direction"] > 0
        bearish_context = ctx20["direction"] < 0 and ctx50["direction"] < 0
        call_rejection = last["lower_ratio"] >= float(config.get("breakout_rejection_wick_min", 0.30))
        put_rejection = last["upper_ratio"] >= float(config.get("breakout_rejection_wick_min", 0.30))
        call_structure_bonus = (
            (2.0 if bullish_context else 0.0)
            + (1.5 if bullish_pressure else 0.0)
            + (1.5 if call_rejection else 0.0)
        )
        put_structure_bonus = (
            (2.0 if bearish_context else 0.0)
            + (1.5 if bearish_pressure else 0.0)
            + (1.5 if put_rejection else 0.0)
        )
        if (last["close"] > prior_high and last["direction"] > 0
                and last["body_ratio"] >= breakout_body_min
                and last["upper_ratio"] <= max_opposite_wick
                and not previous_opposes_call):
            score = (60 + min(15, last["body_ratio"] * 15)
                     + (5 if last["close"] > prev["high"] else 0)
                     + call_structure_bonus)
            item = _candidate("RUPTURA_ALCISTA", "call", score,
                              "Ruptura M1 confirmada con evaluación de contexto, presión de cinco velas y rechazo inferior.")
            item["breakout_two_candle_check"] = True
            item["breakout_structure_bonus"] = round(call_structure_bonus, 1)
            candidates.append(item)
        if (last["close"] < prior_low and last["direction"] < 0
                and last["body_ratio"] >= breakout_body_min
                and last["lower_ratio"] <= max_opposite_wick
                and not previous_opposes_put):
            score = (60 + min(15, last["body_ratio"] * 15)
                     + (5 if last["close"] < prev["low"] else 0)
                     + put_structure_bonus)
            item = _candidate("RUPTURA_BAJISTA", "put", score,
                              "Ruptura M1 confirmada con evaluación de contexto, presión de cinco velas y rechazo superior.")
            item["breakout_two_candle_check"] = True
            item["breakout_structure_bonus"] = round(put_structure_bonus, 1)
            candidates.append(item)
        details.update({
            "breakout_m1_only": True,
            "breakout_previous_candle_direction": "ALCISTA" if prev["direction"] > 0 else ("BAJISTA" if prev["direction"] < 0 else "DOJI"),
            "breakout_previous_candle_body_pct": round(prev["body_ratio"] * 100, 1),
            "breakout_last_candle_body_pct": round(last["body_ratio"] * 100, 1),
            "breakout_confirmation_passed": any(x.get("logic") in {"RUPTURA_ALCISTA", "RUPTURA_BAJISTA"} for x in candidates),
            "breakout_bullish_context_aligned": bool(ctx20["direction"] > 0 and ctx50["direction"] > 0),
            "breakout_bearish_context_aligned": bool(ctx20["direction"] < 0 and ctx50["direction"] < 0),
            "breakout_bullish_pressure_4_of_5": sum(x["direction"] > 0 for x in candles[-5:]) >= 4,
            "breakout_bearish_pressure_4_of_5": sum(x["direction"] < 0 for x in candles[-5:]) >= 4,
            "breakout_lower_rejection_pct": round(last["lower_ratio"] * 100, 1),
            "breakout_upper_rejection_pct": round(last["upper_ratio"] * 100, 1),
        })

    # 7) REVERSIÓN_CONFIRMADA: una vela M1 cerrada confirma el giro cuando
    # contradice el contexto previo, tiene cuerpo suficiente, rechazo visible
    # y cierra más allá del extremo de la vela inmediatamente anterior.
    reversal_body_min = max(0.40, min(0.85, float(config.get("reversal_body_min_ratio", 0.45))))
    reversal_wick_min = max(0.20, min(0.70, float(config.get("reversal_rejection_wick_min", 0.25))))
    prior_context_dir = ctx20["direction"]
    bearish_reversal_confirmed = (
        prior_context_dir > 0 and last["direction"] < 0
        and last["body_ratio"] >= reversal_body_min
        and last["upper_ratio"] >= reversal_wick_min
        and last["close"] < prev["low"]
    )
    bullish_reversal_confirmed = (
        prior_context_dir < 0 and last["direction"] > 0
        and last["body_ratio"] >= reversal_body_min
        and last["lower_ratio"] >= reversal_wick_min
        and last["close"] > prev["high"]
    )
    if bearish_reversal_confirmed:
        score = 68.0 + last["body_ratio"] * 8.0 + last["upper_ratio"] * 10.0
        candidates.append(_candidate(
            "REVERSIÓN_CONFIRMADA", "put", score,
            "Giro bajista confirmado por vela M1 cerrada: cuerpo dominante, rechazo superior y cierre bajo el mínimo previo."
        ))
    elif bullish_reversal_confirmed:
        score = 68.0 + last["body_ratio"] * 8.0 + last["lower_ratio"] * 10.0
        candidates.append(_candidate(
            "REVERSIÓN_CONFIRMADA", "call", score,
            "Giro alcista confirmado por vela M1 cerrada: cuerpo dominante, rechazo inferior y cierre sobre el máximo previo."
        ))
    details.update({
        "reversal_prior_context_direction": "ALCISTA" if prior_context_dir > 0 else ("BAJISTA" if prior_context_dir < 0 else "NEUTRAL"),
        "reversal_bearish_confirmed": bool(bearish_reversal_confirmed),
        "reversal_bullish_confirmed": bool(bullish_reversal_confirmed),
        "reversal_confirmation_body_pct": round(last["body_ratio"] * 100, 1),
        "reversal_confirmation_upper_wick_pct": round(last["upper_ratio"] * 100, 1),
        "reversal_confirmation_lower_wick_pct": round(last["lower_ratio"] * 100, 1),
        "reversal_confirmation_rule": "contexto M1 previo + vela contraria cerrada + cuerpo >= umbral + mecha de rechazo >= umbral + cierre más allá del extremo previo",
    })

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
    rejected_support = near_support_context and last_sign > 0 and last["lower_ratio"] >= 0.25
    rejected_resistance = near_resistance_context and last_sign < 0 and last["upper_ratio"] >= 0.25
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
    gains = [max(0.0, x) for x in changes[-14:]]
    losses = [max(0.0, -x) for x in changes[-14:]]
    avg_gain = sum(gains) / max(1, len(gains))
    avg_loss = sum(losses) / max(1, len(losses))
    rsi = 100.0 if avg_loss == 0 and avg_gain > 0 else (
        50.0 if avg_loss == 0 else 100.0 - 100.0 / (1.0 + avg_gain / avg_loss))
    ema9, ema21, ema50 = (_ema(closes[-max(period * 3, period):], period)
                          for period in (9, 21, 50))
    macd_fast = _ema(closes[-78:], 12)
    macd_slow = _ema(closes[-78:], 26)
    macd = macd_fast - macd_slow
    atr14 = sum(trs[-14:]) / max(1, len(trs[-14:]))
    last = candles[-1]

    recent10 = candles[-10:]
    recent20 = candles[-20:]
    last3 = candles[-3:]
    prior20 = candles[-21:-1]
    recent_high = max(x["high"] for x in prior20) if prior20 else last["high"]
    recent_low = min(x["low"] for x in prior20) if prior20 else last["low"]
    median_recent_range = median([x["range"] for x in candles[-6:-1] if x["range"] > 0]) or 0.0
    last_body_to_median_range = last["body"] / median_recent_range if median_recent_range > 0 else 0.0
    return {
        "market_report": {
            "last_body_to_median_range": round(last_body_to_median_range, 4),
            "data_source": "OHLC IQ OPTION M1 exclusivamente; solo velas M1 cerradas",
            "last_3_directions": ["ALCISTA" if x["direction"] > 0 else ("BAJISTA" if x["direction"] < 0 else "DOJI") for x in last3],
            "last_10_counts": {"bullish": sum(x["direction"] > 0 for x in recent10), "bearish": sum(x["direction"] < 0 for x in recent10), "doji": sum(x["direction"] == 0 for x in recent10)},
            "last_20_counts": {"bullish": sum(x["direction"] > 0 for x in recent20), "bearish": sum(x["direction"] < 0 for x in recent20), "doji": sum(x["direction"] == 0 for x in recent20)},
            "ema_9": round(ema9, 8), "ema_21": round(ema21, 8), "ema_50": round(ema50, 8),
            "ema_alignment": "ALCISTA" if ema9 > ema21 > ema50 else ("BAJISTA" if ema9 < ema21 < ema50 else "MIXTA"),
            "rsi_14": round(rsi, 2), "macd_12_26": round(macd, 8), "atr_14": round(atr14, 8),
            "recent_20_high": recent_high, "recent_20_low": recent_low,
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


def _continuation_zone_proximity_guard(candidate, details, config):
    """Bloquea toda continuación demasiado cerca de soporte o resistencia."""
    enabled = config.get("continuation_zone_guard_enabled", True)
    if isinstance(enabled, str):
        enabled = enabled.strip().lower() in {"1", "true", "yes", "on"}
    if not enabled:
        return False, ""
    # Todas las candidatas restantes ya pertenecen al conjunto de continuidad,
    # incluidas las rupturas confirmadas.
    typical = float(details.get("typical_recent_range") or 0.0)
    if typical <= 0:
        return False, ""
    threshold = max(0.20, min(2.0, float(
        config.get("continuation_zone_distance_ranges", 0.50)
    )))
    # Solo importa el obstáculo que está delante de la entrada:
    # resistencia para CALL y soporte para PUT. Un nivel detrás del precio
    # no debe bloquear una continuación en sentido contrario.
    side = str(candidate.get("direction", "")).lower()
    name = "resistencia" if side == "call" else "soporte"
    raw_distance = details.get("resistance_distance" if side == "call" else "support_distance")
    close_levels = []
    if raw_distance is not None:
        try:
            distance = float(raw_distance) / typical
        except (TypeError, ValueError):
            distance = None
        if distance is not None and 0.0 <= distance <= threshold:
            close_levels.append(f"{name} ({distance:.2f} rangos)")
    if close_levels:
        return True, (
            f"Continuación bloqueada: precio demasiado cerca de "
            f"{' y '.join(close_levels)}; mínimo {threshold:.2f} rangos M1."
        )
    return False, ""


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
    threshold = float(config.get("continuation_extension_guard_rsi", 68.0))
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


def _breakout_exhaustion_guard(candidate, details, market, config):
    """Filtro compuesto de extensión/ag agotamiento para rupturas M1.

    Bloquea solo cuando coinciden varias advertencias independientes; RSI alto
    por sí solo nunca invalida una ruptura. Usa exclusivamente velas cerradas.
    """
    logic = str(candidate.get("logic", "")).upper()
    if not logic.startswith("RUPTURA"):
        return False, ""

    side = str(candidate.get("direction", "")).lower()
    breakout = bool(market.get("breakout_up" if side == "call" else "breakout_down"))
    if not breakout:
        return False, ""

    rsi = float(market.get("rsi_14", 50.0) or 50.0)
    directional_rsi = rsi if side == "call" else 100.0 - rsi
    rsi_threshold = float(config.get("breakout_exhaustion_rsi", 68.0))
    previous_body_pct = float(details.get("breakout_previous_candle_body_pct", 0.0) or 0.0)
    previous_body_threshold = float(config.get("breakout_exhaustion_previous_body_pct", 80.0))
    last_candle = market.get("last_candle") or {}
    opposing_wick_pct = float(
        last_candle.get("upper_wick_pct" if side == "call" else "lower_wick_pct", 0.0) or 0.0
    )
    opposing_wick_threshold = float(config.get("breakout_exhaustion_opposing_wick_pct", 15.0))
    last_three = market.get("last_3_directions") or []
    expected = "ALCISTA" if side == "call" else "BAJISTA"
    aligned_three = len(last_three) == 3 and all(str(x).upper() == expected for x in last_three)

    # Espacio hasta la zona opuesta, normalizado por el rango M1 típico reciente.
    room_distance = details.get("resistance_distance" if side == "call" else "support_distance")
    typical_range = float(details.get("typical_recent_range", 0.0) or 0.0)
    room_ranges = None
    if room_distance is not None and typical_range > 0:
        room_ranges = max(0.0, float(room_distance)) / typical_range
    room_threshold = float(config.get("breakout_exhaustion_room_ranges", 0.75))

    flags = {
        "rsi_extended": directional_rsi >= rsi_threshold,
        "previous_impulse": previous_body_pct >= previous_body_threshold,
        "opposing_wick": opposing_wick_pct >= opposing_wick_threshold,
        "limited_room": room_ranges is not None and room_ranges <= room_threshold,
        "three_candles_aligned": aligned_three,
    }
    # RSI elevado debe acompañarse de al menos dos señales estructurales.
    # Sin RSI extremo, se bloquea únicamente si coinciden tres advertencias
    # estructurales, evitando que una sola mecha o vela grande descarte la señal.
    structural_count = sum(
        flags[name] for name in ("previous_impulse", "opposing_wick", "limited_room", "three_candles_aligned")
    )
    blocked = (
        (flags["rsi_extended"] and structural_count >= 2)
        or (not flags["rsi_extended"] and structural_count >= 3)
    )
    risk_score = int(flags["rsi_extended"]) + structural_count
    candidate["breakout_exhaustion_risk_score"] = risk_score
    candidate["breakout_exhaustion_flags"] = flags
    candidate["breakout_exhaustion_room_ranges"] = round(room_ranges, 3) if room_ranges is not None else None
    if blocked:
        active = ", ".join(name for name, active in flags.items() if active)
        reason = (
            f"Ruptura {side.upper()} bloqueada por agotamiento compuesto "
            f"({risk_score}/5): {active}. RSI direccional={directional_rsi:.1f}; "
            f"cuerpo previo={previous_body_pct:.1f}%; mecha contraria={opposing_wick_pct:.1f}%; "
            f"espacio={room_ranges:.2f} rangos M1." if room_ranges is not None else
            f"Ruptura {side.upper()} bloqueada por agotamiento compuesto "
            f"({risk_score}/5): {active}. RSI direccional={directional_rsi:.1f}; "
            f"cuerpo previo={previous_body_pct:.1f}%; mecha contraria={opposing_wick_pct:.1f}%; "
            "espacio no disponible."
        )
        return True, reason
    return False, ""


def _continuation_late_impulse_guard(candidate, details, market, config):
    """Evita perseguir una vela desproporcionada tras varias velas direccionales."""
    enabled = config.get("continuation_late_impulse_guard_enabled", True)
    if isinstance(enabled, str):
        enabled = enabled.strip().lower() in {"1", "true", "yes", "on"}
    if not enabled or not _is_continuation_logic(candidate):
        return False, ""
    ratio = float(market.get("last_body_to_median_range", 0.0) or 0.0)
    max_ratio = float(config.get("continuation_max_last_body_ranges", 1.35))
    side = str(candidate.get("direction", "")).lower()
    expected = "ALCISTA" if side == "call" else "BAJISTA"
    last_three = market.get("last_3_directions") or []
    same_way = len(last_three) == 3 and all(str(x).upper() == expected for x in last_three)
    if ratio >= max_ratio and same_way:
        return True, (
            f"Continuación {side.upper()} bloqueada: cuerpo de la última vela "
            f"{ratio:.2f} veces el rango mediano (máximo {max_ratio:.2f}) "
            "después de tres velas en la misma dirección; posible entrada tardía."
        )
    return False, ""


def _continuation_alignment_guard(candidate, details, market, config):
    """Bloquea continuaciones con contexto M1/largo contrario o vela muy débil.
    Los patrones de reversión y rechazo quedan fuera de este filtro.
    """
    enabled = config.get("continuation_alignment_guard_enabled", True)
    if isinstance(enabled, str):
        enabled = enabled.strip().lower() in {"1", "true", "yes", "on"}
    if not enabled or not _is_continuation_logic(candidate):
        return False, ""
    side = str(candidate.get("direction", "")).lower()
    opposite = "BAJISTA" if side == "call" else "ALCISTA"
    long_context = str(details.get("context_50_direction", "NEUTRAL")).upper()
    breakout = bool(market.get("breakout_up" if side == "call" else "breakout_down"))
    if long_context == opposite and not breakout:
        return True, f"Continuación {side.upper()} bloqueada: el contexto de 50 velas M1 contradice la señal, sin ruptura."
    body_pct = float(details.get("last_body_ratio_pct", market.get("last_body_ratio_pct", 100.0)) or 0.0)
    min_body = float(config.get("continuation_min_body_pct", 30.0))
    if body_pct < min_body and not breakout:
        return True, f"Continuación {side.upper()} bloqueada: cuerpo {body_pct:.1f}% inferior al mínimo {min_body:.1f}% y sin ruptura."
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
    # Una ruptura confirmada permite continuar; si no hay ruptura, se exige
    # un margen mínimo prudente, pero no un rango completo que suprima demasiadas
    # oportunidades M1. El umbral queda configurable y validable con señales sombra.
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

    # Umbral experimental moderado: evita entrar pegado a una zona,
    # sin exigir un rango completo que pueda bloquear casi todo M1.
    max_ranges = float(config.get("continuation_room_guard_max_ranges", 0.50))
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



def _put_lower_wick_rebound_guard(candidate, details, market, config):
    """Penaliza el rechazo comprador en velas PUT de continuación.

    Desde 35% la penalización crece gradualmente. Desde 45% se exige
    confirmación adicional: ruptura bajista y M1 bajista. No es una
    probabilidad ni afecta a patrones explícitos de reversión.
    """
    enabled = config.get("put_lower_wick_guard_enabled", True)
    if isinstance(enabled, str):
        enabled = enabled.strip().lower() in {"1", "true", "yes", "on"}
    if not enabled or candidate.get("direction") != "put" or not _is_continuation_logic(candidate):
        return False, "", 0.0, 0.0, False

    try:
        wick_pct = max(0.0, min(100.0, float(details.get("last_lower_wick_pct", 0.0) or 0.0)))
        start_pct = max(0.0, min(99.0, float(config.get("put_lower_wick_penalty_start_pct", 35.0))))
        block_pct = max(start_pct + 1.0, min(100.0, float(config.get("put_lower_wick_confirmation_pct", 45.0))))
        max_penalty = max(0.0, min(20.0, float(config.get("put_lower_wick_penalty_max", 12.0))))
    except (TypeError, ValueError):
        return False, "", 0.0, 0.0, False

    penalty = 0.0
    if wick_pct >= start_pct:
        penalty = min(max_penalty, (wick_pct - start_pct) / (block_pct - start_pct) * max_penalty)

    breakout_down = bool(market.get("breakout_down"))
    confirmation = breakout_down
    blocked = wick_pct >= block_pct and not confirmation
    reason = ""
    if blocked:
        reason = (
            f"PUT de continuación bloqueada: mecha inferior {wick_pct:.1f}% "
            f">= {block_pct:.1f}% y falta confirmación adicional "
            "(ruptura bajista con M1 bajista)."
        )
    return blocked, reason, round(penalty, 2), round(wick_pct, 1), confirmation


def _call_upper_wick_rejection_guard(candidate, details, market, config):
    """Evalúa rechazo vendedor en continuaciones CALL de forma simétrica al PUT."""
    enabled = config.get("call_upper_wick_guard_enabled", True)
    if isinstance(enabled, str):
        enabled = enabled.strip().lower() in {"1", "true", "yes", "on"}
    if not enabled or candidate.get("direction") != "call" or not _is_continuation_logic(candidate):
        return False, "", 0.0, 0.0, False

    try:
        wick_pct = max(0.0, min(100.0, float(details.get("last_upper_wick_pct", 0.0) or 0.0)))
        start_pct = max(0.0, min(99.0, float(config.get("call_upper_wick_penalty_start_pct", 35.0))))
        confirm_pct = max(start_pct + 1.0, min(100.0, float(config.get("call_upper_wick_confirmation_pct", 45.0))))
        max_penalty = max(0.0, min(20.0, float(config.get("call_upper_wick_penalty_max", 10.0))))
    except (TypeError, ValueError):
        return False, "", 0.0, 0.0, False

    penalty = 0.0
    if wick_pct >= start_pct:
        penalty = min(max_penalty, (wick_pct - start_pct) / (confirm_pct - start_pct) * max_penalty)

    breakout_up = bool(market.get("breakout_up"))
    confirmation = breakout_up
    blocked = wick_pct >= confirm_pct and not confirmation
    reason = ""
    if blocked:
        reason = (
            f"CALL de continuación bloqueada: mecha superior {wick_pct:.1f}% "
            f">= {confirm_pct:.1f}% y falta confirmación adicional "
            "(ruptura alcista con M1 alcista)."
        )
    return blocked, reason, round(penalty, 2), round(wick_pct, 1), confirmation



def history_guard_decision(outcomes, min_samples=6, max_win_rate=0.35, consecutive_losses=4):
    """Pausa una combinación par/dirección cuando su historial reciente es claramente adverso.

    outcomes debe venir del ledger real, del más reciente al más antiguo.
    La muestra mínima evita bloquear por una o dos operaciones aisladas.
    """
    normalized = [str(value).strip().lower() for value in (outcomes or [])
                  if str(value).strip().lower() in {"win", "loss"}]
    samples = len(normalized)
    wins = sum(value == "win" for value in normalized)
    losses = samples - wins
    win_rate = (wins / samples) if samples else 0.0
    streak = 0
    for value in normalized:
        if value == "loss":
            streak += 1
        else:
            break
    enough_data = samples >= max(1, int(min_samples))
    blocked_by_rate = enough_data and win_rate <= float(max_win_rate)
    blocked_by_streak = enough_data and streak >= max(1, int(consecutive_losses))
    return {
        "blocked": bool(blocked_by_rate or blocked_by_streak),
        "samples": samples,
        "wins": wins,
        "losses": losses,
        "win_rate_pct": round(win_rate * 100.0, 1),
        "consecutive_losses": streak,
        "reason": (
            "tasa de acierto reciente insuficiente"
            if blocked_by_rate else
            ("racha de pérdidas consecutivas" if blocked_by_streak else "")
        ),
    }


def _entry_structure(candles):
    """Ficha reproducible de la estructura M1 usada para evaluar la entrada."""
    recent = candles[-5:]
    last = recent[-1]
    prior_ranges = [x["range"] for x in recent[:-1] if x["range"] > 0]
    typical_range = median(prior_ranges) if prior_ranges else 0.0
    directions = ["ALCISTA" if x["direction"] > 0 else ("BAJISTA" if x["direction"] < 0 else "DOJI") for x in recent]
    return {
        "timeframe": "M1",
        "candles_used": len(recent),
        "last_5_directions": directions,
        "last_5_body_ratio_pct": [round(x["body_ratio"] * 100, 1) for x in recent],
        "last_5_upper_wick_pct": [round(x["upper_ratio"] * 100, 1) for x in recent],
        "last_5_lower_wick_pct": [round(x["lower_ratio"] * 100, 1) for x in recent],
        "last_candle": {
            "direction": directions[-1],
            "open": last["open"], "high": last["high"],
            "low": last["low"], "close": last["close"],
            "body_ratio_pct": round(last["body_ratio"] * 100, 1),
            "upper_wick_pct": round(last["upper_ratio"] * 100, 1),
            "lower_wick_pct": round(last["lower_ratio"] * 100, 1),
            "range_vs_previous_4_median": round(last["range"] / typical_range, 3) if typical_range > 0 else None,
        },
        "typical_range_previous_4": typical_range,
        "structure_note": "Descriptivo; usa exclusivamente velas M1 cerradas y no representa probabilidad.",
    }


def _historical_candle_snapshot(df, candles, limit=60):
    """Conserva OHLC y métricas por vela para auditoría posterior de cada entrada."""
    rows = list(df.tail(limit).iterrows())
    snapshot = []
    offset = max(0, len(candles) - len(rows))
    for index, (_, row) in enumerate(rows):
        candle = candles[offset + index]
        snapshot.append({
            "sequence": index - len(rows) + 1,
            "open": round(candle["open"], 8),
            "high": round(candle["high"], 8),
            "low": round(candle["low"], 8),
            "close": round(candle["close"], 8),
            "range": round(candle["range"], 8),
            "body_ratio_pct": round(candle["body_ratio"] * 100, 2),
            "upper_wick_pct": round(candle["upper_ratio"] * 100, 2),
            "lower_wick_pct": round(candle["lower_ratio"] * 100, 2),
            "direction": "ALCISTA" if candle["direction"] > 0 else ("BAJISTA" if candle["direction"] < 0 else "DOJI"),
        })
    return {
        "timeframe": "M1",
        "count": len(snapshot),
        "limit": int(limit),
        "data_source": "OHLC M1 cerradas recibidas del broker",
        "candles": snapshot,
    }


def _intrabar_guard(candidate, observation, config):
    """Ajusta/bloquea continuidad solo con una observación intravela completa."""
    if not isinstance(observation, dict) or observation.get("status") != "sampled":
        return 0.0, True, "BLOQUEO_OBLIGATORIO: observacion_intravela_no_disponible_o_insuficiente", {
            "direction_confirmed": False, "confirmation_status": "unavailable"
        }
    try:
        samples = int(observation.get("samples", 0) or 0)
        coverage = float(observation.get("coverage_pct", 0.0) or 0.0)
        changes = int(observation.get("direction_changes", 0) or 0)
        efficiency = float(observation.get("path_efficiency", 0.0) or 0.0)
        net = float(observation.get("net_change_pct", 0.0) or 0.0)
        range_pct = max(0.0, float(observation.get("range_pct", 0.0) or 0.0))
        pullback = max(0.0, float(observation.get("pullback_from_high_pct", 0.0) or 0.0))
        rebound = max(0.0, float(observation.get("rebound_from_low_pct", 0.0) or 0.0))
    except (TypeError, ValueError):
        return 0.0, True, "BLOQUEO_OBLIGATORIO: observacion_intravela_invalida", {
            "direction_confirmed": False, "confirmation_status": "invalid"
        }
    if samples < int(config.get("intrabar_min_samples", 20)) or coverage < float(config.get("intrabar_min_coverage_pct", 35.0)) or range_pct <= 0:
        return 0.0, True, "BLOQUEO_OBLIGATORIO: cobertura_intravela_insuficiente", {
            "samples": samples, "coverage_pct": coverage,
            "direction_confirmed": False, "confirmation_status": "insufficient"
        }

    side = candidate.get("direction")
    direction_confirmed = (side == "call" and net > 0) or (side == "put" and net < 0)
    if not direction_confirmed:
        return 0.0, True, (
            f"BLOQUEO_OBLIGATORIO: intravela_no_confirma_direccion_{side}; net={net:.5f}%"
        ), {
            "samples": samples, "coverage_pct": coverage,
            "net_change_pct": net, "direction_confirmed": False,
            "confirmation_status": "opposite_or_neutral"
        }
    adverse = pullback if side == "call" else rebound
    adverse_ratio = min(1.0, adverse / range_pct) if range_pct else 0.0
    net_opposes = (side == "call" and net < 0) or (side == "put" and net > 0)
    penalty = 0.0
    if changes >= 3 and efficiency < 0.45:
        penalty += min(5.0, (changes - 2) * 0.8 + (0.45 - efficiency) * 5.0)
    if adverse_ratio >= 0.45:
        penalty += min(5.0, (adverse_ratio - 0.40) * 10.0)
    if net_opposes:
        penalty += min(4.0, abs(net) * 80.0)

    block = bool(
        (net_opposes and adverse_ratio >= float(config.get("intrabar_block_adverse_ratio", 0.68)) and changes >= 3)
        or (net_opposes and efficiency <= float(config.get("intrabar_block_efficiency", 0.16)) and changes >= 5)
    )
    reason = ""
    if block:
        reason = (
            f"movimiento intravela contrario y errático: net={net:.5f}%, "
            f"retroceso_adverso={adverse_ratio:.2f}, cambios={changes}, eficiencia={efficiency:.2f}"
        )
    return round(min(14.0, penalty), 2), block, reason, {
        "samples": samples, "coverage_pct": coverage,
        "direction_changes": changes, "path_efficiency": efficiency,
        "net_change_pct": net, "adverse_excursion_ratio": round(adverse_ratio, 3),
        "direction_confirmed": True, "confirmation_status": "confirmed",
    }


def _analyze(df, config=None, intrabar_observation=None):
    """Detecta pérdida dinámica de impulso y confirma únicamente reversiones M1."""
    config = config or {}
    result = {
        "signal": None, "reasons": [], "candidates": [],
        "strategy_mode": "DEBILIDAD_PRECIO_Y_REVERSIÓN",
        "weakness_detected": False, "reversal_confirmed": False,
        "intrabar_observation": intrabar_observation or {},
        "intrabar_confirmed": False,
        "intrabar_metrics": {"direction_confirmed": False, "confirmation_status": "awaiting_live_open"},
    }
    if df is None or len(df) < MIN_CANDLES:
        result["reasons"].append(
            f"Se requieren al menos {MIN_CANDLES} velas M1 cerradas; recibidas: {0 if df is None else len(df)}."
        )
        return result

    candles = [_candle(row) for _, row in df.iterrows()]
    if any(item["range"] <= 0 for item in candles[-10:]):
        result["reasons"].append("OHLC incompleto o rango cero en las velas recientes.")
        return result

    last = candles[-1]
    previous = candles[-2]
    prior = candles[-9:-1]
    if len(prior) < 6:
        result["reasons"].append("No hay contexto suficiente para evaluar debilidad.")
        return result

    # La dirección previa se estima con el avance neto y los cuerpos ponderados;
    # no se exige una secuencia fija de velas del mismo color.
    weighted = sum(x["direction"] * x["body"] for x in prior)
    net = prior[-1]["close"] - prior[0]["open"]
    trend_direction = 1 if weighted > 0 and net > 0 else (-1 if weighted < 0 and net < 0 else 0)
    if not trend_direction:
        result["reasons"].append("No existe un impulso previo suficientemente definido.")
        return result

    recent = prior[-3:]
    earlier = prior[:-3]
    recent_body = median([x["body"] for x in recent]) if recent else 0.0
    earlier_body = median([x["body"] for x in earlier]) if earlier else 0.0
    body_contraction = (
        max(0.0, min(1.0, 1.0 - recent_body / earlier_body))
        if earlier_body > 0 else 0.0
    )
    trend_wick = (
        median([x["upper_ratio"] for x in recent])
        if trend_direction > 0 else median([x["lower_ratio"] for x in recent])
    )
    prior_total_range = sum(x["range"] for x in prior)
    prior_efficiency = abs(net) / max(prior_total_range, 1e-12)
    progress_stall = max(0.0, min(1.0, 1.0 - prior_efficiency / 0.55))
    opposite_count = sum(x["direction"] == -trend_direction for x in recent)
    weakness_score = (
        body_contraction * 38.0
        + min(1.0, trend_wick / 0.55) * 32.0
        + progress_stall * 20.0
        + min(1.0, opposite_count / 2.0) * 10.0
    )
    weakness_min = max(25.0, min(85.0, float(config.get("weakness_min_score", 38.0))))
    weakness_detected = weakness_score >= weakness_min
    prior_direction = "ALCISTA" if trend_direction > 0 else "BAJISTA"
    result.update({
        "prior_pressure_direction": prior_direction,
        "weakness_score": round(weakness_score, 1),
        "weakness_detected": bool(weakness_detected),
        "body_contraction": round(body_contraction, 3),
        "trend_rejection_wick_ratio": round(trend_wick, 3),
        "prior_progress_efficiency": round(prior_efficiency, 3),
        "opposite_candles_in_recent_context": opposite_count,
        "last_force_pct": round(last["body_ratio"] * 100, 1),
        "bullish_count": sum(x["direction"] > 0 for x in candles[-10:]),
        "bearish_count": sum(x["direction"] < 0 for x in candles[-10:]),
        "doji_count": sum(x["direction"] == 0 for x in candles[-10:]),
        "net_progress": round(net / max(prior_total_range, 1e-12), 3),
        "market_report": {},
        "entry_structure": {
            "prior_pressure": prior_direction,
            "weakness_score": round(weakness_score, 1),
            "body_contraction": round(body_contraction, 3),
            "rejection_wick_ratio": round(trend_wick, 3),
            "prior_progress_efficiency": round(prior_efficiency, 3),
            "reversal_candle_direction": "ALCISTA" if last["direction"] > 0 else ("BAJISTA" if last["direction"] < 0 else "DOJI"),
            "reversal_body_ratio": round(last["body_ratio"], 3),
        },
    })

    if not weakness_detected:
        result["reasons"].append(
            f"Sin debilidad suficiente: puntuación {weakness_score:.1f}, mínimo {weakness_min:.1f}."
        )
        return result

    # Confirmación temprana: la vela cerrada debe girar contra el impulso,
    # superar al menos el punto medio de la vela previa y mostrar cuerpo real.
    body_min = max(0.25, min(0.75, float(config.get("reversal_body_min_ratio", 0.32))))
    if trend_direction > 0:
        direction = "put"
        midpoint = (previous["open"] + previous["close"]) / 2.0
        reversal_confirmed = (
            last["direction"] < 0
            and last["body_ratio"] >= body_min
            and last["close"] < midpoint
            and (last["close"] < previous["low"] or last["upper_ratio"] >= 0.22)
        )
    else:
        direction = "call"
        midpoint = (previous["open"] + previous["close"]) / 2.0
        reversal_confirmed = (
            last["direction"] > 0
            and last["body_ratio"] >= body_min
            and last["close"] > midpoint
            and (last["close"] > previous["high"] or last["lower_ratio"] >= 0.22)
        )

    result["reversal_confirmed"] = bool(reversal_confirmed)
    if not reversal_confirmed:
        result["reasons"].append(
            "Hay debilidad del impulso, pero todavía no existe una vela contraria con confirmación de reversión."
        )
        return result

    score = min(96.0, 48.0 + weakness_score * 0.32 + last["body_ratio"] * 18.0)
    reason = (
        f"Debilidad {prior_direction.lower()} detectada ({weakness_score:.1f}/100) "
        f"y reversión {'bajista' if direction == 'put' else 'alcista'} confirmada en M1."
    )
    candidate = _candidate("DEBILIDAD_Y_REVERSIÓN", direction, score, reason)
    candidate.update({
        "weakness_score": round(weakness_score, 1),
        "prior_pressure_direction": prior_direction,
        "reversal_body_ratio": round(last["body_ratio"], 3),
        "reversal_wick_ratio": round(last["upper_ratio"] if direction == "put" else last["lower_ratio"], 3),
    })
    result["candidates"] = [candidate]
    result.update({
        "candidate_direction": direction,
        "candidate_logic": "DEBILIDAD_Y_REVERSIÓN",
        "selected_logic": "DEBILIDAD_Y_REVERSIÓN",
        "strategy": "DEBILIDAD_Y_REVERSIÓN",
        "score": round(score, 1),
        "force_pct": round(score, 1),
        "confidence": round(score, 1),
        "signal": (direction, round(score, 1), "DEBILIDAD_Y_REVERSIÓN"),
        "reasons": [reason],
    })
    return result

def get_reversal_analysis(df, min_force_pct=None, config=None, intrabar_observation=None):
    """Calcula una sola vez el diagnóstico completo y la señal M1."""
    return _analyze(df, config, intrabar_observation)


def get_reversal_diagnostics(df, min_force_pct=None, config=None, intrabar_observation=None):
    result = get_reversal_analysis(df, min_force_pct, config, intrabar_observation)
    result.pop("signal", None)
    return result


def get_reversal_signal(df, min_force_pct=None, config=None, intrabar_observation=None):
    return get_reversal_analysis(df, min_force_pct, config, intrabar_observation).get("signal")
