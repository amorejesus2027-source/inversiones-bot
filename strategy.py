"""Estrategia M2 de debilidad y reversión confirmada, sin filtro de presión de velas.

Identifica pérdida de impulso por contracción de cuerpos y/o rechazo por mecha,
y exige una vela de giro más confirmación intravela en la nueva dirección.
La puntuación es heurística, no una probabilidad de ganar.
"""
from statistics import median

MIN_CANDLES = 30


def _num(row, key):
    try:
        value = float(row[key])
        if value != value or value in (float("inf"), float("-inf")):
            return 0.0
        return value
    except (KeyError, TypeError, ValueError, OverflowError):
        return 0.0


def _candle(row):
    opening, high, low, close = (_num(row, key) for key in ("open", "high", "low", "close"))
    candle_range = max(0.0, high - low)
    body = abs(close - opening)
    upper = max(0.0, high - max(opening, close))
    lower = max(0.0, min(opening, close) - low)
    return {
        "open": opening, "high": high, "low": low, "close": close,
        "range": candle_range, "body": body,
        "upper_wick": upper, "lower_wick": lower,
        "body_ratio": body / candle_range if candle_range else 0.0,
        "upper_ratio": upper / candle_range if candle_range else 0.0,
        "lower_ratio": lower / candle_range if candle_range else 0.0,
        "direction": 1 if close > opening else (-1 if close < opening else 0),
    }





def _bollinger_reversal_metrics(candles, period=20, deviations=2.0):
    """Bandas de Bollinger y rechazo confirmado en un extremo."""
    period = max(10, min(50, int(period)))
    deviations = max(1.0, min(3.5, float(deviations)))
    result = {
        "required": True, "period": period, "deviations": deviations,
        "middle": None, "upper": None, "lower": None,
        "upper_touch": False, "lower_touch": False,
        "upper_rejection": False, "lower_rejection": False,
        "confirmed": False, "status": "insufficient_history",
    }
    if len(candles) < period:
        return result
    closes = [float(item["close"]) for item in candles[-period:]]
    middle = sum(closes) / period
    variance = sum((value - middle) ** 2 for value in closes) / period
    sigma = variance ** 0.5
    upper = middle + deviations * sigma
    lower = middle - deviations * sigma
    last = candles[-1]
    upper_touch = last["high"] >= upper
    lower_touch = last["low"] <= lower
    # El precio debe volver a cerrar dentro de la banda: evita perseguir rupturas.
    upper_rejection = bool(upper_touch and last["close"] < upper)
    lower_rejection = bool(lower_touch and last["close"] > lower)
    result.update({
        "middle": round(middle, 8), "upper": round(upper, 8),
        "lower": round(lower, 8), "band_width": round(upper - lower, 8),
        "upper_touch": bool(upper_touch), "lower_touch": bool(lower_touch),
        "upper_rejection": upper_rejection, "lower_rejection": lower_rejection,
        "status": "calculated",
    })
    return result


def _wilder_average(values, period):
    """Promedio suavizado de Wilder, conservando None hasta completar el periodo."""
    output = [None] * len(values)
    valid = [i for i, value in enumerate(values) if value is not None]
    if len(valid) < period:
        return output
    seed_positions = valid[:period]
    seed = sum(float(values[i]) for i in seed_positions) / period
    previous_position = seed_positions[-1]
    output[previous_position] = seed
    previous = seed
    for position in valid[period:]:
        previous = ((previous * (period - 1)) + float(values[position])) / period
        output[position] = previous
        previous_position = position
    return output


def _commodity_selection_metrics(df, period=14, baseline_period=20):
    """CSI normalizado para FX/OTC: ADXR x ATR relativo al precio.

    El CSI clásico incluye valor de movimiento, margen y comisión de futuros.
    Esos parámetros no son comparables entre pares OTC de IQ Option; por eso
    se usa un proxy adimensional y se compara contra su propia mediana reciente.
    """
    period = max(5, min(30, int(period)))
    baseline_period = max(10, min(60, int(baseline_period)))
    result = {
        "required": True, "confirmed": False, "method": "normalized_adxr_atr_proxy",
        "period": period, "baseline_period": baseline_period,
        "csi": None, "adxr": None, "atr": None, "atr_pct": None,
        "activity_ratio": None, "minimum_activity_ratio": 0.50,
        "plus_di": None, "minus_di": None, "directional_bias": "unknown",
        "score_adjustment": 0.0, "status": "warming_up",
    }
    if df is None or len(df) < (3 * period + 9):
        result["status"] = "insufficient_history"
        return result

    highs = [_num(row, "high") for _, row in df.iterrows()]
    lows = [_num(row, "low") for _, row in df.iterrows()]
    closes = [_num(row, "close") for _, row in df.iterrows()]
    true_ranges = [None] * len(closes)
    plus_dm = [None] * len(closes)
    minus_dm = [None] * len(closes)
    true_ranges[0], plus_dm[0], minus_dm[0] = (
        max(0.0, highs[0] - lows[0]), 0.0, 0.0
    )
    for i in range(1, len(closes)):
        up_move = highs[i] - highs[i - 1]
        down_move = lows[i - 1] - lows[i]
        true_ranges[i] = max(
            highs[i] - lows[i],
            abs(highs[i] - closes[i - 1]),
            abs(lows[i] - closes[i - 1]),
            0.0,
        )
        plus_dm[i] = up_move if up_move > down_move and up_move > 0 else 0.0
        minus_dm[i] = down_move if down_move > up_move and down_move > 0 else 0.0

    atr_series = _wilder_average(true_ranges, period)
    plus_series = _wilder_average(plus_dm, period)
    minus_series = _wilder_average(minus_dm, period)
    dx_series = [None] * len(closes)
    plus_di_series = [None] * len(closes)
    minus_di_series = [None] * len(closes)
    for i in range(len(closes)):
        atr = atr_series[i]
        if atr is None or atr <= 0:
            continue
        pdi = 100.0 * (plus_series[i] or 0.0) / atr
        mdi = 100.0 * (minus_series[i] or 0.0) / atr
        denominator = pdi + mdi
        plus_di_series[i] = pdi
        minus_di_series[i] = mdi
        dx_series[i] = 100.0 * abs(pdi - mdi) / denominator if denominator > 0 else 0.0

    adx_series = _wilder_average(dx_series, period)
    adxr_series = [None] * len(closes)
    csi_series = [None] * len(closes)
    atr_pct_series = [None] * len(closes)
    for i in range(period, len(closes)):
        if adx_series[i] is None or adx_series[i - period] is None or closes[i] <= 0:
            continue
        adxr = (adx_series[i] + adx_series[i - period]) / 2.0
        atr_pct = (atr_series[i] / closes[i]) * 100.0
        adxr_series[i] = adxr
        atr_pct_series[i] = atr_pct
        csi_series[i] = adxr * atr_pct

    current_index = len(closes) - 1
    current_csi = csi_series[current_index]
    historical = [
        value for value in csi_series[max(0, current_index - baseline_period):current_index]
        if value is not None and value > 0
    ]
    if current_csi is None or len(historical) < 10:
        result["status"] = "warming_up"
        return result

    baseline = median(historical)
    if baseline <= 0:
        result["status"] = "invalid_baseline"
        return result

    current_plus = plus_di_series[current_index]
    current_minus = minus_di_series[current_index]
    bias = (
        "bullish" if current_plus is not None and current_minus is not None and current_plus > current_minus
        else "bearish" if current_plus is not None and current_minus is not None and current_minus > current_plus
        else "neutral"
    )
    activity_ratio = current_csi / baseline
    result.update({
        "csi": round(current_csi, 6),
        "adxr": round(adxr_series[current_index], 3),
        "atr": round(atr_series[current_index], 8),
        "atr_pct": round(atr_pct_series[current_index], 5),
        "baseline_median": round(baseline, 6),
        "activity_ratio": round(activity_ratio, 4),
        "plus_di": round(current_plus, 3) if current_plus is not None else None,
        "minus_di": round(current_minus, 3) if current_minus is not None else None,
        "directional_bias": bias,
        "confirmed": bool(activity_ratio >= 0.50),
        "status": "confirmed" if activity_ratio >= 0.50 else "activity_too_low",
    })
    return result


def _candidate(direction, score, reason, weakness_score):
    return {
        "logic": "DEBILIDAD_REVERSIÓN",
        "direction": direction,
        "score": round(max(0.0, min(100.0, score)), 1),
        "reason": reason,
        "weakness_score": round(weakness_score, 1),
    }


def history_guard_decision(outcomes, min_samples=6, max_win_rate=0.35, consecutive_losses=4):
    """Pausa una combinación par/dirección ante evidencia histórica adversa."""
    values = [str(value).lower() for value in (outcomes or []) if str(value).lower() in {"win", "loss"}]
    wins = sum(value == "win" for value in values)
    losses = len(values) - wins
    streak = 0
    for value in values:
        if value != "loss":
            break
        streak += 1
    win_rate = wins / len(values) if values else 0.0
    blocked = len(values) >= min_samples and (
        win_rate <= max_win_rate or streak >= consecutive_losses
    )
    return {
        "blocked": bool(blocked),
        "samples": len(values),
        "wins": wins,
        "losses": losses,
        "win_rate_pct": round(win_rate * 100.0, 1),
        "consecutive_losses": streak,
        "reason": "historial_reciente_adverso" if blocked else "",
    }


def _analyze(df, config=None, intrabar_observation=None):
    """Detecta debilitamiento reciente y giro M2 sin contar velas de presión."""
    config = config or {}
    result = {
        "signal": None, "reasons": [], "candidates": [],
        "strategy_mode": "DEBILIDAD_REVERSIÓN",
        "weakness_confirmed": False, "reversal_confirmed": False,
        "trend_confirmed": False, "continuity_confirmed": False,
        "intrabar_observation": intrabar_observation or {},
        "intrabar_confirmed": False,
        "intrabar_metrics": {"required": True, "direction_confirmed": False, "confirmation_status": "awaiting_sample"},
        "candle_observations": [],
    }
    if df is None or len(df) < MIN_CANDLES:
        result["reasons"].append(
            f"Se requieren al menos {MIN_CANDLES} velas M2 cerradas; recibidas: {0 if df is None else len(df)}."
        )
        return result

    candles = [_candle(row) for _, row in df.iterrows()]
    observations = []
    for position, (_, row) in enumerate(df.iterrows()):
        item = candles[position]
        try:
            volume = float(row.get("volume", 0) or 0)
        except (TypeError, ValueError, OverflowError):
            volume = 0.0
        try:
            candle_from = int(float(row.get("from", row.get("at", 0)) or 0))
        except (TypeError, ValueError, OverflowError):
            candle_from = 0
        try:
            candle_to = int(float(row.get("to", 0) or 0))
        except (TypeError, ValueError, OverflowError):
            candle_to = 0
        observations.append({
            "index": position, "from": candle_from, "to": candle_to,
            "open": item["open"], "high": item["high"], "low": item["low"],
            "close": item["close"], "volume": volume,
            "range": item["range"], "body": item["body"],
            "upper_wick": item["upper_wick"], "lower_wick": item["lower_wick"],
            "body_ratio": round(item["body_ratio"], 6),
            "upper_ratio": round(item["upper_ratio"], 6),
            "lower_ratio": round(item["lower_ratio"], 6),
            "direction": item["direction"],
        })
    result["candle_observations"] = observations
    csi_period = int(config.get("csi_period", 14))
    csi_baseline_period = int(config.get("csi_baseline_period", 20))
    csi_metrics = _commodity_selection_metrics(
        df, period=csi_period, baseline_period=csi_baseline_period
    )
    csi_metrics["minimum_activity_ratio"] = float(config.get("csi_min_activity_ratio", 0.50))
    csi_metrics["confirmed"] = bool(
        csi_metrics.get("activity_ratio") is not None
        and csi_metrics["activity_ratio"] >= csi_metrics["minimum_activity_ratio"]
    )
    if csi_metrics.get("activity_ratio") is not None:
        csi_metrics["status"] = "confirmed" if csi_metrics["confirmed"] else "activity_too_low"
    result["csi_metrics"] = csi_metrics
    bollinger_period = int(config.get("bollinger_period", 20))
    bollinger_deviations = float(config.get("bollinger_deviations", 2.0))
    bollinger_metrics = _bollinger_reversal_metrics(
        candles, period=bollinger_period, deviations=bollinger_deviations
    )
    result["bollinger_metrics"] = bollinger_metrics
    if any(item["range"] <= 0 for item in candles[-10:]):
        result["reasons"].append("OHLC incompleto o rango cero en las velas recientes.")
        return result

    context = candles[-7:-1]
    last = candles[-1]
    net = context[-1]["close"] - context[0]["open"]
    context_direction = 1 if net > 0 else (-1 if net < 0 else 0)
    if not context_direction:
        result["reasons"].append("Movimiento previo demasiado neutro para determinar un posible agotamiento.")
        return result

    bodies = [item["body"] for item in context if item["body"] > 0]
    typical_body = median(bodies) if bodies else 0.0
    recent_bodies = [item["body"] for item in context[-3:]]
    recent_shrink = (
        len(recent_bodies) == 3
        and recent_bodies[-1] < recent_bodies[0]
        and recent_bodies[-1] < typical_body * 0.90
    )
    prior_rejection = (
        context[-1]["upper_ratio"] >= 0.35 if context_direction > 0
        else context[-1]["lower_ratio"] >= 0.35
    )
    last_body_ratio = context[-1]["body"] / max(typical_body, 1e-12)
    weakness = bool(last_body_ratio <= 0.82 or prior_rejection or recent_shrink)

    reversal_direction = -context_direction
    direction = "call" if reversal_direction > 0 else "put"
    csi_metrics["prior_direction_aligned"] = bool(
        (context_direction > 0 and csi_metrics.get("directional_bias") == "bullish")
        or (context_direction < 0 and csi_metrics.get("directional_bias") == "bearish")
    )
    csi_adjustment = 0.0
    activity_ratio = csi_metrics.get("activity_ratio")
    if activity_ratio is not None:
        if activity_ratio >= 1.25:
            csi_adjustment += min(5.0, (activity_ratio - 1.25) * 4.0)
        elif activity_ratio < 0.80:
            csi_adjustment -= min(4.0, (0.80 - activity_ratio) * 8.0)
    csi_adjustment += 2.0 if csi_metrics["prior_direction_aligned"] else -1.0
    csi_metrics["score_adjustment"] = round(csi_adjustment, 2)
    rejection_wick = last["lower_ratio"] if reversal_direction > 0 else last["upper_ratio"]
    close_location = (last["close"] - last["low"]) / max(last["range"], 1e-12)
    reversal_candle = (
        last["direction"] == reversal_direction
        and (close_location >= 0.55 if reversal_direction > 0 else close_location <= 0.45)
    )
    # PUT solo tras rechazo de banda superior + giro bajista; CALL solo tras
    # rechazo de banda inferior + giro alcista. La vela debe cerrar de vuelta
    # dentro de Bollinger y confirmar el cambio frente al movimiento previo.
    bollinger_reversal = bool(
        (direction == "put" and context_direction > 0 and bollinger_metrics.get("upper_rejection"))
        or (direction == "call" and context_direction < 0 and bollinger_metrics.get("lower_rejection"))
    )
    bollinger_metrics["trend_change_confirmed"] = bool(reversal_candle and bollinger_reversal)
    bollinger_metrics["confirmed"] = bool(bollinger_metrics["trend_change_confirmed"])
    bollinger_metrics["entry_direction"] = direction
    weakness_score = min(
        100.0,
        max(0.0, 1.0 - min(last_body_ratio, 1.5)) * 50.0
        + (35.0 if prior_rejection else 0.0)
        + (25.0 if recent_shrink else 0.0)
        + rejection_wick * 25.0,
    )
    result.update({
        "prior_move_direction": "ALCISTA" if context_direction > 0 else "BAJISTA",
        "candidate_direction": direction,
        "weakness_confirmed": weakness,
        "reversal_candle_confirmed": bool(reversal_candle),
        "prior_body_ratio": round(last_body_ratio, 3),
        "prior_rejection": bool(prior_rejection),
        "recent_body_shrink": bool(recent_shrink),
        "rejection_wick_ratio": round(rejection_wick, 3),
        "last_close_location": round(close_location, 3),
        "weakness_score": round(weakness_score, 1),
        "entry_structure": {
            "prior_move_direction": "ALCISTA" if context_direction > 0 else "BAJISTA",
            "weakness_body_ratio": round(last_body_ratio, 3),
            "prior_rejection": bool(prior_rejection),
            "recent_body_shrink": bool(recent_shrink),
            "reversal_direction": direction,
            "reversal_close_location": round(close_location, 3),
        },
    })
    if not csi_metrics.get("confirmed"):
        result["csi_guard_blocked"] = True
        result["reasons"].append(
            "CSI bloquea la entrada: actividad direccional/volatilidad insuficiente "
            f"(estado={csi_metrics.get('status')}, relación={csi_metrics.get('activity_ratio')})."
        )
        return result
    if not weakness:
        result["reasons"].append("Todavía no se detecta pérdida de fuerza ni rechazo suficiente.")
        return result
    if not reversal_candle:
        result["reasons"].append("Se detecta debilidad, pero la última vela aún no confirma el giro.")
        return result
    if not bollinger_reversal:
        result["bollinger_guard_blocked"] = True
        result["reasons"].append(
            "Bollinger bloquea la entrada: se exige rechazo de banda superior para PUT "
            "o banda inferior para CALL, acompañado de cambio de tendencia confirmado."
        )
        return result

    base_score = min(100.0, 45.0 + weakness_score * 0.35 + last["body_ratio"] * 20.0)
    intrabar = intrabar_observation if isinstance(intrabar_observation, dict) else {}
    def metric(name, default=0.0):
        try:
            value = float(intrabar.get(name, default))
            return value if value == value and abs(value) != float("inf") else default
        except (TypeError, ValueError, OverflowError):
            return default

    try:
        samples = int(intrabar.get("samples", 0) or 0)
    except (TypeError, ValueError):
        samples = 0
    status = str(intrabar.get("status", "unavailable")).lower()
    duration = metric("duration_seconds")
    path_efficiency = metric("path_efficiency")
    changes = int(max(0, metric("direction_changes")))
    range_pct = max(0.0, metric("range_pct"))
    net_pct = metric("net_change_pct")
    adverse = max(0.0, metric("pullback_from_high_pct") if direction == "call" else metric("rebound_from_low_pct"))
    min_duration = max(5.0, min(30.0, float(config.get("intrabar_min_duration_seconds", 8.0))))
    min_efficiency = max(0.05, min(0.60, float(config.get("reversal_min_path_efficiency", 0.08))))
    max_change_ratio = max(0.20, min(0.75, float(config.get("reversal_max_direction_change_ratio", 0.58))))
    max_retrace_ratio = max(0.25, min(0.90, float(config.get("reversal_max_adverse_retrace_ratio", 0.70))))
    change_ratio = changes / max(samples - 1, 1)
    retrace_ratio = adverse / max(range_pct, 1e-12)
    valid = status == "sampled" and samples >= 20 and intrabar.get("candle_from") is not None and duration >= min_duration
    direction_ok = net_pct > 0 if direction == "call" else net_pct < 0
    path_ok = range_pct > 0 and path_efficiency >= min_efficiency and change_ratio <= max_change_ratio and retrace_ratio <= max_retrace_ratio
    intrabar_ok = bool(valid and direction_ok and path_ok)
    result["intrabar_metrics"] = {
        "required": True,
        "confirmation_status": "confirmed" if intrabar_ok else "blocked",
        "direction_confirmed": intrabar_ok,
        "samples": samples, "required_samples": 20,
        "net_change_pct": round(net_pct, 5),
        "duration_seconds": round(duration, 2),
        "minimum_duration_seconds": min_duration,
        "path_efficiency": round(path_efficiency, 4),
        "minimum_path_efficiency": min_efficiency,
        "direction_changes": changes,
        "direction_change_ratio": round(change_ratio, 4),
        "maximum_direction_change_ratio": max_change_ratio,
        "adverse_retrace_ratio": round(retrace_ratio, 4),
        "maximum_adverse_retrace_ratio": max_retrace_ratio,
        "path_confirmed": bool(path_ok),
        "reversal_confirmed": bool(intrabar_ok),
    }
    if not intrabar_ok:
        reason = (
            "Confirmación intravela de reversión bloqueada "
            f"(estado={status}, muestras={samples}, duración={duration:.1f}s, "
            f"eficiencia={path_efficiency:.3f}, cambios={changes}, dirección={direction})."
        )
        result["intrabar_guard_blocked"] = True
        result["intrabar_guard_reason"] = reason
        result["candidates"] = [_candidate(direction, base_score, reason, weakness_score)]
        result["reasons"].append(reason)
        return result

    reason = (
        f"Reversión {('alcista' if reversal_direction > 0 else 'bajista')} confirmada: "
        f"debilidad detectada por pérdida de fuerza/rechazo y recorrido intravela validado "
        f"con {samples} muestras; CSI relativo={csi_metrics.get('activity_ratio')} "
        f"(ADXR={csi_metrics.get('adxr')}, ATR%={csi_metrics.get('atr_pct')}); "
        f"Bollinger={bollinger_metrics.get('status')} con rechazo confirmado."
    )
    score = min(100.0, max(0.0, base_score + min(15.0, path_efficiency * 20.0) + csi_adjustment))
    result["candidates"] = [_candidate(direction, score, reason, weakness_score)]
    result.update({
        "weakness_confirmed": True,
        "reversal_confirmed": True,
        "trend_confirmed": True,
        "continuity_confirmed": True,
        "intrabar_confirmed": True,
        "candidate_direction": direction,
        "candidate_logic": "DEBILIDAD_REVERSIÓN",
        "selected_logic": "DEBILIDAD_REVERSIÓN",
        "strategy": "DEBILIDAD_REVERSIÓN",
        "score": round(score, 1),
        "force_pct": round(score, 1),
        "confidence": round(score, 1),
        "signal": (direction, round(score, 1), "DEBILIDAD_REVERSIÓN"),
        "reasons": [reason],
    })
    return result


def get_reversal_analysis(df, min_force_pct=None, config=None, intrabar_observation=None):
    return _analyze(df, config, intrabar_observation)


def get_reversal_diagnostics(df, min_force_pct=None, config=None, intrabar_observation=None):
    result = get_reversal_analysis(df, min_force_pct, config, intrabar_observation)
    result.pop("signal", None)
    return result


def get_reversal_signal(df, min_force_pct=None, config=None, intrabar_observation=None):
    return get_reversal_analysis(df, min_force_pct, config, intrabar_observation).get("signal")
