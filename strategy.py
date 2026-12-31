"""Estrategia M5: continuidad de tendencia confirmada.

Solo busca operar a favor del impulso existente. No calcula debilidad para
buscar giros ni genera señales de reversión. La vela cerrada debe continuar
la dirección dominante y superar la validación intravela; bot.py vuelve a
confirmar el movimiento vivo antes de enviar la orden.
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


def _candidate(direction, score, reason, continuity):
    return {
        "logic": "CONTINUIDAD_TENDENCIA",
        "direction": direction,
        "score": round(max(0.0, min(100.0, score)), 1),
        "reason": reason,
        "continuity_score": round(continuity, 1),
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
    """Busca continuidad del impulso en la última vela M5 cerrada."""
    config = config or {}
    result = {
        "signal": None, "reasons": [], "candidates": [],
        "strategy_mode": "CONTINUIDAD_TENDENCIA",
        "trend_confirmed": False, "continuity_confirmed": False,
        "intrabar_observation": intrabar_observation or {},
        "intrabar_confirmed": False,
        "intrabar_metrics": {"required": True, "direction_confirmed": False, "confirmation_status": "awaiting_sample"},
        "candle_observations": [],
    }
    if df is None or len(df) < MIN_CANDLES:
        result["reasons"].append(
            f"Se requieren al menos {MIN_CANDLES} velas M5 cerradas; recibidas: {0 if df is None else len(df)}."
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
    if any(item["range"] <= 0 for item in candles[-10:]):
        result["reasons"].append("OHLC incompleto o rango cero en las velas recientes.")
        return result

    last = candles[-1]
    context = candles[-9:-1]
    if len(context) < 6:
        result["reasons"].append("No hay suficientes velas para medir continuidad.")
        return result

    weighted = sum(item["direction"] * item["body"] for item in context)
    net = context[-1]["close"] - context[0]["open"]
    trend_direction = 1 if weighted > 0 and net > 0 else (-1 if weighted < 0 and net < 0 else 0)
    if not trend_direction:
        result["reasons"].append("No existe una dirección dominante suficientemente definida.")
        return result

    aligned_count = sum(item["direction"] == trend_direction for item in context)
    alignment = aligned_count / len(context)
    total_range = sum(item["range"] for item in context)
    efficiency = abs(net) / max(total_range, 1e-12)
    body_strength = last["body_ratio"]
    close_location = (
        (last["close"] - last["low"]) / max(last["range"], 1e-12)
    )
    continuation_candle = (
        last["direction"] == trend_direction
        and body_strength >= max(0.25, min(0.75, float(config.get("continuation_body_min_ratio", 0.32))))
        and (close_location >= 0.65 if trend_direction > 0 else close_location <= 0.35)
    )
    # Continuidad ponderada: mide alineación, presión real de cuerpos,
    # ubicación del cierre y eficiencia del desplazamiento. Evita que una
    # vela aislada o una secuencia de cuerpos pequeños infle el puntaje.
    directional_body = sum(
        item["body"] * item["direction"] for item in context
    )
    total_body = sum(item["body"] for item in context)
    directional_pressure = (
        max(0.0, min(1.0, directional_body * trend_direction / max(total_body, 1e-12)))
        if total_body > 0 else 0.0
    )
    directional_close = close_location if trend_direction > 0 else 1.0 - close_location
    continuity_score = (
        min(1.0, alignment / 0.875) * 30.0
        + directional_pressure * 25.0
        + min(1.0, body_strength / 0.60) * 20.0
        + directional_close * 15.0
        + min(1.0, efficiency / 0.55) * 10.0
    )
    minimum_score = max(45.0, min(85.0, float(config.get("continuity_min_score", 60.0))))
    minimum_pressure = max(0.10, min(0.60, float(config.get("continuity_min_directional_pressure", 0.20))))
    pressure_confirmed = directional_pressure >= minimum_pressure
    direction = "call" if trend_direction > 0 else "put"
    result.update({
        "trend_direction": "ALCISTA" if trend_direction > 0 else "BAJISTA",
        "prior_pressure_direction": "ALCISTA" if trend_direction > 0 else "BAJISTA",
        "aligned_candles": aligned_count,
        "context_candles": len(context),
        "trend_efficiency": round(efficiency, 3),
        "directional_body_pressure": round(directional_pressure, 3),
        "minimum_directional_pressure": round(minimum_pressure, 3),
        "continuity_score": round(continuity_score, 1),
        "trend_confirmed": bool(alignment >= 0.625 and pressure_confirmed),
        "continuity_confirmed": bool(continuation_candle and pressure_confirmed and continuity_score >= minimum_score),
        "last_force_pct": round(body_strength * 100, 1),
        "bullish_count": sum(item["direction"] > 0 for item in candles[-10:]),
        "bearish_count": sum(item["direction"] < 0 for item in candles[-10:]),
        "doji_count": sum(item["direction"] == 0 for item in candles[-10:]),
        "entry_structure": {
            "trend_direction": "ALCISTA" if trend_direction > 0 else "BAJISTA",
            "aligned_candles": aligned_count,
            "context_candles": len(context),
            "continuation_body_ratio": round(body_strength, 3),
            "close_location": round(close_location, 3),
            "trend_efficiency": round(efficiency, 3),
            "directional_body_pressure": round(directional_pressure, 3),
            "minimum_directional_pressure": round(minimum_pressure, 3),
        },
    })
    if not pressure_confirmed:
        result["reasons"].append(
            f"Presión direccional insuficiente: {directional_pressure:.3f}; mínimo {minimum_pressure:.3f}."
        )
        result["candidate_direction"] = direction
        result["candidate_logic"] = "CONTINUIDAD_TENDENCIA"
        result["candidates"] = [_candidate(direction, continuity_score, result["reasons"][-1], continuity_score)]
        return result
    if not continuation_candle:
        result["reasons"].append("La última vela cerrada no confirma continuidad del impulso dominante.")
        return result
    if continuity_score < minimum_score:
        result["reasons"].append(
            f"Continuidad insuficiente: {continuity_score:.1f}/100; mínimo {minimum_score:.1f}."
        )
        result["candidate_direction"] = direction
        result["candidate_logic"] = "CONTINUIDAD_TENDENCIA"
        result["candidates"] = [_candidate(direction, continuity_score, result["reasons"][-1], continuity_score)]
        return result

    # La vela que confirma continuidad también debe mostrar un recorrido intravela
    # coherente; si faltan datos o la trayectoria se contradice, no hay señal.
    intrabar = intrabar_observation if isinstance(intrabar_observation, dict) else {}
    try:
        samples = int(intrabar.get("samples", 0) or 0)
    except (TypeError, ValueError):
        samples = 0
    status = str(intrabar.get("status", "unavailable")).lower()
    def metric(name, default=0.0):
        try:
            value = float(intrabar.get(name, default))
            return value if value == value and abs(value) != float("inf") else default
        except (TypeError, ValueError, OverflowError):
            return default

    duration = metric("duration_seconds")
    path_efficiency = metric("path_efficiency")
    changes = int(max(0, metric("direction_changes")))
    range_pct = max(0.0, metric("range_pct"))
    adverse = max(0.0, metric("pullback_from_high_pct") if direction == "call" else metric("rebound_from_low_pct"))
    min_duration = max(5.0, min(30.0, float(config.get("intrabar_min_duration_seconds", 8.0))))
    min_efficiency = max(0.10, min(0.80, float(config.get("intrabar_min_path_efficiency", 0.28))))
    max_change_ratio = max(0.15, min(0.60, float(config.get("intrabar_max_direction_change_ratio", 0.35))))
    max_retrace_ratio = max(0.20, min(0.80, float(config.get("intrabar_max_adverse_retrace_ratio", 0.55))))
    change_ratio = changes / max(samples - 1, 1)
    retrace_ratio = adverse / max(range_pct, 1e-12)
    valid = status == "sampled" and samples >= 20 and intrabar.get("candle_from") is not None and duration >= min_duration
    net_pct = metric("net_change_pct")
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
        "continuity_confirmed": bool(path_ok),
    }
    if not intrabar_ok:
        reason = (
            "Confirmación de continuidad intravela bloqueada "
            f"(estado={status}, muestras={samples}, duración={duration:.1f}s, "
            f"eficiencia={path_efficiency:.3f}, cambios={changes}, dirección={direction})."
        )
        result["intrabar_guard_blocked"] = True
        result["intrabar_guard_reason"] = reason
        result["candidate_direction"] = direction
        result["candidate_logic"] = "CONTINUIDAD_TENDENCIA"
        result["candidates"] = [_candidate(direction, continuity_score, reason, continuity_score)]
        result["reasons"].append(reason)
        return result

    reason = (
        f"Continuidad {('alcista' if direction == 'call' else 'bajista')} confirmada: "
        f"{aligned_count}/{len(context)} velas alineadas, puntuación {continuity_score:.1f}/100 "
        f"y recorrido intravela validado con {samples} muestras."
    )
    candidate = _candidate(direction, continuity_score, reason, continuity_score)
    result["candidates"] = [candidate]
    result.update({
        "candidate_direction": direction,
        "candidate_logic": "CONTINUIDAD_TENDENCIA",
        "selected_logic": "CONTINUIDAD_TENDENCIA",
        "strategy": "CONTINUIDAD_TENDENCIA",
        "score": round(continuity_score, 1),
        "force_pct": round(continuity_score, 1),
        "confidence": round(continuity_score, 1),
        "signal": (direction, round(continuity_score, 1), "CONTINUIDAD_TENDENCIA"),
        "reasons": [reason],
    })
    return result


def get_reversal_analysis(df, min_force_pct=None, config=None, intrabar_observation=None):
    """Nombre compatible con bot.py; el análisis ejecutado es continuidad, no reversión."""
    return _analyze(df, config, intrabar_observation)


def get_reversal_diagnostics(df, min_force_pct=None, config=None, intrabar_observation=None):
    result = get_reversal_analysis(df, min_force_pct, config, intrabar_observation)
    result.pop("signal", None)
    return result


def get_reversal_signal(df, min_force_pct=None, config=None, intrabar_observation=None):
    return get_reversal_analysis(df, min_force_pct, config, intrabar_observation).get("signal")
