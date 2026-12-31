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
    rejection_wick = last["lower_ratio"] if reversal_direction > 0 else last["upper_ratio"]
    close_location = (last["close"] - last["low"]) / max(last["range"], 1e-12)
    reversal_candle = (
        last["direction"] == reversal_direction
        and (close_location >= 0.55 if reversal_direction > 0 else close_location <= 0.45)
    )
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
    if not weakness:
        result["reasons"].append("Todavía no se detecta pérdida de fuerza ni rechazo suficiente.")
        return result
    if not reversal_candle:
        result["reasons"].append("Se detecta debilidad, pero la última vela aún no confirma el giro.")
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
        f"con {samples} muestras."
    )
    score = min(100.0, base_score + min(15.0, path_efficiency * 20.0))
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
