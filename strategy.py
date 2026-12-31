"""Estrategia M1: detección de debilidad del precio y reversión confirmada.

No utiliza estrategias de continuación, rupturas ni conteos fijos de 4/5 velas.
La debilidad prepara la señal; la vela cerrada contraria confirma la reversión.
La estrategia exige continuidad intravela (duración, eficiencia, cambios de dirección y retroceso adverso); bot.py valida la vela viva final y la orden.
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
        "body_ratio": body / candle_range if candle_range else 0.0,
        "upper_ratio": upper / candle_range if candle_range else 0.0,
        "lower_ratio": lower / candle_range if candle_range else 0.0,
        "direction": 1 if close > opening else (-1 if close < opening else 0),
    }


def _candidate(direction, score, reason, weakness):
    return {
        "logic": "DEBILIDAD_Y_REVERSIÓN",
        "direction": direction,
        "score": round(max(0.0, min(100.0, score)), 1),
        "reason": reason,
        "weakness_score": round(weakness, 1),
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
    """Detecta pérdida dinámica de impulso y confirma únicamente reversiones M1."""
    config = config or {}
    result = {
        "signal": None, "reasons": [], "candidates": [],
        "strategy_mode": "DEBILIDAD_PRECIO_Y_REVERSIÓN",
        "weakness_detected": False, "reversal_confirmed": False,
        "intrabar_observation": intrabar_observation or {},
        "intrabar_confirmed": False,
        "intrabar_metrics": {"direction_confirmed": False, "confirmation_status": "awaiting_live_open"},
        "candle_observations": [],
    }
    if df is None or len(df) < MIN_CANDLES:
        result["reasons"].append(
            f"Se requieren al menos {MIN_CANDLES} velas M1 cerradas; recibidas: {0 if df is None else len(df)}."
        )
        return result

    candles = [_candle(row) for _, row in df.iterrows()]
    # Registro completo de cada vela recibida para auditoría y mejora futura.
    # Se conservan timestamps y OHLCV; no se utilizan para relajar filtros.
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
    previous = candles[-2]
    prior = candles[-9:-1]
    if len(prior) < 6:
        result["reasons"].append("No hay contexto suficiente para evaluar debilidad.")
        return result

    # Dirección previa por avance neto y cuerpos ponderados, sin exigir
    # una secuencia fija de velas consecutivas del mismo color.
    weighted = sum(item["direction"] * item["body"] for item in prior)
    net = prior[-1]["close"] - prior[0]["open"]
    trend_direction = 1 if weighted > 0 and net > 0 else (-1 if weighted < 0 and net < 0 else 0)
    if not trend_direction:
        result["reasons"].append("No existe un impulso previo suficientemente definido.")
        return result

    recent = prior[-3:]
    earlier = prior[:-3]
    recent_body = median([item["body"] for item in recent]) if recent else 0.0
    earlier_body = median([item["body"] for item in earlier]) if earlier else 0.0
    body_contraction = max(0.0, min(1.0, 1.0 - recent_body / earlier_body)) if earlier_body > 0 else 0.0
    trend_wick = (
        median([item["upper_ratio"] for item in recent])
        if trend_direction > 0 else median([item["lower_ratio"] for item in recent])
    )
    prior_total_range = sum(item["range"] for item in prior)
    prior_efficiency = abs(net) / max(prior_total_range, 1e-12)
    progress_stall = max(0.0, min(1.0, 1.0 - prior_efficiency / 0.55))
    opposite_count = sum(item["direction"] == -trend_direction for item in recent)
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
        "bullish_count": sum(item["direction"] > 0 for item in candles[-10:]),
        "bearish_count": sum(item["direction"] < 0 for item in candles[-10:]),
        "doji_count": sum(item["direction"] == 0 for item in candles[-10:]),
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

    body_min = max(0.25, min(0.75, float(config.get("reversal_body_min_ratio", 0.32))))
    midpoint = (previous["open"] + previous["close"]) / 2.0
    if trend_direction > 0:
        direction = "put"
        reversal_confirmed = (
            last["direction"] < 0 and last["body_ratio"] >= body_min
            and last["close"] < midpoint
            and (last["close"] < previous["low"] or last["upper_ratio"] >= 0.22)
        )
    else:
        direction = "call"
        reversal_confirmed = (
            last["direction"] > 0 and last["body_ratio"] >= body_min
            and last["close"] > midpoint
            and (last["close"] > previous["high"] or last["lower_ratio"] >= 0.22)
        )

    result["reversal_confirmed"] = bool(reversal_confirmed)
    if not reversal_confirmed:
        result["reasons"].append(
            "Hay debilidad del impulso, pero todavía no existe una vela contraria con confirmación de reversión."
        )
        return result

    # El análisis intravela de la vela que acaba de cerrar es obligatorio.
    # Sin muestras suficientes, o si el movimiento neto intravela contradice
    # la reversión OHLC, la señal no puede convertirse en una orden.
    intrabar = intrabar_observation if isinstance(intrabar_observation, dict) else {}
    try:
        intrabar_samples = int(intrabar.get("samples", 0) or 0)
    except (TypeError, ValueError):
        intrabar_samples = 0
    intrabar_status = str(intrabar.get("status", "unavailable")).lower()
    try:
        intrabar_net_pct = float(intrabar.get("net_change_pct"))
    except (TypeError, ValueError):
        intrabar_net_pct = 0.0
    def _metric(name, default=0.0):
        try:
            value = float(intrabar.get(name, default))
            return value if value == value and abs(value) != float("inf") else default
        except (TypeError, ValueError, OverflowError):
            return default

    intrabar_duration = _metric("duration_seconds")
    intrabar_efficiency = _metric("path_efficiency")
    intrabar_changes = int(max(0, _metric("direction_changes")))
    intrabar_range_pct = max(0.0, _metric("range_pct"))
    adverse_retrace_pct = max(
        0.0,
        _metric("pullback_from_high_pct") if direction == "call"
        else _metric("rebound_from_low_pct")
    )
    min_duration = max(5.0, min(30.0, float(config.get("intrabar_min_duration_seconds", 8.0))))
    min_efficiency = max(0.10, min(0.80, float(config.get("intrabar_min_path_efficiency", 0.28))))
    max_change_ratio = max(0.15, min(0.60, float(config.get("intrabar_max_direction_change_ratio", 0.35))))
    max_retrace_ratio = max(0.20, min(0.80, float(config.get("intrabar_max_adverse_retrace_ratio", 0.55))))
    change_ratio = intrabar_changes / max(intrabar_samples - 1, 1)
    retrace_ratio = adverse_retrace_pct / max(intrabar_range_pct, 1e-12)

    intrabar_valid = (
        intrabar_status == "sampled"
        and intrabar_samples >= 20
        and intrabar.get("candle_from") is not None
        and intrabar_duration >= min_duration
    )
    intrabar_direction_ok = (
        (direction == "call" and intrabar_net_pct > 0)
        or (direction == "put" and intrabar_net_pct < 0)
    )
    # Fail closed: sin rango medible no se puede calcular retroceso fiable.
    continuity_ok = (
        intrabar_range_pct > 0
        and intrabar_efficiency >= min_efficiency
        and change_ratio <= max_change_ratio
        and retrace_ratio <= max_retrace_ratio
    )
    result["intrabar_metrics"] = {
        "required": True,
        "confirmation_status": "confirmed" if intrabar_valid and intrabar_direction_ok and continuity_ok else "blocked",
        "direction_confirmed": bool(intrabar_valid and intrabar_direction_ok and continuity_ok),
        "samples": intrabar_samples,
        "net_change_pct": round(intrabar_net_pct, 5),
        "required_samples": 20,
        "duration_seconds": round(intrabar_duration, 2),
        "minimum_duration_seconds": min_duration,
        "path_efficiency": round(intrabar_efficiency, 4),
        "minimum_path_efficiency": min_efficiency,
        "direction_changes": intrabar_changes,
        "direction_change_ratio": round(change_ratio, 4),
        "maximum_direction_change_ratio": max_change_ratio,
        "adverse_retrace_pct": round(adverse_retrace_pct, 5),
        "adverse_retrace_ratio": round(retrace_ratio, 4),
        "maximum_adverse_retrace_ratio": max_retrace_ratio,
        "continuity_confirmed": bool(continuity_ok),
    }
    if not intrabar_valid or not intrabar_direction_ok or not continuity_ok:
        reason = (
            "Confirmación intravela bloqueada por continuidad insuficiente "
            f"(estado={intrabar_status}, muestras={intrabar_samples}, "
            f"duración={intrabar_duration:.2f}s, eficiencia={intrabar_efficiency:.4f}, "
            f"cambios={intrabar_changes}, retroceso_adverso={retrace_ratio:.3f}, "
            f"dirección={direction})."
        )
        result["intrabar_guard_blocked"] = True
        result["intrabar_guard_reason"] = reason
        result["reasons"].append(reason)
        result["candidate_direction"] = direction
        result["candidate_logic"] = "DEBILIDAD_Y_REVERSIÓN"
        result["candidates"] = [_candidate(direction, 0.0, reason, weakness_score)]
        result["signal"] = None
        return result

    score = min(96.0, 48.0 + weakness_score * 0.32 + last["body_ratio"] * 18.0)
    reason = (
        f"Debilidad {prior_direction.lower()} detectada ({weakness_score:.1f}/100), "
        f"reversión {'bajista' if direction == 'put' else 'alcista'} confirmada en M1 "
        f"y análisis intravela validado con {intrabar_samples} muestras."
    )
    candidate = _candidate(direction, score, reason, weakness_score)
    candidate.update({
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
    """Calcula diagnóstico y señal de debilidad/reversión en una sola evaluación."""
    return _analyze(df, config, intrabar_observation)


def get_reversal_diagnostics(df, min_force_pct=None, config=None, intrabar_observation=None):
    result = get_reversal_analysis(df, min_force_pct, config, intrabar_observation)
    result.pop("signal", None)
    return result


def get_reversal_signal(df, min_force_pct=None, config=None, intrabar_observation=None):
    return get_reversal_analysis(df, min_force_pct, config, intrabar_observation).get("signal")
