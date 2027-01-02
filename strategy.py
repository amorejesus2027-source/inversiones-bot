"""Estrategia M2: presión de cinco velas, debilidad observable y reversión confirmada."""
MIN_CANDLES = 110
STRATEGY_MODE = "PRESION_DEBILIDAD_REVERSAL_M2"


def _num(row, key):
    try:
        value = float(row[key])
        return value if value == value and abs(value) != float("inf") else 0.0
    except (KeyError, TypeError, ValueError, OverflowError):
        return 0.0


def _candle(row):
    o, h, l, c = (_num(row, k) for k in ("open", "high", "low", "close"))
    span = max(0.0, h - l)
    body = abs(c - o)
    upper = max(0.0, h - max(o, c))
    lower = max(0.0, min(o, c) - l)
    return {
        "open": o, "high": h, "low": l, "close": c, "range": span, "body": body,
        "upper_wick": upper, "lower_wick": lower,
        "body_ratio": body / span if span else 0.0,
        "upper_ratio": upper / span if span else 0.0,
        "lower_ratio": lower / span if span else 0.0,
        "close_location": (c - l) / span if span else 0.5,
        "direction": 1 if c > o else (-1 if c < o else 0),
    }


def _ema(values, period=100):
    alpha = 2.0 / (period + 1.0)
    current = float(values[0])
    for value in values[1:]:
        current = alpha * float(value) + (1.0 - alpha) * current
    return current


def history_guard_decision(outcomes, min_samples=4, max_win_rate=0.55, consecutive_losses=4):
    values = [str(v).lower() for v in (outcomes or []) if str(v).lower() in {"win", "loss"}]
    wins = sum(v == "win" for v in values)
    streak = 0
    for value in values:
        if value != "loss":
            break
        streak += 1
    rate = wins / len(values) if values else 0.0
    blocked = len(values) >= min_samples and (rate <= max_win_rate or streak >= consecutive_losses)
    return {"blocked": bool(blocked), "samples": len(values), "wins": wins,
            "losses": len(values) - wins, "win_rate_pct": round(rate * 100, 1),
            "consecutive_losses": streak,
            "reason": "historial_reciente_adverso" if blocked else ""}


def _analyze(df, config=None, intrabar_observation=None):
    result = {
        "signal": None, "reasons": [], "candidates": [],
        "strategy_mode": STRATEGY_MODE, "strategy": STRATEGY_MODE,
        "weakness_confirmed": False, "reversal_confirmed": False,
        "execution_ready": False, "execution_direction": None,
        "execution_block_reason": "no_confirmed_pressure_reversal",
        "trend_confirmed": False, "continuity_confirmed": False,
        "intrabar_observation": intrabar_observation or {}, "intrabar_confirmed": True,
    }
    count = 0 if df is None else len(df)
    if count < MIN_CANDLES:
        result["reasons"] = [f"Se requieren {MIN_CANDLES} velas M2 cerradas; recibidas: {count}."]
        return result

    candles = [_candle(row) for _, row in df.iterrows()]
    if any(c["range"] <= 0 for c in candles[-6:]):
        result["reasons"] = ["OHLC incompleto o rango cero en las últimas 6 velas."]
        return result

    pressure, reversal = candles[-6:-1], candles[-1]
    down = sum(c["direction"] < 0 for c in pressure)
    up = sum(c["direction"] > 0 for c in pressure)
    down_move = pressure[0]["close"] - pressure[-1]["close"]
    up_move = pressure[-1]["close"] - pressure[0]["close"]
    pressure_direction = -1 if down >= 3 and down_move > 0 else (1 if up >= 3 and up_move > 0 else 0)

    directional_bodies = [c["body"] for c in pressure if c["direction"] == pressure_direction]
    last_pressure_is_directional = pressure[-1]["direction"] == pressure_direction
    # A countertrend last pressure candle is not a zero-sized pressure candle.
    # Only compare body shrink when the final candle still belongs to the pressure leg.
    reference_bodies = (
        directional_bodies[:-1] if last_pressure_is_directional else directional_bodies
    )
    reference_body = sum(reference_bodies) / len(reference_bodies) if reference_bodies else 0.0
    last_pressure_body = pressure[-1]["body"] if last_pressure_is_directional else 0.0
    body_shrink = bool(
        last_pressure_is_directional
        and reference_body > 0
        and last_pressure_body <= reference_body * 0.82
    )
    # Compare displacement in the last two pressure candles: weaker follow-through
    # is additional evidence, but never enough without a reversal close.
    first_leg = abs(pressure[-2]["close"] - pressure[-3]["close"])
    last_leg = abs(pressure[-1]["close"] - pressure[-2]["close"])
    momentum_fading = first_leg > 0 and last_leg <= first_leg * 0.75
    pressure_weakening = bool(body_shrink or momentum_fading)

    bullish_rejection = reversal["lower_ratio"] >= 0.22 and reversal["close_location"] >= 0.62
    bearish_rejection = reversal["upper_ratio"] >= 0.22 and reversal["close_location"] <= 0.38
    bullish_reclaim = reversal["close"] > pressure[-1]["high"]
    bearish_reclaim = reversal["close"] < pressure[-1]["low"]
    body_ok = reversal["body_ratio"] >= 0.30
    call_weakness = bullish_rejection or (pressure_weakening and bullish_reclaim)
    put_weakness = bearish_rejection or (pressure_weakening and bearish_reclaim)

    # Reject abnormal impulse candles: a very large reversal bar is often late entry.
    recent_ranges = sorted(c["range"] for c in candles[-21:-1] if c["range"] > 0)
    median_range = recent_ranges[len(recent_ranges) // 2] if recent_ranges else 0.0
    range_ok = median_range > 0 and reversal["range"] <= median_range * 2.2

    call_ok = pressure_direction == -1 and reversal["direction"] > 0 and call_weakness and body_ok and range_ok
    put_ok = pressure_direction == 1 and reversal["direction"] < 0 and put_weakness and body_ok and range_ok
    direction = "call" if call_ok else ("put" if put_ok else None)

    closes = [c["close"] for c in candles]
    ema100 = _ema(closes[-min(len(closes), 300):], 100)
    pcount = down if pressure_direction == -1 else up
    rejection = reversal["lower_ratio"] if pressure_direction == -1 else reversal["upper_ratio"]
    close_quality = reversal["close_location"] if pressure_direction == -1 else 1.0 - reversal["close_location"]
    weakness_strength = min(100.0, max(0.0, (rejection / 0.45) * 55.0 + (25.0 if pressure_weakening else 0.0) + (20.0 if (bullish_reclaim if pressure_direction == -1 else bearish_reclaim) else 0.0)))
    score = min(94.0, 58.0 + pcount * 3.0 + min(10.0, rejection * 18.0) + reversal["body_ratio"] * 8.0 + max(0.0, close_quality - 0.5) * 12.0)

    result.update({
        "ema100": round(ema100, 8),
        "last_candle": {
            "open": reversal["open"], "high": reversal["high"], "low": reversal["low"],
            "close": reversal["close"], "body": round(reversal["body"], 8),
            "upper_wick": round(reversal["upper_wick"], 8), "lower_wick": round(reversal["lower_wick"], 8),
            "body_ratio": round(reversal["body_ratio"], 4),
            "upper_wick_ratio": round(reversal["upper_ratio"], 4),
            "lower_wick_ratio": round(reversal["lower_ratio"], 4),
            "close_location": round(reversal["close_location"], 4),
            "direction": "ALCISTA" if reversal["direction"] > 0 else ("BAJISTA" if reversal["direction"] < 0 else "DOJI"),
        },
        "market_structure": "REVERSIÓN ALCISTA" if call_ok else ("REVERSIÓN BAJISTA" if put_ok else "PRESIÓN SIN GIRO CONFIRMADO"),
        "ema_filter": "above" if reversal["close"] > ema100 else ("below" if reversal["close"] < ema100 else "equal"),
        "pressure_metrics": {
            "lookback_candles": 5, "bearish_candles": down, "bullish_candles": up,
            "bearish_move": round(down_move, 8), "bullish_move": round(up_move, 8),
            "average_pressure_body": round(sum(c["body"] for c in pressure) / 5.0, 8),
            "pressure_reference_body": round(reference_body, 8),
            "pressure_weakening": pressure_weakening, "body_shrink": bool(body_shrink),
            "momentum_fading": bool(momentum_fading),
            "reversal_body_ratio": round(reversal["body_ratio"], 4),
            "bullish_rejection": bullish_rejection, "bearish_rejection": bearish_rejection,
            "bullish_close_reclaim": bullish_reclaim, "bearish_close_reclaim": bearish_reclaim,
            "median_range_20": round(median_range, 8), "reversal_range_multiple": round(reversal["range"] / median_range, 3) if median_range else None,
            "range_ok": range_ok,
        },
        "divergences": {"indicator": "CCI20_INFORMATIVO", "bearish_divergence": False,
                        "bullish_divergence": False, "bearish_convergence": False, "bullish_convergence": False},
    })

    if not direction:
        reasons = []
        if pressure_direction == 0:
            reasons.append(f"Sin presión direccional suficiente: bajistas={down}/5, alcistas={up}/5.")
        elif reversal["direction"] == 0 or (pressure_direction == -1 and reversal["direction"] < 0) or (pressure_direction == 1 and reversal["direction"] > 0):
            reasons.append("Presión detectada, pero la última vela cerrada no gira en sentido contrario.")
        elif not (call_weakness if pressure_direction == -1 else put_weakness):
            reasons.append("Falta debilidad verificable: rechazo con cierre favorable o pérdida de impulso con recuperación.")
        elif not body_ok:
            reasons.append("Cuerpo de reversión débil: no alcanza el 30% del rango.")
        elif not range_ok:
            reasons.append("Vela de reversión demasiado amplia frente a la mediana reciente; posible entrada tardía.")
        else:
            reasons.append("La estructura no confirma una reversión operable.")
        result.update({"reasons": reasons, "execution_block_reason": reasons[0],
                       "candidate_direction": "call" if pressure_direction == -1 else ("put" if pressure_direction == 1 else None),
                       "weakness_confirmed": bool(call_weakness if pressure_direction == -1 else put_weakness)})
        return result

    reason = (f"Reversión {direction.upper()} confirmada: presión {pcount}/5, debilidad observable, "
              f"cuerpo y cierre de giro válidos; rango no extendido.")
    candidate = {"logic": STRATEGY_MODE, "direction": direction, "score": round(score, 1),
                 "reason": reason, "weakness_score": round(weakness_strength, 1)}
    result.update({
        "signal": (direction, round(score, 1), STRATEGY_MODE), "candidates": [candidate],
        "candidate_direction": direction, "candidate_logic": STRATEGY_MODE, "selected_logic": STRATEGY_MODE,
        "score": round(score, 1), "force_pct": round(score, 1), "confidence": round(score, 1),
        "reason": reason, "reasons": [reason], "weakness_confirmed": True,
        "reversal_confirmed": True, "execution_ready": True, "execution_direction": direction,
        "execution_block_reason": "", "trend_confirmed": True, "continuity_confirmed": True,
        "intrabar_confirmed": True,
        "entry_structure": {
            "open": reversal["open"], "close": reversal["close"],
            "upper_wick": reversal["upper_wick"], "lower_wick": reversal["lower_wick"],
            "body_ratio": reversal["body_ratio"], "close_location": reversal["close_location"],
            "market_structure": result["market_structure"],
            "lower_wick_ratio": reversal["lower_ratio"], "upper_wick_ratio": reversal["upper_ratio"],
            "pressure_metrics": result["pressure_metrics"], "ema100": ema100,
        },
        "market_report": {"ema_100": ema100, "pressure_metrics": result["pressure_metrics"]},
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



def csi_entry_filter(direction, metrics):
    """Conservative confirmation for the normalized CSI proxy 70–80 zone.

    The proxy is not classical futures CSI. Outside this zone it is informative;
    inside it, a trade needs aligned DI, ADXR strength and non-extreme activity.
    """
    side = str(direction or "").lower()
    if side not in {"call", "put"} or not isinstance(metrics, dict):
        return {"allowed": False, "reason": "csi_data_unavailable"}
    proxy = _num(metrics, "csi_proxy")
    if not 70.0 <= proxy <= 80.0:
        return {"allowed": True, "reason": "outside_csi_70_80_observation_band", "band": "other"}
    bias = str(metrics.get("directional_bias") or "neutral").lower()
    aligned = (side == "call" and bias == "bullish") or (side == "put" and bias == "bearish")
    adxr = _num(metrics, "adxr")
    activity = _num(metrics, "activity_ratio")
    atr_pct = _num(metrics, "atr_pct")
    checks = {
        "di_aligned": aligned,
        "adxr_at_least_15": adxr >= 15.0,
        "activity_not_dead_or_extreme": 0.75 <= activity <= 1.80,
        "atr_positive": atr_pct > 0.0,
    }
    failed = [name for name, ok in checks.items() if not ok]
    return {
        "allowed": not failed, "reason": "csi_confirmed" if not failed else "csi_confirmation_failed",
        "band": "70_80", "checks": checks, "failed_checks": failed,
        "proxy": round(proxy, 4), "direction": side,
    }


STRATEGY_OPTIONS = {
    "CONTINUIDAD": "Continuidad",
    "RUPTURA": "Ruptura",
    "REVERSIÓN": "Reversión",
    "PULLBACK": "Pullback",
    "CONFLUENCIA": "Confluencia",
}
DEFAULT_STRATEGY = "REVERSIÓN"


def analyze_selected_strategy(df, selected="REVERSIÓN", config=None, intrabar_observation=None):
    """Evaluate exactly one selected M2 strategy; all signals share the execution contract."""
    mode = str(selected or DEFAULT_STRATEGY).strip().upper()
    if mode not in STRATEGY_OPTIONS:
        mode = DEFAULT_STRATEGY
    if mode == "REVERSIÓN":
        result = get_reversal_analysis(df, config=config, intrabar_observation=intrabar_observation) or {}
        if result.get("signal"):
            result["strategy_mode"] = mode
            result["strategy"] = mode
            result["signal"] = (result["signal"][0], result["signal"][1], mode)
            for candidate in result.get("candidates", []):
                candidate["logic"] = mode
            result["selected_logic"] = mode
        return result

    result = {
        "signal": None, "reasons": [], "candidates": [],
        "strategy_mode": mode, "strategy": mode, "selected_logic": mode,
        "execution_ready": False, "intrabar_observation": intrabar_observation or {},
        "intrabar_confirmed": True,
    }
    if df is None or len(df) < MIN_CANDLES:
        result["reasons"] = [f"Se requieren {MIN_CANDLES} velas M2 cerradas."]
        result["execution_block_reason"] = "insufficient_candles"
        return result
    rows = [_candle(row) for _, row in df.iterrows()]
    recent = rows[-7:]
    if any(c["range"] <= 0 for c in recent):
        result["reasons"] = ["OHLC incompleto o rango cero."]
        result["execution_block_reason"] = "invalid_ohlc"
        return result
    closes = [c["close"] for c in rows]
    ema20 = _ema(closes[-min(len(closes), 100):], 20)
    ema100 = _ema(closes[-min(len(closes), 300):], 100)
    last = recent[-1]
    prior = recent[:-1]
    avg_range = sum(c["range"] for c in rows[-21:-1]) / max(1, len(rows[-21:-1]))
    body_ratio = last["body_ratio"]
    up_count = sum(c["direction"] > 0 for c in prior[-5:])
    down_count = sum(c["direction"] < 0 for c in prior[-5:])
    trend_up = ema20 > ema100 and closes[-2] > ema20
    trend_down = ema20 < ema100 and closes[-2] < ema20
    direction = None
    structure = ""
    reason = ""
    if mode == "CONTINUIDAD":
        if trend_up and up_count >= 3 and last["direction"] > 0 and body_ratio >= .35 and last["range"] <= avg_range * 1.8:
            direction, structure = "call", "CONTINUIDAD ALCISTA"
        elif trend_down and down_count >= 3 and last["direction"] < 0 and body_ratio >= .35 and last["range"] <= avg_range * 1.8:
            direction, structure = "put", "CONTINUIDAD BAJISTA"
        reason = "Tendencia EMA20/EMA100 y cierre de continuación confirmados."
    elif mode == "RUPTURA":
        ceiling = max(c["high"] for c in prior[-5:])
        floor = min(c["low"] for c in prior[-5:])
        if last["close"] > ceiling and last["direction"] > 0 and body_ratio >= .45 and last["range"] <= avg_range * 2:
            direction, structure = "call", "RUPTURA ALCISTA"
        elif last["close"] < floor and last["direction"] < 0 and body_ratio >= .45 and last["range"] <= avg_range * 2:
            direction, structure = "put", "RUPTURA BAJISTA"
        reason = "Cierre fuera del rango de las cinco velas anteriores."
    elif mode == "PULLBACK":
        pullback_up = trend_up and any(c["direction"] < 0 for c in prior[-3:])
        pullback_down = trend_down and any(c["direction"] > 0 for c in prior[-3:])
        if pullback_up and last["direction"] > 0 and last["close"] > prior[-1]["high"] and body_ratio >= .30:
            direction, structure = "call", "PULLBACK ALCISTA"
        elif pullback_down and last["direction"] < 0 and last["close"] < prior[-1]["low"] and body_ratio >= .30:
            direction, structure = "put", "PULLBACK BAJISTA"
        reason = "Retroceso reciente y recuperación confirmada por cierre."
    elif mode == "CONFLUENCIA":
        bullish = trend_up and up_count >= 3 and last["direction"] > 0 and body_ratio >= .40 and last["close"] > prior[-1]["high"]
        bearish = trend_down and down_count >= 3 and last["direction"] < 0 and body_ratio >= .40 and last["close"] < prior[-1]["low"]
        if bullish:
            direction, structure = "call", "CONFLUENCIA ALCISTA"
        elif bearish:
            direction, structure = "put", "CONFLUENCIA BAJISTA"
        reason = "Alineación de tendencia, presión y confirmación de precio."
    if direction:
        score = min(94.0, 78.0 + (body_ratio * 12.0) + (4.0 if trend_up and direction == "call" or trend_down and direction == "put" else 0.0))
        if score < 85.0:
            direction = None
    if not direction:
        result.update({"reasons": [reason or "No se confirmó la condición de entrada."],
                       "execution_block_reason": "strategy_conditions_not_met",
                       "candidate_direction": None, "execution_ready": False,
                       "ema20": round(ema20, 8), "ema100": round(ema100, 8)})
        return result
    price = last["close"]
    score = round(score, 1)
    candidate = {"logic": mode, "direction": direction, "score": score, "reason": reason}
    result.update({
        "signal": (direction, score, mode), "candidates": [candidate],
        "candidate_direction": direction, "execution_direction": direction,
        "score": score, "force_pct": score, "confidence": score,
        "execution_ready": True, "execution_block_reason": "",
        "market_structure": structure,
        "entry_structure": {"open": last["open"], "close": price, "market_structure": structure,
                            "body_ratio": body_ratio, "ema20": ema20, "ema100": ema100},
        "trend_confirmed": True, "continuity_confirmed": True,
        "weakness_confirmed": True, "reversal_confirmed": True,
        "reason": reason, "reasons": [reason],
    })
    return result
