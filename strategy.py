"""Estrategia M2 de presión, debilidad y reversión.

La entrada se basa en presión direccional reciente (3 de las 5 velas previas),
pérdida de fuerza y confirmación de giro en la última vela cerrada. EMA100 y
CCI20 quedan como métricas informativas; ya no son filtros obligatorios.
"""

MIN_CANDLES = 110
STRATEGY_MODE = "PRESION_DEBILIDAD_REVERSAL_M2"


def _num(row, key):
    try:
        value = float(row[key])
        if value == value and abs(value) != float("inf"):
            return value
    except (KeyError, TypeError, ValueError, OverflowError):
        pass
    return 0.0


def _candle(row):
    opening, high, low, close = (_num(row, k) for k in ("open", "high", "low", "close"))
    span = max(0.0, high - low)
    body = abs(close - opening)
    upper = max(0.0, high - max(opening, close))
    lower = max(0.0, min(opening, close) - low)
    return {
        "open": opening, "high": high, "low": low, "close": close,
        "range": span, "body": body, "upper_wick": upper, "lower_wick": lower,
        "body_ratio": body / span if span else 0.0,
        "upper_ratio": upper / span if span else 0.0,
        "lower_ratio": lower / span if span else 0.0,
        "close_location": (close - low) / span if span else 0.5,
        "direction": 1 if close > opening else (-1 if close < opening else 0),
    }


def _ema(values, period=100):
    alpha = 2.0 / (period + 1.0)
    current = float(values[0])
    for value in values[1:]:
        current = alpha * float(value) + (1.0 - alpha) * current
    return current


def history_guard_decision(outcomes, min_samples=6, max_win_rate=0.35, consecutive_losses=4):
    values = [str(v).lower() for v in (outcomes or []) if str(v).lower() in {"win", "loss"}]
    wins = sum(v == "win" for v in values)
    streak = 0
    for value in values:
        if value != "loss":
            break
        streak += 1
    rate = wins / len(values) if values else 0.0
    blocked = len(values) >= min_samples and (rate <= max_win_rate or streak >= consecutive_losses)
    return {
        "blocked": bool(blocked), "samples": len(values), "wins": wins,
        "losses": len(values) - wins, "win_rate_pct": round(rate * 100, 1),
        "consecutive_losses": streak,
        "reason": "historial_reciente_adverso" if blocked else "",
    }


def _analyze(df, config=None, intrabar_observation=None):
    result = {
        "signal": None, "reasons": [], "candidates": [],
        "strategy_mode": STRATEGY_MODE, "strategy": STRATEGY_MODE,
        "weakness_confirmed": False, "reversal_confirmed": False,
        "execution_ready": False, "execution_direction": None,
        "execution_block_reason": "no_confirmed_pressure_reversal",
        "trend_confirmed": False, "continuity_confirmed": False,
        "intrabar_observation": intrabar_observation or {},
        "intrabar_confirmed": True,
    }
    count = 0 if df is None else len(df)
    if count < MIN_CANDLES:
        result["reasons"].append(
            f"Se requieren {MIN_CANDLES} velas M2 cerradas; recibidas: {count}."
        )
        return result

    candles = [_candle(row) for _, row in df.iterrows()]
    if any(c["range"] <= 0 for c in candles[-6:]):
        result["reasons"].append("OHLC incompleto o rango cero en las últimas 6 velas.")
        return result

    # Las cinco velas anteriores describen la presión; la última confirma el giro.
    pressure = candles[-6:-1]
    reversal = candles[-1]
    down_count = sum(c["direction"] < 0 for c in pressure)
    up_count = sum(c["direction"] > 0 for c in pressure)
    down_move = pressure[0]["close"] - pressure[-1]["close"]
    up_move = pressure[-1]["close"] - pressure[0]["close"]
    prior_bodies = [c["body"] for c in pressure if c["direction"] != 0]
    avg_pressure_body = sum(prior_bodies) / len(prior_bodies) if prior_bodies else 0.0
    pressure_reference_bodies = [
        c["body"] for c in pressure[:-1]
        if c["direction"] == pressure[-1]["direction"] and c["direction"] != 0
    ]
    reference_body = (
        sum(pressure_reference_bodies) / len(pressure_reference_bodies)
        if pressure_reference_bodies else avg_pressure_body
    )
    pressure_weakening = bool(
        reference_body > 0 and pressure[-1]["body"] <= reference_body * 0.85
    )

    # La debilidad exige evidencia observable: rechazo por mecha o pérdida
    # de tamaño de la última vela de presión acompañada de recuperación del cierre.
    bullish_rejection = reversal["lower_ratio"] >= 0.20
    bearish_rejection = reversal["upper_ratio"] >= 0.20
    bullish_close_reclaim = reversal["close"] > pressure[-1]["close"]
    bearish_close_reclaim = reversal["close"] < pressure[-1]["close"]
    reversal_body_ok = reversal["body_ratio"] >= 0.25

    call_pressure = down_count >= 3 and down_move > 0
    put_pressure = up_count >= 3 and up_move > 0
    call_weakness = bullish_rejection or (pressure_weakening and bullish_close_reclaim)
    put_weakness = bearish_rejection or (pressure_weakening and bearish_close_reclaim)
    call_confirmed = call_pressure and reversal["direction"] > 0 and call_weakness and reversal_body_ok
    put_confirmed = put_pressure and reversal["direction"] < 0 and put_weakness and reversal_body_ok

    closes = [c["close"] for c in candles]
    ema100 = _ema(closes[-min(len(closes), 300):], 100)
    last = reversal
    direction = "call" if call_confirmed else ("put" if put_confirmed else None)
    result.update({
        "ema100": round(ema100, 8),
        "last_candle": {
            "open": last["open"], "high": last["high"], "low": last["low"],
            "close": last["close"], "body": round(last["body"], 8),
            "upper_wick": round(last["upper_wick"], 8),
            "lower_wick": round(last["lower_wick"], 8),
            "body_ratio": round(last["body_ratio"], 4),
            "upper_wick_ratio": round(last["upper_ratio"], 4),
            "lower_wick_ratio": round(last["lower_ratio"], 4),
            "close_location": round(last["close_location"], 4),
            "direction": "ALCISTA" if last["direction"] > 0 else ("BAJISTA" if last["direction"] < 0 else "DOJI"),
        },
        "market_structure": "REVERSIÓN ALCISTA" if call_confirmed else ("REVERSIÓN BAJISTA" if put_confirmed else "PRESIÓN SIN GIRO CONFIRMADO"),
        "ema_filter": "above" if last["close"] > ema100 else ("below" if last["close"] < ema100 else "equal"),
        "pressure_metrics": {
            "lookback_candles": 5, "bearish_candles": down_count,
            "bullish_candles": up_count, "bearish_move": round(down_move, 8),
            "bullish_move": round(up_move, 8),
            "average_pressure_body": round(avg_pressure_body, 8),
            "pressure_reference_body": round(reference_body, 8),
            "pressure_weakening": pressure_weakening,
            "reversal_body_ratio": round(last["body_ratio"], 4),
            "bullish_rejection": bullish_rejection,
            "bearish_rejection": bearish_rejection,
            "bullish_close_reclaim": bullish_close_reclaim,
            "bearish_close_reclaim": bearish_close_reclaim,
        },
        "divergences": {
            "indicator": "CCI20_INFORMATIVO",
            "bearish_divergence": False, "bullish_divergence": False,
            "bearish_convergence": False, "bullish_convergence": False,
        },
    })

    if not direction:
        reasons = []
        if down_count < 3 and up_count < 3:
            reasons.append(f"Sin presión clara: bajistas={down_count}/5, alcistas={up_count}/5.")
        elif down_count >= 3 and last["direction"] <= 0:
            reasons.append("Presión bajista detectada, pero falta vela alcista de reversión.")
        elif up_count >= 3 and last["direction"] >= 0:
            reasons.append("Presión alcista detectada, pero falta vela bajista de reversión.")
        elif down_count >= 3 and not call_weakness:
            reasons.append("Presión bajista detectada, pero no hay señal suficiente de debilidad.")
        elif up_count >= 3 and not put_weakness:
            reasons.append("Presión alcista detectada, pero no hay señal suficiente de debilidad.")
        else:
            reasons.append("La presión y el giro no coinciden; entrada descartada.")
        result["reasons"] = reasons
        result["execution_block_reason"] = reasons[0] if reasons else "no_confirmed_pressure_reversal"
        result["candidate_direction"] = "call" if down_count >= 3 else ("put" if up_count >= 3 else None)
        result["weakness_confirmed"] = bool(call_weakness if down_count >= 3 else put_weakness if up_count >= 3 else False)
        return result

    rejection = last["lower_ratio"] if direction == "call" else last["upper_ratio"]
    pressure_count = down_count if direction == "call" else up_count
    score = min(95.0, 65.0 + pressure_count * 3.0 + min(12.0, rejection * 20.0) + last["body_ratio"] * 8.0)
    reason = (
        f"Reversión {direction.upper()} confirmada: presión previa de {pressure_count}/5 velas, "
        f"debilidad verificada (rechazo o presión perdiendo fuerza), cuerpo de giro confirmado. "
        f"EMA100/CCI20 son informativos, no filtros obligatorios."
    )
    candidate = {
        "logic": STRATEGY_MODE, "direction": direction,
        "score": round(score, 1), "reason": reason,
        "weakness_score": round(max(rejection, 1.0 if (bullish_close_reclaim if direction == "call" else bearish_close_reclaim) else 0.0) * 100.0, 1),
    }
    result.update({
        "signal": (direction, round(score, 1), STRATEGY_MODE),
        "candidates": [candidate], "candidate_direction": direction,
        "candidate_logic": STRATEGY_MODE, "selected_logic": STRATEGY_MODE,
        "score": round(score, 1), "force_pct": round(score, 1),
        "confidence": round(score, 1), "reason": reason, "reasons": [reason],
        "weakness_confirmed": True, "reversal_confirmed": True,
        "execution_ready": True, "execution_direction": direction,
        "execution_block_reason": "",
        "trend_confirmed": True, "continuity_confirmed": True,
        "intrabar_confirmed": True,
        "entry_structure": {
            "open": last["open"], "close": last["close"],
            "upper_wick": last["upper_wick"], "lower_wick": last["lower_wick"],
            "body_ratio": last["body_ratio"], "close_location": last["close_location"],
            "market_structure": result["market_structure"],
            "lower_wick_ratio": last["lower_ratio"], "upper_wick_ratio": last["upper_ratio"],
            "pressure_metrics": result["pressure_metrics"],
            "ema100": ema100,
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
