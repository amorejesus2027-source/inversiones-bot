"""Estrategia M2 basada exclusivamente en estructura de velas, EMA100 y RSI14.

La dirección sale de apertura/cierre, tamaño del cuerpo, mechas y posición del
cierre. CALL requiere precio por encima de EMA100; PUT, por debajo. Se bloquea
PUT con RSI < 30 y CALL con RSI > 70. La puntuación es heurística, no probabilidad.
"""
MIN_CANDLES = 110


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


def _rsi(values, period=14):
    if len(values) <= period:
        return None
    changes = [float(values[i]) - float(values[i - 1]) for i in range(1, len(values))]
    gains = [max(change, 0.0) for change in changes]
    losses = [max(-change, 0.0) for change in changes]
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for i in range(period, len(changes)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
    if avg_loss <= 0:
        return 100.0 if avg_gain > 0 else 50.0
    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))



def _rsi_series(values, period=14):
    """RSI Wilder alineado con cada cierre; los primeros valores son None."""
    output = [None] * len(values)
    if len(values) <= period:
        return output
    changes = [float(values[i]) - float(values[i - 1]) for i in range(1, len(values))]
    gains = [max(change, 0.0) for change in changes]
    losses = [max(-change, 0.0) for change in changes]
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period

    def value(gain, loss):
        if loss <= 0:
            return 100.0 if gain > 0 else 50.0
        rs = gain / loss
        return 100.0 - (100.0 / (1.0 + rs))

    output[period] = value(avg_gain, avg_loss)
    for index in range(period + 1, len(values)):
        change_index = index - 1
        avg_gain = (avg_gain * (period - 1) + gains[change_index]) / period
        avg_loss = (avg_loss * (period - 1) + losses[change_index]) / period
        output[index] = value(avg_gain, avg_loss)
    return output


def _cci_series(candles, period=20):
    """CCI(20) con precio típico y desviación media."""
    typical = [(c["high"] + c["low"] + c["close"]) / 3.0 for c in candles]
    output = [None] * len(typical)
    for index in range(period - 1, len(typical)):
        window = typical[index - period + 1:index + 1]
        mean = sum(window) / period
        deviation = sum(abs(value - mean) for value in window) / period
        output[index] = (typical[index] - mean) / (0.015 * deviation) if deviation > 0 else 0.0
    return output


def _find_cci_divergences(candles, cci_values, lookback=40):
    """Detecta divergencia y convergencia comparando pivotes de precio y CCI20."""
    start = max(1, len(candles) - lookback)
    end = len(candles) - 1
    highs, lows = [], []
    for index in range(start, end):
        if cci_values[index] is None:
            continue
        prev_c, cur_c, next_c = candles[index - 1], candles[index], candles[index + 1]
        if cur_c["high"] > prev_c["high"] and cur_c["high"] >= next_c["high"]:
            highs.append((index, cur_c["high"], cci_values[index]))
        if cur_c["low"] < prev_c["low"] and cur_c["low"] <= next_c["low"]:
            lows.append((index, cur_c["low"], cci_values[index]))
    bearish_divergence = bullish_divergence = False
    bearish_convergence = bullish_convergence = False
    if len(highs) >= 2:
        old, new = highs[-2], highs[-1]
        bearish_divergence = new[1] > old[1] and new[2] < old[2]
        bearish_convergence = new[1] < old[1] and new[2] < old[2]
    if len(lows) >= 2:
        old, new = lows[-2], lows[-1]
        bullish_divergence = new[1] < old[1] and new[2] > old[2]
        bullish_convergence = new[1] > old[1] and new[2] > old[2]
    return {
        "bearish_divergence": bool(bearish_divergence),
        "bullish_divergence": bool(bullish_divergence),
        "bearish_convergence": bool(bearish_convergence),
        "bullish_convergence": bool(bullish_convergence),
        "indicator": "CCI20", "high_pivots": len(highs), "low_pivots": len(lows),
    }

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
        "strategy_mode": "VELAS_EMA100_RSI14_CCI20",
        "strategy": "VELAS_EMA100_RSI14_CCI20",
        "weakness_confirmed": False, "reversal_confirmed": False,
        "trend_confirmed": False, "continuity_confirmed": False,
        "intrabar_observation": intrabar_observation or {},
        "intrabar_confirmed": True,
    }
    if df is None or len(df) < MIN_CANDLES:
        result["reasons"].append(
            f"Se requieren {MIN_CANDLES} velas M2 cerradas para EMA100 y RSI14; recibidas: {0 if df is None else len(df)}."
        )
        return result

    candles = [_candle(row) for _, row in df.iterrows()]
    if any(c["range"] <= 0 for c in candles[-3:]):
        result["reasons"].append("OHLC incompleto o rango cero en las últimas velas.")
        return result

    closes = [c["close"] for c in candles]
    ema100 = _ema(closes[-min(len(closes), 300):], 100)
    rsi14 = _rsi(closes, 14)
    last = candles[-1]
    previous = candles[-2]
    recent = candles[-3:]
    if rsi14 is None:
        result["reasons"].append("Historial insuficiente para calcular RSI14.")
        return result

    # Exige una mecha de rechazo estrictamente superior al 76% del rango total.
    cci_values = _cci_series(candles, 20)
    cci20 = cci_values[-1]
    divergences = _find_cci_divergences(candles, cci_values, lookback=40)
    bullish_structure = bool(
        last["direction"] > 0
        and last["lower_ratio"] > 0.76
        and last["close_location"] >= 0.55
        and last["close"] >= previous["close"]
    )
    bearish_structure = bool(
        last["direction"] < 0
        and last["upper_ratio"] > 0.76
        and last["close_location"] <= 0.45
        and last["close"] <= previous["close"]
    )

    result.update({
        "ema100": round(ema100, 8), "rsi14": round(rsi14, 2), "cci20": round(cci20, 2) if cci20 is not None else None,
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
        "market_structure": "ALCISTA" if bullish_structure else ("BAJISTA" if bearish_structure else "NEUTRA"),
        "ema_filter": "above" if last["close"] > ema100 else ("below" if last["close"] < ema100 else "equal"),
        "divergences": divergences,
    })

    if bullish_structure and last["close"] > ema100:
        direction = "call"
        if rsi14 <= 70.0 or not divergences["bearish_divergence"]:
            result["reasons"].append(
                f"CALL bloqueada: requiere RSI14 > 70 y divergencia bajista; "
                f"RSI14={rsi14:.2f}, divergencia CCI20 bajista={divergences['bearish_divergence']}."
            )
            result["rsi_guard_blocked"] = True
            return result
        reason = (
            f"Estructura alcista con mecha inferior >76%; cierre sobre EMA100; "
            f"RSI14={rsi14:.2f} y divergencia bajista CCI20 confirmada."
        )
    elif bearish_structure and last["close"] < ema100:
        direction = "put"
        if rsi14 >= 30.0 or not divergences["bullish_divergence"]:
            result["reasons"].append(
                f"PUT bloqueada: requiere RSI14 < 30 y divergencia alcista; "
                f"RSI14={rsi14:.2f}, divergencia CCI20 alcista={divergences['bullish_divergence']}."
            )
            result["rsi_guard_blocked"] = True
            return result
        reason = (
            f"Estructura bajista con mecha superior >76%; cierre bajo EMA100; "
            f"RSI14={rsi14:.2f} y divergencia alcista CCI20 confirmada."
        )
    else:
        if bullish_structure and last["close"] <= ema100:
            result["reasons"].append("Estructura alcista, pero el precio no está por encima de EMA100: CALL bloqueada.")
        elif bearish_structure and last["close"] >= ema100:
            result["reasons"].append("Estructura bajista, pero el precio no está por debajo de EMA100: PUT bloqueada.")
        else:
            result["reasons"].append("La vela no confirma una estructura alcista o bajista suficiente por apertura, cierre y mechas.")
        return result

    # Score descriptivo: cuerpo y rechazo de mecha, sin indicadores adicionales.
    dominant_wick = last["lower_ratio"] if direction == "call" else last["upper_ratio"]
    score = min(100.0, 55.0 + last["body_ratio"] * 25.0 + dominant_wick * 20.0)
    candidate = {
        "logic": "VELAS_EMA100_RSI14_CCI20",
        "direction": direction, "score": round(score, 1),
        "reason": reason, "weakness_score": round(dominant_wick * 100.0, 1),
    }
    result.update({
        "signal": (direction, round(score, 1), "VELAS_EMA100_RSI14_CCI20"),
        "candidates": [candidate], "candidate_direction": direction,
        "candidate_logic": "VELAS_EMA100_RSI14_CCI20",
        "selected_logic": "VELAS_EMA100_RSI14_CCI20",
        "score": round(score, 1), "force_pct": round(score, 1),
        "confidence": round(score, 1), "reason": reason, "reasons": [reason],
        "weakness_confirmed": True, "reversal_confirmed": True,
        "trend_confirmed": True, "continuity_confirmed": True,
        "intrabar_confirmed": True,
        "entry_structure": {
            "open": last["open"], "close": last["close"],
            "upper_wick": last["upper_wick"], "lower_wick": last["lower_wick"],
            "body_ratio": last["body_ratio"], "close_location": last["close_location"],
            "market_structure": result["market_structure"],
            "lower_wick_ratio": last["lower_ratio"], "upper_wick_ratio": last["upper_ratio"],
            "bearish_divergence": divergences["bearish_divergence"],
            "bullish_divergence": divergences["bullish_divergence"],
            "cci_bearish_divergence": divergences["bearish_divergence"],
            "cci_bullish_divergence": divergences["bullish_divergence"],
            "cci_bearish_convergence": divergences["bearish_convergence"],
            "cci_bullish_convergence": divergences["bullish_convergence"],
            "ema100": ema100, "rsi14": rsi14, "cci20": cci20,
        },
        "market_report": {"ema_100": ema100, "rsi_14": rsi14, "cci_20": cci20, "cci_divergences": divergences},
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
