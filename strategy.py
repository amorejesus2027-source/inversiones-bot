"""Estrategia M1 de continuidad con filtros EMA, RSI y soporte/resistencia.

La fuerza es el porcentaje real del cuerpo respecto al rango de la última vela.
Una fuerza exactamente igual a 70.0% cumple el umbral; cualquier valor inferior no.
La dirección no se invierte: vela alcista + tendencia alcista = CALL;
vela bajista + tendencia bajista = PUT.
"""

import pandas as pd

MIN_FORCE_PCT = 70.0
MIN_CANDLES = 40
SR_WINDOW = 5
SR_TOLERANCE = 0.002  # 0.2%
RSI_PERIOD = 5
RSI_CALL_MAX = 70.0
RSI_PUT_MIN = 30.0


def body(candle):
    return abs(float(candle["close"]) - float(candle["open"]))


def range_c(candle):
    return float(candle["high"]) - float(candle["low"])


def bullish(candle):
    return float(candle["close"]) > float(candle["open"])


def bearish(candle):
    return float(candle["close"]) < float(candle["open"])


def detectar_soportes(df, ventana=SR_WINDOW):
    """Devuelve mínimos locales confirmados por velas a ambos lados."""
    niveles = []
    if df is None or len(df) < (ventana * 2 + 1):
        return niveles
    lows = pd.to_numeric(df["low"], errors="coerce").reset_index(drop=True)
    for i in range(ventana, len(lows) - ventana):
        valor = lows.iloc[i]
        tramo = lows.iloc[i - ventana:i + ventana + 1]
        if pd.notna(valor) and valor > 0 and valor == tramo.min():
            niveles.append(float(valor))
    return niveles


def detectar_resistencias(df, ventana=SR_WINDOW):
    """Devuelve máximos locales confirmados por velas a ambos lados."""
    niveles = []
    if df is None or len(df) < (ventana * 2 + 1):
        return niveles
    highs = pd.to_numeric(df["high"], errors="coerce").reset_index(drop=True)
    for i in range(ventana, len(highs) - ventana):
        valor = highs.iloc[i]
        tramo = highs.iloc[i - ventana:i + ventana + 1]
        if pd.notna(valor) and valor > 0 and valor == tramo.max():
            niveles.append(float(valor))
    return niveles


def _analizar(df, min_force_pct=None):
    result = {
        "force_pct": 0.0,
        "rsi": None,
        "ema_bullish": False,
        "ema_bearish": False,
        "at_support": False,
        "at_resistance": False,
        "reasons": [],
        "signal": None,
    }
    threshold = MIN_FORCE_PCT if min_force_pct is None else float(min_force_pct)
    required = {"open", "high", "low", "close"}
    if df is None or len(df) < MIN_CANDLES or not required.issubset(df.columns):
        result["reasons"].append(f"Se requieren al menos {MIN_CANDLES} velas y columnas OHLC.")
        return result

    work = df.copy()
    for col in ("open", "high", "low", "close"):
        work[col] = pd.to_numeric(work[col], errors="coerce")
    work = work.dropna(subset=["open", "high", "low", "close"]).reset_index(drop=True)
    if len(work) < MIN_CANDLES:
        result["reasons"].append("No hay suficientes velas OHLC válidas.")
        return result

    work["ema5"] = work["close"].ewm(span=5, adjust=False).mean()
    work["ema13"] = work["close"].ewm(span=13, adjust=False).mean()
    work["ema21"] = work["close"].ewm(span=21, adjust=False).mean()

    delta = work["close"].diff()
    gain = delta.clip(lower=0).rolling(RSI_PERIOD).mean()
    loss = (-delta.clip(upper=0)).rolling(RSI_PERIOD).mean()
    denominator = loss.replace(0, float("nan"))
    rs = gain / denominator
    work["rsi"] = 100 - (100 / (1 + rs))
    # RSI=100 cuando no hubo pérdidas; RSI=50 cuando no hubo movimiento.
    work.loc[(loss == 0) & (gain > 0), "rsi"] = 100.0
    work.loc[(loss == 0) & (gain == 0), "rsi"] = 50.0

    last = work.iloc[-1]
    close = float(last["close"])
    candle_range = float(last["high"] - last["low"])
    candle_body = abs(float(last["close"] - last["open"]))
    force_pct = (candle_body / candle_range * 100.0) if candle_range > 0 else 0.0
    rsi_value = float(last["rsi"]) if pd.notna(last["rsi"]) else None

    ema_bull = bool(last["ema5"] > last["ema13"] > last["ema21"])
    ema_bear = bool(last["ema5"] < last["ema13"] < last["ema21"])
    supports = detectar_soportes(work)
    resistances = detectar_resistencias(work)
    at_support = any(s > 0 and abs(close - s) / s <= SR_TOLERANCE for s in supports)
    at_resistance = any(r > 0 and abs(close - r) / r <= SR_TOLERANCE for r in resistances)

    result.update({
        "force_pct": float(force_pct),
        "rsi": rsi_value,
        "ema_bullish": ema_bull,
        "ema_bearish": ema_bear,
        "at_support": bool(at_support),
        "at_resistance": bool(at_resistance),
    })

    if force_pct < threshold:
        result["reasons"].append(f"Fuerza {force_pct:.2f}% inferior al mínimo {threshold:.1f}%.")
        return result
    if candle_range <= 0:
        result["reasons"].append("La última vela tiene rango cero.")
        return result

    if bullish(last):
        if not ema_bull:
            result["reasons"].append("La secuencia EMA5 > EMA13 > EMA21 no confirma tendencia alcista.")
        if rsi_value is None or rsi_value >= RSI_CALL_MAX:
            result["reasons"].append(f"RSI no habilita CALL (debe ser menor que {RSI_CALL_MAX:.0f}).")
        if at_resistance:
            result["reasons"].append("Precio próximo a resistencia; CALL bloqueado.")
        if ema_bull and rsi_value is not None and rsi_value < RSI_CALL_MAX and not at_resistance:
            result["signal"] = ("call", force_pct, "CONTINUIDAD ALCISTA EMA + RSI + S/R")
    elif bearish(last):
        if not ema_bear:
            result["reasons"].append("La secuencia EMA5 < EMA13 < EMA21 no confirma tendencia bajista.")
        if rsi_value is None or rsi_value <= RSI_PUT_MIN:
            result["reasons"].append(f"RSI no habilita PUT (debe ser mayor que {RSI_PUT_MIN:.0f}).")
        if at_support:
            result["reasons"].append("Precio próximo a soporte; PUT bloqueado.")
        if ema_bear and rsi_value is not None and rsi_value > RSI_PUT_MIN and not at_support:
            result["signal"] = ("put", force_pct, "CONTINUIDAD BAJISTA EMA + RSI + S/R")
    else:
        result["reasons"].append("La última vela es doji; no hay dirección CALL/PUT.")

    if result["signal"] is None and not result["reasons"]:
        result["reasons"].append("No se cumplen todas las condiciones de la estrategia.")
    return result


def get_reversal_diagnostics(df, min_force_pct=None):
    """Diagnóstico consumido por bot.py cuando no existe señal."""
    result = _analizar(df, min_force_pct=min_force_pct)
    result.pop("signal", None)
    return result


def get_reversal_signal(df, min_force_pct=None):
    """Devuelve (dirección, fuerza_real_pct, estrategia) o None.

    min_force_pct permite evaluar umbrales experimentales sin alterar el valor
    predeterminado de la estrategia original (70%).
    """
    return _analizar(df, min_force_pct=min_force_pct)["signal"]
