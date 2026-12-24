"""Estrategia M1: operar a favor del cuerpo solo si coincide con el acierto histórico del par.

La tasa del par se calcula únicamente con operaciones cerradas (wins/losses), no con
órdenes aceptadas. El porcentaje del cuerpo se redondea al entero más cercano y debe
ser exactamente igual a la tasa histórica redondeada del par. Se bloquea si no hay
muestra histórica suficiente o si la vela está frente a una zona de soporte/resistencia.
"""
import pandas as pd

MIN_CANDLES = 40
SR_WINDOW = 5
SR_TOLERANCE = 0.002


def detectar_soportes(df, ventana=SR_WINDOW):
    niveles = []
    if df is None or len(df) < ventana * 2 + 1:
        return niveles
    lows = pd.to_numeric(df["low"], errors="coerce").reset_index(drop=True)
    for i in range(ventana, len(lows) - ventana):
        value = lows.iloc[i]
        section = lows.iloc[i-ventana:i+ventana+1]
        if pd.notna(value) and value > 0 and value == section.min():
            niveles.append(float(value))
    return niveles


def detectar_resistencias(df, ventana=SR_WINDOW):
    niveles = []
    if df is None or len(df) < ventana * 2 + 1:
        return niveles
    highs = pd.to_numeric(df["high"], errors="coerce").reset_index(drop=True)
    for i in range(ventana, len(highs) - ventana):
        value = highs.iloc[i]
        section = highs.iloc[i-ventana:i+ventana+1]
        if pd.notna(value) and value > 0 and value == section.max():
            niveles.append(float(value))
    return niveles


def analizar(df, pair_win_rate=None):
    result = {
        "body_pct": 0.0, "pair_win_rate": pair_win_rate,
        "at_support": False, "at_resistance": False,
        "reasons": [], "signal": None,
    }
    required = {"open", "high", "low", "close"}
    if df is None or len(df) < MIN_CANDLES or not required.issubset(df.columns):
        result["reasons"].append(f"Se requieren al menos {MIN_CANDLES} velas OHLC válidas.")
        return result

    work = df.copy()
    for col in ("open", "high", "low", "close"):
        work[col] = pd.to_numeric(work[col], errors="coerce")
    work = work.dropna(subset=["open", "high", "low", "close"]).reset_index(drop=True)
    if len(work) < MIN_CANDLES:
        result["reasons"].append("No hay suficientes velas OHLC válidas.")
        return result

    last = work.iloc[-1]
    candle_range = float(last.high - last.low)
    body = abs(float(last.close - last.open))
    body_pct = body / candle_range * 100.0 if candle_range > 0 else 0.0
    result["body_pct"] = body_pct
    if candle_range <= 0:
        result["reasons"].append("La última vela tiene rango cero.")
        return result

    if pair_win_rate is None:
        result["reasons"].append("No hay suficientes operaciones cerradas para conocer el porcentaje histórico del par.")
        return result

    candle_pct_int = int(round(body_pct))
    pair_pct_int = int(round(float(pair_win_rate)))
    if candle_pct_int != pair_pct_int:
        result["reasons"].append(
            f"No coincide: cuerpo de vela {candle_pct_int}% y acierto histórico del par {pair_pct_int}% ."
        )
        return result

    close = float(last.close)
    supports = detectar_soportes(work)
    resistances = detectar_resistencias(work)
    at_support = any(s > 0 and abs(close - s) / s <= SR_TOLERANCE for s in supports)
    at_resistance = any(r > 0 and abs(close - r) / r <= SR_TOLERANCE for r in resistances)
    result["at_support"] = at_support
    result["at_resistance"] = at_resistance

    if float(last.close) > float(last.open):
        if at_resistance:
            result["reasons"].append("Vela alcista bloqueada: precio demasiado cerca de una resistencia testeada.")
            return result
        result["signal"] = ("call", body_pct, "CUERPO = ACIERTO HISTÓRICO DEL PAR")
    elif float(last.close) < float(last.open):
        if at_support:
            result["reasons"].append("Vela bajista bloqueada: precio demasiado cerca de un soporte testeado.")
            return result
        result["signal"] = ("put", body_pct, "CUERPO = ACIERTO HISTÓRICO DEL PAR")
    else:
        result["reasons"].append("Doji: no existe dirección de cuerpo para operar.")
    return result


def get_reversal_diagnostics(df, pair_win_rate=None):
    result = analizar(df, pair_win_rate)
    result.pop("signal", None)
    return result


def get_reversal_signal(df, pair_win_rate=None):
    """Retorna (call/put, body_pct, strategy) o None."""
    return analizar(df, pair_win_rate)["signal"]
 
