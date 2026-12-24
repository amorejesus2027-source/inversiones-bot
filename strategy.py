import pandas as pd

# Fuerza mínima real del cuerpo respecto al rango total de la vela.
# El 70.0% exacto está permitido; cualquier valor inferior se rechaza.
MIN_BODY_FORCE = 0.70


def body(c):
    return abs(float(c["close"]) - float(c["open"]))


def range_c(c):
    return float(c["high"]) - float(c["low"])


def bullish(c):
    return float(c["close"]) > float(c["open"])


def bearish(c):
    return float(c["close"]) < float(c["open"])


def detectar_soportes(df, ventana=5):
    niveles = []
    for i in range(ventana, len(df) - ventana):
        minimo = df["low"].iloc[i - ventana:i + ventana + 1].min()
        if minimo != 0 and abs(df["low"].iloc[i] - minimo) / abs(minimo) <= 0.002:
            niveles.append(minimo)
    return niveles


def detectar_resistencias(df, ventana=5):
    niveles = []
    for i in range(ventana, len(df) - ventana):
        maximo = df["high"].iloc[i - ventana:i + ventana + 1].max()
        if maximo != 0 and abs(df["high"].iloc[i] - maximo) / abs(maximo) <= 0.002:
            niveles.append(maximo)
    return niveles


def _calcular(df):
    if df is None or len(df) < 40:
        return None, [f"Historial insuficiente: se necesitan 40 velas y hay {0 if df is None else len(df)}."]

    required = {"open", "high", "low", "close"}
    missing = required.difference(df.columns)
    if missing:
        return None, ["Faltan columnas OHLC: " + ", ".join(sorted(missing))]

    work = df.copy()
    for col in required:
        work[col] = pd.to_numeric(work[col], errors="coerce")
    work = work.dropna(subset=list(required)).reset_index(drop=True)
    if len(work) < 40:
        return None, ["Hay menos de 40 velas OHLC válidas."]

    work["ema5"] = work["close"].ewm(span=5).mean()
    work["ema13"] = work["close"].ewm(span=13).mean()
    work["ema21"] = work["close"].ewm(span=21).mean()
    delta = work["close"].diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    rs = gain.rolling(5).mean() / (loss.rolling(5).mean() + 0.0001)
    work["rsi"] = 100 - (100 / (1 + rs))

    c = work.iloc[-1]
    rng = range_c(c)
    if pd.isna(rng) or rng <= 0:
        return None, ["La última vela tiene rango cero o inválido."]

    force = body(c) / rng
    up = c["ema5"] > c["ema13"] > c["ema21"]
    down = c["ema5"] < c["ema13"] < c["ema21"]
    supports = detectar_soportes(work)
    resistances = detectar_resistencias(work)
    close = float(c["close"])
    at_support = any(abs(close - s) / abs(s) < 0.002 for s in supports if s != 0)
    at_resistance = any(abs(close - r) / abs(r) < 0.002 for r in resistances if r != 0)
    is_bull = bullish(c)
    is_bear = bearish(c)
    rsi = float(c["rsi"]) if pd.notna(c["rsi"]) else float("nan")

    reasons = []
    if force < MIN_BODY_FORCE:
        reasons.append(f"Fuerza del cuerpo {force * 100:.1f}% inferior al mínimo configurado de {MIN_BODY_FORCE * 100:.0f}%.")
    if not up and not down:
        reasons.append("Las EMA 5, 13 y 21 no están alineadas en una misma dirección.")
    if not at_support and not at_resistance:
        reasons.append("No se detectó proximidad a soporte ni resistencia para la regla de reversión.")
    if at_resistance and not (pd.notna(rsi) and rsi > 65 and is_bull):
        reasons.append("En resistencia, pero no coinciden RSI > 65 y vela alcista para reversión PUT.")
    if at_support and not (pd.notna(rsi) and rsi < 35 and is_bear):
        reasons.append("En soporte, pero no coinciden RSI < 35 y vela bajista para reversión CALL.")
    if up and not is_bull:
        reasons.append("EMA alcistas, pero la última vela no es alcista para CALL de tendencia.")
    if down and not is_bear:
        reasons.append("EMA bajistas, pero la última vela no es bajista para PUT de tendencia.")
    if up and at_resistance:
        reasons.append("La regla de tendencia CALL queda bloqueada por resistencia.")
    if down and at_support:
        reasons.append("La regla de tendencia PUT queda bloqueada por soporte.")

    diag = {
        "force_pct": force * 100, "rsi": rsi,
        "ema_bullish": bool(up), "ema_bearish": bool(down),
        "at_support": bool(at_support), "at_resistance": bool(at_resistance),
        "reasons": reasons or ["Las condiciones no formaron una señal válida."],
    }

    # Se conservan EMA, RSI, soporte/resistencia y dirección de vela.
    # Solo cambia el umbral de fuerza: ahora exige al menos 70% del rango.
    actual_force_pct = round(force * 100, 1)
    if force >= MIN_BODY_FORCE and at_resistance and pd.notna(rsi) and rsi > 65 and is_bull:
        return ("put", actual_force_pct, "REVERSIÓN AUTOMÁTICA"), diag
    if force >= MIN_BODY_FORCE and at_support and pd.notna(rsi) and rsi < 35 and is_bear:
        return ("call", actual_force_pct, "REVERSIÓN AUTOMÁTICA"), diag
    if force >= MIN_BODY_FORCE and up and is_bull and not at_resistance:
        return ("call", actual_force_pct, "TENDENCIA LIMPIA"), diag
    if force >= MIN_BODY_FORCE and down and is_bear and not at_support:
        return ("put", actual_force_pct, "TENDENCIA LIMPIA"), diag
    return None, diag


def get_reversal_signal(df):
    """Devuelve dirección, fuerza real del cuerpo (%) y nombre de estrategia."""
    signal, _ = _calcular(df)
    return signal


def get_reversal_diagnostics(df):
    """Explica los filtros que no se cumplieron sin modificar la estrategia."""
    _, diagnostics = _calcular(df)
    return diagnostics
