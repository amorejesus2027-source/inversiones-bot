"""Wilder CSI components and a clearly-labelled FX/binary-options proxy.

The classical CSI requires ADXR, ATR and contract economics (point value,
initial margin and commissions). IQ Option Turbo candles do not provide
those futures-contract inputs, so this module never fabricates a classical
CSI. It reports ADXR/ATR/DI and a dimensionless CSI proxy for observation only.
"""
from __future__ import annotations

import math


def _finite(value):
    try:
        value = float(value)
        return value if math.isfinite(value) else None
    except (TypeError, ValueError, OverflowError):
        return None


def calculate_csi_components(df, period=14):
    """Calculate Wilder ADXR, ATR, ATR%, DI bias and a shadow-only CSI proxy."""
    empty = {
        "status": "insufficient_or_invalid_data",
        "period": period,
        "csi": None,
        "csi_classic": None,
        "csi_proxy": None,
        "adxr": None,
        "adx": None,
        "atr": None,
        "atr_pct": None,
        "plus_di": None,
        "minus_di": None,
        "directional_bias": None,
        "activity_ratio": None,
        "confirmed": False,
        "proxy_confirmed": False,
        "signal": "unavailable",
        "signal_source": "plus_di_vs_minus_di",
        "classic_available": False,
        "classic_unavailable_reason": "IQ Option Turbo no proporciona margen inicial, comisiones ni valor monetario del punto de un contrato de futuros.",
        "score_adjustment": 0.0,
        "use": "shadow_observation_only",
    }
    if df is None or len(df) < (period * 3 + 1):
        return empty

    highs, lows, closes = [], [], []
    for _, row in df.iterrows():
        h, l, c = (_finite(row.get(k)) for k in ("high", "low", "close"))
        if h is None or l is None or c is None or h < l:
            return empty
        highs.append(h)
        lows.append(l)
        closes.append(c)

    trs, plus_dms, minus_dms = [], [], []
    for i in range(1, len(closes)):
        up = highs[i] - highs[i - 1]
        down = lows[i - 1] - lows[i]
        plus_dms.append(up if up > down and up > 0 else 0.0)
        minus_dms.append(down if down > up and down > 0 else 0.0)
        trs.append(max(
            highs[i] - lows[i],
            abs(highs[i] - closes[i - 1]),
            abs(lows[i] - closes[i - 1]),
        ))

    def wilder(values, n):
        if len(values) < n:
            return []
        out = [sum(values[:n]) / n]
        for value in values[n:]:
            out.append(((n - 1) * out[-1] + value) / n)
        return out

    atr_series = wilder(trs, period)
    plus_series = wilder(plus_dms, period)
    minus_series = wilder(minus_dms, period)
    size = min(len(atr_series), len(plus_series), len(minus_series))
    if size < period * 2:
        return empty
    atr_series, plus_series, minus_series = (
        x[-size:] for x in (atr_series, plus_series, minus_series)
    )
    dx = []
    plus_di_series, minus_di_series = [], []
    for atr, pdm, mdm in zip(atr_series, plus_series, minus_series):
        pdi = 100.0 * pdm / atr if atr > 0 else 0.0
        mdi = 100.0 * mdm / atr if atr > 0 else 0.0
        denom = pdi + mdi
        dx.append(100.0 * abs(pdi - mdi) / denom if denom > 0 else 0.0)
        plus_di_series.append(pdi)
        minus_di_series.append(mdi)

    adx_series = wilder(dx, period)
    if len(adx_series) <= period:
        return empty
    adx_now = adx_series[-1]
    adxr = (adx_now + adx_series[-1 - period]) / 2.0
    atr_now = atr_series[-1]
    close_now = closes[-1]
    if close_now <= 0:
        return empty
    atr_pct = atr_now / close_now * 100.0
    pdi, mdi = plus_di_series[-1], minus_di_series[-1]
    bias = "bullish" if pdi > mdi else ("bearish" if mdi > pdi else "neutral")

    # No margin, commission or contract point-value data exist for Turbo
    # options. This normalized product is a proxy, not Wilder's classical CSI.
    proxy = adxr * atr_pct
    recent_atr = atr_series[-min(50, len(atr_series)):]
    baseline = sum(recent_atr) / len(recent_atr) if recent_atr else 0.0
    activity_ratio = atr_now / baseline if baseline > 0 else None

    return {
        "status": "proxy_calculated_classical_inputs_unavailable",
        "period": period,
        "csi": None,
        "csi_classic": None,
        "csi_proxy": round(proxy, 6),
        "adxr": round(adxr, 4),
        "adx": round(adx_now, 4),
        "atr": round(atr_now, 10),
        "atr_pct": round(atr_pct, 6),
        "plus_di": round(pdi, 4),
        "minus_di": round(mdi, 4),
        "directional_bias": bias,
        "activity_ratio": round(activity_ratio, 4) if activity_ratio is not None else None,
        "confirmed": False,
        "proxy_confirmed": True,
        "signal": bias,
        "signal_source": "plus_di_vs_minus_di",
        "classic_available": False,
        "classic_unavailable_reason": "IQ Option Turbo no proporciona margen inicial, comisiones ni valor monetario del punto de un contrato de futuros.",
        "score_adjustment": 0.0,
        "use": "shadow_observation_only",
    }
