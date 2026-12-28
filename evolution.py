"""Motor evolutivo conservador para IQ Option.

Separa datos reales del broker (trade_history) de señales sombra (learning_shadow).
Solo usa operaciones aceptadas y liquidadas. Los candidatos se evalúan en orden
cronológico con train/test; no modifica importe, cuenta ni expiración.
"""
from __future__ import annotations
import json, logging, math
from datetime import datetime, timezone

DEFAULTS = {
    "min_force_pct": 0.0, "min_directional_candles": 3,
    "min_score": 0.18, "min_net_progress": 0.08,
    "max_opposite_wick_ratio": 0.65, "min_last_body_ratio": 0.12,
    "support_min_touches": 2, "support_tolerance_factor": 0.40,
    "support_recent_bars": 5, "pair_policy": "all_open",
    "allowed_hours_utc": list(range(24)), "max_trades_per_minute": 1,
    "expiration_minutes": 1,
}
BOUNDS = {
    "min_force_pct": (0.0, 95.0), "min_directional_candles": (2, 5),
    "min_score": (0.08, 0.45), "min_net_progress": (0.02, 0.25),
    "max_opposite_wick_ratio": (0.35, 0.85), "min_last_body_ratio": (0.05, 0.55),
    "support_min_touches": (2, 5), "support_tolerance_factor": (0.20, 0.80),
    "support_recent_bars": (2, 8), "max_trades_per_minute": (1, 1),
    "expiration_minutes": (1, 1),
}


def init_evolution(conn):
    sql = [
      """CREATE TABLE IF NOT EXISTS evolution_config (id BIGSERIAL PRIMARY KEY, version INTEGER NOT NULL, config JSONB NOT NULL, source TEXT NOT NULL, metrics JSONB NOT NULL, active BOOLEAN NOT NULL DEFAULT FALSE, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())""",
      "CREATE UNIQUE INDEX IF NOT EXISTS uq_evolution_active ON evolution_config ((active)) WHERE active",
      """CREATE TABLE IF NOT EXISTS evolution_runs (id BIGSERIAL PRIMARY KEY, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), status TEXT NOT NULL, details JSONB NOT NULL)""",
      """CREATE TABLE IF NOT EXISTS signal_features (id BIGSERIAL PRIMARY KEY, pair TEXT NOT NULL, candle_from BIGINT NOT NULL, direction TEXT NOT NULL, features JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), UNIQUE(pair,candle_from,direction))""",
    ]
    try:
        with conn.cursor() as cur:
            for q in sql: cur.execute(q)
            cur.execute("SELECT config FROM evolution_config WHERE active=TRUE ORDER BY version DESC LIMIT 1")
            row=cur.fetchone()
            if not row:
                cur.execute("INSERT INTO evolution_config(version,config,source,metrics,active) VALUES(1,%s::jsonb,'baseline','{}'::jsonb,TRUE)", (json.dumps(DEFAULTS),))
        conn.commit(); return True
    except Exception:
        conn.rollback(); logging.exception("No se pudo inicializar motor evolutivo"); return False


def active_config(conn):
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT config FROM evolution_config WHERE active=TRUE ORDER BY version DESC LIMIT 1")
            row=cur.fetchone()
        if row:
            value=row[0]
            return value if isinstance(value,dict) else json.loads(value)
    except Exception:
        conn.rollback(); logging.exception("No se pudo leer configuración evolutiva")
    return dict(DEFAULTS)



def feature_directions(signal, diag):
    """Return every side represented by the signal or its shadow candidates."""
    directions = set()
    if signal and len(signal) > 0:
        side = str(signal[0]).lower()
        if side in {"call", "put"}:
            directions.add(side)
    for candidate in (diag or {}).get("candidates") or []:
        side = str(candidate.get("direction", "")).lower()
        if side in {"call", "put"}:
            directions.add(side)
    side = str((diag or {}).get("candidate_direction", "")).lower()
    if side in {"call", "put"}:
        directions.add(side)
    return sorted(directions)



def record_features(conn, pair, epoch, direction, diag):
    if conn is None or not epoch: return
    allowed=("force_pct","score","net_progress","aligned_progress","bullish_count","bearish_count","last_force_pct","last_opposite_wick_pct","exhaustion","support_found","support_touches","support_recent_touch","support_reaction","range_expansion","body_deceleration",
             "support_level","resistance_level","support_distance","resistance_distance","near_support","near_resistance",
             "broke_recent_low","broke_recent_high","rejected_support","rejected_resistance",
             "last_three_directions","pullback_body_ratio","typical_recent_range","one_minute_context",
             "last_body_ratio_pct","last_upper_wick_pct","last_lower_wick_pct",
             "context_ready","context_20_direction","context_50_direction",
             "context_20_efficiency","context_50_efficiency","context_20_bull_bear",
             "context_50_bull_bear","context_20_high","context_20_low",
             "context_50_high","context_50_low", "zone_room_penalty",
             "score_before_context_adjustment",
             "available_room_ranges", "rsi_14", "ema_alignment", "m5_direction",
             "m15_direction", "rsi_extension_penalty", "continuation_guard",
             "continuation_guard_reason", "candidate_direction", "candidate_logic",
             "blocked_by_guard", "guard_reason", "countertrend_penalty",
             "rebound_risk_penalty", "candidate_count_same_direction", "guarded_candidates",
             "room_guard_blocked", "room_guard_reason", "candidates")
    feat={k:diag.get(k) for k in allowed if k in diag}
    try:
        with conn.cursor() as cur:
            cur.execute("""INSERT INTO signal_features(pair,candle_from,direction,features) VALUES(%s,%s,%s,%s::jsonb) ON CONFLICT(pair,candle_from,direction) DO UPDATE SET features=EXCLUDED.features""",(pair,int(epoch),direction,json.dumps(feat,default=str)))
        conn.commit()
    except Exception:
        conn.rollback(); logging.exception("No se pudieron guardar features")


def _wilson_lower(wins, n, z=1.28):
    if n<=0:return 0.0
    p=wins/n; den=1+z*z/n
    return (p+z*z/(2*n)-z*math.sqrt((p*(1-p)+z*z/(4*n))/n))/den


def run_evolution(conn, min_samples=40):
    """Ajusta umbrales solo cuando el histórico real aporta evidencia suficiente.

    Usa datos aceptados/liquidados y evalúa por separado entrenamiento y holdout.
    Mantiene límites rígidos en riesgo/ejecución. No usa learning_shadow como P&L.
    """
    if conn is None or getattr(conn,"closed",1): return {"status":"NO_DB"}
    current=active_config(conn); candidate=dict(DEFAULTS); candidate.update(current)
    details={"source":"broker_closed_trades_only","min_samples":min_samples,"changes":{},"groups":[]}
    try:
        with conn.cursor() as cur:
            cur.execute("""SELECT pair, LOWER(execution_direction), COUNT(*) n,
                COUNT(*) FILTER(WHERE outcome='win') wins,
                COUNT(*) FILTER(WHERE outcome='loss') losses,
                COALESCE(SUM(result_profit),0) pnl
                FROM trade_history WHERE status='accepted' AND outcome IN ('win','loss')
                GROUP BY pair,LOWER(execution_direction) HAVING COUNT(*) >= %s""",(int(min_samples),))
            groups=cur.fetchall()
            # Estrategia/dirección se evalúan por ventanas cronológicas de operaciones.
            cur.execute("""SELECT pair, LOWER(execution_direction), force, outcome, result_profit, created_at
                FROM trade_history WHERE status='accepted' AND outcome IN ('win','loss')
                ORDER BY created_at DESC LIMIT 2000""")
            trades=cur.fetchall()
            # Panel automático de evaluación por estrategia y dirección. Es
            # descriptivo: no activa ni bloquea estrategias con muestras pequeñas.
            cur.execute("""SELECT pair, strategy, LOWER(execution_direction), COUNT(*) n,
                COUNT(*) FILTER(WHERE outcome='win') wins,
                COUNT(*) FILTER(WHERE outcome='loss') losses,
                COALESCE(SUM(result_profit),0) pnl
                FROM trade_history
                WHERE status='accepted' AND outcome IN ('win','loss')
                GROUP BY pair, strategy, LOWER(execution_direction)
                ORDER BY COUNT(*) DESC""")
            strategy_rows=cur.fetchall()
        for pair,side,n,wins,losses,pnl in groups:
            n=int(n); wins=int(wins); losses=int(losses); rate=wins/n
            details["groups"].append({"pair":pair,"direction":side,"n":n,"wins":wins,"losses":losses,"win_rate":round(rate*100,2),"pnl":float(pnl or 0),"wilson_lower":round(_wilson_lower(wins,n),4)})
        details["strategy_direction_stats"] = [
            {"pair":r[0], "strategy":r[1], "direction":r[2], "n":int(r[3]),
             "wins":int(r[4]), "losses":int(r[5]),
             "win_rate":round(100.0*int(r[4])/max(1,int(r[3])),2), "pnl":float(r[6] or 0)}
            for r in strategy_rows
        ]
        # Se cambia la exigencia de fuerza según resultados de operaciones reales
        # con fuerza registrada; se exige muestra y rentabilidad positiva.
        force_rows=[r for r in trades if r[2] is not None]
        if len(force_rows)>=min_samples:
            # Comparación temporal 70/30: no aprobar un candidato si el holdout empeora.
            ordered=list(reversed(force_rows)); split=max(1,int(len(ordered)*0.7)); train=ordered[:split]; test=ordered[split:]
            def stats(rows):
                if not rows:return (0,0.0)
                ww=sum(1 for x in rows if x[3]=='win'); return len(rows),ww/len(rows)
            tn,tr=stats(train); hn,hr=stats(test)
            details["train"]={"n":tn,"win_rate":round(tr*100,2)}; details["holdout"]={"n":hn,"win_rate":round(hr*100,2)}
            if tn>=20 and hn>=10 and hr>=0.52 and (not test or hr>=tr-0.05):
                # Fuerza adaptativa basada en percentil de fuerza de ganadoras;
                # no se interpreta como probabilidad de éxito.
                winning=[float(x[2]) for x in train if x[3]=='win' and x[2] is not None]
                if len(winning)>=15:
                    winning.sort(); threshold=winning[max(0,int(len(winning)*0.20))]
                    candidate["min_force_pct"]=max(0.0,min(95.0,round(threshold,1)))
                    details["changes"]["min_force_pct"]={"from":current.get("min_force_pct",0),"to":candidate["min_force_pct"]}
        # La selección de pares se mantiene abierta; los pares con evidencia negativa
        # se filtran por una lista versionada, nunca se infiere de muestras escasas.
        bad=[g[0] for g in groups if int(g[2])>=min_samples and _wilson_lower(int(g[3]),int(g[2]))<0.45 and float(g[5] or 0)<0]
        candidate["excluded_pairs"]=sorted(set(bad))
        details["changes"]["excluded_pairs"]={"from":current.get("excluded_pairs",[]),"to":candidate["excluded_pairs"]}
        # La configuración solo se versiona si hay evidencia; ejecución y riesgo quedan fijos.
        changed=candidate!=current
        if changed:
            # Los candidatos quedan INACTIVOS. La estrategia activa solo cambia
            # mediante aprobación explícita y una activación manual/versionada.
            encoded = json.dumps(candidate)
            with conn.cursor() as cur:
                cur.execute("SELECT version FROM evolution_config WHERE active=FALSE AND config=%s::jsonb ORDER BY version DESC LIMIT 1", (encoded,))
                existing = cur.fetchone()
                if existing:
                    version = existing[0]
                    details["status"] = "PROPOSAL_EXISTS"
                else:
                    cur.execute("SELECT COALESCE(MAX(version),0)+1 FROM evolution_config"); version=cur.fetchone()[0]
                    cur.execute("INSERT INTO evolution_config(version,config,source,metrics,active) VALUES(%s,%s::jsonb,'real_trade_proposal',%s::jsonb,FALSE)",(version,encoded,json.dumps(details,default=str)))
                    details["status"] = "PROPOSAL_ONLY"
            details["version"]=version
        else: details["status"]="NO_CHANGE"
        with conn.cursor() as cur: cur.execute("INSERT INTO evolution_runs(status,details) VALUES(%s,%s::jsonb)",(details["status"],json.dumps(details,default=str)))
        conn.commit(); return details
    except Exception:
        conn.rollback(); logging.exception("Fallo la evaluación evolutiva")
        return {"status":"ERROR"}


def _entry_learning_adjustment(outcomes, min_samples=8, max_adjustment=4.0):
    """Return a small, shrinkage-adjusted score change from settled broker outcomes."""
    labels = [str(x).lower() for x in outcomes if str(x).lower() in {"win", "loss"}]
    n = len(labels)
    if n < int(min_samples):
        return {"adjustment": 0.0, "samples": n, "wins": labels.count("win"),
                "losses": labels.count("loss"), "win_rate": None,
                "status": "INSUFFICIENT_SAMPLE"}
    wins = labels.count("win")
    rate = wins / n
    # Shrink small groups toward 50%; losses reduce score, wins improve it.
    shrinkage = n / (n + 12.0)
    adjustment = max(-float(max_adjustment), min(float(max_adjustment),
        (rate - 0.5) * 16.0 * shrinkage))
    return {"adjustment": round(adjustment, 2), "samples": n, "wins": wins,
            "losses": n - wins, "win_rate": round(rate * 100.0, 2),
            "status": "APPLIED"}


def apply_entry_learning(conn, pair, diagnostics, min_samples=8, config=None):
    """Apply bounded, per-pair/side/logic learning from settled broker trades only.

    The most specific evidence is pair + direction + strategy + force band.
    If that group is too small, fall back to pair + direction + strategy, then
    pair + direction. No shadow labels enter this query.
    """
    if not isinstance(diagnostics, dict):
        return diagnostics
    candidates = diagnostics.get("candidates") or []
    if not candidates or conn is None or getattr(conn, "closed", 1):
        return diagnostics
    config = config or {}
    min_score = float(config.get("adaptive_min_score", 53.5))
    min_margin = float(config.get("adaptive_min_margin", 5.0))
    min_force_pct = float(config.get("min_force_pct", 0.0) or 0.0)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """SELECT LOWER(execution_direction), COALESCE(strategy,''), force, outcome
                   FROM trade_history
                   WHERE pair=%s AND status='accepted'
                     AND outcome IN ('win','loss')
                   ORDER BY closed_at DESC NULLS LAST, id DESC
                   LIMIT 1500""",
                (str(pair),),
            )
            rows = cur.fetchall()
        def force_band(value):
            try:
                value = max(0.0, min(99.999, float(value or 0.0)))
                return int(value // 20)
            except (TypeError, ValueError, OverflowError):
                return None
        eligible = []
        for candidate in candidates:
            if candidate.get("blocked_by_guard"):
                continue
            side = str(candidate.get("direction", "")).lower()
            logic = str(candidate.get("logic", "")).strip().lower()
            score = float(candidate.get("score", 0.0) or 0.0)
            band = force_band(score)
            exact = [r[3] for r in rows if str(r[0]).lower() == side
                     and logic in str(r[1]).lower() and force_band(r[2]) == band]
            same_logic = [r[3] for r in rows if str(r[0]).lower() == side
                          and logic in str(r[1]).lower()]
            same_side = [r[3] for r in rows if str(r[0]).lower() == side]
            evidence = _entry_learning_adjustment(exact, min_samples)
            if evidence["status"] != "APPLIED":
                evidence = _entry_learning_adjustment(same_logic, max(12, min_samples))
                evidence["scope"] = "pair_direction_strategy"
            else:
                evidence["scope"] = "pair_direction_strategy_force_band"
            if evidence["status"] != "APPLIED":
                evidence = _entry_learning_adjustment(same_side, max(20, min_samples))
                evidence["scope"] = "pair_direction"
            candidate["entry_learning"] = evidence
            candidate["entry_learning_adjustment"] = evidence["adjustment"]
            candidate["score_before_entry_learning"] = candidate["score"]
            candidate["score"] = round(max(0.0, min(100.0,
                float(candidate["score"]) + evidence["adjustment"])), 1)
            eligible.append(candidate)
        candidates.sort(key=lambda item: float(item.get("score", 0.0)), reverse=True)
        diagnostics["candidates"] = candidates
        if not eligible:
            return diagnostics
        eligible.sort(key=lambda item: float(item.get("score", 0.0)), reverse=True)
        best = eligible[0]
        opposite = next((x for x in eligible[1:] if x["direction"] != best["direction"]), None)
        margin = float(best["score"]) - float(opposite["score"]) if opposite else 100.0
        diagnostics["entry_learning_applied"] = True
        diagnostics["entry_learning_selected"] = best.get("entry_learning", {})
        diagnostics["score"] = float(best["score"])
        diagnostics["force_pct"] = float(best["score"])
        diagnostics["confidence"] = float(best["score"])
        diagnostics["selected_logic"] = best["logic"]
        diagnostics["strategy"] = best["logic"]
        diagnostics["candidate_direction"] = best["direction"]
        if best["score"] >= min_score and best["score"] >= min_force_pct and margin >= min_margin:
            diagnostics["signal"] = (best["direction"], best["score"],
                                     f"ADAPTATIVA | {best['logic']} | APRENDIZAJE_REAL")
            diagnostics.setdefault("reasons", []).append(
                f"Ajuste aprendizaje real: {best.get('entry_learning_adjustment', 0.0):+.2f} puntos."
            )
        else:
            diagnostics["signal"] = None
            diagnostics.setdefault("reasons", []).append(
                "El ajuste con historial real no alcanza los umbrales activos " + f"(score>={max(min_score, min_force_pct):.1f}, margen>={min_margin:.1f})."
            )
        return diagnostics
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        logging.exception("No se pudo aplicar aprendizaje de entradas reales para %s.", pair)
        return diagnostics


# Contrato público de importación utilizado por bot.py.
# Mantener estos nombres estables evita despliegues mezclados entre versiones.
__all__ = ["init_evolution", "active_config", "record_features", "run_evolution", "apply_entry_learning", "_entry_learning_adjustment"]

# Alias de compatibilidad para herramientas o despliegues que usen el nombre largo.
initialize_evolution = init_evolution
