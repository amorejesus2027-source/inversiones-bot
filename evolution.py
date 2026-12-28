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
             "room_guard_blocked", "room_guard_reason")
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


def _rate(rows, threshold):
    selected = [r for r in rows if r[2] is not None and float(r[2]) >= threshold]
    n = len(selected)
    wins = sum(1 for r in selected if r[3] == "win")
    return {"n": n, "wins": wins, "rate": wins / n if n else 0.0}


def run_evolution(conn, min_samples=40):
    """Valida un umbral de fuerza con holdout cronológico antes de activarlo."""
    if conn is None or getattr(conn, "closed", 1):
        return {"status": "NO_DB"}
    current = active_config(conn)
    candidate = dict(DEFAULTS)
    candidate.update(current)
    details = {"source": "broker_closed_trades_only", "min_samples": int(min_samples),
               "changes": {}, "groups": [], "activation": "not_attempted"}
    try:
        with conn.cursor() as cur:
            cur.execute("""SELECT pair, LOWER(execution_direction), COUNT(*) n,
                COUNT(*) FILTER(WHERE outcome='win') wins,
                COUNT(*) FILTER(WHERE outcome='loss') losses,
                COALESCE(SUM(result_profit),0) pnl
                FROM trade_history WHERE status='accepted' AND outcome IN ('win','loss')
                GROUP BY pair,LOWER(execution_direction) HAVING COUNT(*) >= %s""", (int(min_samples),))
            groups = cur.fetchall()
            cur.execute("""SELECT pair, LOWER(execution_direction), force, outcome,
                result_profit, created_at FROM trade_history
                WHERE status='accepted' AND outcome IN ('win','loss') AND force IS NOT NULL
                ORDER BY created_at ASC LIMIT 5000""")
            trades = cur.fetchall()
            cur.execute("""SELECT pair, strategy, LOWER(execution_direction), COUNT(*) n,
                COUNT(*) FILTER(WHERE outcome='win') wins,
                COUNT(*) FILTER(WHERE outcome='loss') losses,
                COALESCE(SUM(result_profit),0) pnl
                FROM trade_history WHERE status='accepted' AND outcome IN ('win','loss')
                GROUP BY pair, strategy, LOWER(execution_direction) ORDER BY COUNT(*) DESC""")
            strategy_rows = cur.fetchall()

        for pair, side, n, wins, losses, pnl in groups:
            n, wins, losses = int(n), int(wins), int(losses)
            details["groups"].append({"pair": pair, "direction": side, "n": n,
                "wins": wins, "losses": losses, "win_rate": round(100*wins/max(1,n), 2),
                "pnl": float(pnl or 0), "wilson_lower": round(_wilson_lower(wins,n), 4)})
        details["strategy_direction_stats"] = [
            {"pair": r[0], "strategy": r[1], "direction": r[2], "n": int(r[3]),
             "wins": int(r[4]), "losses": int(r[5]),
             "win_rate": round(100*int(r[4])/max(1,int(r[3])),2), "pnl": float(r[6] or 0)}
            for r in strategy_rows
        ]

        if len(trades) < max(100, int(min_samples)*2):
            details["status"] = "INSUFFICIENT_DATA"
        else:
            split = int(len(trades)*0.70)
            train, holdout = trades[:split], trades[split:]
            current_threshold = float(current.get("min_force_pct", 0.0) or 0.0)
            baseline_train, baseline_test = _rate(train,current_threshold), _rate(holdout,current_threshold)
            details["baseline"] = {"threshold": current_threshold, "train_n": baseline_train["n"],
                "train_win_rate": round(100*baseline_train["rate"],2),
                "holdout_n": baseline_test["n"],
                "holdout_win_rate": round(100*baseline_test["rate"],2)}
            forces = sorted(float(r[2]) for r in train if r[2] is not None)
            proposals = sorted(set(max(0.0,min(95.0,round(forces[int((len(forces)-1)*q)],1)))
                                   for q in (0.20,0.30,0.40,0.50,0.60))) if forces else []
            viable = []
            for threshold in proposals:
                bounded = round(max(0.0,min(95.0,max(current_threshold-5.0,
                                  min(current_threshold+5.0,threshold)))),1)
                metric = _rate(train,bounded)
                if metric["n"] >= max(30,int(len(train)*0.60)):
                    viable.append((metric["rate"],bounded,metric))
            if not viable:
                details["status"] = "NO_VALID_CANDIDATE"
            else:
                _, new_threshold, train_metric = max(viable,key=lambda x:(x[0],-x[1]))
                test_metric = _rate(holdout,new_threshold)
                uplift = test_metric["rate"]-baseline_test["rate"]
                details["candidate"] = {"min_force_pct":new_threshold,
                    "train_n":train_metric["n"],"train_win_rate":round(100*train_metric["rate"],2),
                    "holdout_n":test_metric["n"],"holdout_win_rate":round(100*test_metric["rate"],2)}
                min_test_n = max(20,int(len(holdout)*0.60))
                if (test_metric["n"] >= min_test_n and test_metric["rate"] >= 0.52
                    and uplift >= 0.02 and new_threshold != current_threshold):
                    candidate["min_force_pct"] = new_threshold
                    details["changes"]["min_force_pct"] = {"from":current_threshold,
                        "to":new_threshold,"holdout_uplift_pp":round(uplift*100,2)}
                    with conn.cursor() as cur:
                        cur.execute("SELECT COALESCE(MAX(version),0)+1 FROM evolution_config")
                        version = int(cur.fetchone()[0])
                        cur.execute("UPDATE evolution_config SET active=FALSE WHERE active=TRUE")
                        cur.execute("""INSERT INTO evolution_config
                            (version,config,source,metrics,active)
                            VALUES(%s,%s::jsonb,'validated_auto',%s::jsonb,TRUE)""",
                            (version,json.dumps(candidate),json.dumps(details,default=str)))
                    details["version"] = version
                    details["status"] = "AUTO_ACTIVATED"
                    details["activation"] = "validated_holdout"
                else:
                    details["status"] = "HOLDOUT_REJECTED"
                    details["activation"] = "unchanged"
                    details["rejection_reason"] = (f"holdout_n={test_metric['n']}/{min_test_n}; "
                        f"uplift_pp={uplift*100:.2f}; win_rate={test_metric['rate']*100:.2f}%")

        with conn.cursor() as cur:
            cur.execute("INSERT INTO evolution_runs(status,details) VALUES(%s,%s::jsonb)",
                        (details["status"],json.dumps(details,default=str)))
        conn.commit()
        return details
    except Exception:
        conn.rollback()
        logging.exception("Falló la evaluación evolutiva")
        return {"status":"ERROR"}


def rollback_evolution(conn, version):
    """Reactiva una versión existente; la versión actual queda inactiva."""
    if conn is None or getattr(conn,"closed",1):
        return {"status":"NO_DB"}
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT config FROM evolution_config WHERE version=%s",(int(version),))
            if not cur.fetchone():
                conn.rollback()
                return {"status":"VERSION_NOT_FOUND","version":int(version)}
            cur.execute("UPDATE evolution_config SET active=FALSE WHERE active=TRUE")
            cur.execute("UPDATE evolution_config SET active=TRUE WHERE version=%s",(int(version),))
            cur.execute("INSERT INTO evolution_runs(status,details) VALUES('ROLLBACK',%s::jsonb)",
                        (json.dumps({"reactivated_version":int(version)}),))
        conn.commit()
        return {"status":"ROLLED_BACK","version":int(version)}
    except Exception:
        conn.rollback()
        logging.exception("No se pudo revertir la configuración evolutiva")
        return {"status":"ERROR"}


# Contrato público de importación utilizado por bot.py.
# Mantener estos nombres estables evita despliegues mezclados entre versiones.
__all__ = ["init_evolution", "active_config", "record_features", "run_evolution", "rollback_evolution"]

# Alias de compatibilidad para herramientas o despliegues que usen el nombre largo.
initialize_evolution = init_evolution
