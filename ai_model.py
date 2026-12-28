"""Modelo incremental y conservador para aprendizaje supervisado de IQ Option.

Entrena exclusivamente con operaciones PRACTICE aceptadas y liquidadas por el broker.
Las predicciones son informativas/sombra: este módulo nunca autoriza ni bloquea compras.
No persiste pesos locales; recalcula desde PostgreSQL para sobrevivir reinicios de Railway.
"""
from __future__ import annotations
import json, logging, math
from typing import Any

FEATURES = (
    "ret_1", "ret_3", "ret_5", "ret_10", "ret_20",
    "body_ratio", "upper_wick_ratio", "lower_wick_ratio", "range_ratio",
    "bull_count_10", "bear_count_10", "bull_count_20", "bear_count_20",
    "bull_count_50", "bear_count_50", "directional_run",
    "volatility_10", "volatility_20", "volatility_50",
    "close_position", "range_position_20", "range_position_50",
    "efficiency_10", "efficiency_20", "efficiency_50",
    "trend_alignment_10_20", "trend_alignment_20_50",
    "distance_support_atr", "distance_resistance_atr",
    "hour_sin", "hour_cos",
)
MIN_TRAINING_SAMPLES = 100
MODEL_VERSION = "logistic_sgd_multiscale_v3_50bars"


def _finite(x, default=0.0):
    try:
        v=float(x)
        return v if math.isfinite(v) else default
    except (TypeError, ValueError): return default


def extract_features(df) -> dict[str, float]:
    """Extrae estructura de 50 velas cerradas; no utiliza velas futuras."""
    if df is None or len(df) < 51: return {}
    rows=[]
    for _, r in df.tail(51).iterrows():
        o=_finite(r.get("open")); c=_finite(r.get("close")); h=_finite(r.get("high", r.get("max"))); l=_finite(r.get("low", r.get("min")))
        if h < max(o,c) or l > min(o,c) or h <= l: return {}
        rng=max(h-l, 1e-12); body=abs(c-o)
        rows.append({"o":o,"c":c,"h":h,"l":l,"rng":rng,
                     "up":max(0,h-max(o,c))/rng,"low":max(0,min(o,c)-l)/rng,
                     "body_ratio":body/rng,"dir":1 if c>o else (-1 if c<o else 0),
                     "pos":(c-l)/rng})
    last=rows[-1]; closes=[x["c"] for x in rows]
    returns=[]
    for n in (1,3,5,10,20):
        base=closes[-1-n]
        returns.append((closes[-1]-base)/base if base else 0.0)
    def context(n):
        part=rows[-n:]
        net=part[-1]["c"]-part[0]["o"]
        total_range=sum(x["rng"] for x in part) or 1e-12
        hi=max(x["h"] for x in part); lo=min(x["l"] for x in part)
        direction=1 if net>0 else (-1 if net<0 else 0)
        return {"bull":sum(x["dir"]>0 for x in part),
                "bear":sum(x["dir"]<0 for x in part),
                "eff":abs(net)/total_range,"net":net,
                "vol":sum(x["rng"] for x in part)/n,
                "hi":hi,"lo":lo,"direction":direction}
    c10=context(10); c20=context(20); c50=context(50)
    run=0
    for d in reversed([x["dir"] for x in rows[-10:]]):
        if not d or (run and (run>0)!=(d>0)): break
        run += d
    avg_range20=c20["vol"] or 1e-12
    avg_range50=c50["vol"] or 1e-12
    range20=max(c20["hi"]-c20["lo"],1e-12)
    range50=max(c50["hi"]-c50["lo"],1e-12)
    # Levels are derived only from the 50 closed candles preceding/current signal candle.
    prior=rows[-51:-1]
    support=min(x["l"] for x in prior)
    resistance=max(x["h"] for x in prior)
    scale=max(c50["vol"],1e-12)
    epochs=[]
    try: epochs=[int(float(x)) for x in df.tail(1)["from"].tolist()]
    except Exception: pass
    hour=(epochs[0]//3600)%24 if epochs else 0
    vals=[*returns,last["body_ratio"],last["up"],last["low"],last["rng"]/avg_range50,
          c10["bull"],c10["bear"],c20["bull"],c20["bear"],c50["bull"],c50["bear"],run,
          c10["vol"]/avg_range50,c20["vol"]/avg_range50,c50["vol"]/avg_range50,
          last["pos"],(last["c"]-c20["lo"])/range20,(last["c"]-c50["lo"])/range50,
          c10["eff"],c20["eff"],c50["eff"],
          int(c10["direction"]==c20["direction"] and c10["direction"]!=0),
          int(c20["direction"]==c50["direction"] and c20["direction"]!=0),
          (last["c"]-support)/scale,(resistance-last["c"])/scale,
          math.sin(2*math.pi*hour/24),math.cos(2*math.pi*hour/24)]
    return {k:float(v) for k,v in zip(FEATURES,vals)}


def init_ai_model(conn) -> bool:
    if conn is None or getattr(conn,"closed",1): return False
    try:
        with conn.cursor() as cur:
            cur.execute("""CREATE TABLE IF NOT EXISTS ai_trade_samples (
                iq_order_id TEXT PRIMARY KEY, pair TEXT NOT NULL, direction TEXT NOT NULL,
                candle_from BIGINT, features JSONB NOT NULL,
                outcome TEXT, result_profit NUMERIC(18,4), settled_at TIMESTAMPTZ,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())""")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_ai_samples_settled ON ai_trade_samples(settled_at) WHERE outcome IN ('win','loss')")
            cur.execute("""CREATE TABLE IF NOT EXISTS ai_model_runs (
                id BIGSERIAL PRIMARY KEY, trained_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                model_version TEXT NOT NULL, samples INTEGER NOT NULL, metrics JSONB NOT NULL,
                weights JSONB NOT NULL, active BOOLEAN NOT NULL DEFAULT FALSE)""")
        conn.commit(); return True
    except Exception:
        conn.rollback(); logging.exception("No se pudo inicializar ai_model")
        return False


def save_trade_features(conn, order_id, pair, direction, candle_from, features):
    if not order_id or not features or conn is None or getattr(conn,"closed",1): return False
    try:
        with conn.cursor() as cur:
            cur.execute("""INSERT INTO ai_trade_samples(iq_order_id,pair,direction,candle_from,features)
                VALUES(%s,%s,%s,%s,%s::jsonb) ON CONFLICT(iq_order_id) DO NOTHING""",
                (str(order_id),str(pair),str(direction).lower(),candle_from,json.dumps(features,allow_nan=False)))
        conn.commit(); return True
    except Exception:
        conn.rollback(); logging.exception("No se guardaron features de operación para IA")
        return False



ENTRY_CONTEXT_BINS = {
    "body_ratio": ((0.0, 0.30, "00-30%"), (0.30, 0.50, "30-50%"),
                   (0.50, 0.70, "50-70%"), (0.70, 1.01, "70-100%")),
    "close_position": ((0.0, 0.25, "cierre_bajo"), (0.25, 0.75, "cierre_medio"),
                       (0.75, 1.01, "cierre_alto")),
    "range_position_20": ((-1e9, 0.20, "zona_baja"), (0.20, 0.80, "zona_media"),
                          (0.80, 1e9, "zona_alta")),
    "directional_run": ((-1e9, -3.0, "racha_bajista_3+"), (-3.0, 3.0, "racha_corta"),
                        (3.0, 1e9, "racha_alcista_3+")),
    "distance_support_atr": ((-1e9, 0.5, "soporte_muy_cerca"), (0.5, 1.0, "soporte_cerca"),
                             (1.0, 1e9, "soporte_lejos")),
    "distance_resistance_atr": ((-1e9, 0.5, "resistencia_muy_cerca"), (0.5, 1.0, "resistencia_cerca"),
                                (1.0, 1e9, "resistencia_lejos")),
}


def _summarize_entry_context(rows, min_samples=5):
    """Group settled, broker-confirmed samples by side and pre-entry context bands."""
    groups = {}
    for direction, features, outcome in rows:
        side = str(direction or "").lower()
        label = str(outcome or "").lower()
        if side not in {"call", "put"} or label not in {"win", "loss"}:
            continue
        if isinstance(features, str):
            try:
                features = json.loads(features)
            except (TypeError, ValueError):
                continue
        if not isinstance(features, dict):
            continue
        for feature, bands in ENTRY_CONTEXT_BINS.items():
            try:
                value = float(features.get(feature))
                if not math.isfinite(value):
                    continue
            except (TypeError, ValueError, OverflowError):
                continue
            band = next((name for low, high, name in bands if low <= value < high), None)
            if band is None:
                continue
            key = (side, feature, band)
            bucket = groups.setdefault(key, {"samples": 0, "wins": 0, "losses": 0})
            bucket["samples"] += 1
            bucket["wins"] += int(label == "win")
            bucket["losses"] += int(label == "loss")
    result = []
    for (side, feature, band), counts in groups.items():
        n = counts["samples"]
        if n < int(min_samples):
            continue
        result.append({
            "direction": side, "feature": feature, "band": band,
            **counts, "win_rate_pct": round(100.0 * counts["wins"] / n, 2),
        })
    return sorted(result, key=lambda x: (x["direction"], x["feature"], x["band"]))


def entry_context_outcome_report(conn, pair, min_samples=5, limit=1500):
    """Read-only report of entry contexts linked to settled broker trades."""
    if conn is None or getattr(conn, "closed", 1):
        return {"status": "unavailable", "groups": []}
    try:
        with conn.cursor() as cur:
            cur.execute(
                """SELECT s.direction, s.features, t.outcome
                   FROM ai_trade_samples s
                   JOIN trade_history t ON t.iq_order_id=s.iq_order_id
                   WHERE s.pair=%s AND t.status='accepted'
                     AND t.outcome IN ('win','loss')
                     AND s.outcome IN ('win','loss')
                   ORDER BY t.closed_at DESC NULLS LAST, t.id DESC
                   LIMIT %s""",
                (str(pair), int(limit)),
            )
            rows = cur.fetchall()
        groups = _summarize_entry_context(rows, min_samples=min_samples)
        return {"status": "ok", "pair": str(pair), "samples": len(rows), "groups": groups}
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        logging.exception("No se pudo resumir contexto de entradas para %s.", pair)
        return {"status": "error", "groups": []}


def _sigmoid(z):
    z=max(-30.0,min(30.0,z)); return 1.0/(1.0+math.exp(-z))



def _validation_metrics(probabilities, labels, baseline_probability):
    """Compare holdout predictions with a constant baseline learned only on train."""
    if not labels or len(probabilities) != len(labels):
        return {"valid": False, "reason": "empty_or_mismatched_validation"}
    baseline_probability = max(0.0, min(1.0, float(baseline_probability)))
    correct = sum(int((float(p) >= 0.5) == bool(y))
                  for p, y in zip(probabilities, labels))
    baseline_class = baseline_probability >= 0.5
    baseline_correct = sum(int(baseline_class == bool(y)) for y in labels)
    brier = sum((float(p) - float(y)) ** 2
                for p, y in zip(probabilities, labels)) / len(labels)
    baseline_brier = sum((baseline_probability - float(y)) ** 2
                         for y in labels) / len(labels)
    accuracy = correct / len(labels)
    baseline_accuracy = baseline_correct / len(labels)
    return {
        "valid": accuracy >= baseline_accuracy and brier < baseline_brier,
        "validation_samples": len(labels),
        "accuracy_pct": round(100 * accuracy, 2),
        "baseline_accuracy_pct": round(100 * baseline_accuracy, 2),
        "brier": round(brier, 5),
        "baseline_brier": round(baseline_brier, 5),
        "brier_improvement": round(baseline_brier - brier, 5),
    }


def train_from_settled(conn, min_samples=MIN_TRAINING_SAMPLES):
    """Entrena con el corte temporal más antiguo para entrenamiento y el más reciente para validación."""
    if conn is None or getattr(conn,"closed",1): return {"status":"unavailable","samples":0}
    try:
        with conn.cursor() as cur:
            cur.execute("""SELECT s.features,s.outcome,s.settled_at FROM ai_trade_samples s
                JOIN trade_history t ON t.iq_order_id=s.iq_order_id
                WHERE t.status='accepted' AND t.outcome IN ('win','loss')
                  AND s.outcome IN ('win','loss') AND s.settled_at IS NOT NULL
                ORDER BY s.settled_at ASC""")
            rows=cur.fetchall()
        data=[]
        for feat,outcome,_ in rows:
            if isinstance(feat,str): feat=json.loads(feat)
            x=[_finite(feat.get(k)) for k in FEATURES]
            data.append((x,1.0 if outcome=='win' else 0.0))
        if len(data)<min_samples: return {"status":"insufficient_samples","samples":len(data),"required":min_samples}
        split=max(30,int(len(data)*0.8)); split=min(split,len(data)-10)
        train=data[:split]; test=data[split:]
        if len(train)<30 or len(test)<10:
            return {"status":"insufficient_temporal_validation","samples":len(data),"train":len(train),"test":len(test)}
        # Require both outcomes in each chronological partition; otherwise
        # holdout metrics can be misleading for a one-class sample.
        if len({int(y) for _, y in train}) < 2 or len({int(y) for _, y in test}) < 2:
            return {"status":"insufficient_outcome_diversity","samples":len(data),
                    "train":len(train),"test":len(test)}
        # Estandarización calculada solo sobre train.
        means=[sum(x[j] for x,_ in train)/len(train) for j in range(len(FEATURES))]
        stds=[math.sqrt(sum((x[j]-means[j])**2 for x,_ in train)/len(train)) or 1.0 for j in range(len(FEATURES))]
        xs=[[(x[j]-means[j])/stds[j] for j in range(len(FEATURES))] for x,_ in train]
        weights=[0.0]*len(FEATURES); bias=0.0; lr=0.03; reg=0.002
        for epoch in range(450):
            gw=[0.0]*len(FEATURES); gb=0.0
            for x,(_,y) in zip(xs,train):
                p=_sigmoid(sum(a*b for a,b in zip(weights,x))+bias); err=p-y
                for j in range(len(weights)): gw[j]+=err*x[j]
                gb+=err
            n=len(train)
            for j in range(len(weights)): weights[j]-=lr*(gw[j]/n+reg*weights[j])
            bias-=lr*gb/n
        probabilities=[]; labels=[]
        for x,y in test:
            z=[(x[j]-means[j])/stds[j] for j in range(len(FEATURES))]
            probabilities.append(_sigmoid(sum(a*b for a,b in zip(weights,z))+bias))
            labels.append(y)
        # The baseline is estimated from training labels only: no holdout leakage.
        baseline_probability = sum(y for _, y in train) / len(train)
        metrics = _validation_metrics(probabilities, labels, baseline_probability)
        metrics["train_samples"] = len(train)
        if not metrics["valid"]:
            return {"status":"candidate_rejected_baseline","samples":len(data),**metrics}
        model={"features":list(FEATURES),"means":means,"stds":stds,"weights":weights,"bias":bias}
        with conn.cursor() as cur:
            cur.execute("INSERT INTO ai_model_runs(model_version,samples,metrics,weights,active) VALUES(%s,%s,%s::jsonb,%s::jsonb,FALSE)",
                        (MODEL_VERSION,len(data),json.dumps(metrics),json.dumps(model)))
        conn.commit()
        return {"status":"candidate_saved_shadow_only","samples":len(data),**metrics}
    except Exception:
        conn.rollback(); logging.exception("Falló el entrenamiento IA")
        return {"status":"error","samples":0}


def predict_shadow(conn, features):
    """Devuelve score exploratorio del modelo más reciente; nunca una autorización de compra."""
    if not features or conn is None or getattr(conn,"closed",1): return {"status":"no_prediction"}
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT weights,metrics,samples FROM ai_model_runs ORDER BY trained_at DESC,id DESC LIMIT 1")
            row=cur.fetchone()
        if not row: return {"status":"no_model"}
        model=row[0] if isinstance(row[0],dict) else json.loads(row[0])
        x=[_finite(features.get(k)) for k in model["features"]]
        z=[(x[i]-model["means"][i])/(model["stds"][i] or 1) for i in range(len(x))]
        p=_sigmoid(sum(a*b for a,b in zip(model["weights"],z))+model["bias"])
        return {"status":"shadow_only","win_score_pct":round(100*p,1),"samples":int(row[2]),"metrics":row[1]}
    except Exception:
        conn.rollback(); logging.exception("No se pudo calcular predicción IA")
        return {"status":"error"}


def settle_ai_sample(conn, order_id, outcome, profit):
    if conn is None or getattr(conn,"closed",1) or not order_id: return False
    try:
        with conn.cursor() as cur:
            cur.execute("""UPDATE ai_trade_samples SET outcome=%s,result_profit=%s,settled_at=NOW()
                WHERE iq_order_id=%s AND outcome IS NULL""",(outcome,float(profit),str(order_id)))
        conn.commit(); return cur.rowcount>0
    except Exception:
        conn.rollback(); logging.exception("No se pudo etiquetar muestra IA liquidada")
        return False
