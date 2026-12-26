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
    "directional_run", "volatility_10", "volatility_20",
    "close_position", "range_position_20", "efficiency_10", "efficiency_20",
    "trend_alignment_10_20", "hour_sin", "hour_cos",
)
MIN_TRAINING_SAMPLES = 30
MODEL_VERSION = "logistic_sgd_multiscale_v2"


def _finite(x, default=0.0):
    try:
        v=float(x)
        return v if math.isfinite(v) else default
    except (TypeError, ValueError): return default


def extract_features(df) -> dict[str, float]:
    """Extrae contexto multi-escala de 21 velas cerradas, sin datos futuros."""
    if df is None or len(df) < 21: return {}
    rows=[]
    for _, r in df.tail(21).iterrows():
        o=_finite(r.get("open")); c=_finite(r.get("close")); h=_finite(r.get("high", r.get("max"))); l=_finite(r.get("low", r.get("min")))
        if h < max(o,c) or l > min(o,c) or h <= l: return {}
        rng=max(h-l, 1e-12); body=abs(c-o)
        rows.append({"o":o,"c":c,"h":h,"l":l,"rng":rng,"body":body,
                     "up":max(0,h-max(o,c))/rng,"low":max(0,min(o,c)-l)/rng,
                     "body_ratio":body/rng,"dir":1 if c>o else (-1 if c<o else 0),
                     "pos":(c-l)/rng})
    last=rows[-1]; closes=[x["c"] for x in rows]
    returns=[]
    for n in (1,3,5,10,20):
        base=closes[-1-n]
        returns.append((closes[-1]-base)/base if base else 0.0)
    dirs10=[x["dir"] for x in rows[-10:]]; dirs20=[x["dir"] for x in rows]
    run=0
    for d in reversed(dirs10):
        if not d or (run and (run>0)!=(d>0)): break
        run += d
    avg_range10=sum(x["rng"] for x in rows[-10:])/10
    avg_range20=sum(x["rng"] for x in rows)/20
    net10=rows[-1]["c"]-rows[-10]["o"]
    net20=rows[-1]["c"]-rows[0]["o"]
    sum_range10=sum(x["rng"] for x in rows[-10:]) or 1e-12
    sum_range20=sum(x["rng"] for x in rows) or 1e-12
    hi20=max(x["h"] for x in rows); lo20=min(x["l"] for x in rows)
    epochs=[]
    try: epochs=[int(float(x)) for x in df.tail(1)["from"].tolist()]
    except Exception: pass
    hour=(epochs[0]//3600)%24 if epochs else 0
    bull10=sum(d>0 for d in dirs10); bear10=sum(d<0 for d in dirs10)
    bull20=sum(d>0 for d in dirs20); bear20=sum(d<0 for d in dirs20)
    trend10=1 if net10>0 else (-1 if net10<0 else 0)
    trend20=1 if net20>0 else (-1 if net20<0 else 0)
    vals=[*returns,last["body_ratio"],last["up"],last["low"],last["rng"]/(avg_range20 or 1),
          bull10,bear10,bull20,bear20,run,
          (sum(x["rng"] for x in rows[-10:])/10)/(avg_range20 or 1),
          (sum(x["rng"] for x in rows)/20)/(avg_range20 or 1),last["pos"],
          (last["c"]-lo20)/max(hi20-lo20,1e-12),abs(net10)/sum_range10,abs(net20)/sum_range20,
          int(trend10==trend20 and trend10!=0),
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


def _sigmoid(z):
    z=max(-30.0,min(30.0,z)); return 1.0/(1.0+math.exp(-z))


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
        if len(data)<min_samples: return {"status":"insufficient_samples","samples":len(data)}
        split=max(20,int(len(data)*0.8)); split=min(split,len(data)-5)
        train=data[:split]; test=data[split:]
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
        correct=0; brier=0.0
        for x,y in test:
            z=[(x[j]-means[j])/stds[j] for j in range(len(FEATURES))]
            p=_sigmoid(sum(a*b for a,b in zip(weights,z))+bias)
            correct += int((p>=0.5)==bool(y)); brier+=(p-y)**2
        metrics={"validation_samples":len(test),"accuracy_pct":round(100*correct/len(test),2),"brier":round(brier/len(test),5),"train_samples":len(train)}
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
