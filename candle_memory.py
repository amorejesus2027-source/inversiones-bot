"""Memoria cronologica de velas M5 y de la vela que sigue a cada una.

Cada fila conserva OHLCV y caracteristicas derivadas. Cuando llega una vela
posterior, se enlaza como next_* de la vela anterior. No usa datos futuros
para generar senales; el resultado posterior solo etiqueta el aprendizaje.
"""
from __future__ import annotations
import logging
import math


def init_candle_memory(conn) -> bool:
    if conn is None or getattr(conn, "closed", 1):
        return False
    sql = [
        """CREATE TABLE IF NOT EXISTS candle_memory (
            pair TEXT NOT NULL,
            candle_from BIGINT NOT NULL,
            candle_to BIGINT,
            open DOUBLE PRECISION NOT NULL,
            high DOUBLE PRECISION NOT NULL,
            low DOUBLE PRECISION NOT NULL,
            close DOUBLE PRECISION NOT NULL,
            volume DOUBLE PRECISION,
            body DOUBLE PRECISION NOT NULL,
            candle_range DOUBLE PRECISION NOT NULL,
            upper_wick DOUBLE PRECISION NOT NULL,
            lower_wick DOUBLE PRECISION NOT NULL,
            body_pct DOUBLE PRECISION NOT NULL,
            direction TEXT NOT NULL,
            prev_direction TEXT,
            prev_body_pct DOUBLE PRECISION,
            prev_range DOUBLE PRECISION,
            next_from BIGINT,
            next_open DOUBLE PRECISION,
            next_high DOUBLE PRECISION,
            next_low DOUBLE PRECISION,
            next_close DOUBLE PRECISION,
            next_direction TEXT,
            next_move DOUBLE PRECISION,
            next_outcome TEXT,
            saved_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY(pair,candle_from)
        )""",
        "CREATE INDEX IF NOT EXISTS idx_candle_memory_pair_time ON candle_memory(pair,candle_from)",
        "CREATE INDEX IF NOT EXISTS idx_candle_memory_next ON candle_memory(pair,next_from)",
    ]
    try:
        with conn.cursor() as cur:
            for q in sql: cur.execute(q)
        conn.commit()
        return True
    except Exception:
        conn.rollback(); logging.exception("No se pudo crear candle_memory")
        return False


def _num(row, *keys, default=None):
    for key in keys:
        try:
            value = row.get(key)
            if value is not None:
                value = float(value)
                if math.isfinite(value): return value
        except (AttributeError, TypeError, ValueError):
            pass
    return default


def record_candle_sequence(conn, pair, df) -> int:
    """Guarda todas las velas disponibles y enlaza cada vela con su sucesora."""
    if conn is None or getattr(conn, "closed", 1) or df is None or df.empty:
        return 0
    rows=[]
    ordered=df.sort_values("from").to_dict("records") if "from" in df.columns else df.to_dict("records")
    previous=None
    for raw in ordered:
        try:
            epoch=int(float(raw.get("from", raw.get("at"))))
            o=_num(raw,"open"); h=_num(raw,"high","max"); lo=_num(raw,"low","min"); c=_num(raw,"close")
            if not epoch or None in (o,h,lo,c) or h < max(o,c,lo) or lo > min(o,c,h): continue
            rng=max(0.0,h-lo); body=abs(c-o)
            upper=max(0.0,h-max(o,c)); lower=max(0.0,min(o,c)-lo)
            direction="CALL" if c>o else ("PUT" if c<o else "DOJI")
            rows.append((str(pair),epoch,int(epoch+300),o,h,lo,c,_num(raw,"volume",default=0.0),body,rng,upper,lower,(body/rng*100 if rng else 0.0),direction,
                         previous["direction"] if previous else None,previous["body_pct"] if previous else None,previous["range"] if previous else None))
            previous={"direction":direction,"body_pct":(body/rng*100 if rng else 0.0),"range":rng}
        except (TypeError,ValueError,OverflowError):
            continue
    if not rows: return 0
    try:
        with conn.cursor() as cur:
            cur.executemany("""INSERT INTO candle_memory
                (pair,candle_from,candle_to,open,high,low,close,volume,body,candle_range,upper_wick,lower_wick,body_pct,direction,prev_direction,prev_body_pct,prev_range)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT(pair,candle_from) DO UPDATE SET
                candle_to=EXCLUDED.candle_to,open=EXCLUDED.open,high=EXCLUDED.high,low=EXCLUDED.low,close=EXCLUDED.close,
                volume=EXCLUDED.volume,body=EXCLUDED.body,candle_range=EXCLUDED.candle_range,upper_wick=EXCLUDED.upper_wick,
                lower_wick=EXCLUDED.lower_wick,body_pct=EXCLUDED.body_pct,direction=EXCLUDED.direction,
                prev_direction=EXCLUDED.prev_direction,prev_body_pct=EXCLUDED.prev_body_pct,prev_range=EXCLUDED.prev_range""",rows)
            # Enlace temporal: la vela N recibe los datos de N+1, nunca al reves.
            cur.execute("""WITH seq AS (
                SELECT pair,candle_from,LEAD(candle_from) OVER(PARTITION BY pair ORDER BY candle_from) nf,
                       LEAD(open) OVER(PARTITION BY pair ORDER BY candle_from) no,
                       LEAD(high) OVER(PARTITION BY pair ORDER BY candle_from) nh,
                       LEAD(low) OVER(PARTITION BY pair ORDER BY candle_from) nl,
                       LEAD(close) OVER(PARTITION BY pair ORDER BY candle_from) nc,
                       LEAD(direction) OVER(PARTITION BY pair ORDER BY candle_from) nd
                FROM candle_memory WHERE pair=%s
            ) UPDATE candle_memory m SET next_from=s.nf,next_open=s.no,next_high=s.nh,next_low=s.nl,next_close=s.nc,next_direction=s.nd,
                next_move=CASE WHEN s.nc IS NULL THEN NULL ELSE s.nc-m.close END,
                next_outcome=CASE WHEN s.nc IS NULL THEN NULL WHEN m.direction='CALL' AND s.nc>m.close THEN 'continuation'
                    WHEN m.direction='PUT' AND s.nc<m.close THEN 'continuation' WHEN m.direction='DOJI' THEN 'undefined' ELSE 'reversal' END
                FROM seq s WHERE m.pair=s.pair AND m.candle_from=s.candle_from""",(str(pair),))
        conn.commit(); return len(rows)
    except Exception:
        conn.rollback(); logging.exception("No se pudo guardar memoria secuencial de velas")
        return 0
