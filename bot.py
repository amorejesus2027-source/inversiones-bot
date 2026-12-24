import time
import os
import logging
from decimal import Decimal

import pandas as pd
from iqoptionapi.stable_api import IQ_Option

from strategy import get_reversal_signal

# PostgreSQL is optional: a database outage must not stop the trading loop.
try:
    import psycopg2
    from psycopg2.extras import execute_values
except ImportError:
    psycopg2 = None
    execute_values = None

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

EMAIL = os.getenv("IQ_EMAIL")
PASSWORD = os.getenv("IQ_PASSWORD")
DATABASE_URL = os.getenv("DATABASE_URL")

# Preserve the original trading configuration.
BASE_AMOUNT = 3.33
EXPIRATION = 1
TIMEFRAME = 60
ENTRY_START = 0
ENTRY_END = 2
MIN_FORCE = 98

PARES = [
    "EURUSD-OTC",
    "AUDCAD-OTC",
    "USDJPY-OTC",
    "EURJPY-OTC",
    "GBPJPY-OTC",
]

iq = None
SEÑAL = None
ULTIMA_VELA = None
db_conn = None


def db_connect():
    """Connect/reconnect to Railway PostgreSQL. Does not affect IQ connection."""
    global db_conn
    if not DATABASE_URL or psycopg2 is None:
        return False

    try:
        if db_conn is not None and db_conn.closed == 0:
            return True
        db_conn = psycopg2.connect(
            DATABASE_URL,
            connect_timeout=5,
            sslmode=os.getenv("PGSSLMODE", "require"),
        )
        db_conn.autocommit = False
        logging.info("PostgreSQL conectado.")
        return True
    except Exception:
        logging.exception("No se pudo conectar a PostgreSQL.")
        db_conn = None
        return False


def db_execute(query, params=None, many=None):
    """Run a database operation; log failures without stopping the bot."""
    global db_conn
    if not db_connect():
        return False
    try:
        with db_conn.cursor() as cur:
            if many is not None:
                execute_values(cur, query, many)
            else:
                cur.execute(query, params)
        db_conn.commit()
        return True
    except Exception:
        logging.exception("Error guardando datos en PostgreSQL.")
        try:
            db_conn.rollback()
        except Exception:
            pass
        try:
            db_conn.close()
        except Exception:
            pass
        db_conn = None
        return False


def init_database():
    if not db_connect():
        logging.warning("Base de datos desactivada; el bot seguirá sin persistencia.")
        return

    statements = [
        """
        CREATE TABLE IF NOT EXISTS candle_history (
            pair TEXT NOT NULL,
            candle_from BIGINT NOT NULL,
            candle_to BIGINT,
            open DOUBLE PRECISION,
            high DOUBLE PRECISION,
            low DOUBLE PRECISION,
            close DOUBLE PRECISION,
            volume DOUBLE PRECISION,
            saved_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (pair, candle_from)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS signal_history (
            id BIGSERIAL PRIMARY KEY,
            pair TEXT NOT NULL,
            candle_from BIGINT,
            signal_direction TEXT NOT NULL,
            execution_direction TEXT,
            force DOUBLE PRECISION,
            strategy TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (pair, candle_from, signal_direction, strategy)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS trade_history (
            id BIGSERIAL PRIMARY KEY,
            iq_order_id TEXT UNIQUE,
            pair TEXT NOT NULL,
            signal_direction TEXT,
            execution_direction TEXT NOT NULL,
            amount NUMERIC(18, 4) NOT NULL,
            expiration_minutes INTEGER NOT NULL,
            force DOUBLE PRECISION,
            strategy TEXT,
            status TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
    ]
    for statement in statements:
        if not db_execute(statement):
            logging.error("No se pudo inicializar el esquema PostgreSQL.")
            return
    logging.info("Tablas PostgreSQL listas.")


def candle_epoch(row):
    value = row.get("from")
    if pd.isna(value):
        value = row.get("at")
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def save_candles(pair, df):
    if df is None or df.empty:
        return
    rows = []
    for _, row in df.iterrows():
        epoch = candle_epoch(row)
        if epoch is None:
            continue
        try:
            rows.append((
                pair,
                epoch,
                int(row["to"]) if pd.notna(row.get("to")) else None,
                float(row["open"]),
                float(row["high"]),
                float(row["low"]),
                float(row["close"]),
                float(row["volume"]) if pd.notna(row.get("volume")) else None,
            ))
        except (KeyError, TypeError, ValueError):
            continue

    if rows:
        db_execute(
            """
            INSERT INTO candle_history
                (pair, candle_from, candle_to, open, high, low, close, volume)
            VALUES %s
            ON CONFLICT (pair, candle_from) DO UPDATE SET
                candle_to = EXCLUDED.candle_to,
                open = EXCLUDED.open,
                high = EXCLUDED.high,
                low = EXCLUDED.low,
                close = EXCLUDED.close,
                volume = EXCLUDED.volume,
                saved_at = NOW()
            """,
            many=rows,
        )


def save_signal(pair, df, direction, force, strategy_name):
    epoch = candle_epoch(df.iloc[-1]) if df is not None and not df.empty else None
    db_execute(
        """
        INSERT INTO signal_history
            (pair, candle_from, signal_direction, force, strategy)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (pair, candle_from, signal_direction, strategy) DO NOTHING
        """,
        (pair, epoch, direction, float(force), strategy_name),
    )


def save_trade(order_id, pair, signal_direction, execution_direction, force, strategy_name, accepted):
    db_execute(
        """
        INSERT INTO trade_history
            (iq_order_id, pair, signal_direction, execution_direction,
             amount, expiration_minutes, force, strategy, status)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (iq_order_id) DO NOTHING
        """,
        (
            str(order_id) if order_id is not None else None,
            pair,
            signal_direction,
            execution_direction,
            Decimal(str(BASE_AMOUNT)),
            EXPIRATION,
            float(force),
            strategy_name,
            "accepted" if accepted else "rejected",
        ),
    )


def connect():
    global iq
    iq = IQ_Option(EMAIL, PASSWORD)
    iq.connect()

    if iq.check_connect():
        iq.change_balance("PRACTICE")
        logging.info("Conectado a IQ Option en cuenta PRACTICE.")
    else:
        raise ConnectionError("No se pudo conectar a IQ Option.")


def get_df(par):
    candles = iq.get_candles(par, TIMEFRAME, 50, time.time())
    df = pd.DataFrame(candles)
    # Renombrado compatible con versiones actuales de Pandas.
    df = df.rename(columns={"max": "high", "min": "low"})
    return df


def ejecutar(par, direccion, signal_direction, fuerza, tipo):
    try:
        estado, id_op = iq.buy(BASE_AMOUNT, par, direccion, EXPIRATION)
    except Exception:
        logging.exception("Error enviando orden a IQ Option.")
        save_trade(None, par, signal_direction, direccion, fuerza, tipo, False)
        return

    if estado:
        logging.info(
            "OPERACIÓN ACEPTADA | %s | %s | ID=%s",
            direccion.upper(), par, id_op
        )
        save_trade(id_op, par, signal_direction, direccion, fuerza, tipo, True)
    else:
        logging.error("Orden rechazada | %s | %s", direccion.upper(), par)
        save_trade(None, par, signal_direction, direccion, fuerza, tipo, False)


def run():
    global SEÑAL, ULTIMA_VELA

    connect()
    init_database()

    while True:
        try:
            server_time = iq.get_server_timestamp()
            segundos = server_time % 60
            vela = int(server_time // 60)

            if 55 <= segundos <= 58:
                mejor = None

                for par in PARES:
                    df = get_df(par)
                    save_candles(par, df)

                    resultado = get_reversal_signal(df)
                    if resultado:
                        direccion, fuerza, tipo = resultado
                        if fuerza >= MIN_FORCE:
                            mejor = (par, direccion, fuerza, tipo, df)

                if mejor:
                    SEÑAL = mejor
                    par, direccion, fuerza, tipo, df = mejor
                    save_signal(par, df, direccion, fuerza, tipo)
                    logging.info("Señal detectada: %s", mejor[:4])

            if (
                SEÑAL
                and ENTRY_START <= segundos <= ENTRY_END
                and vela != ULTIMA_VELA
            ):
                ULTIMA_VELA = vela

                par, signal_direction, fuerza, tipo, _df = SEÑAL
                SEÑAL = None

                # Preserve original behavior: invert every detected direction.
                direccion = "put" if signal_direction == "call" else "call"

                logging.info(
                    "SNIPER INVERTIDO | %s | %s | Fuerza: %s",
                    par, direccion, fuerza
                )
                ejecutar(par, direccion, signal_direction, fuerza, tipo)

            time.sleep(0.2)

        except Exception:
            logging.exception("Error en el ciclo principal.")
            time.sleep(2)
            try:
                connect()
            except Exception:
                logging.exception("No se pudo restablecer IQ Option.")
                time.sleep(5)


if __name__ == "__main__":
    if not EMAIL or not PASSWORD:
        logging.error("Faltan IQ_EMAIL o IQ_PASSWORD.")
    else:
        run()
