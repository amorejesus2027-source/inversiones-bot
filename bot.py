import time
import os
import logging
import queue
import threading
from decimal import Decimal
from datetime import datetime
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from iqoptionapi.stable_api import IQ_Option

# Keep the strategy module filename exactly as strategy.py in GitHub/Railway.
from strategy import get_reversal_signal, get_reversal_diagnostics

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

TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
TELEGRAM_API = (
    f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    if TELEGRAM_TOKEN else None
)

# Preserve the trading configuration received from the user.
BASE_AMOUNT = 120
EXPIRATION = 1
TIMEFRAME = 60
ENTRY_START = 0
ENTRY_END = 2
MIN_FORCE = 70.0
ANALYSIS_START = 1
ENTRY_DEADLINE = 12

# Pares de divisas del mercado normal (no OTC).
# La cuenta permanece en PRACTICE; esto no activa dinero real.
PARES = [
    "EURUSD",
    "EURGBP",
    "EURJPY",
    "GBPUSD",
    "USDJPY",
]

# Telegram runs in a separate thread so sending reports never blocks M1 analysis.
TG_QUEUE = queue.Queue(maxsize=500)
TG_MIN_INTERVAL = max(1.1, float(os.getenv("TG_MIN_INTERVAL", "1.2")))
TG_STOP = threading.Event()

iq = None
SEÑAL = None
ULTIMA_VELA = None
ULTIMA_VELA_ANALIZADA = None
db_conn = None
ORDER_ATTEMPTS = set()  # (par, candle_from): prevents duplicate submits in this worker


def telegram_worker():
    """Envía mensajes en cola y registra la respuesta real de Telegram."""
    if not TELEGRAM_API or not TELEGRAM_CHAT_ID:
        logging.error(
            "TELEGRAM DESACTIVADO: falta TELEGRAM_TOKEN o TELEGRAM_CHAT_ID. "
            "Revisa Railway > Variables."
        )
        return

    logging.info(
        "Telegram worker iniciado. TOKEN=%s, CHAT_ID=%s.",
        "configurado" if TELEGRAM_TOKEN else "ausente",
        "configurado" if TELEGRAM_CHAT_ID else "ausente",
    )
    session = requests.Session()

    while not TG_STOP.is_set():
        try:
            message = TG_QUEUE.get(timeout=1)
        except queue.Empty:
            continue

        sent = False
        try:
            for attempt in range(1, 4):
                try:
                    response = session.post(
                        TELEGRAM_API,
                        json={
                            "chat_id": TELEGRAM_CHAT_ID,
                            "text": message,
                            "disable_web_page_preview": True,
                        },
                        timeout=20,
                    )

                    try:
                        payload = response.json()
                    except ValueError:
                        payload = {}

                    if response.status_code == 429:
                        wait_seconds = float(
                            payload.get("parameters", {}).get("retry_after", 3)
                        )
                        logging.warning(
                            "Telegram limitó el envío (429). Reintento en %.1f s.",
                            wait_seconds,
                        )
                        time.sleep(min(max(wait_seconds, 1), 30))
                        continue

                    if response.status_code >= 400 or not payload.get("ok"):
                        description = payload.get(
                            "description", response.text[:500]
                        )
                        logging.error(
                            "Telegram rechazó el mensaje. HTTP=%s; detalle=%s",
                            response.status_code,
                            description,
                        )
                        # Errores de configuración/chat no se arreglan reintentando.
                        if response.status_code in (400, 401, 403):
                            break
                        if attempt < 3:
                            time.sleep(2 * attempt)
                        continue

                    sent = True
                    logging.info(
                        "Telegram: mensaje enviado correctamente. message_id=%s",
                        payload.get("result", {}).get("message_id"),
                    )
                    break

                except requests.RequestException as exc:
                    logging.exception(
                        "Error de red enviando a Telegram (intento %s/3): %s",
                        attempt,
                        exc,
                    )
                    if attempt < 3:
                        time.sleep(2 * attempt)

            if not sent:
                logging.error(
                    "Telegram: mensaje NO entregado después de los reintentos."
                )
        finally:
            TG_QUEUE.task_done()
            time.sleep(TG_MIN_INTERVAL)


def tg(message):
    """Encola mensajes de Telegram y divide textos largos en bloques seguros."""
    if not TELEGRAM_API or not TELEGRAM_CHAT_ID:
        logging.error(
            "Mensaje Telegram omitido: falta TELEGRAM_TOKEN o TELEGRAM_CHAT_ID."
        )
        return False

    text_message = str(message)
    # Telegram permite hasta 4096 caracteres; dejamos margen de seguridad.
    chunks = []
    remaining = text_message
    while len(remaining) > 3900:
        cut = remaining.rfind("\n", 0, 3900)
        if cut < 1000:
            cut = 3900
        chunks.append(remaining[:cut])
        remaining = remaining[cut:].lstrip("\n")
    chunks.append(remaining or "")

    queued = 0
    for chunk in chunks:
        try:
            TG_QUEUE.put_nowait(chunk)
            queued += 1
        except queue.Full:
            logging.error(
                "Cola Telegram llena: se encolaron %s de %s bloques.",
                queued, len(chunks)
            )
            return False

    logging.info(
        "Telegram: %s bloque(s) agregado(s) a la cola. Pendientes=%s.",
        queued, TG_QUEUE.qsize()
    )
    return True


def start_telegram():
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        logging.error(
            "FALTAN VARIABLES DE TELEGRAM. Configura TELEGRAM_TOKEN y "
            "TELEGRAM_CHAT_ID en Railway > Variables."
        )
        return

    worker = threading.Thread(
        target=telegram_worker,
        name="telegram-worker",
        daemon=True,
    )
    worker.start()

    tg(
        "🤖 BOT IQ OPTION M1 INICIADO\n"
        "Cuenta: PRACTICE\n"
        f"Pares: {', '.join(PARES)}\n"
        "PRUEBA DE TELEGRAM: si recibes este mensaje, la conexión funciona.\n"
        "Mercado: divisas normal (NO OTC).\n"
        "Se enviarán análisis M1, velas cerradas, señales y operaciones."
    )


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
        """
        CREATE TABLE IF NOT EXISTS order_attempts (
            id BIGSERIAL PRIMARY KEY,
            pair TEXT NOT NULL,
            candle_from BIGINT NOT NULL,
            signal_direction TEXT NOT NULL,
            execution_direction TEXT NOT NULL,
            force DOUBLE PRECISION NOT NULL,
            amount NUMERIC(18, 4) NOT NULL,
            expiration_minutes INTEGER NOT NULL,
            status TEXT NOT NULL,
            iq_order_id TEXT,
            broker_response TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (pair, candle_from)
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


def save_trade(order_id, pair, signal_direction, execution_direction, force, strategy_name, status):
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
            str(status),
        ),
    )


def reserve_order_attempt(pair, candle_from, signal_direction, execution_direction, force):
    """Reserve one order per pair/candle before calling the broker.

    When PostgreSQL is configured, reservation must be persisted first. This
    prevents a Railway restart from resubmitting the same candle's signal.
    """
    key = (str(pair), int(candle_from))
    if key in ORDER_ATTEMPTS:
        return False, "Esta vela ya intentó enviar una orden en este proceso."

    if DATABASE_URL:
        if not db_connect():
            return False, "PostgreSQL no está disponible; se bloqueó la orden para evitar duplicados."
        try:
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO order_attempts
                        (pair, candle_from, signal_direction, execution_direction,
                         force, amount, expiration_minutes, status)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, 'submitting')
                    ON CONFLICT (pair, candle_from) DO NOTHING
                    RETURNING id
                    """,
                    (pair, int(candle_from), signal_direction, execution_direction,
                     float(force), Decimal(str(BASE_AMOUNT)), EXPIRATION),
                )
                row = cur.fetchone()
            db_conn.commit()
            if not row:
                ORDER_ATTEMPTS.add(key)
                return False, "Ya existe un intento registrado para este par y esta vela."
        except Exception as exc:
            logging.exception("No se pudo reservar la orden en PostgreSQL.")
            try:
                db_conn.rollback()
            except Exception:
                pass
            return False, f"No se pudo guardar la reserva en PostgreSQL: {exc}"

    ORDER_ATTEMPTS.add(key)
    return True, None


def finish_order_attempt(pair, candle_from, status, order_id=None, detail=None):
    """Persist the broker's final response without resubmitting the order."""
    if not DATABASE_URL:
        return
    db_execute(
        """
        UPDATE order_attempts
        SET status = %s, iq_order_id = %s, broker_response = %s, updated_at = NOW()
        WHERE pair = %s AND candle_from = %s
        """,
        (status, str(order_id) if order_id is not None else None,
         str(detail)[:1000] if detail is not None else None,
         pair, int(candle_from)),
    )


def get_active_catalogue():
    """Refresh and return the broker's symbol-to-active-id catalogue."""
    catalogue = iq.get_all_ACTIVES_OPCODE()
    if not isinstance(catalogue, dict) or not catalogue:
        updater = getattr(iq, "update_ACTIVES_OPCODE", None)
        if callable(updater):
            updater()
        catalogue = iq.get_all_ACTIVES_OPCODE()
    return catalogue if isinstance(catalogue, dict) else {}


def connect():
    global iq
    iq = IQ_Option(EMAIL, PASSWORD)
    iq.connect()

    if iq.check_connect():
        iq.change_balance("PRACTICE")
        logging.info("Conectado a IQ Option en cuenta PRACTICE.")
        tg("🟢 Conexión con IQ Option establecida. Cuenta: PRACTICE.")
    else:
        raise ConnectionError("No se pudo conectar a IQ Option.")


def get_df(par, server_time):
    """Fetch candles and keep only fully closed M1 candles."""
    candles = iq.get_candles(par, TIMEFRAME, 50, server_time)
    df = pd.DataFrame(candles)
    if df.empty:
        return df

    df = df.rename(columns={"max": "high", "min": "low"})
    if "from" in df.columns:
        starts = pd.to_numeric(df["from"], errors="coerce")
        df = df.loc[starts + TIMEFRAME <= int(server_time)].copy()
    elif "to" in df.columns:
        ends = pd.to_numeric(df["to"], errors="coerce")
        df = df.loc[ends <= int(server_time)].copy()

    return df.sort_values("from").reset_index(drop=True) if "from" in df.columns else df


def candle_metrics(row):
    o = float(row["open"])
    h = float(row["high"])
    low = float(row["low"])
    c = float(row["close"])
    candle_range = max(0.0, h - low)
    candle_body = abs(c - o)
    upper_wick = max(0.0, h - max(o, c))
    lower_wick = max(0.0, min(o, c) - low)
    color = "🟢 ALCISTA" if c > o else ("🔴 BAJISTA" if c < o else "⚪ DOJI")
    body_pct = (candle_body / candle_range * 100) if candle_range else 0.0
    return {
        "open": o, "high": h, "low": low, "close": c,
        "range": candle_range, "body": candle_body,
        "upper": upper_wick, "lower": lower_wick,
        "color": color, "body_pct": body_pct,
    }


def candle_time(row):
    epoch = candle_epoch(row)
    if epoch is None:
        return "hora no disponible"
    try:
        return datetime.fromtimestamp(epoch, ZoneInfo("America/Bogota")).strftime("%H:%M:%S")
    except Exception:
        return datetime.fromtimestamp(epoch).strftime("%H:%M:%S")


def send_pair_analysis(pair, df, resultado, diagnostico=None):
    """Envía análisis, señal y OHLC de las últimas cinco velas M1 cerradas."""
    if df is None or df.empty:
        tg(
            f"📊 ANÁLISIS M1 | {pair}\n"
            "No se recibieron velas cerradas de IQ Option."
        )
        logging.warning("%s: informe sin velas enviado a la cola.", pair)
        return

    last = df.iloc[-1]
    m = candle_metrics(last)
    recent = df.tail(5)

    sequence = " ".join(
        "🟢" if float(r["close"]) > float(r["open"])
        else ("🔴" if float(r["close"]) < float(r["open"]) else "⚪")
        for _, r in recent.iterrows()
    )

    candle_lines = []
    for _, candle in recent.iterrows():
        cm = candle_metrics(candle)
        candle_lines.append(
            f"{candle_time(candle)} | {cm['color']} | "
            f"O:{cm['open']:.6f} H:{cm['high']:.6f} "
            f"L:{cm['low']:.6f} C:{cm['close']:.6f}"
        )

    if resultado:
        direction, force, strategy_name = resultado
        signal_text = (
            f"🚨 SEÑAL DETECTADA: {direction.upper()}\n"
            f"Estrategia: {strategy_name}\n"
            f"Fuerza: {float(force):.2f}%"
        )
        if float(force) < MIN_FORCE:
            signal_text += (
                f"\nEstado: no cumple el mínimo configurado "
                f"({MIN_FORCE}%)."
            )
        else:
            signal_text += "\nEstado: cumple el umbral de fuerza."
    else:
        razones = (diagnostico or {}).get("reasons", [])
        if razones:
            signal_text = "ℹ️ SIN SEÑAL VÁLIDA\nMotivos:\n" + "\n".join(f"• {r}" for r in razones)
        else:
            signal_text = "ℹ️ SIN SEÑAL VÁLIDA\nLa estrategia no encontró una condición completa."

    message = (
        f"📊 ANÁLISIS M1 | {pair}\n"
        f"Vela más reciente: {candle_time(last)} (hora Colombia)\n"
        f"Color: {m['color']}\n"
        f"Secuencia últimas 5: {sequence}\n\n"
        "🕯️ ÚLTIMAS 5 VELAS M1 CERRADAS\n"
        + "\n".join(candle_lines)
        + "\n\n"
        + f"DETALLE ÚLTIMA VELA\n"
        + f"Open: {m['open']:.8f}\n"
        + f"High: {m['high']:.8f}\n"
        + f"Low: {m['low']:.8f}\n"
        + f"Close: {m['close']:.8f}\n"
        + f"Rango: {m['range']:.8f}\n"
        + f"Cuerpo: {m['body']:.8f} ({m['body_pct']:.1f}% del rango)\n"
        + f"Mecha superior: {m['upper']:.8f}\n"
        + f"Mecha inferior: {m['lower']:.8f}\n\n"
        + signal_text
    )

    if not tg(message):
        logging.error("%s: no se pudo agregar el análisis a la cola Telegram.", pair)
    else:
        logging.info("%s: análisis M1 agregado a la cola de Telegram.", pair)


def ejecutar(par, direccion, signal_direction, fuerza, tipo, candle_from):
    """Submit once, classify the broker response, and never retry blindly."""
    if float(fuerza) < MIN_FORCE:
        logging.warning(
            "ORDEN BLOQUEADA POR FUERZA | %s | %.2f%% < %.2f%%",
            par, float(fuerza), MIN_FORCE,
        )
        tg(
            f"⛔ ORDEN BLOQUEADA: fuerza inferior al mínimo\nPar: {par}\n"
            f"Fuerza: {float(fuerza):.2f}%\nMínimo: {MIN_FORCE:.0f}%"
        )
        return

    if not iq or not iq.check_connect():
        detail = "La conexión con IQ Option no está activa antes del envío."
        logging.error("%s | %s", detail, par)
        tg(f"⚠️ ORDEN NO ENVIADA\nPar: {par}\nDetalle: {detail}")
        return

    reserved, reserve_error = reserve_order_attempt(
        par, candle_from, signal_direction, direccion, fuerza
    )
    if not reserved:
        logging.warning("ORDEN NO ENVIADA | %s | %s", par, reserve_error)
        tg(f"🛑 ORDEN NO ENVIADA PARA EVITAR DUPLICADO\nPar: {par}\nDetalle: {reserve_error}")
        return

    # iqoptionapi.buy() expects the active SYMBOL (e.g. 'EURUSD'), not its
    # numeric opcode. We validate the symbol exists, then pass the same symbol.
    try:
        catalogue = get_active_catalogue()
    except Exception as exc:
        detail = f"No se pudo consultar el catálogo de activos: {exc}"
        logging.exception(detail)
        finish_order_attempt(par, candle_from, "unknown", detail=detail)
        save_trade(None, par, signal_direction, direccion, fuerza, tipo, "unknown")
        tg(f"⚠️ ORDEN EN ESTADO DESCONOCIDO\nPar: {par}\nDetalle: {detail[:300]}\nNo se reintentará automáticamente.")
        return

    if par not in catalogue:
        detail = f"El símbolo {par} no aparece en el catálogo de activos de IQ Option."
        logging.error("ACTIVO NO DISPONIBLE | %s", detail)
        finish_order_attempt(par, candle_from, "rejected", detail=detail)
        save_trade(None, par, signal_direction, direccion, fuerza, tipo, "rejected")
        tg(f"⛔ ACTIVO NO DISPONIBLE\nPar: {par}\nDetalle: {detail}")
        return

    active_code = catalogue.get(par)
    payout_detail = "no consultado"
    try:
        profit_data = iq.get_all_profit()
        if isinstance(profit_data, dict) and isinstance(profit_data.get(par), dict):
            payout_detail = str(profit_data[par].get("binary", "sin dato"))
    except Exception as exc:
        logging.warning("No se pudo consultar payout para %s: %s", par, exc)

    logging.info(
        "ORDEN ENVIANDO | cuenta=PRACTICE | par=%s | opcode=%s | direccion=%s | "
        "importe=%s | expiracion=%sm | fuerza=%.2f%% | binary_payout=%s | vela=%s",
        par, active_code, direccion.upper(), BASE_AMOUNT, EXPIRATION,
        float(fuerza), payout_detail, candle_from,
    )

    try:
        response = iq.buy(BASE_AMOUNT, par, direccion, EXPIRATION)
        logging.info("RESPUESTA BRUTA IQ_OPTION BUY | par=%s | respuesta=%r", par, response)
    except Exception as exc:
        # A timeout/exception does not prove rejection: the broker may have
        # received the request. Mark unknown and do not send it a second time.
        detail = f"Excepción durante el envío; aceptación no confirmada: {type(exc).__name__}: {exc}"
        logging.exception("RESPUESTA INCIERTA DE IQ OPTION | %s", par)
        finish_order_attempt(par, candle_from, "unknown", detail=detail)
        save_trade(None, par, signal_direction, direccion, fuerza, tipo, "unknown")
        tg(
            f"⚠️ ORDEN EN VERIFICACIÓN\nPar: {par}\nDirección: {direccion.upper()}\n"
            f"Fuerza: {float(fuerza):.2f}%\nDetalle: {detail[:300]}\n"
            "No se reintentará automáticamente para evitar una operación duplicada."
        )
        return

    if isinstance(response, (tuple, list)) and len(response) >= 2:
        accepted_flag, broker_value = response[0], response[1]
    else:
        accepted_flag, broker_value = None, response

    if accepted_flag is True and broker_value is not None:
        order_id = broker_value
        detail = f"accepted; order_id={order_id}"
        logging.info("OPERACIÓN ACEPTADA | %s | %s | ID=%s", direccion.upper(), par, order_id)
        finish_order_attempt(par, candle_from, "accepted", order_id, detail)
        save_trade(order_id, par, signal_direction, direccion, fuerza, tipo, "accepted")
        tg(
            "🧪 ORDEN ACEPTADA POR IQ OPTION\n"
            f"Par: {par}\nDirección ejecutada: {direccion.upper()}\n"
            f"Señal original: {signal_direction.upper()}\nImporte: {BASE_AMOUNT}\n"
            f"Expiración: {EXPIRATION} minuto\nFuerza: {float(fuerza):.2f}%\n"
            f"Estrategia: {tipo}\nID real: {order_id}"
        )
        return

    if accepted_flag is False:
        broker_reason = broker_value if broker_value not in (None, "") else "IQ Option devolvió False sin motivo adicional."
        detail = f"Broker rejected order: {broker_reason}"
        logging.error(
            "ORDEN RECHAZADA POR IQ OPTION | par=%s | direccion=%s | respuesta=%r",
            par, direccion.upper(), response,
        )
        finish_order_attempt(par, candle_from, "rejected", detail=detail)
        save_trade(None, par, signal_direction, direccion, fuerza, tipo, "rejected")
        tg(
            "⛔ IQ OPTION RECHAZÓ LA ORDEN\n"
            f"Par: {par}\nDirección solicitada: {direccion.upper()}\n"
            f"Fuerza: {float(fuerza):.2f}%\nRespuesta del broker: {str(broker_reason)[:500]}"
        )
        return

    # Unexpected response shape: do not label as rejected or retry.
    detail = f"Formato de respuesta no reconocido: {response!r}"
    logging.error("RESPUESTA NO RECONOCIDA DE IQ OPTION | %s", detail)
    finish_order_attempt(par, candle_from, "unknown", detail=detail)
    save_trade(None, par, signal_direction, direccion, fuerza, tipo, "unknown")
    tg(
        f"⚠️ ORDEN EN VERIFICACIÓN\nPar: {par}\nRespuesta no reconocida: {str(response)[:500]}\n"
        "No se reintentará automáticamente."
    )


def run():
    """Analiza velas recién cerradas y entra solo dentro de la ventana segura."""
    global SEÑAL, ULTIMA_VELA, ULTIMA_VELA_ANALIZADA

    start_telegram()
    connect()
    init_database()

    tg("🔄 Bot listo. Mercado normal (NO OTC). Análisis de velas M1 cerradas; fuerza mínima 70%. Cuenta PRACTICE.")

    while True:
        try:
            server_time = int(iq.get_server_timestamp())
            segundos = server_time % 60
            vela = int(server_time // 60)

            # Analizar al inicio del minuto: la vela anterior ya debe estar cerrada.
            if ANALYSIS_START <= segundos <= ENTRY_DEADLINE and vela != ULTIMA_VELA_ANALIZADA:
                ULTIMA_VELA_ANALIZADA = vela
                mejor = None

                for par in PARES:
                    try:
                        # Refrescar hora para que el filtro de velas cerradas use
                        # el tiempo del servidor y no el reloj del teléfono/worker.
                        pair_server_time = int(iq.get_server_timestamp())
                        df = get_df(par, pair_server_time)
                        if df is None or df.empty:
                            send_pair_analysis(par, df, None)
                            logging.warning("%s: no hay velas M1 cerradas.", par)
                            continue

                        save_candles(par, df)
                        diagnostico = get_reversal_diagnostics(df)
                        resultado = get_reversal_signal(df)
                        send_pair_analysis(par, df, resultado, diagnostico)

                        if resultado:
                            direccion_senal, fuerza_real, tipo = resultado
                            if float(fuerza_real) >= MIN_FORCE:
                                # Conserva el criterio existente: el último par
                                # que cumple las reglas queda seleccionado.
                                mejor = (par, direccion_senal, fuerza_real, tipo, df)
                    except Exception:
                        logging.exception("Error analizando el par %s.", par)
                        tg(f"⚠️ ERROR DE ANÁLISIS\nPar: {par}\nRevisa Deploy Logs de Railway.")

                if mejor:
                    SEÑAL = mejor
                    par, direccion_senal, fuerza, tipo, df = mejor
                    save_signal(par, df, direccion_senal, fuerza, tipo)
                    logging.info("Señal seleccionada: %s", mejor[:4])

                    # No se usa una señal atrasada. Debe seguir siendo el mismo
                    # minuto de análisis y estar dentro de los primeros 12 s.
                    execution_time = int(iq.get_server_timestamp())
                    execution_minute = execution_time // 60
                    execution_second = execution_time % 60
                    if execution_minute == vela and execution_second <= ENTRY_DEADLINE:
                        # Conserva la inversión de dirección que tenía el bot.
                        direccion = "put" if direccion_senal == "call" else "call"
                        ULTIMA_VELA = vela
                        logging.info(
                            "ENTRADA EN VENTANA | %s | señal=%s | ejecutada=%s | fuerza=%.1f%%",
                            par, direccion_senal.upper(), direccion.upper(), float(fuerza)
                        )
                        tg(
                            "🎯 SEÑAL SELECCIONADA\n"
                            f"Par: {par}\nDirección de señal: {direccion_senal.upper()}\n"
                            f"Dirección ejecutada (inversión conservada): {direccion.upper()}\n"
                            f"Fuerza real: {float(fuerza):.1f}%\nEstrategia: {tipo}\n"
                            "⏳ Enviando dentro de la ventana del nuevo minuto."
                        )
                        ejecutar(par, direccion, direccion_senal, fuerza, tipo, candle_epoch(df.iloc[-1]))
                    else:
                        logging.warning(
                            "Señal descartada por llegar tarde: minuto análisis=%s, "
                            "minuto actual=%s, segundo actual=%s.",
                            vela, execution_minute, execution_second
                        )
                        tg(
                            "⌛ SEÑAL DESCARTADA POR RETRASO\n"
                            f"Par: {par}\nFuerza: {float(fuerza):.1f}%\n"
                            "El análisis terminó fuera de los primeros 12 segundos; "
                            "no se ejecutó una entrada tardía."
                        )
                    SEÑAL = None
                else:
                    SEÑAL = None
                    logging.info("Análisis M1 terminado: no hubo señales que cumplan.")
                    tg(
                        "ℹ️ RESUMEN DEL CICLO M1\n"
                        f"Pares analizados: {len(PARES)}\n"
                        f"Fuerza mínima del cuerpo: {MIN_FORCE:.0f}%\n"
                        "No hubo señales que cumplieran todas las condiciones. "
                        "No se ejecutó ninguna operación."
                    )

            time.sleep(0.15)

        except Exception:
            logging.exception("Error en el ciclo principal.")
            tg("⚠️ Error en el ciclo principal. Revisa los Deploy Logs de Railway.")
            time.sleep(2)
            try:
                connect()
            except Exception:
                logging.exception("No se pudo restablecer IQ Option.")
                tg("❌ No se pudo reconectar a IQ Option. Se intentará nuevamente.")
                time.sleep(5)


if __name__ == "__main__":
    if not EMAIL or not PASSWORD:
        logging.error("Faltan IQ_EMAIL o IQ_PASSWORD.")
        tg("❌ No se puede iniciar: faltan IQ_EMAIL o IQ_PASSWORD en Railway.")
    else:
        run()
