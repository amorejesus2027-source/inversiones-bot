import time
import os
import logging
import queue
import threading
from decimal import Decimal
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from iqoptionapi.stable_api import IQ_Option

# Keep the strategy module filename exactly as strategy.py in GitHub/Railway.
from strategy import get_reversal_signal, get_reversal_diagnostics
from learning import record_shadow_candidates, resolve_shadow_candidates, recommend_threshold, get_live_threshold

# Redis is used for cross-restart signal deduplication. It is optional when REDIS_URL is absent.
try:
    import redis
except ImportError:
    redis = None

# PostgreSQL is optional: a database outage must not stop the trading loop.
try:
    import psycopg2
    from psycopg2.extras import execute_values
except ImportError:
    psycopg2 = None
    execute_values = None

# MongoDB is optional; when MONGO_URL is set, persist candles/signals/trades there.
try:
    from pymongo import MongoClient, UpdateOne
    from pymongo.errors import PyMongoError
except ImportError:
    MongoClient = None
    UpdateOne = None
    PyMongoError = Exception


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

EMAIL = os.getenv("IQ_EMAIL")
PASSWORD = os.getenv("IQ_PASSWORD")
DATABASE_URL = os.getenv("DATABASE_URL")
REDIS_URL = os.getenv("REDIS_URL")
MONGO_URL = os.getenv("MONGO_URL")
MONGO_DB_NAME = os.getenv("MONGO_DB_NAME", "iqoption_bot")

TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
TELEGRAM_API = (
    f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    if TELEGRAM_TOKEN else None
)

# Preserve the trading configuration received from the user.
BASE_AMOUNT = 190
EXPIRATION = 1
TIMEFRAME = 60
ENTRY_START = 0
ENTRY_END = 2
MIN_FORCE = 70.0  # Umbral original protegido; el modelo solo puede proponer cambios validados.
ADAPTIVE_LIVE_ENABLED = os.getenv("ENABLE_ADAPTIVE_LIVE", "false").strip().lower() in {"1", "true", "yes", "si"}  # Mantener 70% hasta validar aprendizaje.
ANALYSIS_START = 1
ENTRY_DEADLINE = 59  # Se permite entrar durante el minuto de la señal; nunca en un minuto posterior.

# El bot selecciona cinco pares OTC que IQ Option reporte abiertos en TURBO.
# La lista preferida solo determina el orden; si alguno está cerrado, se
# sustituye por otro OTC abierto. La cuenta permanece en PRACTICE.
PARES_PREFERIDOS_OTC = [
    "GBPUSD-OTC",
    "EURUSD-OTC",
    "GBPJPY-OTC",
    "EURCHF-OTC",
    "EURGBP-OTC",
]
MAX_PARES_OTC = 5
PARES = list(PARES_PREFERIDOS_OTC)  # Para estadísticas y mensajes de configuración.

# Telegram runs in a separate thread so sending reports never blocks M1 analysis.
TG_QUEUE = queue.Queue(maxsize=500)
TG_MIN_INTERVAL = max(1.1, float(os.getenv("TG_MIN_INTERVAL", "1.2")))
TG_STOP = threading.Event()

iq = None
SEÑAL = None
ULTIMA_VELA = None
ULTIMA_VELA_ANALIZADA = None
db_conn = None
STATS_LAST_CHECK_MINUTE = None
STATS_LAST_REPORTED_DATE = None
PROCESSED_SIGNAL_KEYS = set()
redis_client = None
mongo_client = None
mongo_db = None
MONGO_LAST_ATTEMPT = 0.0
REDIS_ENABLED = bool(REDIS_URL)
REDIS_LAST_ATTEMPT = 0.0


def redis_connect():
    """Connect to Railway Redis. If REDIS_URL is configured, fail closed on errors."""
    global redis_client, REDIS_LAST_ATTEMPT
    if not REDIS_URL:
        return False
    if time.time() - REDIS_LAST_ATTEMPT < 15:
        return redis_client is not None
    REDIS_LAST_ATTEMPT = time.time()
    if redis is None:
        logging.error(
            "REDIS_URL está configurada, pero falta la dependencia 'redis'. "
            "Agrega redis>=5,<7 a requirements.txt."
        )
        redis_client = None
        return False
    try:
        client = redis.Redis.from_url(
            REDIS_URL,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=5,
            health_check_interval=30,
        )
        client.ping()
        redis_client = client
        logging.info("Redis conectado y verificado mediante PING.")
        return True
    except Exception:
        redis_client = None
        logging.exception("No se pudo conectar a Railway Redis.")
        return False


def claim_signal_once(signal_key):
    """Atomically reserve a signal so two processes/restarts cannot buy it twice."""
    if signal_key in PROCESSED_SIGNAL_KEYS:
        return False

    if REDIS_URL:
        if redis_client is None:
            logging.error(
                "Compra bloqueada: REDIS_URL está configurada, pero Redis no está conectado."
            )
            return False
        try:
            # A day-long TTL preserves idempotency across Worker restarts.
            claimed = redis_client.set(
                "iqbot:m1:signal:" + "|".join(map(str, signal_key)),
                "claimed",
                nx=True,
                ex=86400,
            )
            if not claimed:
                logging.info("Señal ya reservada en Redis; se omite: %s", signal_key)
                PROCESSED_SIGNAL_KEYS.add(signal_key)
                return False
        except Exception:
            logging.exception(
                "Compra bloqueada: no se pudo reservar la señal en Redis."
            )
            return False

    PROCESSED_SIGNAL_KEYS.add(signal_key)
    return True



def mongo_connect():
    """Connect to Railway MongoDB using MONGO_URL without exposing credentials."""
    global mongo_client, mongo_db, MONGO_LAST_ATTEMPT
    if not MONGO_URL:
        return False
    if mongo_db is not None:
        try:
            mongo_client.admin.command("ping")
            return True
        except Exception:
            mongo_client = None
            mongo_db = None
    if time.time() - MONGO_LAST_ATTEMPT < 15:
        return mongo_db is not None
    MONGO_LAST_ATTEMPT = time.time()
    if MongoClient is None:
        logging.error("MONGO_URL está configurada, pero falta pymongo. Agrega pymongo>=4.6,<5 a requirements.txt.")
        return False
    try:
        client = MongoClient(MONGO_URL, serverSelectionTimeoutMS=5000, connectTimeoutMS=5000,
                             socketTimeoutMS=5000, appname="iqoption-m1-bot")
        client.admin.command("ping")
        mongo_client = client
        mongo_db = client[MONGO_DB_NAME]
        mongo_db.candles.create_index([("pair", 1), ("candle_from", 1)], unique=True)
        mongo_db.signals.create_index([("pair", 1), ("candle_from", 1), ("direction", 1), ("strategy", 1)], unique=True)
        mongo_db.trades.create_index([("order_id", 1)], unique=True,
                                    partialFilterExpression={"order_id": {"$type": "string"}})
        mongo_db.learning_simulations.create_index(
            [("pair", 1), ("candle_from", 1), ("threshold", 1), ("direction", 1)],
            unique=True, name="uniq_shadow_candidate"
        )
        mongo_db.learning_simulations.create_index(
            [("status", 1), ("threshold", 1)], name="shadow_status_threshold"
        )
        logging.info("MongoDB conectado y verificado mediante ping. Base=%s", MONGO_DB_NAME)
        return True
    except Exception:
        mongo_client = None
        mongo_db = None
        logging.exception("No se pudo conectar a Railway MongoDB.")
        return False


def mongo_write(collection, operation, description):
    """Run one MongoDB write; database failure never stops M1 analysis."""
    if not MONGO_URL:
        return False
    if mongo_db is None and not mongo_connect():
        return False
    try:
        operation(mongo_db[collection])
        return True
    except Exception:
        logging.exception("MongoDB: error guardando %s.", description)
        return False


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
    """Telegram muestra únicamente señales válidas y entradas aceptadas."""
    text_message = str(message)
    allowed_prefixes = ("✅ ENTRADA EJECUTADA\n", "🤖 BOT IQ OPTION M1 INICIADO\n", "🟢 Conexión con IQ Option establecida.")
    if not text_message.startswith(allowed_prefixes):
        # Los análisis, avisos, rechazos y resúmenes no se envían a Telegram.
        return False

    if not TELEGRAM_API or not TELEGRAM_CHAT_ID:
        logging.error(
            "Mensaje Telegram omitido: falta TELEGRAM_TOKEN o TELEGRAM_CHAT_ID."
        )
        return False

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
        "Mercado: OTC | cinco pares disponibles.\n"
        "Telegram mostrará únicamente señales válidas y entradas ejecutadas."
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
    ]
    for statement in statements:
        if not db_execute(statement):
            logging.error("No se pudo inicializar el esquema PostgreSQL.")
            return

    # Migraciones compatibles con tablas existentes: no borran el historial.
    migrations = [
        "ALTER TABLE signal_history ADD COLUMN IF NOT EXISTS execution_direction TEXT",
        "ALTER TABLE trade_history ADD COLUMN IF NOT EXISTS result_profit NUMERIC(18, 4)",
        "ALTER TABLE trade_history ADD COLUMN IF NOT EXISTS outcome TEXT",
        "ALTER TABLE trade_history ADD COLUMN IF NOT EXISTS closed_at TIMESTAMPTZ",
        "ALTER TABLE trade_history ADD COLUMN IF NOT EXISTS reject_reason TEXT",
    ]
    for statement in migrations:
        if not db_execute(statement):
            logging.error("No se pudo actualizar el esquema de estadísticas PostgreSQL.")
            return

    index_statements = [
        "CREATE INDEX IF NOT EXISTS idx_signal_history_created_at ON signal_history (created_at)",
        "CREATE INDEX IF NOT EXISTS idx_signal_history_pair_created ON signal_history (pair, created_at)",
        "CREATE INDEX IF NOT EXISTS idx_trade_history_created_at ON trade_history (created_at)",
        "CREATE INDEX IF NOT EXISTS idx_trade_history_pair_status ON trade_history (pair, status)",
    ]
    for statement in index_statements:
        if not db_execute(statement):
            logging.error("No se pudo crear un índice de estadísticas PostgreSQL.")
            return

    logging.info("Tablas PostgreSQL y estructura de estadísticas listas.")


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
        mongo_docs = [
            {"pair": r[0], "candle_from": r[1], "candle_to": r[2],
             "open": r[3], "high": r[4], "low": r[5], "close": r[6],
             "volume": r[7], "timeframe": "M1", "saved_at": datetime.now(timezone.utc)}
            for r in rows
        ]
        def write_candles(col):
            col.bulk_write([
                UpdateOne({"pair": d["pair"], "candle_from": d["candle_from"]},
                          {"$set": d}, upsert=True) for d in mongo_docs
            ], ordered=False)
        mongo_write("candles", write_candles, "velas M1")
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
    signal_doc = {"pair": pair, "candle_from": epoch, "direction": direction.upper(),
                  "execution_direction": direction.lower(), "force": float(force),
                  "strategy": strategy_name, "created_at": datetime.now(timezone.utc)}
    mongo_write("signals", lambda col: col.update_one(
        {"pair": pair, "candle_from": epoch, "direction": direction.upper(), "strategy": strategy_name},
        {"$set": signal_doc}, upsert=True), "señal")
    db_execute(
        """
        INSERT INTO signal_history
            (pair, candle_from, signal_direction, execution_direction, force, strategy)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (pair, candle_from, signal_direction, strategy) DO UPDATE
            SET execution_direction = EXCLUDED.execution_direction
        """,
        (
            pair, epoch, direction,
            direction.lower(),
            float(force), strategy_name
        ),
    )


def save_trade(
    order_id, pair, signal_direction, execution_direction,
    force, strategy_name, accepted, reject_reason=None
):
    trade_doc = {
        "order_id": str(order_id) if order_id is not None else None,
        "pair": pair, "signal_direction": signal_direction,
        "execution_direction": execution_direction, "amount": float(BASE_AMOUNT),
        "expiration_minutes": EXPIRATION, "force": float(force),
        "strategy": strategy_name, "status": "accepted" if accepted else "rejected",
        "reject_reason": str(reject_reason)[:500] if reject_reason else None,
        "created_at": datetime.now(timezone.utc),
    }
    def write_trade(col):
        if trade_doc["order_id"] is not None:
            col.update_one({"order_id": trade_doc["order_id"]}, {"$setOnInsert": trade_doc}, upsert=True)
        else:
            col.insert_one(trade_doc)
    mongo_write("trades", write_trade, "operación")
    db_execute(
        """
        INSERT INTO trade_history
            (iq_order_id, pair, signal_direction, execution_direction,
             amount, expiration_minutes, force, strategy, status, reject_reason)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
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
            str(reject_reason)[:500] if reject_reason else None,
        ),
    )


def get_daily_statistics(report_date):
    """Return operational statistics for a date in the Bogota timezone."""
    if not db_connect():
        return None

    try:
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT pair, COUNT(*) AS signals,
                       ROUND(AVG(force)::numeric, 2) AS avg_force
                FROM signal_history
                WHERE (to_timestamp(candle_from) AT TIME ZONE 'America/Bogota')::date = %s
                GROUP BY pair ORDER BY pair
                """,
                (report_date,),
            )
            signal_rows = cur.fetchall()

            cur.execute(
                """
                SELECT pair,
                       COUNT(*) AS attempts,
                       COUNT(*) FILTER (WHERE status = 'accepted') AS accepted,
                       COUNT(*) FILTER (WHERE status = 'rejected') AS rejected,
                       COUNT(*) FILTER (WHERE status = 'pending') AS pending,
                       COUNT(*) FILTER (WHERE outcome = 'win') AS wins,
                       COUNT(*) FILTER (WHERE outcome = 'loss') AS losses,
                       COUNT(*) FILTER (WHERE outcome = 'draw') AS draws,
                       COALESCE(SUM(amount) FILTER (WHERE status = 'accepted'), 0) AS invested,
                       COALESCE(SUM(result_profit), 0) AS net_profit
                FROM trade_history
                WHERE (created_at AT TIME ZONE 'America/Bogota')::date = %s
                GROUP BY pair ORDER BY pair
                """,
                (report_date,),
            )
            trade_rows = cur.fetchall()

            cur.execute(
                """
                SELECT COALESCE(NULLIF(reject_reason, ''), 'Motivo no informado') AS reason,
                       COUNT(*) AS occurrences
                FROM trade_history
                WHERE status = 'rejected'
                  AND (created_at AT TIME ZONE 'America/Bogota')::date = %s
                GROUP BY 1
                ORDER BY occurrences DESC, reason
                LIMIT 5
                """,
                (report_date,),
            )
            reject_rows = cur.fetchall()

        return {"signals": signal_rows, "trades": trade_rows, "rejects": reject_rows}
    except Exception:
        logging.exception("No se pudieron consultar las estadísticas diarias.")
        try:
            db_conn.rollback()
        except Exception:
            pass
        return None


def send_daily_statistics(report_date):
    """Send a Telegram report with signals and order execution metrics."""
    stats = get_daily_statistics(report_date)
    if stats is None:
        logging.warning("Informe estadístico omitido: PostgreSQL no disponible.")
        return False

    signal_map = {
        row[0]: {"count": int(row[1]), "avg_force": row[2]}
        for row in stats["signals"]
    }
    trade_map = {
        row[0]: {
            "attempts": int(row[1]), "accepted": int(row[2]),
            "rejected": int(row[3]), "pending": int(row[4]),
            "wins": int(row[5]), "losses": int(row[6]), "draws": int(row[7]),
            "invested": row[8], "net": row[9],
        }
        for row in stats["trades"]
    }

    all_pairs = sorted(set(signal_map) | set(trade_map) | set(PARES))
    total_signals = sum(v["count"] for v in signal_map.values())
    total_attempts = sum(v["attempts"] for v in trade_map.values())
    total_accepted = sum(v["accepted"] for v in trade_map.values())
    total_rejected = sum(v["rejected"] for v in trade_map.values())
    total_pending = sum(v["pending"] for v in trade_map.values())
    total_wins = sum(v["wins"] for v in trade_map.values())
    total_losses = sum(v["losses"] for v in trade_map.values())
    total_draws = sum(v["draws"] for v in trade_map.values())
    total_resolved = total_wins + total_losses + total_draws
    total_invested = sum((v["invested"] for v in trade_map.values()), Decimal("0"))
    total_net = sum((v["net"] for v in trade_map.values()), Decimal("0"))

    lines = [
        f"📈 ESTADÍSTICAS DIARIAS | {report_date.strftime('%d/%m/%Y')}",
        "Mercado normal · M1 · Cuenta PRACTICE",
        f"Señales registradas: {total_signals}",
        f"Intentos de orden: {total_attempts}",
        f"Órdenes aceptadas: {total_accepted}",
        f"Órdenes rechazadas: {total_rejected}",
        f"Órdenes pendientes: {total_pending}",
        f"Tasa de aceptación: {(100 * total_accepted / total_attempts):.1f}%" if total_attempts else "Tasa de aceptación: sin operaciones",
        f"Operaciones con resultado registrado: {total_resolved}",
    ]

    if total_resolved:
        lines.append(f"Acierto sobre operaciones resueltas: {(100 * total_wins / total_resolved):.1f}%")
        lines.append(f"Ganadas: {total_wins} | Perdidas: {total_losses} | Empates: {total_draws}")
        lines.append(f"Resultado neto registrado: {total_net}")
    else:
        lines.append("Acierto/beneficio: aún no disponible; falta registrar el cierre financiero de cada operación.")

    lines.append(f"Importe total de órdenes aceptadas: {total_invested}")
    if stats["rejects"]:
        lines.extend(["", "⚠️ MOTIVOS DE RECHAZO MÁS FRECUENTES"])
        for reason, occurrences in stats["rejects"]:
            lines.append(f"{occurrences} × {str(reason)[:180]}")

    lines.extend(["", "📊 DESGLOSE POR PAR"])

    for pair in all_pairs:
        sig = signal_map.get(pair, {"count": 0, "avg_force": None})
        tr = trade_map.get(pair, {
            "attempts": 0, "accepted": 0, "rejected": 0, "pending": 0,
            "wins": 0, "losses": 0, "draws": 0,
            "invested": 0, "net": 0,
        })
        avg_force = f"{float(sig['avg_force']):.1f}%" if sig["avg_force"] is not None else "N/D"
        lines.append(
            f"{pair}: señales {sig['count']} | fuerza media {avg_force} | "
            f"aceptadas {tr['accepted']} | rechazadas {tr['rejected']}"
        )

    lines.append("")
    lines.append("Nota: las métricas de ganancia y acierto solo se mostrarán cuando se registre el resultado final de cada orden.")
    message = "\n".join(lines)
    logging.info("Informe estadístico diario preparado para %s.", report_date)
    return tg(message)


def maybe_send_daily_statistics():
    """Send yesterday's summary once, shortly after midnight in Colombia."""
    global STATS_LAST_CHECK_MINUTE, STATS_LAST_REPORTED_DATE

    now = datetime.now(ZoneInfo("America/Bogota"))
    minute_key = now.strftime("%Y-%m-%d %H:%M")
    if minute_key == STATS_LAST_CHECK_MINUTE:
        return
    STATS_LAST_CHECK_MINUTE = minute_key

    if now.hour == 0 and now.minute >= 5 and STATS_LAST_REPORTED_DATE != now.date():
        from datetime import timedelta
        report_date = now.date() - timedelta(days=1)
        if send_daily_statistics(report_date):
            STATS_LAST_REPORTED_DATE = now.date()


def connect():
    global iq
    iq = IQ_Option(EMAIL, PASSWORD)

    # Este bot opera exclusivamente Binary/Turbo. No solicita datos Digital:
    # algunas versiones de iqoptionapi dejan esperando ese hilo y bloquean
    # get_all_open_time(). Devolvemos una estructura vacía compatible.
    def safe_digital_underlying_data(*args, **kwargs):
        return {"underlying": []}

    iq.get_digital_underlying_list_data = safe_digital_underlying_data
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



def get_open_turbo_assets(server_minute=None):
    """Obtiene activos TURBO desde init_v2 sin invocar get_all_open_time/Digital.

    Devuelve un set de nombres OTC verificados como habilitados; None indica
    que la respuesta no permitió confirmar disponibilidad y por seguridad no
    se intenta comprar.
    """
    try:
        if not hasattr(iq, "get_all_init_v2"):
            raise RuntimeError("Esta versión de iqoptionapi no ofrece get_all_init_v2().")

        payload = iq.get_all_init_v2()
        if isinstance(payload, str):
            import json
            payload = json.loads(payload)
        if not isinstance(payload, dict):
            raise RuntimeError("get_all_init_v2 no devolvió un objeto válido.")

        # Algunas versiones envuelven los datos dentro de result o data.
        for _ in range(3):
            if isinstance(payload.get("turbo"), dict):
                break
            nested = payload.get("result") or payload.get("data")
            if not isinstance(nested, dict):
                break
            payload = nested

        turbo = payload.get("turbo")
        if not isinstance(turbo, dict):
            raise RuntimeError("La respuesta init_v2 no contiene turbo.")

        actives = turbo.get("actives")
        if isinstance(actives, list):
            active_items = [(str(i), item) for i, item in enumerate(actives)]
        elif isinstance(actives, dict):
            active_items = list(actives.items())
        else:
            raise RuntimeError("La respuesta TURBO no contiene actives válidos.")

        opened = set()
        for active_id, info in active_items:
            if not isinstance(info, dict):
                continue

            enabled = info.get("enabled", info.get("is_enabled"))
            suspended = info.get("is_suspended", info.get("suspended", False))
            if enabled not in (True, 1, "1") or suspended in (True, 1, "1"):
                continue

            name = (
                info.get("name")
                or info.get("symbol")
                or info.get("ticker")
                or info.get("active_name")
            )
            if isinstance(name, str) and name.strip():
                normalized = name.strip().upper()
                if normalized.startswith("FRONT."):
                    normalized = normalized[len("FRONT."):]
                opened.add(normalized)

        if not opened:
            raise RuntimeError(
                "No se pudieron identificar activos TURBO habilitados en init_v2; "
                "se bloquean compras hasta confirmar disponibilidad."
            )

        logging.info(
            "Disponibilidad TURBO obtenida desde init_v2 (sin Digital): %s",
            sorted(opened)
        )
        return opened

    except Exception:
        logging.exception("No se pudo verificar la disponibilidad TURBO mediante init_v2.")
        return None


def get_five_available_otc_pairs():
    """Devuelve hasta cinco pares OTC abiertos en TURBO según el estado en vivo."""
    opened = get_open_turbo_assets()
    if opened is None:
        logging.error("No se pudo conocer la disponibilidad OTC; se omite este ciclo.")
        return []

    opened_otc = {
        str(pair).strip().upper().removeprefix("FRONT.")
        for pair in opened
        if str(pair).strip().upper().removeprefix("FRONT.").endswith("-OTC")
    }
    # Lista cerrada solicitada por el usuario: no reemplazar por otros OTC.
    selected = [pair for pair in PARES_PREFERIDOS_OTC if pair in opened_otc]
    missing = [pair for pair in PARES_PREFERIDOS_OTC if pair not in opened_otc]
    if missing:
        logging.warning(
            "PARES OTC SOLICITADOS NO CONFIRMADOS COMO ABIERTOS: %s", missing
        )
    logging.info(
        "PARES OTC SOLICITADOS | abiertos_confirmados=%s/5 | seleccionados=%s",
        len(selected), selected
    )
    return selected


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

    # Por diseño, los análisis completos se conservan solo en logs; Telegram
    # se reserva para señales válidas y entradas aceptadas.
    logging.info("%s: análisis detallado generado; no se envía a Telegram por configuración.", pair)


def ejecutar(par, direccion, signal_direction, fuerza, tipo):
    try:
        estado, id_op = iq.buy(BASE_AMOUNT, par, direccion, EXPIRATION)
    except Exception as exc:
        logging.exception("Error enviando orden a IQ Option.")
        save_trade(
            None, par, signal_direction, direccion, fuerza, tipo, False,
            reject_reason=f"Exception: {exc}"
        )
        tg(
            f"❌ ERROR AL ENVIAR ORDEN\nPar: {par}\n"
            f"Dirección: {direccion.upper()}\nDetalle: {str(exc)[:250]}"
        )
        return False

    if estado:
        logging.info(
            "OPERACIÓN ACEPTADA | %s | %s | ID=%s",
            direccion.upper(), par, id_op
        )
        save_trade(id_op, par, signal_direction, direccion, fuerza, tipo, True)
        tg(
            "✅ ENTRADA EJECUTADA\n"
            f"Par: {par}\n"
            f"Dirección ejecutada: {direccion.upper()}\n"
            f"Señal original: {signal_direction.upper()}\n"
            f"Importe: {BASE_AMOUNT}\n"
            f"Expiración: {EXPIRATION} minuto\n"
            f"Fuerza: {float(fuerza):.2f}%\n"
            f"Estrategia: {tipo}\n"
            f"ID: {id_op}"
        )
        return True
    else:
        logging.error("Orden rechazada | %s | %s", direccion.upper(), par)
        rejection_reason = str(id_op) if id_op is not None else "IQ Option no devolvió un ID de orden."
        save_trade(
            None, par, signal_direction, direccion, fuerza, tipo, False,
            reject_reason=rejection_reason
        )
        tg(
            f"⛔ ORDEN RECHAZADA\nPar: {par}\n"
            f"Dirección solicitada: {direccion.upper()}\n"
            f"Fuerza: {float(fuerza):.2f}%\n"
            f"Motivo devuelto: {rejection_reason[:250]}"
        )
        return False


def run():
    """Analiza M1 por par y procesa una señal inmediatamente si es válida."""
    global SEÑAL, ULTIMA_VELA, ULTIMA_VELA_ANALIZADA

    start_telegram()
    connect()
    init_database()
    if REDIS_URL:
        redis_connect()
    if MONGO_URL:
        mongo_connect()

    logging.info(
        "Bot listo: GBPUSD-OTC, EURUSD-OTC, GBPJPY-OTC, EURCHF-OTC y EURGBP-OTC; M1, estrategia OHLC sin indicadores, umbral base %.1f%%, aprendizaje sombra, PRACTICE, "
        "CALL/PUT sin inversión, TURBO verificado en vivo y expiración %s minuto.",
        MIN_FORCE, EXPIRATION
    )

    while True:
        try:
            maybe_send_daily_statistics()
            if REDIS_URL and redis_client is None:
                redis_connect()
            if MONGO_URL and mongo_db is None:
                mongo_connect()
            server_time = int(iq.get_server_timestamp())
            segundos = server_time % 60
            vela = server_time // 60

            if segundos >= ANALYSIS_START and vela != ULTIMA_VELA_ANALIZADA:
                ULTIMA_VELA_ANALIZADA = vela
                executed = False

                # Selecciona cinco OTC que estén abiertos en TURBO en este ciclo.
                pares_ciclo = get_five_available_otc_pairs()
                if not pares_ciclo:
                    logging.warning("Ninguno de los cinco pares solicitados está confirmado abierto; se omite este ciclo.")

                # Analiza los pares OTC disponibles sin reutilizar pares cerrados.
                for par in pares_ciclo:
                    try:
                        pair_server_time = int(iq.get_server_timestamp())
                        if pair_server_time // 60 != vela:
                            logging.warning(
                                "El minuto cambió antes de analizar %s.", par
                            )
                            break

                        df = get_df(par, pair_server_time)
                        if df is None or df.empty:
                            logging.warning("%s: no hay velas M1 cerradas.", par)
                            continue

                        save_candles(par, df)
                        last_epoch = candle_epoch(df.iloc[-1])

                        # Aprendizaje en sombra: registra y resuelve simulaciones sin enviar órdenes.
                        if mongo_db is not None:
                            try:
                                resolved_count = resolve_shadow_candidates(mongo_db, par, df)
                                shadow_signal = get_reversal_signal(df, min_force_pct=55.0)
                            except Exception:
                                logging.exception("Error actualizando aprendizaje en sombra para %s.", par)
                                shadow_signal = None
                                resolved_count = 0
                            if shadow_signal:
                                shadow_direction, shadow_force, _shadow_name = shadow_signal
                                last_row = df.iloc[-1]
                                features = get_reversal_diagnostics(df, min_force_pct=55.0) or {}
                                try:
                                    record_shadow_candidates(
                                        mongo_db, par, last_epoch, shadow_direction,
                                        float(shadow_force), float(last_row["close"]), features
                                    )
                                except Exception:
                                    logging.exception("No se pudo guardar simulación sombra para %s.", par)
                            if resolved_count:
                                logging.info("APRENDIZAJE | %s simulaciones virtuales resueltas para %s.", resolved_count, par)
                            try:
                                learning_report = recommend_threshold(mongo_db)
                                logging.info(
                                    "APRENDIZAJE SOMBRA | par=%s | umbral_original=%.1f%% | "
                                    "propuesta=%.1f%% | muestras=%s | validado=%s | motivo=%s",
                                    par, MIN_FORCE, float(learning_report.get("threshold", MIN_FORCE)),
                                    learning_report.get("samples", 0), learning_report.get("ready", False),
                                    learning_report.get("reason", "sin datos")
                                )
                            except Exception:
                                logging.exception("No se pudo generar el informe estadístico para %s.", par)

                        active_threshold = MIN_FORCE
                        if mongo_db is not None and ADAPTIVE_LIVE_ENABLED:
                            try:
                                active_threshold = get_live_threshold(mongo_db, enabled=True)
                                proposal = recommend_threshold(mongo_db)
                                logging.info(
                                    "APRENDIZAJE | umbral_original=%.1f | umbral_propuesto=%.1f | listo=%s | muestras=%s | motivo=%s",
                                    MIN_FORCE, active_threshold, proposal.get("ready"),
                                    proposal.get("samples"), proposal.get("reason")
                                )
                            except Exception:
                                logging.exception("No se pudo calcular umbral adaptativo; se conserva %.1f%%.", MIN_FORCE)
                                active_threshold = MIN_FORCE
                        logging.info(
                            "ANÁLISIS M1 | par=%s | velas_cerradas=%s | última_vela=%s",
                            par, len(df), last_epoch
                        )

                        resultado = get_reversal_signal(df, min_force_pct=active_threshold)
                        if not resultado:
                            diagnostico = get_reversal_diagnostics(df) or {}
                            razones = diagnostico.get("reasons", [])
                            logging.info(
                                "SIN SEÑAL | %s | fuerza=%.2f%% | color_ultima=%s | "
                                "color_anterior=%s | motivos=%s",
                                par,
                                float(diagnostico.get("force_pct", 0.0)),
                                diagnostico.get("last_color"),
                                diagnostico.get("previous_color"),
                                " ; ".join(str(x) for x in razones) or "sin diagnóstico"
                            )
                            continue

                        direccion_senal, fuerza_real, tipo = resultado
                        fuerza_real = float(fuerza_real)
                        if fuerza_real < active_threshold:
                            logging.info(
                                "SEÑAL DESCARTADA POR FUERZA | %s | %.2f%% < %.2f%%",
                                par, fuerza_real, active_threshold
                            )
                            continue

                        logging.info(
                            "SEÑAL VÁLIDA DETECTADA | %s | %s | fuerza=%.2f%% | estrategia=%s",
                            par, direccion_senal.upper(), fuerza_real, tipo
                        )
                        candle_from = candle_epoch(df.iloc[-1])
                        key = (par, candle_from, direccion_senal.lower(), tipo)
                        if key in PROCESSED_SIGNAL_KEYS:
                            logging.info("Señal repetida omitida: %s", key)
                            continue

                        save_signal(par, df, direccion_senal, fuerza_real, tipo)

                        current_time = int(iq.get_server_timestamp())
                        if current_time // 60 != vela:
                            logging.warning("Señal vencida; no se ejecuta: %s", key)
                            break

                        # Consulta en vivo justo antes de la compra.
                        opened_now = get_open_turbo_assets(current_time // 60)
                        if opened_now is None:
                            logging.warning(
                                "%s: disponibilidad TURBO desconocida; no se compra.",
                                par
                            )
                            continue
                        if par not in opened_now:
                            logging.info(
                                "%s no está abierto en TURBO; se continúa con el siguiente.",
                                par
                            )
                            continue

                        current_time = int(iq.get_server_timestamp())
                        if current_time // 60 != vela:
                            logging.warning(
                                "La señal venció durante la consulta TURBO: %s", key
                            )
                            break

                        # Atomic Redis lock prevents duplicate purchases across restarts/replicas.
                        if not claim_signal_once(key):
                            logging.info("Señal no ejecutada por bloqueo de duplicados: %s", key)
                            continue

                        direccion = direccion_senal.lower()  # Sin inversión.
                        SEÑAL = (par, direccion_senal, fuerza_real, tipo, df, key)
                        ULTIMA_VELA = vela

                        logging.info(
                            "Enviando orden M1 | %s | %s | fuerza=%.1f%%",
                            par, direccion.upper(), fuerza_real
                        )
                        accepted = ejecutar(
                            par, direccion, direccion_senal, fuerza_real, tipo
                        )
                        SEÑAL = None

                        if accepted:
                            executed = True
                            break

                        logging.warning(
                            "IQ Option rechazó %s; se continúa con el siguiente par.",
                            par
                        )

                    except Exception:
                        logging.exception("Error analizando/operando %s.", par)
                        continue

                if not executed:
                    logging.info(
                        "Ciclo M1 terminado sin entrada aceptada | minuto=%s | "
                        "pares_revisados=%s | señales/procesos detallados arriba.",
                        vela, len(PARES)
                    )

            time.sleep(0.15)

        except Exception:
            logging.exception("Error en el ciclo principal.")
            time.sleep(2)
            try:
                connect()
            except Exception:
                logging.exception("No se pudo restablecer IQ Option.")
                time.sleep(5)
            if REDIS_URL and redis_client is None:
                redis_connect()
            if MONGO_URL and mongo_db is None:
                mongo_connect()


if __name__ == "__main__":
    if not EMAIL or not PASSWORD:
        logging.error("Faltan IQ_EMAIL o IQ_PASSWORD.")
        tg("❌ No se puede iniciar: faltan IQ_EMAIL o IQ_PASSWORD en Railway.")
    else:
        run()
