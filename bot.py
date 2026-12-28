import time
import os
import logging
import math
import json
import queue
import threading
import uuid
from decimal import Decimal
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from iqoptionapi.stable_api import IQ_Option

# Keep the strategy module filename exactly as strategy.py in GitHub/Railway.
from strategy import analyze_market
from learning import (init_learning, record_shadow_signal, resolve_shadow_signals, shadow_pair_stats, adaptive_trade_decision)
from evolution import init_evolution, active_config, record_features, feature_directions, run_evolution, apply_entry_learning
from candle_memory import init_candle_memory, record_candle_sequence
from ai_model import (init_ai_model, extract_features, predict_shadow, save_trade_features, settle_ai_sample, train_from_settled, entry_context_outcome_report)

# Redis is used for cross-restart signal deduplication. It is optional when REDIS_URL is absent.
try:
    import redis
except ImportError:
    redis = None

# PostgreSQL stores candle history, accepted orders, and settled outcomes used by per-pair learning.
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
REDIS_URL = os.getenv("REDIS_URL")

TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
TELEGRAM_API = (
    f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    if TELEGRAM_TOKEN else None
)

# Preserve the trading configuration received from the user.
# Importe fijo solicitado: 500 en PRACTICE. No existe progresión ni martingala.
# Se ignora cualquier BASE_AMOUNT diferente definido accidentalmente en Railway.
BASE_AMOUNT = 500.0

# Ejecución habilitada por defecto en PRACTICE; Railway puede detenerla con TRADING_ENABLED=false.
# La cuenta se fija explícitamente a PRACTICE en connect(); nunca se usa REAL.
TRADING_ENABLED = os.getenv("TRADING_ENABLED", "true").strip().lower() in {"1", "true", "yes", "on"}
# Los registros antiguos sin resultado se conservan, pero no bloquean indefinidamente
# nuevas entradas una vez superado el margen máximo de liquidación.
PENDING_BLOCK_SECONDS = max(180, int(os.getenv("PENDING_BLOCK_SECONDS", "300")))
_env_amount = os.getenv("BASE_AMOUNT")
if _env_amount is not None:
    try:
        if float(_env_amount) != BASE_AMOUNT:
            logging.warning("BASE_AMOUNT de Railway=%s; se fuerza el importe fijo protegido de 500.", _env_amount)
    except (TypeError, ValueError):
        logging.warning("BASE_AMOUNT de Railway no es numérico; se fuerza el importe fijo protegido de 500.")
EXPIRATION = 1
TIMEFRAME = 60
ENTRY_START = 0
ENTRY_END = 2
ANALYSIS_START = 1
ENTRY_DEADLINE = 59  # Se permite entrar durante el minuto de la señal; nunca en un minuto posterior.
# No se aplica pausa automática por pérdidas consecutivas ni temporizador de cooldown.

# Lista cerrada solicitada: no se permite analizar ni sustituir por otros activos.
# Solo se procesan cuando IQ Option los confirma abiertos en TURBO y la API los reconoce.
PARES_PREFERIDOS = [
    "XAUUSD-OTC",       # 1. XAUUSD (OTC)
    "EURGBP-OTC",       # 2. EUR/GBP (OTC)
    "USDCHF-OTC",       # 3. USD/CHF (OTC) - ya estaba incluido
    "AUDCAD-OTC",       # 4. AUD/CAD (OTC)
    "GOOGLE/MSFT-OTC",  # 5. Alphabet/Microsoft (OTC), nombre del catálogo IQ Option
    "USDZAR-OTC",       # 6. USD/ZAR (OTC)
    "USDSGD-OTC",       # 7. USD/SGD (OTC)
    "GBPUSD-OTC",       # 8. GBP/USD (OTC) - añadido para análisis M1
]
MAX_PARES = 30  # Analizar hasta 30 pares OTC TURBO abiertos y reconocidos por la API.
MAX_TRADES_PER_MINUTE = 1  # Límite de seguridad: máximo una orden real por minuto.
PAIR_ROTATION_INDEX = 0  # Rotación round-robin para repartir primero los pares.
PARES = []  # Se actualiza con los activos abiertos detectados.
SUPPORTED_OTC_CACHE = set()
SUPPORTED_OTC_CACHE_AT = 0.0
SUPPORTED_OTC_CACHE_SECONDS = 300.0

# Telegram runs in a separate thread so sending reports never blocks M1 analysis.
TG_QUEUE = queue.Queue(maxsize=500)
TG_MIN_INTERVAL = max(1.1, float(os.getenv("TG_MIN_INTERVAL", "1.2")))
TG_STOP = threading.Event()

iq = None
SEÑAL = None
ULTIMA_VELA = None
ULTIMA_VELA_ANALIZADA = None
db_conn = None
LAST_AI_FEATURES = {}
LAST_AI_CANDLE = None
STATS_LAST_CHECK_MINUTE = None
STATS_LAST_REPORTED_DATE = None
PROCESSED_SIGNAL_KEYS = set()
redis_client = None
REDIS_ENABLED = bool(REDIS_URL)
REDIS_LAST_ATTEMPT = 0.0
LEARNING_MIN_TRADES = max(1, int(os.getenv("LEARNING_MIN_TRADES", "10")))
MIN_REAL_TRADES_PER_PAIR = max(20, int(os.getenv("MIN_REAL_TRADES_PER_PAIR", "40")))
ADAPTIVE_LEARNING_ENABLED = False  # Aprendizaje solo en observación; no autoriza cambios operativos.
ADAPTIVE_WINDOW = max(1, int(os.getenv("ADAPTIVE_WINDOW", "20")))
ADAPTIVE_MIN_SAMPLES = max(1, int(os.getenv("ADAPTIVE_MIN_SAMPLES", "20")))
ADAPTIVE_MIN_WIN_RATE = min(100.0, max(0.0, float(os.getenv("ADAPTIVE_MIN_WIN_RATE", "65"))))
RESULT_CHECK_INTERVAL = 10.0
LAST_RESULT_CHECK = 0.0
# Cursor de rotación en memoria: evita consultar siempre las mismas órdenes antiguas.
LAST_SETTLEMENT_ROW_ID = 0
# Diagnóstico read-only del límite del historial, solo en modo observación.
HISTORY_LIMIT_PROBE_INDEX = 0
BETINFO_TIMEOUT_SECONDS = max(3.0, float(os.getenv("BETINFO_TIMEOUT_SECONDS", "7")))
IQ_CONNECT_TIMEOUT_SECONDS = max(5.0, float(os.getenv("IQ_CONNECT_TIMEOUT_SECONDS", "20")))
IQ_CONNECT_LOCK = threading.Lock()
MAX_SETTLEMENTS_PER_PASS = max(2, int(os.getenv("MAX_SETTLEMENTS_PER_PASS", "4")))
LAST_EVOLUTION_CHECK = 0.0
EVOLUTION_ENABLED = os.getenv("EVOLUTION_ENABLED", "true").lower() in {"1", "true", "yes", "on"}
EVOLUTION_INTERVAL = max(300, int(os.getenv("EVOLUTION_INTERVAL", "900")))
EVOLUTION_MIN_SAMPLES = max(30, int(os.getenv("EVOLUTION_MIN_SAMPLES", "40")))

# Consulta de catálogo con timeout: algunas versiones de iqoptionapi dejan
# get_all_init_v2() esperando indefinidamente. Un hilo daemon evita congelar
# el ciclo M1; solo se permite una consulta simultánea.
_INIT_V2_LOCK = threading.Lock()
_INIT_V2_READY = threading.Event()
_INIT_V2_BUSY = False
_INIT_V2_RESULT = None
_INIT_V2_ERROR = None
_INIT_V2_FETCHED_AT = 0.0
_INIT_V2_CACHE_SECONDS = 20.0
_INIT_V2_TIMEOUT_SECONDS = 8.0
LAST_HEARTBEAT = 0.0
LAST_WAIT_LOG = 0.0
SETTLEMENT_THREAD_LOCK = threading.Lock()
SETTLEMENT_THREAD_RUNNING = False
BETINFO_REQUEST_LOCK = threading.Lock()
HISTORY_REQUEST_LOCK = threading.Lock()
BETINFO_INFLIGHT = threading.Event()
DAILY_STATS_THREAD_LOCK = threading.Lock()
DAILY_STATS_THREAD_RUNNING = False
CANDLE_CALL_LOCK = threading.Lock()
CANDLE_CALL_BUSY = False
CANDLE_CALL_RESULT = None
CANDLE_CALL_ERROR = None
CANDLE_CALL_READY = threading.Event()
CANDLE_CALL_STARTED = 0.0
CANDLE_CALL_TIMEOUT_SECONDS = 8.0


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
    """Telegram está desactivado; el trading y los registros continúan en Railway."""
    return False


def start_telegram():
    """No inicia workers ni realiza llamadas a Telegram."""
    if not getattr(start_telegram, "logged", False):
        logging.info("TELEGRAM_DISABLED | ejecución M1 independiente de Telegram.")
        start_telegram.logged = True
    return False






def _format_history_value(value):
    """Convierte valores PostgreSQL a texto breve y seguro para Telegram."""
    if value is None:
        return "-"
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC") if value.tzinfo else value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, Decimal):
        return format(value, "f")
    return str(value).replace("\n", " ").replace("\r", " ").replace("|", "/")


def send_recent_trade_history(chat_id):
    """Envía las 150 operaciones más recientes; conexión y consulta de solo lectura."""
    if str(chat_id) != str(TELEGRAM_CHAT_ID):
        logging.warning("Consulta de historial rechazada para chat no autorizado.")
        return False
    if not DATABASE_URL or psycopg2 is None:
        tg("📋 HISTORIAL NO DISPONIBLE: PostgreSQL no está configurado.")
        return False

    conn = None
    try:
        conn = psycopg2.connect(
            DATABASE_URL,
            connect_timeout=5,
            sslmode=os.getenv("PGSSLMODE", "require"),
            options="-c default_transaction_read_only=on",
        )
        conn.set_session(readonly=True)
        with conn.cursor() as cur:
            cur.execute("""
                SELECT id, created_at, pair, signal_direction, execution_direction,
                       amount, strategy, status, outcome, result_profit, closed_at,
                       iq_order_id
                FROM trade_history
                ORDER BY created_at DESC NULLS LAST, id DESC
                LIMIT 150
            """)
            rows = cur.fetchall()

        if not rows:
            tg("📋 HISTORIAL DE OPERACIONES\nNo hay registros en trade_history.")
            return True

        lines = [
            "📋 ÚLTIMAS OPERACIONES | PostgreSQL | SOLO LECTURA",
            "ID | FECHA UTC | PAR | SEÑAL/EJEC. | IMPORTE | ESTRATEGIA | ESTADO | RESULTADO | P/L | ID IQ",
        ]
        for row in rows:
            (row_id, created_at, pair, signal_direction, execution_direction,
             amount, strategy_name, status, outcome, profit, closed_at, iq_order_id) = row
            direction = "{}/{}".format(
                _format_history_value(signal_direction),
                _format_history_value(execution_direction),
            )
            lines.append(" | ".join([
                _format_history_value(row_id),
                _format_history_value(created_at),
                _format_history_value(pair),
                direction,
                _format_history_value(amount),
                _format_history_value(strategy_name),
                _format_history_value(status),
                _format_history_value(outcome),
                _format_history_value(profit),
                _format_history_value(iq_order_id),
            ]))

        header = lines[:2]
        data = lines[2:]
        chunks = []
        current = "\n".join(header)
        for line in data:
            if len(current) + len(line) + 1 > 3700:
                chunks.append(current)
                current = "📋 CONTINUACIÓN DEL HISTORIAL\n" + line
            else:
                current += "\n" + line
        if current:
            chunks.append(current)
        for index, chunk in enumerate(chunks, start=1):
            tg("Parte {}/{}\n{}".format(index, len(chunks), chunk))
        logging.info("HISTORY_EXPORT | chat autorizado | filas=%s | partes=%s | read_only=true", len(rows), len(chunks))
        return True
    except Exception:
        logging.exception("No se pudo exportar el historial reciente de operaciones.")
        tg("⚠️ No pude leer el historial de PostgreSQL. No se modificó ningún registro.")
        return False
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def telegram_history_command_worker():
    """Escucha /ultimas150 solo desde el chat autorizado; no ejecuta órdenes."""
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        return
    session = requests.Session()
    offset = None
    url = "https://api.telegram.org/bot{}/getUpdates".format(TELEGRAM_TOKEN)
    logging.info("Telegram history command listener iniciado (chat autorizado solamente).")
    while not TG_STOP.is_set():
        try:
            params = {"timeout": 25, "allowed_updates": json.dumps(["message"])}
            if offset is not None:
                params["offset"] = offset
            response = session.get(url, params=params, timeout=35)
            payload = response.json()
            if response.status_code == 409:
                logging.error("Telegram getUpdates no disponible: existe un webhook u otro consumidor. No se modificó el webhook.")
                time.sleep(30)
                continue
            if response.status_code >= 400 or not payload.get("ok"):
                logging.warning("Telegram command listener: respuesta no válida HTTP=%s.", response.status_code)
                time.sleep(5)
                continue
            for update in payload.get("result", []):
                offset = max(offset or 0, int(update.get("update_id", 0)) + 1)
                message = update.get("message") or {}
                chat_id = message.get("chat", {}).get("id")
                command = str(message.get("text") or "").strip().split()[0].lower() if message.get("text") else ""
                if command == "/ultimas150" or command.startswith("/ultimas150@"):
                    if str(chat_id) != str(TELEGRAM_CHAT_ID):
                        logging.warning("Comando /ultimas150 ignorado: chat no autorizado.")
                        continue
                    send_recent_trade_history(chat_id)
        except requests.RequestException:
            logging.exception("Error de red en el lector de comandos Telegram.")
            time.sleep(5)
        except Exception:
            logging.exception("Error en el lector de comandos Telegram.")
            time.sleep(5)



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
    if not DATABASE_URL:
        logging.error("DATABASE_URL no está configurada. El aprendizaje y el historial no funcionarán.")
        return
    if psycopg2 is None:
        logging.error("Falta psycopg2. Agrega psycopg2-binary>=2.9,<3 a requirements.txt.")
        return
    if not db_connect():
        logging.error("PostgreSQL no disponible; no se puede habilitar el aprendizaje por par.")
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
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            execution_token TEXT UNIQUE,
            submitted_at TIMESTAMPTZ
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
        "ALTER TABLE trade_history ADD COLUMN IF NOT EXISTS execution_token TEXT",
        "ALTER TABLE trade_history ADD COLUMN IF NOT EXISTS submitted_at TIMESTAMPTZ",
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
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_trade_history_execution_token ON trade_history (execution_token) WHERE execution_token IS NOT NULL",
    ]
    for statement in index_statements:
        if not db_execute(statement):
            logging.error("No se pudo crear un índice de estadísticas PostgreSQL.")
            return

    if not init_learning(db_conn):
        logging.warning("Aprendizaje sombra no disponible.")
    if not init_candle_memory(db_conn):
        logging.warning("Memoria secuencial de velas no disponible.")
    if not init_evolution(db_conn):
        logging.warning("Motor evolutivo no disponible; se usarán parámetros base.")
    if not init_ai_model(db_conn):
        logging.warning("Modelo IA supervisado no disponible; el bot conserva su estrategia base.")
    logging.info("PostgreSQL, memoria vela-a-vela, aprendizaje sombra y motor evolutivo inicializados.")
    audit_unresolved_trade_intents()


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
        try:
            record_candle_sequence(db_conn, pair, df)
        except Exception:
            logging.exception("No se pudo guardar la secuencia vela-a-vela de %s.", pair)


def save_signal(pair, df, direction, force, strategy_name):
    epoch = candle_epoch(df.iloc[-1]) if df is not None and not df.empty else None
    signal_doc = {"pair": pair, "candle_from": epoch, "direction": direction.upper(),
                  "execution_direction": direction.lower(), "force": float(force),
                  "strategy": strategy_name, "created_at": datetime.now(timezone.utc)}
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


def create_trade_intent(pair, signal_direction, execution_direction, force, strategy_name):
    """Persist an order intent before contacting IQ Option."""
    token = str(uuid.uuid4())
    saved = db_execute(
        """
        INSERT INTO trade_history
            (iq_order_id, pair, signal_direction, execution_direction,
             amount, expiration_minutes, force, strategy, status,
             execution_token, submitted_at)
        VALUES (NULL, %s, %s, %s, %s, %s, %s, %s, 'submitting', %s, NOW())
        """,
        (
            pair, signal_direction, execution_direction,
            Decimal(str(BASE_AMOUNT)), EXPIRATION, float(force),
            strategy_name, token,
        ),
    )
    if not saved:
        logging.critical(
            "TRADE_INTENT_SAVE_FAILED | par=%s | direccion=%s | "
            "orden_no_enviada=true",
            pair, execution_direction,
        )
        return None
    return token


def finalize_trade_intent(token, order_id=None, accepted=False, reject_reason=None):
    """Attach broker ID or mark ambiguous submission; never create a second row."""
    if not token:
        return False
    if accepted and order_id is None:
        status = "unknown"
        reason = "IQ Option indicó aceptación pero no devolvió ID."
    elif accepted:
        status = "accepted"
        reason = None
    elif reject_reason and str(reject_reason).startswith("Exception:"):
        # A transport exception is ambiguous: broker may have received the order.
        status = "unknown"
        reason = str(reject_reason)[:500]
    else:
        status = "rejected"
        reason = str(reject_reason)[:500] if reject_reason else "IQ Option rechazó la orden."
    saved = db_execute(
        """
        UPDATE trade_history
        SET iq_order_id=%s, status=%s, reject_reason=%s
        WHERE execution_token=%s AND status='submitting'
        """,
        (str(order_id) if order_id is not None else None, status, reason, token),
    )
    if not saved:
        logging.critical(
            "TRADE_INTENT_FINALIZE_FAILED | token=%s | order_id=%s | status=%s",
            token, order_id, status,
        )
        return False
    return True


def audit_unresolved_trade_intents():
    """Report durable intents left ambiguous by a Worker restart or DB failure."""
    if not db_connect():
        return False
    try:
        with db_conn.cursor() as cur:
            cur.execute(
                """SELECT execution_token, pair, execution_direction, amount, submitted_at
                   FROM trade_history
                   WHERE status IN ('submitting', 'unknown')
                   ORDER BY submitted_at ASC
                   LIMIT 100"""
            )
            rows = cur.fetchall()
        for token, pair, direction, amount, submitted_at in rows:
            logging.critical(
                "TRADE_INTENT_REQUIRES_RECONCILIATION | token=%s | pair=%s | "
                "direction=%s | amount=%s | submitted_at=%s | "
                "automatic_rebuy=false",
                token, pair, direction, amount, submitted_at,
            )
        return True
    except Exception:
        logging.exception("No se pudieron auditar intenciones de orden sin conciliar.")
        try:
            db_conn.rollback()
        except Exception:
            pass
        return False


def save_trade(
    order_id, pair, signal_direction, execution_direction,
    force, strategy_name, accepted, reject_reason=None
):
    """Compatibility wrapper; new execution flow uses durable intents."""
    token = create_trade_intent(
        pair, signal_direction, execution_direction, force, strategy_name
    )
    if token is None:
        return False
    return finalize_trade_intent(token, order_id, accepted, reject_reason)


def get_pair_win_rate(pair):
    """Win rate calculated only from resolved accepted trades in PostgreSQL."""
    if not db_connect():
        logging.warning("Aprendizaje bloqueado: PostgreSQL no está disponible para %s.", pair)
        return None
    try:
        with db_conn.cursor() as cur:
            cur.execute(
                """SELECT COUNT(*) FILTER (WHERE outcome='win'),
                          COUNT(*) FILTER (WHERE outcome='loss')
                   FROM trade_history
                   WHERE pair=%s AND status='accepted'""",
                (pair,),
            )
            wins, losses = cur.fetchone()
    except Exception:
        logging.exception("No se pudo consultar el aprendizaje PostgreSQL para %s.", pair)
        try:
            db_conn.rollback()
        except Exception:
            pass
        return None

    wins, losses = int(wins or 0), int(losses or 0)
    total = wins + losses
    if total < LEARNING_MIN_TRADES:
        logging.info(
            "APRENDIZAJE %s: muestra insuficiente %s/%s operaciones resueltas.",
            pair, total, LEARNING_MIN_TRADES
        )
        return None
    rate = round((wins / total) * 100)
    logging.info(
        "APRENDIZAJE %s | ganadas=%s perdidas=%s | tasa=%s%% | muestra=%s",
        pair, wins, losses, rate, total
    )
    return rate


def _extract_iqoption_profit(result):
    """Extrae beneficio neto de respuestas IQ Option escalares o anidadas.

    Algunas versiones/forks devuelven (estado, beneficio), otras anidan el
    beneficio en otra tupla/lista/dict. Nunca convierte una tupla completa a
    float ni interpreta estados desconocidos como una pérdida.
    """
    def numeric(value, depth=0):
        if depth > 5 or value is None or isinstance(value, bool):
            return None
        if isinstance(value, dict):
            for key in ("net_profit", "profit", "result_profit", "profit_amount", "amount"):
                if key in value:
                    found = numeric(value[key], depth + 1)
                    if found is not None:
                        return found
            return None
        if isinstance(value, (tuple, list)):
            # Respuestas conocidas: (status, profit), (profit, status) o anidadas.
            # Se ignoran booleanos/estados y se busca un número finito real.
            candidates = list(value[1:]) + list(value[:1]) if len(value) > 1 else list(value)
            for item in candidates:
                found = numeric(item, depth + 1)
                if found is not None:
                    return found
            return None
        try:
            number = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        return number if math.isfinite(number) else None

    return numeric(result)


def get_selected_trading_pair(min_samples=None):
    """Elige un solo par usando únicamente operaciones reales ya liquidadas y rentables."""
    required = int(min_samples or MIN_REAL_TRADES_PER_PAIR)
    if not db_connect():
        return None
    try:
        with db_conn.cursor() as cur:
            cur.execute("""
                SELECT pair,
                       COUNT(*) AS n,
                       COUNT(*) FILTER (WHERE outcome='win') AS wins,
                       COUNT(*) FILTER (WHERE outcome='loss') AS losses,
                       COALESCE(SUM(result_profit), 0) AS net_profit,
                       COALESCE(AVG(result_profit), 0) AS avg_profit
                FROM trade_history
                WHERE status='accepted'
                  AND outcome IN ('win','loss')
                  AND closed_at IS NOT NULL
                  AND result_profit IS NOT NULL
                GROUP BY pair
                HAVING COUNT(*) >= %s
                   AND COALESCE(SUM(result_profit), 0) > 0
                ORDER BY AVG(result_profit) DESC,
                         (COUNT(*) FILTER (WHERE outcome='win'))::double precision
                         / NULLIF(COUNT(*), 0) DESC,
                         COUNT(*) DESC
                LIMIT 1
            """, (required,))
            row = cur.fetchone()
        if not row:
            return None
        return {
            "pair": str(row[0]), "samples": int(row[1]),
            "wins": int(row[2]), "losses": int(row[3]),
            "net_profit": float(row[4]), "avg_profit": float(row[5]),
        }
    except Exception:
        try:
            db_conn.rollback()
        except Exception:
            pass
        logging.exception("No se pudo seleccionar el par con resultados reales liquidados.")
        return None


def count_pending_trades():
    """Bloquea solo órdenes recientes aún dentro de la ventana de liquidación.

    Los registros antiguos siguen en PostgreSQL para auditoría y recuperación; no se
    marcan como ganados/perdidos ni mantienen el bot bloqueado indefinidamente.
    Un error de base de datos continúa bloqueando por seguridad.
    """
    if not DATABASE_URL or psycopg2 is None:
        return None
    conn = None
    try:
        conn = psycopg2.connect(
            DATABASE_URL,
            connect_timeout=5,
            sslmode=os.getenv("PGSSLMODE", "require"),
        )
        with conn.cursor() as cur:
            cur.execute("""SELECT
                               COUNT(*) FILTER (
                                   WHERE created_at >= NOW() - (%s * INTERVAL '1 second')
                               ) AS recientes,
                               COUNT(*) AS total_sin_liquidar
                           FROM trade_history
                           WHERE status='accepted' AND outcome IS NULL
                             AND iq_order_id IS NOT NULL""", (PENDING_BLOCK_SECONDS,))
            row = cur.fetchone()
            recent = int(row[0] or 0)
            stale = max(0, int(row[1] or 0) - recent)
            if stale:
                logging.warning(
                    "HISTORIAL ANTIGUO SIN LIQUIDAR | total=%s | fuera_ventana_bloqueo=%s | "
                    "se conservan sin inventar resultado.", int(row[1] or 0), stale
                )
            return recent
    except Exception:
        logging.exception("No se pudo contar operaciones pendientes; se bloquean nuevas órdenes por seguridad.")
        return None
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def _extract_betinfo_profit(response, order_id):
    """Return net P&L only for one unambiguous terminal closed-options record."""
    payload = response
    if isinstance(response, (tuple, list)):
        if len(response) < 2 or response[0] is not True:
            return None
        payload = response[1]
    if not isinstance(payload, dict):
        return None
    try:
        msg = payload.get("msg")
        if not isinstance(msg, dict):
            return None
        if msg.get("isSuccessful") is not True or msg.get("statusCode") != 200:
            return None
        result = msg.get("result")
        if not isinstance(result, dict):
            return None
        closed = result.get("closed_options")
        if not isinstance(closed, list):
            return None
        matches = []
        for candidate in closed:
            if not isinstance(candidate, dict):
                continue
            candidate_id = candidate.get("id")
            ids = candidate_id if isinstance(candidate_id, (list, tuple)) else [candidate_id]
            if any(value is not None and not isinstance(value, bool)
                   and str(value).strip() == str(order_id).strip() for value in ids):
                matches.append(candidate)
        if len(matches) != 1:
            if len(matches) > 1:
                logging.error("HISTORY_DUPLICATE_ID | id=%s | coincidencias=%s", order_id, len(matches))
            return None
        item = matches[0]
        win_state = str(item.get("win", "")).strip().lower()
        if win_state not in {"win", "loose", "lose", "loss", "equal", "draw"}:
            return None
        try:
            amount = abs(float(item.get("amount", 0) or 0))
        except (TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(amount) or amount <= 0:
            return None
        if win_state in {"equal", "draw"}:
            return 0.0
        if win_state in {"loose", "lose", "loss"}:
            return -amount
        try:
            payout = float(item["win_amount"])
        except (KeyError, TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(payout) or payout <= amount:
            return None
        return payout - amount
    except (KeyError, TypeError, ValueError, OverflowError, AttributeError):
        return None


def _get_recent_options_history_bounded(limit=10, timeout=8.0):
    """Read-only, bounded legacy closed-options history query."""
    if iq is None or not callable(getattr(iq, "get_optioninfo", None)):
        return None
    if not HISTORY_REQUEST_LOCK.acquire(timeout=min(0.05, max(0.01, float(timeout)))):
        logging.warning("HISTORY_BUSY | existe una consulta de historial sin terminar.")
        return None
    completed = threading.Event()
    result = {"value": None, "error": None}

    def worker():
        try:
            result["value"] = iq.get_optioninfo(int(limit))
        except Exception as exc:
            result["error"] = exc
        finally:
            completed.set()
            HISTORY_REQUEST_LOCK.release()

    threading.Thread(target=worker, name="iq-closed-options-history", daemon=True).start()
    if not completed.wait(float(timeout)):
        logging.warning("HISTORY_TIMEOUT | espera=%.1fs | se conservan pendientes.", float(timeout))
        return None
    if result["error"] is not None:
        logging.error("HISTORY_ERROR | %s", result["error"])
        return None
    return result["value"]


def _get_betinfo_probe_bounded(order_id, timeout=8.0):
    """Consulta get_betinfo por ID exacto en modo diagnóstico; nunca modifica PostgreSQL."""
    method = getattr(iq, "get_betinfo", None) if iq is not None else None
    if not callable(method) or order_id is None:
        return None
    if not BETINFO_REQUEST_LOCK.acquire(blocking=False):
        logging.info("BETINFO_PROBE_BUSY | existe otra consulta por ID en curso.")
        return None
    completed = threading.Event()
    result = {"value": None, "error": None}

    def worker():
        try:
            result["value"] = method(int(order_id))
        except Exception as exc:
            result["error"] = type(exc).__name__
        finally:
            completed.set()
            BETINFO_REQUEST_LOCK.release()

    threading.Thread(target=worker, name="iq-betinfo-exact-probe", daemon=True).start()
    if not completed.wait(float(timeout)):
        logging.warning("BETINFO_PROBE_TIMEOUT | id=%s | espera=%.1fs", order_id, float(timeout))
        return None
    if result["error"]:
        logging.warning("BETINFO_PROBE_ERROR | id=%s | tipo=%s", order_id, result["error"])
        return None
    value = result["value"]
    payload = value[1] if isinstance(value, (tuple, list)) and len(value) > 1 else value
    if isinstance(payload, dict):
        msg = payload.get("msg", payload)
        result_obj = msg.get("result") if isinstance(msg, dict) else None
        summary = {
            "response_type": type(value).__name__,
            "success_flag": value[0] if isinstance(value, (tuple, list)) and value else None,
            "payload_type": type(payload).__name__,
            "payload_keys": sorted(str(k) for k in payload.keys()),
            "msg_type": type(msg).__name__,
            "msg_keys": sorted(str(k) for k in msg.keys()) if isinstance(msg, dict) else [],
            "result_type": type(result_obj).__name__,
            "result_keys": sorted(str(k) for k in result_obj.keys()) if isinstance(result_obj, dict) else [],
        }
    else:
        summary = {"response_type": type(value).__name__, "payload_type": type(payload).__name__}
    logging.info("BETINFO_EXACT_PROBE | id=%s | estructura=%s", order_id,
                 json.dumps(summary, ensure_ascii=False, separators=(",", ":"), default=str))
    return value


def _history_payload_shape(response):
    """Return non-sensitive structural metadata for diagnosing broker history."""
    payload = response[1] if isinstance(response, (tuple, list)) and len(response) > 1 else response
    if not isinstance(payload, dict):
        return {"payload_type": type(payload).__name__}
    msg = payload.get("msg")
    result = msg.get("result") if isinstance(msg, dict) else None
    closed = result.get("closed_options") if isinstance(result, dict) else None
    sample_keys = []
    sample_state = {}
    win_states = {}
    if isinstance(closed, list):
        sample = next((item for item in closed if isinstance(item, dict)), None)
        if sample is not None:
            sample_keys = sorted(str(key) for key in sample.keys())
            # Log only non-identifying settlement metadata, never account/user details.
            for key in ("win", "amount", "win_amount", "expired", "exp_value", "option_type"):
                value = sample.get(key)
                if isinstance(value, (str, int, float, bool)) or value is None:
                    sample_state[key] = value
                else:
                    sample_state[key] = type(value).__name__
        for item in closed:
            if not isinstance(item, dict):
                continue
            state = item.get("win")
            label = str(state).strip().lower()[:32] if state is not None else "<missing>"
            win_states[label] = win_states.get(label, 0) + 1
    return {
        "payload_keys": sorted(str(key) for key in payload.keys()),
        "msg_type": type(msg).__name__,
        "msg_keys": sorted(str(key) for key in msg.keys()) if isinstance(msg, dict) else [],
        "result_type": type(result).__name__,
        "result_keys": sorted(str(key) for key in result.keys()) if isinstance(result, dict) else [],
        "closed_options_type": type(closed).__name__,
        "closed_options_count": len(closed) if isinstance(closed, list) else None,
        "sample_item_keys": sample_keys,
        "sample_settlement_metadata": sample_state,
        "win_state_counts": win_states,
    }


def settle_pending_trades():
    """Consulta resultados con rotación justa, sin descartar órdenes no verificables."""
    global LAST_RESULT_CHECK, LAST_SETTLEMENT_ROW_ID, HISTORY_LIMIT_PROBE_INDEX
    now = time.time()
    if now - LAST_RESULT_CHECK < RESULT_CHECK_INTERVAL:
        return
    LAST_RESULT_CHECK = now
    if iq is None or psycopg2 is None or not DATABASE_URL:
        return

    settle_conn = None
    try:
        settle_conn = psycopg2.connect(
            DATABASE_URL,
            connect_timeout=5,
            sslmode=os.getenv("PGSSLMODE", "require"),
        )
        settle_conn.autocommit = False
        with settle_conn.cursor() as cur:
            # Prioriza órdenes recientes ya vencidas para que no esperen detrás
            # de cientos de registros antiguos sin respuesta. Reserva un cupo
            # por ciclo para rotar el backlog antiguo sin borrarlo ni etiquetarlo.
            recent_limit = max(1, MAX_SETTLEMENTS_PER_PASS - 1)
            cur.execute(
                """WITH recent AS (
                       SELECT id, iq_order_id, pair, created_at, 0 AS priority
                       FROM trade_history
                       WHERE status='accepted' AND outcome IS NULL
                         AND iq_order_id IS NOT NULL
                         AND created_at >= NOW() - INTERVAL '1 hour'
                       ORDER BY created_at ASC
                       LIMIT %s
                   ), stale AS (
                       SELECT id, iq_order_id, pair, created_at, 1 AS priority
                       FROM trade_history
                       WHERE status='accepted' AND outcome IS NULL
                         AND iq_order_id IS NOT NULL
                         AND created_at < NOW() - INTERVAL '1 hour'
                       ORDER BY CASE WHEN id > %s THEN 0 ELSE 1 END, id ASC
                       LIMIT 1
                   )
                   SELECT id, iq_order_id, pair, created_at
                   FROM (SELECT * FROM recent UNION ALL SELECT * FROM stale) batch
                   ORDER BY priority ASC, created_at DESC""",
                (recent_limit, LAST_SETTLEMENT_ROW_ID)
            )
            pending = [
                {"row_id": row[0], "order_id": row[1], "pair": row[2], "created_at": row[3]}
                for row in cur.fetchall()
            ]
            cur.execute("""SELECT COUNT(*), MIN(created_at)
                           FROM trade_history
                           WHERE status='accepted' AND outcome IS NULL
                             AND iq_order_id IS NOT NULL""")
            backlog_count, oldest_pending = cur.fetchone()
        settle_conn.commit()
        if backlog_count:
            logging.info(
                "LIQUIDACIÓN PENDIENTE | total=%s | lote_ más_antiguo=%s | lote=%s",
                int(backlog_count), oldest_pending, len(pending)
            )
    except Exception:
        logging.exception("No se pudieron leer operaciones pendientes en PostgreSQL.")
        if settle_conn is not None:
            try:
                settle_conn.rollback()
            except Exception:
                pass
        return

    try:
        # En observación se alternan límites para verificar si el servidor respeta
        # el parámetro o devuelve siempre un máximo fijo. No se envían órdenes.
        probe_limits = (10, 50, 100, 200)
        if not TRADING_ENABLED:
            requested_history_limit = probe_limits[HISTORY_LIMIT_PROBE_INDEX % len(probe_limits)]
            HISTORY_LIMIT_PROBE_INDEX += 1
        else:
            requested_history_limit = max(10, len(pending))
        history_payload = _get_recent_options_history_bounded(
            limit=requested_history_limit,
            timeout=float(os.getenv("HISTORY_TIMEOUT_SECONDS", "8"))
        )
        logging.info("HISTORY_PAYLOAD_SHAPE | %s", _history_payload_shape(history_payload))
        history_data = history_payload[1] if isinstance(history_payload, (tuple, list)) and len(history_payload) > 1 else history_payload
        history_msg = history_data.get("msg") if isinstance(history_data, dict) else None
        history_result = history_msg.get("result") if isinstance(history_msg, dict) else None
        closed_records = history_result.get("closed_options") if isinstance(history_result, dict) else None
        returned_ids = set()
        if isinstance(closed_records, list):
            for record in closed_records:
                if isinstance(record, dict):
                    record_id = record.get("id")
                    values = record_id if isinstance(record_id, (list, tuple)) else [record_id]
                    returned_ids.update(str(value).strip() for value in values if value is not None and not isinstance(value, bool))
        pending_ids = {str(item.get("order_id")).strip() for item in pending if item.get("order_id") is not None}
        logging.info(
            "HISTORY_LIMIT_PROBE | solicitado=%s | devueltos=%s | coincidencias_lote=%s | pendientes_lote=%s",
            requested_history_limit,
            len(closed_records) if isinstance(closed_records, list) else 0,
            len(pending_ids.intersection(returned_ids)),
            len(pending_ids),
        )
        if pending and not pending_ids.intersection(returned_ids):
            # El historial general no contiene el ID; probar una sola consulta
            # individual documentada, sin actualizar resultados hasta validar el payload.
            _get_betinfo_probe_bounded(pending[0].get("order_id"),
                                       timeout=float(os.getenv("BETINFO_TIMEOUT_SECONDS", "7")))
        for trade in pending:
            order_id = trade.get("order_id")
            # Avanzar incluso si el broker no devuelve datos: el siguiente ciclo
            # revisará otro lote y eventualmente volverá a intentar esta orden.
            if trade.get("created_at") is not None and trade["created_at"] < datetime.now(timezone.utc) - timedelta(hours=1):
                LAST_SETTLEMENT_ROW_ID = int(trade.get("row_id") or LAST_SETTLEMENT_ROW_ID)
            if order_id is None:
                logging.warning("LIQUIDACION_SIN_ID | fila=%s", trade.get("row_id"))
                continue
            logging.info(
                "LIQUIDACION_INTENTO | fila=%s | id=%s | par=%s",
                trade.get("row_id"), order_id, trade.get("pair")
            )
            created = trade.get("created_at")
            try:
                if created is not None:
                    if created.tzinfo is None:
                        created = created.replace(tzinfo=timezone.utc)
                    age = (datetime.now(timezone.utc) - created).total_seconds()
                    if age < (EXPIRATION * 60 + 5):
                        logging.info("LIQUIDACION_AUN_NO_VENCE | id=%s | edad_segundos=%.1f", order_id, age)
                        continue
                # Match the exact order ID in the observed legacy closed-options history.
                # Missing, open, ambiguous, or non-terminal records remain pending.
                profit = _extract_betinfo_profit(history_payload, order_id)
                if profit is None:
                    logging.warning(
                        "LIQUIDACION_RESULTADO_NO_INTERPRETABLE | id=%s | tipo=%s | se conserva pendiente",
                        order_id, type(history_payload).__name__
                    )
                    continue
                outcome = "win" if profit > 0 else ("loss" if profit < 0 else "draw")
                closed_at = datetime.now(timezone.utc)
                with settle_conn.cursor() as cur:
                    cur.execute(
                        """UPDATE trade_history
                           SET outcome=%s, result_profit=%s, closed_at=%s
                           WHERE id=%s AND iq_order_id=%s AND outcome IS NULL""",
                        (outcome, profit, closed_at, int(trade["row_id"]), str(order_id)),
                    )
                updated_rows = cur.rowcount
                settle_conn.commit()
                if updated_rows != 1:
                    logging.warning(
                        "LIQUIDACION_NO_ACTUALIZADA | fila=%s | id=%s | filas=%s",
                        trade.get("row_id"), order_id, updated_rows
                    )
                    continue
                # La etiqueta IA solo se crea después de confirmar la liquidación del broker.
                if settle_ai_sample(settle_conn, order_id, outcome, profit):
                    ai_report = train_from_settled(settle_conn)
                    logging.info("IA SUPERVISADA | %s", ai_report)
                    context_report = entry_context_outcome_report(settle_conn, trade.get("pair", ""))
                    if context_report.get("status") == "ok":
                        logging.info(
                            "APRENDIZAJE CONTEXTO ENTRADA | par=%s | muestras=%s | grupos=%s",
                            context_report.get("pair"), context_report.get("samples"),
                            context_report.get("groups", [])[:12],
                        )
                    # Comparación supervisada por estrategia y fuerza de la vela.
                    # Solo incluye operaciones confirmadas y liquidadas por el broker.
                    with settle_conn.cursor() as report_cur:
                        report_cur.execute(
                            """WITH samples AS (
                                   SELECT s.direction,
                                          COALESCE(NULLIF(s.features->>'strategy_logic', ''), 'SIN_LOGICA') AS strategy_logic,
                                          CASE
                                              WHEN (s.features->>'entry_body_ratio_pct')::DOUBLE PRECISION < 30 THEN '00-30%'
                                              WHEN (s.features->>'entry_body_ratio_pct')::DOUBLE PRECISION < 50 THEN '30-50%'
                                              WHEN (s.features->>'entry_body_ratio_pct')::DOUBLE PRECISION < 70 THEN '50-70%'
                                              WHEN (s.features->>'entry_body_ratio_pct')::DOUBLE PRECISION <= 100 THEN '70-100%'
                                              ELSE 'FUERA_RANGO'
                                          END AS body_band,
                                          t.outcome
                                   FROM ai_trade_samples s
                                   JOIN trade_history t ON t.iq_order_id=s.iq_order_id
                                   WHERE s.pair=%s AND t.status='accepted'
                                     AND t.outcome IN ('win','loss')
                                     AND s.outcome IN ('win','loss')
                                     AND s.features ? 'entry_body_ratio_pct'
                               )
                               SELECT direction, strategy_logic, body_band,
                                      COUNT(*) AS samples,
                                      COUNT(*) FILTER (WHERE outcome='win') AS wins,
                                      COUNT(*) FILTER (WHERE outcome='loss') AS losses
                               FROM samples
                               GROUP BY direction, strategy_logic, body_band
                               HAVING COUNT(*) >= 5
                               ORDER BY samples DESC, direction, strategy_logic, body_band
                               LIMIT 20""",
                            (str(trade.get("pair", "")),),
                        )
                        strategy_body_groups = [
                            {
                                "direction": row[0], "strategy": row[1], "body_band": row[2],
                                "samples": row[3], "wins": row[4], "losses": row[5],
                                "win_rate_pct": round(100.0 * row[4] / row[3], 2) if row[3] else 0.0,
                            }
                            for row in report_cur.fetchall()
                        ]
                    logging.info(
                        "APRENDIZAJE ESTRATEGIA_FUERZA | par=%s | grupos=%s | minimo_muestras=5",
                        trade.get("pair", ""), strategy_body_groups,
                    )
                logging.info(
                    "OPERACIÓN CERRADA | id=%s | par=%s | resultado=%s | beneficio=%s",
                    order_id, trade.get("pair"), outcome, profit
                )
            except Exception:
                logging.exception("No se pudo consultar/cerrar el resultado de la orden %s.", order_id)
                try:
                    settle_conn.rollback()
                except Exception:
                    pass
    finally:
        try:
            settle_conn.close()
        except Exception:
            pass


def _settlement_worker():
    """Ejecuta el sondeo de resultados fuera del ciclo de lectura de velas."""
    global SETTLEMENT_THREAD_RUNNING
    try:
        settle_pending_trades()
    except Exception:
        logging.exception("Error en tarea secundaria de liquidación de operaciones.")
    finally:
        with SETTLEMENT_THREAD_LOCK:
            SETTLEMENT_THREAD_RUNNING = False
DAILY_STATS_THREAD_LOCK = threading.Lock()
DAILY_STATS_THREAD_RUNNING = False


def schedule_settlement_check():
    """Programa liquidación aislada; cada consulta de betinfo tiene timeout finito."""
    global SETTLEMENT_THREAD_RUNNING
    with SETTLEMENT_THREAD_LOCK:
        if SETTLEMENT_THREAD_RUNNING:
            return
        SETTLEMENT_THREAD_RUNNING = True
    threading.Thread(
        target=_settlement_worker,
        name="trade-settlement",
        daemon=True,
    ).start()


def _daily_stats_worker():
    global DAILY_STATS_THREAD_RUNNING
    try:
        maybe_send_daily_statistics()
    except Exception:
        logging.exception("Error en tarea secundaria de estadísticas diarias.")
    finally:
        with DAILY_STATS_THREAD_LOCK:
            DAILY_STATS_THREAD_RUNNING = False


def schedule_daily_stats_check():
    """Comprueba estadísticas sin bloquear el ciclo de velas."""
    global DAILY_STATS_THREAD_RUNNING
    with DAILY_STATS_THREAD_LOCK:
        if DAILY_STATS_THREAD_RUNNING:
            return
        DAILY_STATS_THREAD_RUNNING = True
    threading.Thread(
        target=_daily_stats_worker,
        name="daily-statistics",
        daemon=True,
    ).start()


def heartbeat_worker():
    """Heartbeat independiente: confirma que el proceso sigue vivo aunque IQ se bloquee."""
    while not TG_STOP.is_set():
        logging.info(
            "HEARTBEAT | proceso vivo | ciclo M1 independiente | hora_local_epoch=%s",
            int(time.time())
        )
        time.sleep(30)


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
            f"{pair}: señales {sig['count']} | dato histórico medio {avg_force} | "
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


def _connect_candidate_bounded(candidate, timeout=None):
    """Run IQ_Option.connect() in an isolated daemon thread with a hard caller timeout.

    A timed-out worker keeps the global lock until the underlying call really
    finishes. This prevents overlapping connect() calls against the same process
    and makes retries fail fast while a previous socket handshake is still stuck.
    """
    timeout = float(timeout or IQ_CONNECT_TIMEOUT_SECONDS)
    if not IQ_CONNECT_LOCK.acquire(timeout=min(0.25, timeout)):
        raise TimeoutError("IQ_OPTION_CONNECT_BUSY: intento anterior todavía activo")

    completed = threading.Event()
    result = {"value": None, "error": None}

    def connect_worker():
        try:
            result["value"] = candidate.connect()
        except Exception as exc:
            result["error"] = exc
        finally:
            completed.set()
            IQ_CONNECT_LOCK.release()

    threading.Thread(
        target=connect_worker,
        name="iq-option-connect",
        daemon=True,
    ).start()

    if not completed.wait(timeout):
        raise TimeoutError(
            f"IQ_OPTION_CONNECT_TIMEOUT: connect() superó {timeout:.1f}s"
        )
    if result["error"] is not None:
        raise result["error"]
    return result["value"]


def _confirm_practice_account(candidate):
    """Fail closed unless IQ Option explicitly confirms PRACTICE mode."""
    get_mode = getattr(candidate, "get_balance_mode", None)
    if not callable(get_mode):
        raise ConnectionError(
            "No se puede verificar el modo de cuenta; ejecución bloqueada."
        )
    mode = get_mode()
    if str(mode).strip().upper() != "PRACTICE":
        raise ConnectionError(
            "IQ Option no confirmó la cuenta PRACTICE; ejecución bloqueada."
        )
    return True


def connect():
    """Conecta a IQ Option con reintentos indefinidos y backoff acotado.

    La librería iqoptionapi puede recibir una respuesta vacía tras un timeout y
    lanzar JSONDecodeError dentro de IQ_Option.connect(). Ese error no debe
    tumbar el worker: no se habilita análisis ni trading hasta confirmar conexión
    y seleccionar PRACTICE.
    """
    global iq, _INIT_V2_RESULT, _INIT_V2_ERROR, _INIT_V2_FETCHED_AT
    attempt = 0
    delay = 3.0
    while True:
        attempt += 1
        candidate = None
        try:
            candidate = IQ_Option(EMAIL, PASSWORD)
            with _INIT_V2_LOCK:
                _INIT_V2_RESULT = None
                _INIT_V2_ERROR = None
                _INIT_V2_FETCHED_AT = 0.0

            # Este bot opera exclusivamente Binary/Turbo. No solicita datos Digital.
            def safe_digital_underlying_data(*args, **kwargs):
                return {"underlying": []}

            candidate.get_digital_underlying_list_data = safe_digital_underlying_data
            result = _connect_candidate_bounded(candidate)
            if not candidate.check_connect():
                raise ConnectionError(
                    "IQ Option no confirmó la conexión" +
                    (f" (respuesta={result!r})" if result is not None else "")
                )

            candidate.change_balance("PRACTICE")
            if not candidate.check_connect():
                raise ConnectionError("La conexión se perdió al seleccionar PRACTICE.")
            _confirm_practice_account(candidate)

            iq = candidate
            logging.info("Conectado a IQ Option en cuenta PRACTICE | intento=%s.", attempt)
            tg("🟢 Conexión con IQ Option establecida. Cuenta: PRACTICE.")
            return True
        except Exception as exc:
            # No imprimir credenciales ni objetos de sesión. El mensaje de la
            # excepción sirve para distinguir timeout, JSON vacío y otros fallos.
            logging.warning(
                "IQ_OPTION_CONNECT_RETRY | intento=%s | error=%s: %s | próximo_intento_en=%.1fs",
                attempt, type(exc).__name__, str(exc)[:240], delay
            )
            iq = None
            time.sleep(delay)
            delay = min(delay * 2.0, 60.0)


def _candle_fetch_worker(par, server_time):
    """Llama get_candles en segundo plano para que una espera de la API no congele M1."""
    global CANDLE_CALL_BUSY, CANDLE_CALL_RESULT, CANDLE_CALL_ERROR
    try:
        result = iq.get_candles(par, TIMEFRAME, 120, server_time)
        error = None
    except Exception as exc:
        result, error = None, exc
    with CANDLE_CALL_LOCK:
        CANDLE_CALL_RESULT = result
        CANDLE_CALL_ERROR = error
        CANDLE_CALL_BUSY = False
        CANDLE_CALL_READY.set()


def get_df(par, server_time):
    """Descarga 120 velas M1 con espera limitada y conserva solo velas cerradas."""
    global CANDLE_CALL_BUSY, CANDLE_CALL_RESULT, CANDLE_CALL_ERROR, CANDLE_CALL_STARTED
    with CANDLE_CALL_LOCK:
        if CANDLE_CALL_BUSY:
            elapsed = time.monotonic() - CANDLE_CALL_STARTED
            logging.warning(
                "%s: consulta de velas anterior sigue bloqueada (%.1fs); se omite este par.",
                par, elapsed
            )
            return pd.DataFrame()
        CANDLE_CALL_BUSY = True
        CANDLE_CALL_RESULT = None
        CANDLE_CALL_ERROR = None
        CANDLE_CALL_STARTED = time.monotonic()
        CANDLE_CALL_READY.clear()
        threading.Thread(
            target=_candle_fetch_worker,
            args=(par, server_time),
            name=f"candles-{par}",
            daemon=True,
        ).start()

    if not CANDLE_CALL_READY.wait(CANDLE_CALL_TIMEOUT_SECONDS):
        logging.error(
            "%s: TIMEOUT descargando velas M1 después de %ss; el ciclo sigue sin bloquearse.",
            par, CANDLE_CALL_TIMEOUT_SECONDS
        )
        return pd.DataFrame()

    with CANDLE_CALL_LOCK:
        candles = CANDLE_CALL_RESULT
        error = CANDLE_CALL_ERROR
    if error is not None:
        logging.warning("%s: iqoptionapi no pudo descargar velas M1: %s", par, error)
        return pd.DataFrame()
    if not candles:
        logging.warning("%s: IQ Option devolvió cero velas M1.", par)
        return pd.DataFrame()
    df = pd.DataFrame(candles)
    if df.empty:
        return df

    df = df.rename(columns={"max": "high", "min": "low"})
    if "from" in df.columns:
        starts = pd.to_numeric(df["from"], errors="coerce")
        df = df.loc[starts.notna() & (starts + TIMEFRAME <= int(server_time))].copy()
        df["from"] = pd.to_numeric(df["from"], errors="coerce")
        # IQ Option puede devolver timestamps repetidos al refrescar el historial.
        # Una sola fila por vela evita duplicar peso en tendencia, niveles y patrones.
        df = df.sort_values("from").drop_duplicates(subset=["from"], keep="last")
    elif "to" in df.columns:
        ends = pd.to_numeric(df["to"], errors="coerce")
        df = df.loc[ends.notna() & (ends <= int(server_time))].copy()
        df["to"] = pd.to_numeric(df["to"], errors="coerce")
        df = df.sort_values("to").drop_duplicates(subset=["to"], keep="last")

    # Excluir velas OHLC corruptas antes de que entren al análisis o al aprendizaje.
    price_columns = ["open", "high", "low", "close"]
    if not all(column in df.columns for column in price_columns):
        logging.warning("%s: respuesta de velas sin todas las columnas OHLC; análisis omitido.", par)
        return pd.DataFrame()
    for column in price_columns:
        df[column] = pd.to_numeric(df[column], errors="coerce")
    valid_prices = df[price_columns].notna().all(axis=1)
    valid_prices &= df[price_columns].apply(lambda column: column.map(math.isfinite)).all(axis=1)
    valid_prices &= (df["low"] > 0) & (df["high"] >= df["low"])
    valid_prices &= (df["high"] >= df[["open", "close"]].max(axis=1))
    valid_prices &= (df["low"] <= df[["open", "close"]].min(axis=1))
    rejected = int((~valid_prices).sum())
    if rejected:
        logging.warning("%s: se excluyeron %s velas con OHLC inválido.", par, rejected)
    df = df.loc[valid_prices].copy()

    sort_column = "from" if "from" in df.columns else ("to" if "to" in df.columns else None)
    return df.sort_values(sort_column).reset_index(drop=True) if sort_column else df.reset_index(drop=True)



def _init_v2_fetch_worker():
    """Obtiene catálogo IQ Option en segundo plano y publica el resultado."""
    global _INIT_V2_BUSY, _INIT_V2_RESULT, _INIT_V2_ERROR, _INIT_V2_FETCHED_AT
    try:
        result = iq.get_all_init_v2()
        error = None
    except Exception as exc:
        result = None
        error = exc
    with _INIT_V2_LOCK:
        _INIT_V2_RESULT = result
        _INIT_V2_ERROR = error
        _INIT_V2_FETCHED_AT = time.monotonic()
        _INIT_V2_BUSY = False
        _INIT_V2_READY.set()


def _get_init_v2_with_timeout():
    """Devuelve catálogo cacheado o espera como máximo 8 s por IQ Option."""
    global _INIT_V2_BUSY
    with _INIT_V2_LOCK:
        fresh = (_INIT_V2_RESULT is not None and
                 time.monotonic() - _INIT_V2_FETCHED_AT < _INIT_V2_CACHE_SECONDS)
        if fresh:
            return _INIT_V2_RESULT
        if not _INIT_V2_BUSY:
            _INIT_V2_BUSY = True
            _INIT_V2_READY.clear()
            threading.Thread(
                target=_init_v2_fetch_worker,
                name="iqoption-init-v2",
                daemon=True,
            ).start()
    if not _INIT_V2_READY.wait(_INIT_V2_TIMEOUT_SECONDS):
        logging.error(
            "TIMEOUT consultando catálogo TURBO de IQ Option (%ss). "
            "El Worker sigue vivo; se omiten compras hasta confirmar activos.",
            _INIT_V2_TIMEOUT_SECONDS,
        )
        return None
    with _INIT_V2_LOCK:
        if _INIT_V2_ERROR is not None:
            logging.error("Error obteniendo catálogo TURBO: %s", _INIT_V2_ERROR)
            return None
        return _INIT_V2_RESULT


def _normalise_active_name(value):
    if not isinstance(value, str):
        return None
    name = value.strip().upper().removeprefix("FRONT.")
    return name if name.endswith("-OTC") else None


def _is_enabled_flag(value, default=False):
    if value is None:
        return default
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "open", "opened"}
    return value is True or value == 1


def _parse_turbo_init_payload(payload):
    """Parsea variantes de init_v2 sin confundir IDs numéricos con símbolos."""
    if isinstance(payload, str):
        import json
        payload = json.loads(payload)
    if not isinstance(payload, dict):
        return set()
    for _ in range(4):
        if isinstance(payload.get("turbo"), dict):
            break
        nested = payload.get("result") or payload.get("data")
        if not isinstance(nested, dict):
            break
        payload = nested
    turbo = payload.get("turbo")
    if not isinstance(turbo, dict):
        return set()
    actives = turbo.get("actives")
    if isinstance(actives, list):
        items = [(None, item) for item in actives]
    elif isinstance(actives, dict):
        items = list(actives.items())
    else:
        return set()

    opened = set()
    for key, info in items:
        if isinstance(info, str):
            name = _normalise_active_name(info)
            if name:
                opened.add(name)
            continue
        if not isinstance(info, dict):
            continue
        name = (
            _normalise_active_name(info.get("name"))
            or _normalise_active_name(info.get("symbol"))
            or _normalise_active_name(info.get("ticker"))
            or _normalise_active_name(info.get("active_name"))
            or _normalise_active_name(key)
        )
        if not name:
            continue
        enabled = info.get("enabled", info.get("is_enabled", info.get("open", True)))
        suspended = _is_enabled_flag(info.get("is_suspended", info.get("suspended")), False)
        if _is_enabled_flag(enabled, True) and not suspended:
            opened.add(name)
    return opened


def _fallback_turbo_open_time():
    """Fallback del wrapper IQ Option; solo lee la sección turbo."""
    if iq is None or not hasattr(iq, "get_all_open_time"):
        return set()
    data = iq.get_all_open_time()
    if not isinstance(data, dict):
        return set()
    turbo = data.get("turbo")
    if not isinstance(turbo, dict):
        return set()
    opened = set()
    for symbol, state in turbo.items():
        name = _normalise_active_name(symbol)
        if name and isinstance(state, dict) and _is_enabled_flag(state.get("open"), False):
            opened.add(name)
    return opened


def get_open_turbo_assets(server_minute=None):
    """Devuelve OTC TURBO abiertos; None indica que no pudieron verificarse."""
    errors = []
    try:
        if hasattr(iq, "get_all_init_v2"):
            logging.info("Consultando catálogo OTC TURBO mediante init_v2...")
            payload = _get_init_v2_with_timeout()
            parsed = _parse_turbo_init_payload(payload) if payload is not None else set()
            if parsed:
                logging.info("Activos TURBO init_v2 identificados: %s", sorted(parsed))
                return parsed
            errors.append("init_v2 sin símbolos TURBO OTC reconocibles")
        else:
            errors.append("iqoptionapi no ofrece get_all_init_v2()")
    except Exception as exc:
        errors.append(f"init_v2: {exc}")
        logging.warning("Fallo al consultar init_v2: %s", exc)

    try:
        logging.warning("Fallback de disponibilidad: get_all_open_time()['turbo'].")
        parsed = _fallback_turbo_open_time()
        if parsed:
            logging.info("Activos TURBO confirmados por fallback: %s", sorted(parsed))
            return parsed
        errors.append("fallback turbo sin pares OTC abiertos")
    except Exception as exc:
        errors.append(f"fallback: {exc}")
        logging.exception("Falló el fallback de disponibilidad TURBO.")

    logging.error("DISPONIBILIDAD NO CONFIRMADA; compras bloqueadas. %s", " | ".join(errors))
    return None


def get_supported_const_pairs():
    """Actualiza y cachea el catálogo dinámico de activos que iqoptionapi puede consultar."""
    global SUPPORTED_OTC_CACHE, SUPPORTED_OTC_CACHE_AT
    now = time.monotonic()
    if SUPPORTED_OTC_CACHE and now - SUPPORTED_OTC_CACHE_AT < SUPPORTED_OTC_CACHE_SECONDS:
        return set(SUPPORTED_OTC_CACHE)

    try:
        # No ejecutar update_ACTIVES_OPCODE() en el hilo M1: en algunas versiones
        # de iqoptionapi esta llamada de red es bloqueante y congela la selección
        # después de leer init_v2. Se usa el mapa local ya cargado por la conexión.
        if hasattr(iq, "get_all_ACTIVES_OPCODE"):
            actives_map = iq.get_all_ACTIVES_OPCODE()
        else:
            from iqoptionapi import constants
            actives_map = getattr(constants, "ACTIVES", {})

        if not isinstance(actives_map, dict):
            raise RuntimeError("get_all_ACTIVES_OPCODE no devolvió un diccionario.")

        supported = set()
        for name in actives_map.keys():
            if isinstance(name, str):
                normalized = name.strip().upper().removeprefix("FRONT.")
                if normalized.endswith("-OTC"):
                    supported.add(normalized)
        SUPPORTED_OTC_CACHE = supported
        SUPPORTED_OTC_CACHE_AT = now
        logging.info("CATALOGO_ACTIVES_ACTUALIZADO | pares_otc_reconocidos=%s", len(supported))
        return set(supported)
    except Exception:
        logging.exception("No se pudo actualizar el catálogo ACTIVES de iqoptionapi.")
        # Si falla la actualización, conserva el último catálogo válido.
        if SUPPORTED_OTC_CACHE:
            return set(SUPPORTED_OTC_CACHE)
        return None


def get_all_available_pairs():
    """Devuelve pares OTC TURBO abiertos y reconocidos por iqoptionapi."""
    global PARES
    opened = get_open_turbo_assets()
    if opened is None:
        logging.error("No se pudo confirmar disponibilidad TURBO; se omite este ciclo.")
        PARES = []
        return []

    opened_normalized = {
        str(x).strip().upper().removeprefix("FRONT.")
        for x in opened
        if str(x).strip() and str(x).strip().upper().removeprefix("FRONT.").endswith("-OTC")
    }
    # Analiza todos los pares OTC abiertos; no limita el universo a la lista
    # autorizada para operar. La ejecución real sigue protegida por PARES_PREFERIDOS.
    normalized = sorted(opened_normalized)
    missing_from_turbo = [pair for pair in PARES_PREFERIDOS if pair not in opened_normalized]

    supported = get_supported_const_pairs()
    if supported is None:
        logging.error("No se pudo verificar el catálogo ACTIVES; se bloquea la selección de pares.")
        PARES = []
        return []

    compatible = [pair for pair in normalized if pair in supported]
    unsupported = [pair for pair in normalized if pair not in supported]
    diagnostic_state = (tuple(missing_from_turbo), tuple(unsupported), tuple(compatible))
    if getattr(get_all_available_pairs, "_last_diagnostic_state", None) != diagnostic_state:
        logging.info(
            "DIAGNOSTICO_UNIVERSO_OTC | preferidos_ausentes_en_TURBO=%s | "
            "abiertos_pero_no_reconocidos_por_API=%s | todos_abiertos_y_reconocidos=%s",
            missing_from_turbo, unsupported, compatible
        )
        get_all_available_pairs._last_diagnostic_state = diagnostic_state
    if unsupported:
        logging.warning(
            "OTC TURBO descartados: %s activos abiertos no existen en ACTIVES de iqoptionapi: %s",
            len(unsupported), unsupported
        )

    total_turbo = len(normalized)
    total_compatibles = len(compatible)
    pares_seleccionados = compatible[:MAX_PARES] if MAX_PARES > 0 else compatible
    PARES = pares_seleccionados
    logging.info(
        "UNIVERSO OTC M1 | TURBO_abiertos=%s | reconocidos_por_api=%s | "
        "limite_analisis=%s | seleccionados=%s | pares=%s | lista_operacion_autorizada=%s",
        total_turbo, total_compatibles, MAX_PARES, len(pares_seleccionados),
        pares_seleccionados, PARES_PREFERIDOS
    )
    if not pares_seleccionados:
        logging.error("No hay pares OTC que estén abiertos en TURBO y reconocidos por iqoptionapi.")
    return pares_seleccionados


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
    """Envía análisis de contexto M1 multiescala y detalle de las últimas diez velas cerradas."""
    if df is None or df.empty:
        reason = "No se recibieron velas cerradas de IQ Option."
        logging.warning("INFORME_ANALISIS_COMPLETO | par=%s | resultado=SIN_DATOS | diagnostico=%s", pair, json.dumps(diagnostico or {"reasons": [reason]}, ensure_ascii=False, default=str))
        return

    last = df.iloc[-1]
    m = candle_metrics(last)
    recent = df.tail(10)
    context20 = df.tail(20)
    context50 = df.tail(50)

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
            f"Índice interno del análisis: {float(force):.0f}/100"
        )
        signal_text += "\nLógica adaptativa elegida según la última vela cerrada y su contexto OHLC. El índice no es una probabilidad de acierto."
    else:
        razones = (diagnostico or {}).get("reasons", [])
        if razones:
            signal_text = "ℹ️ SIN SEÑAL VÁLIDA\nMotivos:\n" + "\n".join(f"• {r}" for r in razones)
        else:
            signal_text = "ℹ️ SIN SEÑAL VÁLIDA\nLa estrategia no encontró una condición completa."
        if diagnostico:
            signal_text += (
                f"\nPresión ponderada: {float(diagnostico.get('score', 0)):.3f}"
                f"\nAvance neto: {float(diagnostico.get('net_progress', 0)):.3f}"
                f"\nVelas alcistas/bajistas/doji: "
                f"{diagnostico.get('bullish_count', 0)}/"
                f"{diagnostico.get('bearish_count', 0)}/"
                f"{diagnostico.get('doji_count', 0)}"
                f"\nFuerza última vela: {float(diagnostico.get('last_force_pct', 0)):.1f}%"
                f"\nLógica seleccionada: {diagnostico.get('selected_logic') or 'NINGUNA'}"
            )
            candidates = diagnostico.get("candidates") or []
            if candidates:
                signal_text += "\nLógicas evaluadas: " + " | ".join(
                    f"{item.get('logic')} {str(item.get('direction', '')).upper()} {float(item.get('score', 0)):.1f}"
                    for item in candidates[:4]
                )

    market = (diagnostico or {}).get("market_report", {})
    m5 = market.get("m5_synthetic", {})
    m15 = market.get("m15_synthetic", {})
    market_text = (
        "\n📐 CONTEXTO TÉCNICO\n"
        f"EMA 9/21/50: {market.get('ema_9', 0):.6f} / {market.get('ema_21', 0):.6f} / {market.get('ema_50', 0):.6f} ({market.get('ema_alignment', 'N/D')})\n"
        f"RSI 14: {market.get('rsi_14', 0):.1f} | MACD 12/26: {market.get('macd_12_26', 0):.8f} | ATR 14: {market.get('atr_14', 0):.8f}\n"
        f"M5 sintético: {m5.get('direction', 'N/D')} ({m5.get('bullish', 0)} alcistas/{m5.get('bearish', 0)} bajistas)\n"
        f"M15 sintético: {m15.get('direction', 'N/D')} ({m15.get('bullish', 0)} alcistas/{m15.get('bearish', 0)} bajistas)\n"
    ) if market else ""

    message = (
        f"📊 ANÁLISIS M1 | {pair}\n"
        f"Vela más reciente: {candle_time(last)} (hora Colombia)\n"
        f"Color: {m['color']}\n"
        f"Secuencia últimas 10: {sequence}\n"
        f"CONTEXTO ESTRUCTURAL: {len(context20)} velas / 20 y {len(context50)} velas / 50\n"
        f"Presión 20 velas: {sum(1 for _, r in context20.iterrows() if float(r['close']) > float(r['open']))} alcistas / "
        f"{sum(1 for _, r in context20.iterrows() if float(r['close']) < float(r['open']))} bajistas\n"
        f"Rango 50 velas: {float(context50['low'].min()):.6f} - {float(context50['high'].max()):.6f}\n\n"
        "🕯️ ÚLTIMAS 10 VELAS M1 CERRADAS\n"
        + "\n".join(candle_lines)
        + "\n\n"
        + f"DETALLE ÚLTIMA VELA\n"
        + f"Open: {m['open']:.8f}\n"
        + f"High: {m['high']:.8f}\n"
        + f"Low: {m['low']:.8f}\n"
        + f"Close: {m['close']:.8f}\n"
        + f"Rango: {m['range']:.8f}\n"
        + f"Cuerpo: {m['body']:.8f}\n"
        + f"Mecha superior: {m['upper']:.8f}\n"
        + f"Mecha inferior: {m['lower']:.8f}\n"
        + market_text + "\n"
        + signal_text
    )

    # Los informes técnicos de cada par/minuto se conservan en Railway logs.
    # No se envían a Telegram para evitar ráfagas de mensajes repetitivos.
    report = diagnostico or {}
    logging.info(
        "INFORME_ANALISIS_COMPLETO | par=%s | resultado=%s | vela=%s | diagnostico=%s",
        pair, (resultado[0].upper() if resultado else "SIN_ENTRADA"),
        candle_time(last), json.dumps(report, ensure_ascii=False, default=str, separators=(",", ":"))
    )
    logging.info("%s: informe M1 conservado en Railway logs; Telegram reservado para eventos.", pair)



def risk_guard():
    """Verifica que PostgreSQL responda; no pausa por pérdidas consecutivas.

    No aplica límite diario de P&L ni cooldown por pérdidas. Si no se puede
    verificar PostgreSQL, falla de forma segura y no envía una orden.
    """
    if not DATABASE_URL or psycopg2 is None:
        return False, "No se puede verificar el estado operativo: PostgreSQL no está disponible."
    conn = None
    try:
        conn = psycopg2.connect(DATABASE_URL, connect_timeout=5,
                                sslmode=os.getenv("PGSSLMODE", "require"))
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
            cur.fetchone()
        return True, "PostgreSQL disponible; sin pausa por pérdidas consecutivas ni límite diario de P&L."
    except Exception as exc:
        logging.exception("No se pudo verificar PostgreSQL; orden bloqueada.")
        return False, f"Error verificando PostgreSQL: {str(exc)[:180]}"
    finally:
        if conn is not None:
            try: conn.close()
            except Exception: pass


# Las muestras anteriores mezclaban señales válidas con candidatas bloqueadas.
# Solo se usarán observaciones creadas desde este corte limpio; PRACTICE sigue siendo obligatorio.
SHADOW_EXECUTION_CLEAN_FROM = "2026-12-28 16:00:00+00"
SHADOW_EXECUTION_WINDOW = 20
SHADOW_EXECUTION_MIN_SAMPLES = 20
SHADOW_EXECUTION_MIN_WIN_RATE = 65.0


def record_shadow_candidates(pair, candle_from, entry_price, diagnostics):
    """Simula candidatas detectadas aunque no hayan superado el filtro de entrada.
    Estas muestras nunca son órdenes; se liquidan con la siguiente vela M1.
    """
    if db_conn is None or getattr(db_conn, "closed", 1) or candle_from is None:
        return 0
    candidates = diagnostics.get("candidates") or []
    inserted = 0
    try:
        with db_conn.cursor() as cur:
            for candidate in candidates:
                direction = str(candidate.get("direction", "")).lower()
                if direction not in ("call", "put"):
                    continue
                score = float(candidate.get("score", 0.0) or 0.0)
                body_pct = float(diagnostics.get("last_force_pct", 0.0) or 0.0)
                cur.execute(
                    """
                    INSERT INTO learning_shadow
                        (pair, candle_from, direction, force, entry_price,
                         status, candle_body_pct)
                    SELECT %s, %s, %s, %s, %s, 'pending', %s
                    WHERE NOT EXISTS (
                        SELECT 1 FROM learning_shadow
                        WHERE pair = %s AND candle_from = %s AND direction = %s
                    )
                    """,
                    (str(pair), int(candle_from), direction, score,
                     float(entry_price), body_pct, str(pair), int(candle_from), direction),
                )
                inserted += max(cur.rowcount, 0)
        db_conn.commit()
        if inserted:
            logging.info(
                "SHADOW_CANDIDATES_RECORDED | par=%s | muestras_nuevas=%s | candidatas=%s",
                pair, inserted, len(candidates)
            )
        return inserted
    except Exception:
        try:
            db_conn.rollback()
        except Exception:
            pass
        logging.exception("No se pudieron registrar candidatas sombra de %s.", pair)
        return 0


def shadow_execution_decision(pair, direction):
    """Autoriza una señal real solo con resultados sombra limpios y suficientes."""
    blocked = {
        "authorized": False, "samples": 0, "wins": 0, "losses": 0,
        "win_rate": 0.0, "reason": "No se pudo validar el historial sombra.",
    }
    if db_conn is None or getattr(db_conn, "closed", 1):
        return blocked
    try:
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT outcome
                FROM learning_shadow
                WHERE pair = %s
                  AND LOWER(direction) = LOWER(%s)
                  AND status = 'resolved'
                  AND outcome IN ('win', 'loss')
                  AND created_at >= %s::timestamptz
                ORDER BY resolved_at DESC NULLS LAST, id DESC
                LIMIT %s
                """,
                (str(pair), str(direction).lower(),
                 SHADOW_EXECUTION_CLEAN_FROM, SHADOW_EXECUTION_WINDOW),
            )
            outcomes = [str(row[0]).lower() for row in cur.fetchall()]
        wins = sum(x == "win" for x in outcomes)
        losses = sum(x == "loss" for x in outcomes)
        samples = wins + losses
        rate = round(100.0 * wins / samples, 2) if samples else 0.0
        authorized = samples >= SHADOW_EXECUTION_MIN_SAMPLES and rate >= SHADOW_EXECUTION_MIN_WIN_RATE
        reason = (
            f"AUTORIZADA: {wins}/{samples} ganadas ({rate:.2f}%)."
            if authorized else
            f"En observación: {samples}/{SHADOW_EXECUTION_MIN_SAMPLES} muestras; "
            f"acierto {rate:.2f}%/{SHADOW_EXECUTION_MIN_WIN_RATE:.1f}% requerido."
        )
        return {
            "authorized": authorized, "samples": samples, "wins": wins,
            "losses": losses, "win_rate": rate, "reason": reason,
        }
    except Exception:
        try:
            db_conn.rollback()
        except Exception:
            pass
        logging.exception("No se pudo consultar aprendizaje sombra limpio: %s %s.", pair, direction)
        return blocked


def ejecutar(par, direccion, signal_direction, fuerza, tipo):
    if not TRADING_ENABLED:
        logging.info("MODO OBSERVACION: senal %s %s descartada para ejecucion; TRADING_ENABLED=false.", par, direccion.upper())
        tg(f"🧪 SEÑAL EN OBSERVACIÓN | {par} | {direccion.upper()}\\nNo se envió ninguna orden. El aprendizaje sombra continúa.")
        return False

    risk_ok, risk_reason = risk_guard()
    if not risk_ok:
        logging.warning("FRENO DE RIESGO | %s | %s", par, risk_reason)
        tg(f"🛑 ORDEN BLOQUEADA POR PROTECCIÓN DE RIESGO\\nPar: {par}\\nDirección analizada: {direccion.upper()}\\nMotivo: {risk_reason}")
        return False

    # Durable write-ahead intent: if PostgreSQL cannot persist this row, do not
    # send the broker order. This closes the pre-buy / post-buy crash gap.
    intent_token = create_trade_intent(
        par, signal_direction, direccion, fuerza, tipo
    )
    if intent_token is None:
        tg(
            "🛑 ORDEN NO ENVIADA: NO SE PUDO REGISTRAR LA INTENCIÓN EN POSTGRESQL\\n"
            f"Par: {par}\\nDirección: {direccion.upper()}\\n"
            "No se contactó IQ Option para evitar una operación sin trazabilidad."
        )
        return False

    try:
        estado, id_op = iq.buy(BASE_AMOUNT, par, direccion, EXPIRATION)
    except Exception as exc:
        logging.exception("Error enviando orden a IQ Option; aceptación ambigua.")
        finalized = finalize_trade_intent(
            intent_token, None, False, reject_reason=f"Exception: {exc}"
        )
        tg(
            "🚨 RESULTADO DE ENVÍO INCIERTO\\n"
            f"Par: {par}\\nDirección: {direccion.upper()}\\n"
            f"Token de conciliación: {intent_token}\\n"
            "No se reintentó la compra. Revisar historial del broker."
            + ("" if finalized else "\\nAdemás, falló la actualización del estado en PostgreSQL.")
        )
        return False

    if estado:
        logging.info(
            "OPERACIÓN ACEPTADA | %s | %s | ID=%s",
            direccion.upper(), par, id_op
        )
        trade_saved = finalize_trade_intent(
            intent_token, id_op, True
        )
        if trade_saved:
            save_trade_features(db_conn, id_op, par, direccion, LAST_AI_CANDLE, LAST_AI_FEATURES)
        else:
            # The durable pre-order intent remains in PostgreSQL for reconciliation.
            tg(
                "🚨 ALERTA CRÍTICA: ORDEN ACEPTADA; INTENCIÓN SIN CONCILIAR\\n"
                f"Par: {par}\\nID IQ Option: {id_op}\\n"
                f"Token: {intent_token}\\n"
                "No se reintentó la compra. Revisar historial del broker."
            )
        tg(
            "✅ ENTRADA EJECUTADA\\n"
            f"Par: {par}\\n"
            f"Dirección ejecutada: {direccion.upper()}\\n"
            f"Señal original: {signal_direction.upper()}\\n"
            f"Importe: {BASE_AMOUNT}\\n"
            f"Expiración: {EXPIRATION} minuto\\n"
            f"Índice del análisis: {float(fuerza):.0f}/100\\n"
            f"Estrategia: {tipo}\\n"
            f"ID: {id_op}"
        )
        return True
    else:
        logging.error("Orden rechazada | %s | %s", direccion.upper(), par)
        rejection_reason = str(id_op) if id_op is not None else "IQ Option no devolvió un ID de orden."
        finalized = finalize_trade_intent(
            intent_token, None, False, reject_reason=rejection_reason
        )
        if not finalized:
            tg(
                "🚨 ALERTA: ORDEN RECHAZADA, PERO NO SE PUDO ACTUALIZAR EL REGISTRO\\n"
                f"Token: {intent_token}"
            )
        tg(
            f"⛔ ORDEN RECHAZADA\\nPar: {par}\\n"
            f"Dirección solicitada: {direccion.upper()}\\n"
            f"Índice del análisis: {float(fuerza):.0f}/100\\n"
            f"Motivo devuelto: {rejection_reason[:250]}"
        )
        return False


def run():
    """Analiza OTC M1 con reloj local sincronizado y tareas auxiliares aisladas."""
    global SEÑAL, ULTIMA_VELA, ULTIMA_VELA_ANALIZADA, PAIR_ROTATION_INDEX

    start_telegram()
    connect()
    init_database()
    if REDIS_URL:
        redis_connect()

    threading.Thread(target=heartbeat_worker, name="heartbeat", daemon=True).start()
    logging.info(
        "Bot listo | OTC TURBO | análisis de TODOS los pares M1 abiertos y reconocidos | "
        "límite de análisis=%s, máximo %s orden(es) por minuto | motor adaptativo OHLC M1 + EMA100 obligatoria + M5/M15 sintéticos + zonas/retroceso/ruptura | PRACTICE | trading_habilitado=%s | expiración %s minuto(s) | evolución=%s (propuestas inactivas hasta aprobación).",
        "todos" if MAX_PARES == 0 else MAX_PARES, MAX_TRADES_PER_MINUTE, TRADING_ENABLED, EXPIRATION, EVOLUTION_ENABLED
    )
    tg("🤖 BOT IQ OPTION M1 INICIADO\nCuenta: PRACTICE\nMercado: OTC TURBO\n"
       "Pares permitidos: XAUUSD-OTC, EURGBP-OTC, USDCHF-OTC, AUDCAD-OTC, GOOGLE/MSFT-OTC, USDZAR-OTC y USDSGD-OTC\n"
       "Memoria: cada vela cerrada y su secuencia siguiente. Aprendizaje/evolución: solo observación.\n"
       f"Trading habilitado: {TRADING_ENABLED}.\n"
       f"Expiración: {EXPIRATION} minuto(s).")

    while True:
        try:
            global LAST_EVOLUTION_CHECK
            if EVOLUTION_ENABLED and db_conn is not None and time.time() - LAST_EVOLUTION_CHECK >= EVOLUTION_INTERVAL:
                LAST_EVOLUTION_CHECK = time.time()
                report = run_evolution(db_conn, min_samples=EVOLUTION_MIN_SAMPLES)
                logging.info("EVOLUCIÓN | %s", report)
                # La versión instalada de evolution.py crea propuestas inactivas.
                # Informamos al usuario, pero no activamos parámetros sin revisión.
                if report.get("status") == "PROPOSAL_ONLY":
                    tg(
                        "🧬 PROPUESTA DE EVOLUCIÓN GUARDADA\n"
                        "No modifica la estrategia activa hasta aprobar la versión en PostgreSQL.\n"
                        f"Versión: {report.get('version', 'N/D')}\n"
                        f"Cambios: {report.get('changes', {})}"
                    )
            # No se consulta get_server_timestamp aquí: algunos forks de iqoptionapi
            # pueden dejar esa llamada esperando y congelar el bucle principal.
            # Railway mantiene el reloj del contenedor sincronizado por UTC.
            local_epoch = time.time()
            current_minute = int(local_epoch // 60)
            seconds = int(local_epoch % 60)
            schedule_daily_stats_check()

            if REDIS_URL and redis_client is None:
                logging.info("DIAGNÓSTICO | intentando reconectar Redis sin detener M1.")
                redis_connect()

            if seconds >= ANALYSIS_START and current_minute != ULTIMA_VELA_ANALIZADA:
                logging.info(
                    "INICIO CICLO M1 | minuto_epoch=%s | segundo=%s | fuente_reloj=UTC_RAILWAY",
                    current_minute, seconds
                )
                ULTIMA_VELA_ANALIZADA = current_minute
                schedule_settlement_check()

                logging.info("ETAPA 1/4 | consultando catálogo OTC TURBO.")
                pairs = get_all_available_pairs()
                logging.info("ETAPA 1/4 COMPLETADA | pares_confirmados=%s", len(pairs))
                if not pairs:
                    logging.warning(
                        "CICLO M1 SIN PARES | no se confirmó ningún OTC compatible; "
                        "se reintentará en el siguiente minuto."
                    )
                    time.sleep(0.25)
                    continue

                offset = PAIR_ROTATION_INDEX % len(pairs)
                ordered_pairs = pairs[offset:] + pairs[:offset]
                PAIR_ROTATION_INDEX = (offset + 1) % len(pairs)
                ordered_pairs = ordered_pairs[:MAX_PARES] if MAX_PARES > 0 else ordered_pairs
                trades_this_minute = 0
                analyzed = 0
                signals = 0
                rejection_counts = {
                    "sin_candidata": 0, "guardia": 0, "umbral_score": 0,
                    "conflicto": 0, "otro_filtro": 0, "activo_no_abierto": 0,
                    "liquidacion_pendiente": 0, "par_no_autorizado": 0,
                    "senal_duplicada": 0, "senal_vencida": 0,
                }
                logging.info(
                    "ETAPA 2/4 | iniciando lectura M1 | pares=%s | primer_par=%s",
                    len(ordered_pairs), ordered_pairs[0]
                )

                for index, pair in enumerate(ordered_pairs, start=1):
                    now = int(time.time())
                    if now // 60 != current_minute:
                        logging.info(
                            "CICLO M1 | se alcanzó el siguiente minuto después de %s/%s pares.",
                            index - 1, len(ordered_pairs)
                        )
                        break

                    logging.info("LECTURA M1 | par=%s | progreso=%s/%s", pair, index, len(ordered_pairs))
                    try:
                        df = get_df(pair, now)
                        if df is None or len(df) < 50:
                            received = 0 if df is None else len(df)
                            reason = f"Se requieren 50 velas M1 cerradas para contexto multiescala; recibidas: {received}."
                            logging.warning("%s: %s", pair, reason)
                            send_pair_analysis(pair, df, None, {"reasons": [reason], "received_candles": received, "required_candles": 50})
                            continue

                        save_candles(pair, df)
                        analyzed += 1
                        ai_features = extract_features(df)
                        evo_cfg = active_config(db_conn) if EVOLUTION_ENABLED and db_conn is not None else {}
                        # One canonical snapshot prevents signal/report/learning drift.
                        diag = analyze_market(df, config=evo_cfg) or {}
                        diag = apply_entry_learning(db_conn, pair, diag, config=evo_cfg) if db_conn is not None else diag
                        market_report = diag.get("market_report") or {}
                        logging.info(
                            "MARKET_STRUCTURE_M1 | par=%s | close=%s | ema100=%s | cruce_ema100=%s | "
                            "soporte=%s | resistencia=%s | posicion_20=%s | tendencia_20=%s | "
                            "tendencia_50=%s | m5=%s | m15=%s | recorrido=%s | candidatas=%s",
                            pair, df.iloc[-1].get("close"),
                            market_report.get("ema_100"), market_report.get("ema_100_cross_direction"),
                            diag.get("support_level"), diag.get("resistance_level"),
                            market_report.get("range_position_20"),
                            diag.get("context_20_direction"), diag.get("context_50_direction"),
                            (market_report.get("m5_synthetic") or {}).get("direction"),
                            (market_report.get("m15_synthetic") or {}).get("direction"),
                            diag.get("available_room_ranges"),
                            [
                                {
                                    "logic": item.get("logic"),
                                    "direction": item.get("direction"),
                                    "score": item.get("score"),
                                    "blocked": item.get("blocked_by_guard", False),
                                    "reason": item.get("guard_reason", ""),
                                }
                                for item in (diag.get("candidates") or [])[:6]
                            ],
                        )
                        signal = diag.get("signal")

                        try:
                            resolve_shadow_signals(db_conn, pair, df)
                        except Exception:
                            logging.exception("No se pudo resolver aprendizaje sombra de %s.", pair)

                        candle_from = candle_epoch(df.iloc[-1])
                        # Registrar también las candidatas que el nuevo guard deja
                        # en observación. Así se podrá medir qué habría ocurrido
                        # sin convertirlas en órdenes ni contaminar el P&L real.
                        candidate_directions = feature_directions(signal, diag)
                        try:
                            for candidate_direction in candidate_directions:
                                record_features(
                                    db_conn, pair, candle_from, candidate_direction, diag
                                )
                        except Exception:
                            logging.exception("No se pudieron registrar features por dirección de %s.", pair)

                        if not signal:
                            # Evaluar en sombra todas las candidatas estructurales, incluso
                            # las que el filtro de entrada dejó en observación. Nunca se envían.
                            try:
                                record_shadow_candidates(
                                    pair, candle_from, float(df.iloc[-1]["close"]), diag
                                )
                            except Exception:
                                logging.exception("Error registrando candidatas sombra de %s.", pair)
                            rejection_counts["sin_candidata"] += 1
                            reason_text = " | ".join(str(x) for x in (diag.get("reasons") or []))
                            if diag.get("continuation_guard"):
                                rejection_counts["guardia"] += 1
                            elif "mínimo" in reason_text.lower() or "inferior" in reason_text.lower():
                                rejection_counts["umbral_score"] += 1
                            elif "conflicto" in reason_text.lower():
                                rejection_counts["conflicto"] += 1
                            else:
                                rejection_counts["otro_filtro"] += 1
                            if diag.get("continuation_guard"):
                                logging.info(
                                    "CONTINUATION_GUARD | par=%s | dirección=%s | lógica=%s | motivo=%s",
                                    pair, diag.get("candidate_direction"),
                                    diag.get("candidate_logic"),
                                    diag.get("continuation_guard_reason")
                                )
                                # Las candidatas bloqueadas se conservan en features,
                                # pero no contaminan learning_shadow, que autoriza entradas.
                            send_pair_analysis(pair, df, None, diag)
                            logging.info("ANÁLISIS COMPLETADO | %s | sin señal", pair)
                            continue

                        direction, force, strategy_name = signal
                        force = float(force)
                        entry_context = diag.get("entry_context") or {}
                        logging.info(
                            "ENTRY_CONTEXT_SNAPSHOT | %s",
                            json.dumps({
                                "pair": pair,
                                "candle_from": candle_from,
                                "direction": direction,
                                "strategy": strategy_name,
                                "score": round(force, 2),
                                "context": entry_context,
                            }, ensure_ascii=False, separators=(",", ":"), default=str)
                        )
                        ai_prediction = predict_shadow(db_conn, ai_features) if ai_features else {"status":"no_prediction"}
                        if ai_prediction.get("status") == "shadow_only":
                            logging.info("IA SOMBRA | par=%s | score_win=%s%% | muestras=%s | no autoriza operaciones",
                                         pair, ai_prediction.get("win_score_pct"), ai_prediction.get("samples"))
                        global LAST_AI_FEATURES, LAST_AI_CANDLE
                        # Persistir la lógica y fuerza exactas de la entrada junto
                        # con las features numéricas, para evaluar resultados por patrón.
                        LAST_AI_FEATURES = dict(ai_features or {})
                        LAST_AI_FEATURES["strategy_logic"] = str(
                            (entry_context.get("logic") or strategy_name).split(" | ")[-1]
                        )
                        try:
                            LAST_AI_FEATURES["entry_body_ratio_pct"] = float(
                                entry_context.get("body_ratio_pct")
                            )
                        except (TypeError, ValueError, OverflowError):
                            LAST_AI_FEATURES.pop("entry_body_ratio_pct", None)
                        signals += 1
                        LAST_AI_CANDLE = candle_from
                        entry_price = float(df.iloc[-1]["close"])
                        try:
                            record_shadow_signal(
                                db_conn, pair, candle_from, direction, force, entry_price, diag
                            )
                        except Exception:
                            logging.exception("No se pudo registrar aprendizaje sombra de %s.", pair)

                        send_pair_analysis(pair, df, signal, diag)
                        logging.info(
                            "ANÁLISIS COMPLETADO | %s | señal=%s | índice=%.1f/100",
                            pair, direction.upper(), force
                        )
                        key = (pair, candle_from, direction.lower(), strategy_name)
                        if key in PROCESSED_SIGNAL_KEYS:
                            logging.info("Señal repetida omitida: %s", key)
                            continue
                        save_signal(pair, df, direction, force, strategy_name)

                        if trades_this_minute >= MAX_TRADES_PER_MINUTE:
                            logging.info("Señal %s detectada; límite de órdenes alcanzado.", pair)
                            continue

                        if int(time.time()) // 60 != current_minute:
                            rejection_counts["senal_vencida"] += 1
                            logging.info("Señal vencida antes de validar compra: %s", key)
                            break
                        opened_now = get_open_turbo_assets(current_minute)
                        if opened_now is None or pair not in opened_now:
                            rejection_counts["activo_no_abierto"] += 1
                            logging.info("%s: señal detectada, pero no se confirmó abierto TURBO.", pair)
                            continue

                        # Las señales sombra se mantienen separadas; la autorización evolutiva
                        # usa únicamente operaciones reales liquidadas por IQ Option.

                        # Solo bloquea liquidaciones recientes (ventana configurable de 5 min).
                        # Las 128 órdenes antiguas permanecen intactas y no bloquean para siempre.
                        pending_count = count_pending_trades()
                        if pending_count is None or pending_count > 0:
                            rejection_counts["liquidacion_pendiente"] += 1
                            logging.warning(
                                "ORDEN BLOQUEADA POR LIQUIDACIONES RECIENTES O ERROR DB | pendientes_recientes=%s | par=%s",
                                pending_count, pair
                            )
                            continue

                        # Lista cerrada de activos autorizados. Cada par conserva sus estadísticas
                        # independientes en PostgreSQL.
                        if pair not in set(PARES_PREFERIDOS):
                            rejection_counts["par_no_autorizado"] += 1
                            logging.warning("PAIR_PROFILE_BLOCK | par_no_autorizado=%s", pair)
                            continue

                        # Aprendizaje sombra: autoriza solo tras 20 resultados limpios
                        # del mismo par/dirección y al menos 65% de acierto.
                        shadow_decision = shadow_execution_decision(pair, direction)
                        logging.info(
                            "SHADOW_EXECUTION_GATE | par=%s | dirección=%s | autorizado=%s | "
                            "muestras=%s | wins=%s | losses=%s | acierto=%.2f | motivo=%s",
                            pair, direction.upper(), shadow_decision["authorized"],
                            shadow_decision["samples"], shadow_decision["wins"],
                            shadow_decision["losses"], shadow_decision["win_rate"],
                            shadow_decision["reason"]
                        )
                        if not shadow_decision["authorized"]:
                            rejection_counts["aprendizaje_sombra"] = rejection_counts.get("aprendizaje_sombra", 0) + 1
                            continue

                        if not claim_signal_once(key):
                            rejection_counts["senal_duplicada"] += 1
                            logging.info("Señal duplicada o bloqueada por Redis: %s", key)
                            continue

                        SEÑAL = (pair, direction, force, strategy_name, df, key)
                        ULTIMA_VELA = current_minute
                        logging.info(
                            "ORDEN M1 | %s | %s | índice=%.1f/100 | %s",
                            pair, direction.upper(), force, strategy_name
                        )
                        if TRADING_ENABLED:
                            trades_this_minute += 1
                        accepted = ejecutar(pair, direction.lower(), direction, force, strategy_name)
                        SEÑAL = None
                        if not accepted and TRADING_ENABLED:
                            logging.warning("IQ Option rechazó o no confirmó la orden de %s.", pair)

                    except Exception:
                        logging.exception("Error analizando el par %s; se continúa con el siguiente.", pair)
                        continue

                logging.info(
                    "CICLO M1 FINALIZADO | analizados=%s | señales=%s | "
                    "intentos_orden=%s | universo=%s | rechazos=%s",
                    analyzed, signals, trades_this_minute, len(pairs), rejection_counts
                )
            else:
                # Mensaje de espera de baja frecuencia para diferenciar espera normal de bloqueo.
                global LAST_WAIT_LOG
                if time.monotonic() - LAST_WAIT_LOG >= 15:
                    logging.info(
                        "ESPERANDO SIGUIENTE VENTANA M1 | segundo_minuto=%s | "
                        "proximo_ciclo_en=%ss",
                        seconds, max(0, 60 - seconds)
                    )
                    LAST_WAIT_LOG = time.monotonic()
            time.sleep(0.2)

        except Exception:
            logging.exception("ERROR EN CICLO PRINCIPAL M1; se reintentará sin reiniciar el proceso.")
            time.sleep(2)
            try:
                if iq is None or not iq.check_connect():
                    logging.warning("IQ Option desconectado; intentando reconexión.")
                    connect()
            except Exception:
                logging.exception("No se pudo restablecer IQ Option; se reintentará.")
                time.sleep(5)


if __name__ == "__main__":
    if not EMAIL or not PASSWORD:
        logging.error("Faltan IQ_EMAIL o IQ_PASSWORD.")
        tg("❌ No se puede iniciar: faltan IQ_EMAIL o IQ_PASSWORD en Railway.")
    else:
        run()
