import time
import os
import logging
import math
import json
import sqlite3
import shutil
import queue
import threading
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from iqoptionapi.stable_api import IQ_Option
from iqoptionapi.ws.client import WebsocketClient
from iqoptionapi.ws.received.options import option as _handle_options_history
from iqoptionapi.ws.received.api_game_betinfo_result import api_game_betinfo_result as _handle_betinfo_result


# Fix upstream iqoptionapi dispatch: get_options_v2 sends a "get-options"
# request and receives an "options" message, but WebsocketClient.on_message
# does not dispatch that message to received.options.option in this fork.
# Install the handler before creating IQ_Option so every websocket instance
# can populate api.get_options_v2_data.
if not getattr(WebsocketClient, "_bot_options_history_patch", False):
    _original_ws_on_message = WebsocketClient.on_message

    def _ws_on_message_with_options_history(self, raw_message):
        _original_ws_on_message(self, raw_message)
        try:
            _history_message = json.loads(str(raw_message))
            if isinstance(_history_message, dict):
                _history_name = _history_message.get("name")
                if _history_name == "options":
                    _handle_options_history(self.api, _history_message)
                elif _history_name == "api_game_betinfo_result":
                    # Some iqoptionapi builds import this handler but omit its
                    # dispatch in WebsocketClient.on_message. Dispatch explicitly
                    # so the bounded settlement reader receives the broker reply.
                    _handle_betinfo_result(self.api, _history_message)
        except Exception:
            logging.exception("IQOPTION_OPTIONS_HISTORY_DISPATCH_ERROR")

    WebsocketClient.on_message = _ws_on_message_with_options_history
    WebsocketClient._bot_options_history_patch = True

# Keep the strategy module filename exactly as strategy.py in GitHub/Railway.
from strategy import get_reversal_analysis, analyze_selected_strategy, history_guard_decision, csi_entry_filter
from csi import calculate_csi_components
from local_learning import report_condition_learning, csi_history_policy
from learning import (init_learning, record_shadow_signal, resolve_shadow_signals, shadow_pair_stats, adaptive_trade_decision)
from evolution import init_evolution, active_config, record_features, run_evolution
from candle_memory import init_candle_memory, record_candle_sequence
from ai_model import (init_ai_model, extract_features, predict_shadow, save_trade_features, settle_ai_sample, train_from_settled)

# Redis is used for cross-restart signal deduplication. It is optional when REDIS_URL is absent.
try:
    import redis
except ImportError:
    redis = None

# PostgreSQL fue retirado de la ejecución del Worker. El ledger usa sqlite3,
# incluido en la biblioteca estándar de Python.
psycopg2 = None
execute_values = None

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

EMAIL = os.getenv("IQ_EMAIL")
PASSWORD = os.getenv("IQ_PASSWORD")
DATABASE_URL = None  # PostgreSQL eliminado: el Worker usa SQLite local.
LOCAL_DB_PATH = os.getenv("WORKER_STATE_DB") or os.path.join(os.getenv("RAILWAY_VOLUME_MOUNT_PATH", "/data"), "worker_state.sqlite3")
REDIS_URL = os.getenv("REDIS_URL")

TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
TELEGRAM_API = (
    f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    if TELEGRAM_TOKEN else None
)

# Importe fijo solicitado por el usuario: 35 USD por operación en PRACTICE.
# No existe progresión ni martingala; el importe se mantiene fijo.
BASE_AMOUNT = 35.0
ACTIVE_STRATEGY_FILE = os.path.join(os.path.dirname(LOCAL_DB_PATH), "active_strategy.json")
ACTIVE_STRATEGY = os.getenv("ACTIVE_STRATEGY", "REVERSIÓN").strip().upper()
try:
    with open(ACTIVE_STRATEGY_FILE, "r", encoding="utf-8") as _strategy_file:
        _saved_strategy = str(json.load(_strategy_file).get("strategy", "")).strip().upper()
    if _saved_strategy in {"CONTINUIDAD", "RUPTURA", "REVERSIÓN", "PULLBACK", "CONFLUENCIA"}:
        ACTIVE_STRATEGY = _saved_strategy
except (OSError, ValueError, TypeError, AttributeError):
    pass
if ACTIVE_STRATEGY not in {"CONTINUIDAD", "RUPTURA", "REVERSIÓN", "PULLBACK", "CONFLUENCIA"}:
    ACTIVE_STRATEGY = "REVERSIÓN"
MARKET_MODE = "OTC"  # Mercado configurable desde el panel; la cuenta permanece PRACTICE.
CONFIGURED_PAIRS = []  # Lista vacía significa todos los pares abiertos del mercado elegido.
# Umbral calibrado con el historial M2: score >=85 obtuvo 11W/8L y neto +$11.28.
# Se mantiene como filtro conservador de PRACTICE y se recalibrará con nuevas muestras.
MIN_EXECUTION_SCORE = 85.0

# Ejecución habilitada por defecto en PRACTICE; Railway puede detenerla con TRADING_ENABLED=false.
# La cuenta se fija explícitamente a PRACTICE en connect(); nunca se usa REAL.
TRADING_ENABLED = os.getenv("TRADING_ENABLED", "true").strip().lower() in {"1", "true", "yes", "on"}
WORKER_PAUSED = False  # Pausa operativa remota; no termina el proceso ni la conexión IQ.
# Los registros antiguos sin resultado se conservan, pero no bloquean indefinidamente
# nuevas entradas una vez superado el margen máximo de liquidación.
PENDING_BLOCK_SECONDS = max(180, int(os.getenv("PENDING_BLOCK_SECONDS", "300")))
_env_amount = os.getenv("BASE_AMOUNT")
if _env_amount is not None:
    try:
        if float(_env_amount) != BASE_AMOUNT:
            logging.warning("BASE_AMOUNT de Railway=%s; el código fija 35 USD por operación.", _env_amount)
    except (TypeError, ValueError):
        logging.warning("BASE_AMOUNT de Railway no es numérico; el código fija 35 USD por operación.")
EXPIRATION = 2
TIMEFRAME = 120
ENTRY_START = 0
# Ventana de ejecución temprana: la señal se calcula con velas M2 ya cerradas
# y la orden solo se permite durante los primeros 15 segundos de la nueva vela.
# No se espera una secuencia intravela adicional; se valida una sola lectura del
# precio vivo contra la apertura para evitar ejecutar con cotización desplazada.
ENTRY_END = 15
ANALYSIS_START = 0  # Preparar la señal al detectar la nueva vela M2.
ENTRY_DEADLINE = 15  # Límite absoluto de entrada temprana dentro de la vela M2.
# No se aplica pausa automática por pérdidas consecutivas ni temporizador de cooldown.

# Universo dinámico: hasta 30 pares OTC Forex abiertos en Binary/Turbo.
# Sin lista fija de nombres; se utilizan todos los disponibles hasta el máximo.
OTC_REQUIRED_PAIRS = 30
PARES_PREFERIDOS = []  # Compatibilidad; no interviene en la selección.
OTC_CURRENCY_CODES = {
    "USD", "EUR", "GBP", "JPY", "CHF", "AUD", "NZD", "CAD",
    "SGD", "HKD", "INR", "ZAR", "TRY", "BRL", "MXN", "PLN",
    "THB", "COP", "ARS", "BDT", "BOB", "CLP", "DOP", "IDR",
    "MYR", "NGN", "PHP", "SAR", "VND", "SEK", "NOK", "DKK",
    "CNY", "KRW", "TWD", "AED", "EGP", "PKR", "KES", "UAH",
    "ILS", "QAR", "KWD", "BHD", "OMR", "MAD", "PEN", "CRC",
    "UYU", "PYG", "ISK", "HUF", "CZK", "RON", "BGN", "RSD",
    "GEL", "KZT", "UZS", "LKR",
}
MAX_PARES = OTC_REQUIRED_PAIRS  # Once pares OTC solicitados; nunca activos normales.
MAX_TRADES_PER_PERIOD = 1  # Máximo de operaciones pendientes simultáneas.
MAX_OPERATIONS = 0  # 0 = sin límite total; el panel permite 1 a 1000.
OPERATIONS_EXECUTED = 0
PAIR_ROTATION_INDEX = 0  # Rotación round-robin para repartir primero los pares.
PARES = []  # Se actualiza con los activos abiertos detectados.

# Telegram runs in a separate thread so sending reports never blocks M2 analysis.
TG_QUEUE = queue.Queue(maxsize=500)
TG_MIN_INTERVAL = max(1.1, float(os.getenv("TG_MIN_INTERVAL", "1.2")))
TG_STOP = threading.Event()

iq = None
LAST_BROKER_ACK = None
LAST_MAINTENANCE_RESULT = None
SEÑAL = None
ULTIMA_VELA = None
ULTIMA_VELA_ANALIZADA = None
db_conn = None  # Compatibilidad con módulos antiguos; no se inicializa PostgreSQL.
local_conn = None
LOCAL_DB_LOCK = threading.RLock()
LOCAL_PENDING_UNTIL = 0.0
LAST_ORDER_AT = 0.0
BATCH_EXECUTION_ACTIVE = False
BATCH_EXECUTION_PERIOD = None
PROCESS_STARTED_AT = time.monotonic()
LAST_AI_FEATURES = {}
LAST_AI_CANDLE = None
PANEL_MARKET_STATE = {}
PANEL_MARKET_STATE_LOCK = threading.RLock()
PANEL_EXECUTION_REQUEST = None
PANEL_EXECUTION_LOCK = threading.Lock()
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
BETINFO_TIMEOUT_SECONDS = max(3.0, float(os.getenv("BETINFO_TIMEOUT_SECONDS", "7")))
MAX_SETTLEMENTS_PER_PASS = max(2, int(os.getenv("MAX_SETTLEMENTS_PER_PASS", "4")))
LAST_EVOLUTION_CHECK = 0.0
EVOLUTION_ENABLED = os.getenv("EVOLUTION_ENABLED", "true").lower() in {"1", "true", "yes", "on"}
EVOLUTION_INTERVAL = max(300, int(os.getenv("EVOLUTION_INTERVAL", "900")))
EVOLUTION_MIN_SAMPLES = max(30, int(os.getenv("EVOLUTION_MIN_SAMPLES", "40")))

# Consulta de catálogo con timeout: algunas versiones de iqoptionapi dejan
# get_all_init_v2() esperando indefinidamente. Un hilo daemon evita congelar
# el ciclo M2; solo se permite una consulta simultánea.
_INIT_V2_LOCK = threading.Lock()
_INIT_V2_READY = threading.Event()
_INIT_V2_BUSY = False
_INIT_V2_RESULT = None
_INIT_V2_ERROR = None
_INIT_V2_FETCHED_AT = 0.0
_INIT_V2_CACHE_SECONDS = 45.0
_INIT_V2_MAX_STALE_SECONDS = 120.0
_INIT_V2_TIMEOUT_SECONDS = 8.0
LAST_HEARTBEAT = 0.0
LAST_WAIT_LOG = 0.0
SETTLEMENT_THREAD_LOCK = threading.Lock()
SETTLEMENT_THREAD_RUNNING = False
BETINFO_REQUEST_LOCK = threading.Lock()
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
CANDLE_STALE_RECOVERY_SECONDS = 30.0
CANDLE_CALL_GENERATION = 0
IQ_RECONNECT_RUNNING = False

# Streaming M2: historial sembrado una vez y velas cerradas leídas desde el socket,
# para que el ciclo crítico no descargue diez historiales en serie.
CANDLE_STREAM_ENABLED = os.getenv("CANDLE_STREAM_ENABLED", "true").strip().lower() in {"1", "true", "yes", "on"}
CANDLE_STREAM_MAXDICT = 120
CANDLE_STREAM_LOCK = threading.RLock()
CANDLE_STREAM_HISTORY = {}
CANDLE_STREAM_ACTIVE = set()
CANDLE_STREAM_API_ID = None
CANDLE_STREAM_ATTEMPTED_API_ID = None
CANDLE_STREAM_MODE = False

# Observación intravela M2: muestrea el OHLC vivo desde el socket, sin enviar
# órdenes ni alterar la señal. El resumen de la vela cerrada se adjunta al
# diagnóstico del minuto siguiente para evaluación y aprendizaje en sombra.
INTRABAR_SAMPLE_INTERVAL = max(0.5, float(os.getenv("INTRABAR_SAMPLE_INTERVAL", "0.8")))
# 600 muestras permiten conservar la trayectoria completa de una vela M2
# incluso si el muestreo se aproxima a una lectura por segundo.
INTRABAR_LAST_POLL = 0.0
INTRABAR_CURRENT = {}
INTRABAR_COMPLETED = {}
INTRABAR_LOCK = threading.RLock()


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
                "iqbot:m5:signal:" + "|".join(map(str, signal_key)),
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
    """Compatibilidad: Telegram está deshabilitado permanentemente en este Worker."""
    logging.info("Telegram desactivado: no se inicia ningún hilo ni se envían mensajes.")
    return


def tg(message):
    """Descarta silenciosamente cualquier mensaje; no realiza llamadas a Telegram."""
    return False


def start_telegram():
    """No inicia servicios de Telegram."""
    logging.info("Telegram desactivado por configuración del Worker.")
    return


def db_connect():
    """PostgreSQL está deshabilitado; el Worker no realiza conexiones externas de base de datos."""
    return False


def db_execute(query, params=None, many=None):
    """Compatibilidad para módulos antiguos: las escrituras PostgreSQL se omiten."""
    return False


def init_database():
    """Inicializa el ledger SQLite persistente dentro del volumen de Railway."""
    global local_conn, TRADING_ENABLED, WORKER_PAUSED, MAX_OPERATIONS, OPERATIONS_EXECUTED
    try:
        os.makedirs(os.path.dirname(os.path.abspath(LOCAL_DB_PATH)), exist_ok=True)
        legacy_path = os.path.abspath("worker_state.sqlite3")
        target_path = os.path.abspath(LOCAL_DB_PATH)
        if legacy_path != target_path and os.path.isfile(legacy_path) and not os.path.exists(target_path):
            shutil.copy2(legacy_path, target_path)
            logging.info("LEDGER_MIGRATED_TO_VOLUME | origen=worker_state.sqlite3 | destino=%s", target_path)
        with LOCAL_DB_LOCK:
            local_conn = sqlite3.connect(LOCAL_DB_PATH, timeout=5, check_same_thread=False)
            local_conn.execute("PRAGMA journal_mode=WAL")
            local_conn.execute("PRAGMA synchronous=FULL")
            local_conn.execute("""
                CREATE TABLE IF NOT EXISTS worker_trades (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    order_id TEXT,
                    pair TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    signal_direction TEXT,
                    amount REAL NOT NULL,
                    expiry_seconds INTEGER NOT NULL,
                    score REAL,
                    strategy TEXT,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    expires_at REAL,
                    reject_reason TEXT
                )
            """)
            trade_columns = {row[1] for row in local_conn.execute("PRAGMA table_info(worker_trades)").fetchall()}
            for column, sql_type in (
                ("outcome", "TEXT"),
                ("result_profit", "REAL"),
                ("closed_at", "REAL"),
                ("entry_reference_price", "REAL"),
                ("actual_entry_price", "REAL"),
                ("settlement_price", "REAL"),
                ("entry_price_source", "TEXT"),
                ("settlement_price_source", "TEXT"),
                ("broker_price_fields", "TEXT"),
                ("features_json", "TEXT"),
            ):
                if column not in trade_columns:
                    local_conn.execute(f"ALTER TABLE worker_trades ADD COLUMN {column} {sql_type}")
            local_conn.execute("""
                CREATE TABLE IF NOT EXISTS worker_control (
                    id INTEGER PRIMARY KEY CHECK(id=1),
                    paused INTEGER NOT NULL,
                    trading_enabled INTEGER NOT NULL,
                    updated_at REAL NOT NULL
                )
            """)
            local_conn.execute(
                "INSERT OR IGNORE INTO worker_control(id,paused,trading_enabled,updated_at) VALUES (1,?,?,?)",
                (int(WORKER_PAUSED), int(TRADING_ENABLED), time.time()),
            )
            local_conn.execute("""
                CREATE TABLE IF NOT EXISTS worker_operation_limit (
                    id INTEGER PRIMARY KEY CHECK(id=1),
                    max_operations INTEGER NOT NULL DEFAULT 0,
                    operations_executed INTEGER NOT NULL DEFAULT 0,
                    updated_at REAL NOT NULL
                )
            """)
            local_conn.execute(
                "INSERT OR IGNORE INTO worker_operation_limit(id,max_operations,operations_executed,updated_at) VALUES (1,0,0,?)",
                (time.time(),),
            )
            control_row = local_conn.execute(
                "SELECT paused,trading_enabled FROM worker_control WHERE id=1"
            ).fetchone()
            limit_row = local_conn.execute(
                "SELECT max_operations,operations_executed FROM worker_operation_limit WHERE id=1"
            ).fetchone()
            if control_row:
                WORKER_PAUSED = bool(control_row[0])
                TRADING_ENABLED = bool(control_row[1])
                logging.warning("CONTROL_STATE_RESTORED | paused=%s | trading_enabled=%s", WORKER_PAUSED, TRADING_ENABLED)
            if limit_row:
                MAX_OPERATIONS = max(0, int(limit_row[0] or 0))
                # Reconcile the counter against broker-accepted rows in the persistent ledger.
                accepted_count = int(local_conn.execute(
                    "SELECT COUNT(*) FROM worker_trades WHERE status='accepted'"
                ).fetchone()[0] or 0)
                OPERATIONS_EXECUTED = accepted_count
                if OPERATIONS_EXECUTED != int(limit_row[1] or 0):
                    local_conn.execute(
                        "UPDATE worker_operation_limit SET operations_executed=?, updated_at=? WHERE id=1",
                        (OPERATIONS_EXECUTED, time.time())
                    )
                    local_conn.commit()
                    logging.warning("OPERATION_COUNTER_RECONCILED | persisted=%s | ledger_accepted=%s",
                                    int(limit_row[1] or 0), OPERATIONS_EXECUTED)
                logging.warning("OPERATION_LIMIT_RESTORED | limit=%s | executed=%s",
                                MAX_OPERATIONS or "UNLIMITED", OPERATIONS_EXECUTED)
            local_conn.execute("""
                CREATE TABLE IF NOT EXISTS worker_signals (
                    signal_key TEXT PRIMARY KEY,
                    pair TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    score REAL NOT NULL,
                    strategy TEXT,
                    created_at REAL NOT NULL
                )
            """)
            local_conn.execute("""
                CREATE TABLE IF NOT EXISTS m5_candle_observations (
                    pair TEXT NOT NULL,
                    candle_from INTEGER NOT NULL,
                    candle_to INTEGER,
                    candle_index INTEGER NOT NULL,
                    open REAL NOT NULL,
                    high REAL NOT NULL,
                    low REAL NOT NULL,
                    close REAL NOT NULL,
                    volume REAL,
                    candle_range REAL,
                    body REAL,
                    body_ratio REAL,
                    upper_ratio REAL,
                    lower_ratio REAL,
                    direction INTEGER,
                    saved_at REAL NOT NULL,
                    PRIMARY KEY (pair, candle_from)
                )
            """)
            local_conn.execute("""
                CREATE TABLE IF NOT EXISTS m5_analysis_runs (
                    pair TEXT NOT NULL,
                    candle_from INTEGER NOT NULL,
                    received_candles INTEGER NOT NULL,
                    intrabar_json TEXT,
                    analysis_json TEXT,
                    saved_at REAL NOT NULL,
                    PRIMARY KEY (pair, candle_from)
                )
            """)
            local_conn.execute("""
                CREATE TABLE IF NOT EXISTS m5_intrabar_candles (
                    pair TEXT NOT NULL,
                    candle_from INTEGER NOT NULL,
                    summary_json TEXT NOT NULL,
                    saved_at REAL NOT NULL,
                    PRIMARY KEY (pair, candle_from)
                )
            """)
            local_conn.execute("CREATE INDEX IF NOT EXISTS idx_m5_candles_pair_time ON m5_candle_observations(pair, candle_from)")
            local_conn.execute("CREATE INDEX IF NOT EXISTS idx_m5_analysis_time ON m5_analysis_runs(candle_from)")
            local_conn.execute("""
                CREATE TABLE IF NOT EXISTS condition_learning_reports (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    created_at REAL NOT NULL,
                    settled_samples INTEGER NOT NULL,
                    report_json TEXT NOT NULL
                )
            """)
            local_conn.commit()
        logging.info("LEDGER LOCAL ACTIVO | SQLite=%s | PostgreSQL deshabilitado | servicio=worker", LOCAL_DB_PATH)
        if REDIS_URL:
            logging.info("Redis configurado para deduplicación distribuida; no se usa como base de datos.")
        return True
    except Exception:
        logging.exception("No se pudo inicializar el ledger SQLite del Worker; las órdenes permanecerán bloqueadas.")
        local_conn = None
        return False



def persist_worker_control_state():
    """Persist remote pause/trading flags so a Worker restart cannot re-enable orders."""
    if local_conn is None:
        logging.error("CONTROL_STATE_PERSIST_FAILED | ledger_sqlite=no_disponible")
        return False
    try:
        with LOCAL_DB_LOCK:
            local_conn.execute(
                """INSERT INTO worker_control(id,paused,trading_enabled,updated_at)
                   VALUES (1,?,?,?)
                   ON CONFLICT(id) DO UPDATE SET
                   paused=excluded.paused,
                   trading_enabled=excluded.trading_enabled,
                   updated_at=excluded.updated_at""",
                (int(WORKER_PAUSED), int(TRADING_ENABLED), time.time()),
            )
            local_conn.commit()
        return True
    except Exception:
        logging.exception("CONTROL_STATE_PERSIST_FAILED")
        return False


def save_m5_telemetry(pair, candle_from, diagnostic):
    """Persist every received M2 candle and its strategy/intrabar context."""
    if local_conn is None or not isinstance(diagnostic, dict):
        return False
    now = time.time()
    candles = diagnostic.get("candle_observations") or []
    intrabar = diagnostic.get("intrabar_observation") or {}
    analysis = {
        "strategy_mode": diagnostic.get("strategy_mode", "CONTINUIDAD_TENDENCIA"),
        "trend_direction": diagnostic.get("trend_direction"),
        "trend_confirmed": diagnostic.get("trend_confirmed", False),
        "continuity_confirmed": diagnostic.get("continuity_confirmed", False),
        "candidate_direction": diagnostic.get("candidate_direction"),
        "score": diagnostic.get("score"),
        "continuity_score": diagnostic.get("continuity_score"),
        "aligned_candles": diagnostic.get("aligned_candles"),
        "context_candles": diagnostic.get("context_candles"),
        "trend_efficiency": diagnostic.get("trend_efficiency"),
        "last_force_pct": diagnostic.get("last_force_pct"),
        "entry_structure": diagnostic.get("entry_structure", {}),
        "reasons": diagnostic.get("reasons", []),
        "intrabar_observation": intrabar,
        "intrabar_metrics": diagnostic.get("intrabar_metrics", {}),
        "csi_metrics": diagnostic.get("csi_metrics", {}),
        "csi_guard_blocked": diagnostic.get("csi_guard_blocked", False),
    }
    try:
        with LOCAL_DB_LOCK:
            for item in candles:
                start = int(item.get("from") or 0)
                if start <= 0:
                    continue
                local_conn.execute(
                    """INSERT INTO m5_candle_observations
                    (pair,candle_from,candle_to,candle_index,open,high,low,close,volume,
                     candle_range,body,body_ratio,upper_ratio,lower_ratio,direction,saved_at)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                    ON CONFLICT(pair,candle_from) DO UPDATE SET
                    candle_to=excluded.candle_to,candle_index=excluded.candle_index,
                    open=excluded.open,high=excluded.high,low=excluded.low,close=excluded.close,
                    volume=excluded.volume,candle_range=excluded.candle_range,body=excluded.body,
                    body_ratio=excluded.body_ratio,upper_ratio=excluded.upper_ratio,
                    lower_ratio=excluded.lower_ratio,direction=excluded.direction,saved_at=excluded.saved_at""",
                    (pair,start,item.get("to") or None,int(item.get("index",0)),
                     float(item.get("open",0)),float(item.get("high",0)),float(item.get("low",0)),
                     float(item.get("close",0)),item.get("volume"),item.get("range"),item.get("body"),
                     item.get("body_ratio"),item.get("upper_ratio"),item.get("lower_ratio"),
                     item.get("direction"),now)
                )
            local_conn.execute(
                """INSERT INTO m5_analysis_runs
                (pair,candle_from,received_candles,intrabar_json,analysis_json,saved_at)
                VALUES (?,?,?,?,?,?)
                ON CONFLICT(pair,candle_from) DO UPDATE SET
                received_candles=excluded.received_candles,
                intrabar_json=excluded.intrabar_json,analysis_json=excluded.analysis_json,
                saved_at=excluded.saved_at""",
                (pair,int(candle_from or 0),len(candles),
                 json.dumps(intrabar,ensure_ascii=False,default=str),
                 json.dumps(analysis,ensure_ascii=False,default=str),now)
            )
            local_conn.commit()
        return True
    except Exception:
        logging.exception("M2_TELEMETRY_PERSISTENCE_ERROR | par=%s | vela=%s",pair,candle_from)
        return False


def save_m5_intrabar_telemetry(pair, candle_from, summary):
    """Persist the full intrabar path when a sampled M2 candle completes."""
    if local_conn is None or not isinstance(summary, dict):
        return False
    try:
        with LOCAL_DB_LOCK:
            local_conn.execute(
                """INSERT INTO m5_intrabar_candles(pair,candle_from,summary_json,saved_at)
                VALUES (?,?,?,?)
                ON CONFLICT(pair,candle_from) DO UPDATE SET
                summary_json=excluded.summary_json,saved_at=excluded.saved_at""",
                (pair,int(candle_from),json.dumps(summary,ensure_ascii=False,default=str),time.time())
            )
            local_conn.commit()
        return True
    except Exception:
        logging.exception("M2_INTRABAR_PERSISTENCE_ERROR | par=%s | vela=%s",pair,candle_from)
        return False


def _local_pending_count():
    memory_pending = 1 if time.monotonic() < LOCAL_PENDING_UNTIL else 0
    if local_conn is None:
        return memory_pending if memory_pending else None
    now = time.time()
    try:
        with LOCAL_DB_LOCK:
            row = local_conn.execute(
                "SELECT COUNT(*) FROM worker_trades WHERE status='accepted' AND expires_at > ?",
                (now,),
            ).fetchone()
        pending = max(memory_pending, int(row[0] or 0))
        logging.info(
            "ESTADO_OPERACIONES | pendientes=%s | espera_expiracion_restante=%ss",
            pending, max(0, int(LOCAL_PENDING_UNTIL - time.monotonic()))
        )
        return pending
    except Exception:
        logging.exception("No se pudo verificar la cola local de operaciones.")
        return memory_pending if memory_pending else None


def _local_last_order_at():
    memory_last = LAST_ORDER_AT or 0.0
    if local_conn is None:
        return memory_last if memory_last else None
    try:
        with LOCAL_DB_LOCK:
            row = local_conn.execute(
                "SELECT MAX(created_at) FROM worker_trades WHERE status='accepted'"
            ).fetchone()
        stored = float(row[0]) if row and row[0] is not None else 0.0
        return max(memory_last, stored)
    except Exception:
        logging.exception("No se pudo leer el último envío local.")
        return memory_last if memory_last else None

def local_adaptive_score_adjustment(pair, direction):
    """Ajusta suavemente la prioridad con resultados reales del ledger local.

    Usa una media bayesiana conservadora para no sobreajustar muestras pequeñas.
    Nunca bloquea una señal ni modifica risk_guard, importe o expiración.
    """
    if local_conn is None:
        return 0.0, 0, 0.0
    try:
        with LOCAL_DB_LOCK:
            rows = local_conn.execute(
                """SELECT outcome FROM worker_trades
                   WHERE status='accepted' AND outcome IN ('win', 'loss')
                     AND pair=? AND direction=?
                   ORDER BY closed_at DESC LIMIT 12""",
                (str(pair), str(direction).lower()),
            ).fetchall()
        outcomes = [str(row[0]).lower() for row in rows if row and row[0]]
        samples = len(outcomes)
        if samples < 3:
            return 0.0, samples, 0.0
        wins = sum(value == "win" for value in outcomes)
        # Prior equivalente a 4 operaciones con 55% de acierto.
        posterior_rate = (wins + 2.2) / (samples + 4.0)
        adjustment = max(-5.0, min(5.0, (posterior_rate - 0.55) * 35.0))
        return round(adjustment, 2), samples, round(posterior_rate * 100.0, 1)
    except Exception:
        logging.exception(
            "No se pudo calcular el ajuste adaptativo local | par=%s | dirección=%s",
            pair, direction
        )
        return 0.0, 0, 0.0



def _socket_option_record(store_name, order_id):
    """Return the broker event associated with one exact binary-option ID."""
    api = getattr(iq, "api", None)
    store = getattr(api, store_name, None)
    if not isinstance(store, dict):
        return None
    item = store.get(int(order_id))
    if item is None:
        item = store.get(str(order_id))
    if not isinstance(item, dict):
        return None
    message = item.get("msg")
    return message if isinstance(message, dict) else item


def _matching_betinfo_record(response, order_id):
    """Select only the betinfo object whose ID matches the requested order."""
    payload = response
    if isinstance(payload, (tuple, list)):
        if len(payload) < 2 or payload[0] is not True:
            return None
        payload = payload[1]
    if not isinstance(payload, dict):
        return None
    order_key = str(order_id)
    candidates = [payload]
    for key in ("result", "data", "msg"):
        value = payload.get(key)
        if isinstance(value, dict):
            candidates.append(value)
            nested = value.get("data")
            if isinstance(nested, dict):
                candidates.append(nested)
    for candidate in candidates:
        item = candidate.get(order_key)
        if item is None:
            item = candidate.get(int(order_id))
        if isinstance(item, dict):
            return item
        if str(candidate.get("id", "")) == order_key:
            return candidate
    return None


def _extract_named_broker_price(records, field_names):
    """Extract a finite positive price only from explicit broker price fields."""
    wanted = {name.lower() for name in field_names}
    visited = set()

    def walk(value, path="", depth=0):
        if depth > 5 or id(value) in visited:
            return None
        if isinstance(value, dict):
            visited.add(id(value))
            for key, item in value.items():
                if str(key).lower() in wanted:
                    try:
                        number = float(item)
                    except (TypeError, ValueError, OverflowError):
                        number = None
                    if number is not None and math.isfinite(number) and number > 0:
                        return number, (path + "." if path else "") + str(key)
            for key, item in value.items():
                if isinstance(item, (dict, list, tuple)):
                    found = walk(item, (path + "." if path else "") + str(key), depth + 1)
                    if found is not None:
                        return found
        elif isinstance(value, (list, tuple)):
            visited.add(id(value))
            for index, item in enumerate(value):
                if isinstance(item, (dict, list, tuple)):
                    found = walk(item, f"{path}[{index}]", depth + 1)
                    if found is not None:
                        return found
        return None

    for record in records:
        found = walk(record)
        if found is not None:
            return found
    return None


BROKER_ENTRY_PRICE_FIELDS = (
    "entry_price", "open_price", "open_rate", "price_open",
    "start_price", "strike_price", "underlying_open_price",
)
BROKER_SETTLEMENT_PRICE_FIELDS = (
    "settlement_price", "close_price", "close_rate", "price_close",
    "end_price", "expiration_price", "underlying_close_price", "final_price",
)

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


def save_trade(
    order_id, pair, signal_direction, execution_direction,
    force, strategy_name, accepted, reject_reason=None,
    entry_reference_price=None, features=None,
    actual_entry_price=None, entry_price_source=None
):
    """Registra intentos y órdenes aceptadas en SQLite local del Worker."""
    global LOCAL_PENDING_UNTIL, LAST_ORDER_AT, OPERATIONS_EXECUTED, MAX_OPERATIONS
    now = time.time()
    if accepted:
        # Fallback en memoria: protege incluso si SQLite falla después de aceptar IQ Option.
        LOCAL_PENDING_UNTIL = max(LOCAL_PENDING_UNTIL, time.monotonic() + EXPIRATION * 60)
        LAST_ORDER_AT = now
    if local_conn is None:
        logging.critical("LEDGER LOCAL AUSENTE | orden aceptada=%s | se conserva freno en memoria.", accepted)
        return False
    # La expiración real de IQ Option es de 60 s; no añadir 20 s extra,
    # porque el ciclo siguiente empieza justo después del vencimiento M2.
    expiry = now + EXPIRATION * 60 if accepted else now
    try:
        with LOCAL_DB_LOCK:
            local_conn.execute(
                """INSERT INTO worker_trades
                   (order_id, pair, direction, signal_direction, amount,
                    expiry_seconds, score, strategy, status, created_at,
                    expires_at, reject_reason, entry_reference_price, features_json,
                    actual_entry_price, entry_price_source)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (str(order_id) if order_id is not None else None, pair,
                 execution_direction, signal_direction, BASE_AMOUNT,
                 EXPIRATION * 60, float(force), strategy_name,
                 "accepted" if accepted else "rejected", now, expiry,
                 str(reject_reason)[:500] if reject_reason else None,
                 float(entry_reference_price) if entry_reference_price is not None else None,
                 json.dumps(features or {}, ensure_ascii=False, default=str, separators=(",", ":")),
                 float(actual_entry_price) if actual_entry_price is not None else None,
                 str(entry_price_source)[:120] if entry_price_source else None),
            )
            if accepted:
                local_conn.execute(
                    "UPDATE worker_operation_limit SET operations_executed=operations_executed+1, updated_at=? WHERE id=1",
                    (time.time(),),
                )
            local_conn.commit()
            if accepted:
                limit_row = local_conn.execute(
                    "SELECT max_operations,operations_executed FROM worker_operation_limit WHERE id=1"
                ).fetchone()
                if limit_row:
                    MAX_OPERATIONS = max(0, int(limit_row[0] or 0))
                    OPERATIONS_EXECUTED = max(0, int(limit_row[1] or 0))
                if MAX_OPERATIONS and OPERATIONS_EXECUTED >= MAX_OPERATIONS:
                    global WORKER_PAUSED, TRADING_ENABLED
                    WORKER_PAUSED = True
                    TRADING_ENABLED = False
                    persist_worker_control_state()
                    logging.warning("OPERATION_LIMIT_REACHED | executed=%s | limit=%s | bot_auto_stopped=true",
                                    OPERATIONS_EXECUTED, MAX_OPERATIONS)
                else:
                    logging.info("OPERATION_LIMIT_PROGRESS | executed=%s | limit=%s",
                                 OPERATIONS_EXECUTED, MAX_OPERATIONS or "UNLIMITED")
        return True
    except Exception:
        logging.exception("No se pudo guardar la operación en SQLite local.")
        return False

def clear_operation_history():
    """Clear only the Worker trade ledger and reset its total counter; never touches IQ Option history."""
    global MAX_OPERATIONS, OPERATIONS_EXECUTED, WORKER_PAUSED, TRADING_ENABLED
    if local_conn is None:
        return {"ok": False, "reason": "ledger_unavailable"}
    try:
        pending = _local_pending_count()
        if pending is None or pending > 0:
            return {"ok": False, "reason": "open_or_unverified_trades", "pending": pending}
        with LOCAL_DB_LOCK:
            local_conn.execute("DELETE FROM worker_trades")
            local_conn.execute(
                "UPDATE worker_operation_limit SET max_operations=0, operations_executed=0, updated_at=? WHERE id=1",
                (time.time(),)
            )
            local_conn.commit()
        MAX_OPERATIONS = 0
        OPERATIONS_EXECUTED = 0
        WORKER_PAUSED = True
        TRADING_ENABLED = False
        persist_worker_control_state()
        logging.warning("PANEL_HISTORY_CLEARED | worker_ledger_rows=0 | counter=0 | limit=UNLIMITED | trading=STOPPED")
        return {"ok": True, "cleared": True, "operations_executed": 0, "max_operations": 0}
    except Exception:
        logging.exception("PANEL_HISTORY_CLEAR_FAILED")
        return {"ok": False, "reason": "database_error"}


def get_operation_limit_state():
    global MAX_OPERATIONS, OPERATIONS_EXECUTED
    if local_conn is not None:
        try:
            with LOCAL_DB_LOCK:
                row = local_conn.execute(
                    "SELECT max_operations,operations_executed FROM worker_operation_limit WHERE id=1"
                ).fetchone()
            if row:
                MAX_OPERATIONS = max(0, int(row[0] or 0))
                OPERATIONS_EXECUTED = max(0, int(row[1] or 0))
        except Exception:
            logging.exception("OPERATION_LIMIT_READ_FAILED")
    return {"max_operations": MAX_OPERATIONS, "operations_executed": OPERATIONS_EXECUTED}


def set_operation_limit(max_operations, reset_count=True):
    global MAX_OPERATIONS, OPERATIONS_EXECUTED
    if local_conn is None:
        return False
    try:
        with LOCAL_DB_LOCK:
            local_conn.execute(
                """INSERT INTO worker_operation_limit(id,max_operations,operations_executed,updated_at)
                   VALUES (1,?,?,?)
                   ON CONFLICT(id) DO UPDATE SET
                   max_operations=excluded.max_operations,
                   operations_executed=CASE WHEN ? THEN 0 ELSE worker_operation_limit.operations_executed END,
                   updated_at=excluded.updated_at""",
                (int(max_operations), 0 if reset_count else OPERATIONS_EXECUTED,
                 time.time(), 1 if reset_count else 0),
            )
            local_conn.commit()
        MAX_OPERATIONS = int(max_operations)
        if reset_count:
            OPERATIONS_EXECUTED = 0
        logging.warning("OPERATION_LIMIT_CONFIGURED | limit=%s | executed=%s",
                        MAX_OPERATIONS or "UNLIMITED", OPERATIONS_EXECUTED)
        return True
    except Exception:
        logging.exception("OPERATION_LIMIT_CONFIG_FAILED")
        return False



def get_panel_learning_state():
    """Último informe descriptivo de aprendizaje basado en trades aceptados y liquidados."""
    if local_conn is None:
        return {"status": "unavailable", "settled_samples": 0, "eligible_conditions": 0,
                "best_observed_conditions": [], "warning": "Ledger local no disponible."}
    try:
        with LOCAL_DB_LOCK:
            row = local_conn.execute(
                "SELECT created_at, report_json FROM condition_learning_reports ORDER BY id DESC LIMIT 1"
            ).fetchone()
            count_row = local_conn.execute(
                """SELECT COUNT(*) FROM worker_trades
                   WHERE status='accepted' AND outcome IN ('win','loss')
                     AND result_profit IS NOT NULL AND features_json IS NOT NULL"""
            ).fetchone()
        samples = int(count_row[0] or 0) if count_row else 0
        if not row:
            return {"status": "collecting_samples", "settled_samples": samples,
                    "eligible_conditions": 0, "best_observed_conditions": [],
                    "warning": "La IA necesita operaciones aceptadas y liquidadas para encontrar patrones."}
        report = json.loads(row[1] or "{}")
        return {
            "status": str(report.get("status", "collecting_samples")),
            "settled_samples": samples,
            "eligible_conditions": int(report.get("eligible_conditions", 0) or 0),
            "minimum_samples_per_condition": int(report.get("minimum_samples_per_condition", 5) or 5),
            "best_observed_conditions": report.get("best_observed_conditions", [])[:12],
            "warning": str(report.get("warning", "Análisis descriptivo; no modifica la estrategia.")),
            "updated_at": float(row[0]) if row[0] is not None else None,
        }
    except Exception:
        logging.exception("PANEL_LEARNING_READ_FAILED | no se pudo leer el informe de IA")
        return {"status": "unavailable", "settled_samples": 0, "eligible_conditions": 0,
                "best_observed_conditions": [], "warning": "No se pudo leer el informe de aprendizaje."}


def get_recent_panel_trades(limit=50):
    """Compact ledger snapshot that fits the private heartbeat payload."""
    if local_conn is None:
        return []
    try:
        with LOCAL_DB_LOCK:
            rows = local_conn.execute(
                """SELECT id, order_id, pair, direction, amount, status,
                          created_at, outcome, result_profit
                   FROM worker_trades ORDER BY id DESC LIMIT ?""",
                (max(1, min(int(limit), 50)),)
            ).fetchall()
        keys = ("id", "order_id", "pair", "direction", "amount", "status",
                "created_at", "outcome", "result_profit")
        return [dict(zip(keys, row)) for row in rows]
    except Exception:
        logging.exception("PANEL_TRADES_READ_FAILED | no se pudo leer el ledger")
        return []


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
    """Cuenta operaciones aún dentro de su expiración usando el ledger del Worker."""
    pending = _local_pending_count()
    if pending is None:
        logging.error("ORDEN BLOQUEADA | ledger SQLite no verificable.")
    return pending


def _extract_betinfo_profit(response, order_id):
    """Extrae P&L neto de formatos conocidos de betinfo, solo si son terminales.

    Los forks de iqoptionapi han entregado tanto (success, payload) como el
    payload directamente. Se acepta únicamente el registro cuyo ID coincide;
    una respuesta vacía, parcial o con estado desconocido queda pendiente.
    """
    payload = response
    if isinstance(response, (tuple, list)):
        if len(response) < 2 or response[0] is not True:
            return None
        payload = response[1]
    if not isinstance(payload, dict):
        return None
    try:
        result = payload.get("result") or payload
        data = result.get("data") or result
        if not isinstance(data, dict):
            return None
        item = data.get(str(order_id)) or data.get(int(order_id))
        if item is None and str(data.get("id", "")) == str(order_id):
            item = data
        if not isinstance(item, dict):
            return None
        win_state = str(item.get("win", item.get("status", ""))).strip().lower()
        if win_state not in {"win", "loose", "lose", "loss", "equal", "draw"}:
            return None

        # El estado terminal del broker es la fuente principal. En algunos
        # forks, `profit` contiene el retorno/payout (incluye el depósito),
        # por lo que hacer profit-deposit sin respetar `win` puede convertir
        # una respuesta `loose` en una falsa ganancia.
        deposit_raw = item.get("deposit", item.get("amount", 0))
        try:
            deposit = abs(float(deposit_raw or 0))
        except (TypeError, ValueError, OverflowError):
            deposit = 0.0
        if not math.isfinite(deposit):
            return None

        if win_state in {"equal", "draw"}:
            return 0.0
        if win_state in {"loose", "lose", "loss"}:
            # Si el broker declara pérdida, nunca se usa el payout para
            # inferir una ganancia. La pérdida binaria es el depósito.
            if deposit > 0:
                return -deposit
            try:
                raw_profit = float(item.get("profit", 0) or 0)
            except (TypeError, ValueError, OverflowError):
                return None
            return -abs(raw_profit) if math.isfinite(raw_profit) and raw_profit != 0 else None

        try:
            profit = float(item["profit"])
        except (KeyError, TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(profit):
            return None
        # Para WIN, forks habituales entregan retorno total en `profit`;
        # si no hay depósito, se conserva el valor comunicado.
        net = profit - deposit if deposit > 0 else profit
        return net if math.isfinite(net) and net > 0 else None
    except (KeyError, TypeError, ValueError, OverflowError, AttributeError):
        return None


def _matching_closed_option_record(response, order_id):
    """Find a terminal closed-option record only when its broker ID matches exactly."""
    target = str(order_id)
    stack = [response]
    visited = set()
    terminal = {"win", "loose", "lose", "loss", "equal", "draw"}
    while stack:
        value = stack.pop()
        if id(value) in visited:
            continue
        if isinstance(value, dict):
            visited.add(id(value))
            raw_id = value.get("id")
            ids = []
            pending_ids = [raw_id]
            while pending_ids:
                item = pending_ids.pop()
                if isinstance(item, (list, tuple, set)):
                    pending_ids.extend(item)
                elif item is not None:
                    ids.append(str(item))
            state = str(value.get("win", value.get("status", ""))).strip().lower()
            if target in ids and state in terminal:
                return value
            stack.extend(item for item in value.values() if isinstance(item, (dict, list, tuple)))
        elif isinstance(value, (list, tuple)):
            visited.add(id(value))
            stack.extend(value)
    return None


def _extract_closed_option_profit(record):
    """Calculate net P&L from an exact terminal broker history record."""
    if not isinstance(record, dict):
        return None
    state = str(record.get("win", record.get("status", ""))).strip().lower()
    if state in {"equal", "draw"}:
        return 0.0
    try:
        amount = abs(float(record.get("amount", record.get("deposit", 0)) or 0))
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(amount) or amount <= 0:
        return None
    if state in {"loose", "lose", "loss"}:
        return -amount
    if state == "win":
        try:
            payout = float(record.get("win_amount"))
        except (TypeError, ValueError, OverflowError):
            return None
        net = payout - amount
        return net if math.isfinite(net) and net > 0 else None
    return None


def _get_closed_options_bounded(order_id, timeout=None):
    """Fallback query to the broker's closed binary/turbo history, with bounded wait."""
    timeout = float(timeout or BETINFO_TIMEOUT_SECONDS)
    api = getattr(iq, "api", None)
    request = getattr(api, "get_options_v2", None)
    if api is None or not callable(request) or not hasattr(api, "get_options_v2_data"):
        logging.error("CLOSED_OPTIONS_UNAVAILABLE | api.get_options_v2 no disponible")
        return None
    if not BETINFO_REQUEST_LOCK.acquire(timeout=min(0.25, timeout)):
        logging.warning("CLOSED_OPTIONS_BUSY | id=%s | consulta_anterior_activa", order_id)
        return None
    completed = threading.Event()
    result = {"value": None, "error": None}

    def request_worker():
        try:
            api.get_options_v2_data = None
            request(20, "binary,turbo")
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                payload = getattr(api, "get_options_v2_data", None)
                if payload is not None:
                    result["value"] = payload
                    break
                time.sleep(0.05)
            if result["value"] is None:
                logging.warning("CLOSED_OPTIONS_RESPONSE_TIMEOUT | id=%s | espera=%.1fs", order_id, timeout)
        except Exception as exc:
            result["error"] = exc
        finally:
            completed.set()
            BETINFO_REQUEST_LOCK.release()

    threading.Thread(target=request_worker, name=f"closed-options-{order_id}", daemon=True).start()
    if not completed.wait(timeout + 0.5):
        logging.warning("CLOSED_OPTIONS_TIMEOUT | id=%s | se conserva pendiente", order_id)
        return None
    if result["error"] is not None:
        logging.error("CLOSED_OPTIONS_ERROR | id=%s | tipo=%s", order_id, type(result["error"]).__name__)
        return None
    return result["value"]


def _get_betinfo_bounded(order_id, timeout=None):
    """Consulta betinfo con espera acotada sin bloquear el hilo M2.

    La llamada de bajo nivel puede bloquearse dentro de algunos forks. Se ejecuta
    en un hilo daemon y se serializa: si una petición queda colgada, no se lanzan
    peticiones concurrentes sobre el objeto game_betinfo compartido.
    """
    timeout = float(timeout or BETINFO_TIMEOUT_SECONDS)
    api = getattr(iq, "api", None)
    game_betinfo = getattr(api, "game_betinfo", None)
    request = getattr(api, "get_betinfo", None)
    if api is None or game_betinfo is None or not callable(request):
        logging.error("La versión instalada de iqoptionapi no expone api.game_betinfo/get_betinfo.")
        return None

    if not BETINFO_REQUEST_LOCK.acquire(timeout=min(0.25, timeout)):
        logging.warning("BETINFO_BUSY | id=%s | existe una consulta anterior sin terminar.", order_id)
        return None

    completed = threading.Event()
    result = {"value": None, "error": None}

    def request_worker():
        try:
            # La petición es asíncrona: get_betinfo() solo envía el mensaje.
            # IQ Option actualiza game_betinfo cuando llega la respuesta WebSocket.
            game_betinfo.isSuccessful = None
            if hasattr(game_betinfo, "dict"):
                game_betinfo.dict = None
            request(int(order_id))
            deadline = time.monotonic() + timeout
            state = None
            while time.monotonic() < deadline:
                state = getattr(game_betinfo, "isSuccessful", None)
                if state is not None:
                    payload = getattr(game_betinfo, "dict", None)
                    result["value"] = (state, payload)
                    break
                time.sleep(0.05)
            if state is None:
                logging.warning(
                    "BETINFO_RESPONSE_TIMEOUT | id=%s | espera=%.1fs | respuesta_websocket=no_recibida",
                    order_id, timeout
                )
        except Exception as exc:
            result["error"] = exc
        finally:
            completed.set()
            BETINFO_REQUEST_LOCK.release()

    threading.Thread(
        target=request_worker,
        name=f"betinfo-{order_id}",
        daemon=True,
    ).start()

    if not completed.wait(timeout):
        logging.warning(
            "BETINFO_TIMEOUT | id=%s | espera=%.1fs | petición aislada; se conserva pendiente.",
            order_id, timeout
        )
        return None
    if result["error"] is not None:
        logging.error("BETINFO_ERROR | id=%s | %s", order_id, result["error"])
        return None
    return result["value"]


def settle_pending_trades():
    """Liquida operaciones aceptadas usando exclusivamente el ledger SQLite local.

    El cursor rota el lote para que una orden antigua sin respuesta del broker
    no monopolice los cuatro espacios de consulta ni retrase las operaciones nuevas.
    """
    global LAST_RESULT_CHECK, LAST_SETTLEMENT_ROW_ID
    now = time.time()
    if now - LAST_RESULT_CHECK < RESULT_CHECK_INTERVAL:
        return
    LAST_RESULT_CHECK = now
    if iq is None:
        return
    if local_conn is None:
        logging.error("LIQUIDACION_BLOQUEADA | ledger SQLite no disponible.")
        return

    try:
        with LOCAL_DB_LOCK:
            select_sql = """SELECT id, order_id, pair, direction, amount, created_at,
                                   expires_at, entry_reference_price, score, strategy, features_json,
                                   actual_entry_price, entry_price_source
                            FROM worker_trades
                            WHERE status='accepted'
                              AND outcome IS NULL
                              AND order_id IS NOT NULL
                              AND expires_at <= ?
                              AND id > ?
                            ORDER BY id ASC
                            LIMIT ?"""
            pending = local_conn.execute(
                select_sql, (now - 5.0, int(LAST_SETTLEMENT_ROW_ID), MAX_SETTLEMENTS_PER_PASS)
            ).fetchall()
            # Al llegar al final, vuelve al inicio para reintentar pendientes antiguos.
            # Las nuevas filas siempre quedan por delante del cursor y no se atascan
            # detrás de un ID cuya consulta al broker no responde.
            if not pending and LAST_SETTLEMENT_ROW_ID:
                pending = local_conn.execute(
                    select_sql, (now - 5.0, 0, MAX_SETTLEMENTS_PER_PASS)
                ).fetchall()
            if pending:
                LAST_SETTLEMENT_ROW_ID = int(pending[-1][0])
        if not pending:
            return
        logging.info(
            "LIQUIDACION_LOCAL | pendientes_vencidas=%s | lote=%s | cursor_fila=%s",
            len(pending), len(pending), LAST_SETTLEMENT_ROW_ID
        )
    except Exception:
        logging.exception("No se pudieron leer operaciones vencidas del ledger SQLite.")
        return

    for trade in pending:
        row_id, order_id, pair, direction, amount, created_at, expires_at, entry_price, score, strategy_name, features_json, saved_entry_price, saved_entry_source = trade
        try:
            logging.info(
                "LIQUIDACION_INTENTO | fila=%s | id=%s | par=%s | dirección=%s",
                row_id, order_id, pair, str(direction).upper()
            )
            # Inicializar para evitar UnboundLocalError cuando betinfo no responde.
            profit = None
            raw_result = None
            response = None
            api = getattr(iq, "api", None)
            opened_record = _socket_option_record("socket_option_opened", order_id)
            closed_record = None
            betinfo_record = None
            socket_closed = getattr(api, "socket_option_closed", None)
            cached = None
            if isinstance(socket_closed, dict):
                cached = socket_closed.get(int(order_id))
            if isinstance(cached, dict) and isinstance(cached.get("msg"), dict):
                msg = cached["msg"]
                closed_record = msg
                state = str(msg.get("win", "")).strip().lower()
                try:
                    deposit = abs(float(msg.get("sum", amount) or amount))
                except (TypeError, ValueError, OverflowError):
                    deposit = float(amount or 0.0)
                if state in {"equal", "draw"}:
                    raw_result = (state, 0.0)
                elif state in {"loose", "lose", "loss"} and deposit > 0:
                    raw_result = (state, -deposit)
                elif state == "win":
                    try:
                        payout = float(msg["win_amount"])
                        raw_result = (state, payout - deposit)
                    except (KeyError, TypeError, ValueError, OverflowError):
                        raw_result = None

            if raw_result is not None:
                profit = _extract_iqoption_profit(raw_result)
            else:
                response = _get_betinfo_bounded(int(order_id))
                if response is not None:
                    profit = _extract_betinfo_profit(response, order_id)
                    betinfo_record = _matching_betinfo_record(response, order_id)

                # Fallback: historial de opciones cerradas si betinfo no responde
                # o no trae un resultado terminal interpretable.
                if profit is None:
                    history_response = _get_closed_options_bounded(int(order_id))
                    history_record = _matching_closed_option_record(history_response, order_id)
                    history_profit = _extract_closed_option_profit(history_record)
                    if history_profit is not None:
                        profit = history_profit
                        if closed_record is None:
                            closed_record = history_record
                        logging.info(
                            "LIQUIDACION_FALLBACK_HISTORIAL | id=%s | resultado_terminal_confirmado=true",
                            order_id
                        )
                    else:
                        logging.warning(
                            "LIQUIDACION_SIN_RESPUESTA_BROKER | id=%s | betinfo_sin_resultado_y_historial_sin_coincidencia | se_conserva_pendiente",
                            order_id
                        )
                        continue

            if closed_record is None:
                closed_record = _socket_option_record("socket_option_closed", order_id)
            if profit is None or not math.isfinite(float(profit)):
                logging.warning(
                    "LIQUIDACION_RESULTADO_NO_INTERPRETABLE | id=%s | se conserva pendiente",
                    order_id
                )
                continue

            profit = float(profit)
            outcome = "win" if profit > 0 else ("loss" if profit < 0 else "draw")
            closed_at = time.time()
            entry_found = _extract_named_broker_price(
                [opened_record, betinfo_record, closed_record],
                BROKER_ENTRY_PRICE_FIELDS,
            )
            settlement_found = _extract_named_broker_price(
                [closed_record, betinfo_record],
                BROKER_SETTLEMENT_PRICE_FIELDS,
            )
            actual_entry_price = entry_found[0] if entry_found else saved_entry_price
            entry_price_source = entry_found[1] if entry_found else saved_entry_source
            settlement_price = settlement_found[0] if settlement_found else None
            settlement_price_source = settlement_found[1] if settlement_found else None
            broker_price_fields = json.dumps({
                "entry_field": entry_found[1] if entry_found else None,
                "settlement_field": settlement_found[1] if settlement_found else None,
                "entry_available": actual_entry_price is not None,
                "settlement_available": settlement_price is not None,
            }, ensure_ascii=False, separators=(",", ":"))
            with LOCAL_DB_LOCK:
                cursor = local_conn.execute(
                    """UPDATE worker_trades
                       SET outcome=?, result_profit=?, closed_at=?,
                           actual_entry_price=?, settlement_price=?,
                           entry_price_source=?, settlement_price_source=?,
                           broker_price_fields=?
                       WHERE id=? AND status='accepted' AND outcome IS NULL""",
                    (outcome, profit, closed_at, actual_entry_price, settlement_price,
                     entry_price_source, settlement_price_source, broker_price_fields,
                     int(row_id)),
                )
                local_conn.commit()
            if cursor.rowcount != 1:
                logging.warning(
                    "LIQUIDACION_NO_ACTUALIZADA | fila=%s | id=%s | filas=%s",
                    row_id, order_id, cursor.rowcount
                )
                continue
            logging.info(
                "OPERACIÓN CERRADA | id=%s | par=%s | dirección=%s | resultado=%s | beneficio=%.2f | score=%.1f | estrategia=%s",
                order_id, pair, str(direction).upper(), outcome, profit,
                float(score or 0.0), strategy_name or "N/D"
            )
            logging.info(
                "PRECIO_ENTRADA_BROKER | id=%s | precio=%s | fuente=%s | estado=%s | referencia_vela=%s",
                order_id,
                actual_entry_price if actual_entry_price is not None else "no_disponible",
                entry_price_source or "no_disponible",
                "confirmado" if actual_entry_price is not None else "no_disponible",
                entry_price,
            )
            logging.info(
                "PRECIO_LIQUIDACION_BROKER | id=%s | precio=%s | fuente=%s | estado=%s",
                order_id,
                settlement_price if settlement_price is not None else "no_disponible",
                settlement_price_source or "no_disponible",
                "confirmado" if settlement_price is not None else "no_disponible",
            )
            logging.info("BROKER_PRICE_FIELDS | id=%s | datos=%s", order_id, broker_price_fields)
            try:
                saved_features = json.loads(features_json or "{}")
                market = saved_features.get("market_report") or {}
                structure = saved_features.get("entry_structure") or {}
                intrabar = saved_features.get("intrabar_observation") or {}
                history = saved_features.get("historical_candles") or {}
                pressure = structure.get("pressure_metrics") or {}
                intrabar_summary = {
                    key: intrabar.get(key)
                    for key in (
                        "status", "samples", "coverage_pct", "path_efficiency",
                        "direction_changes", "net_change_pct", "range_pct",
                        "pullback_from_high_pct", "rebound_from_low_pct"
                    )
                    if key in intrabar
                }
                linked_diagnostics = {
                    "entry_structure": structure,
                    "pressure_metrics": pressure,
                    "entry_timing": saved_features.get("entry_timing") or {},
                    "intrabar_summary": intrabar_summary,
                    "market_report": market,
                }
                logging.info(
                    "DIAGNOSTICO_ESTRUCTURA_LIQUIDADA | id=%s | par=%s | dirección=%s | "
                    "resultado=%s | beneficio=%.2f | score=%.1f | estrategia=%s | datos=%s",
                    order_id, pair, str(direction).upper(), outcome, float(profit or 0.0),
                    float(score or 0.0), strategy_name or "N/D",
                    json.dumps(linked_diagnostics, ensure_ascii=False, default=str, separators=(",", ":"))
                )
                logging.info(
                    "DIAGNOSTICO_POST_OPERACION | id=%s | resultado=%s | velas_m5_previas=%s | "
                    "contexto20=%s | contexto50=%s | soporte=%s | resistencia=%s | "
                    "dist_soporte=%s | dist_resistencia=%s | rsi=%s | ema=%s | "
                    "cuerpo_entrada_pct=%s | mecha_sup_pct=%s | mecha_inf_pct=%s | "
                    "intravela_estado=%s | intravela_muestras=%s | intravela_cambios=%s | "
                    "intravela_eficiencia=%s | evidencia=descriptiva_no_causal",
                    order_id, outcome, history.get("count", 0),
                    saved_features.get("context_20_direction"),
                    saved_features.get("context_50_direction"),
                    saved_features.get("support_level"), saved_features.get("resistance_level"),
                    saved_features.get("support_distance"), saved_features.get("resistance_distance"),
                    market.get("rsi_14"), market.get("ema_alignment"),
                    (structure.get("last_candle") or {}).get("body_ratio_pct"),
                    (structure.get("last_candle") or {}).get("upper_wick_pct"),
                    (structure.get("last_candle") or {}).get("lower_wick_pct"),
                    intrabar.get("status"), intrabar.get("samples"),
                    intrabar.get("direction_changes"), intrabar.get("path_efficiency")
                )
            except Exception:
                logging.exception("No se pudo generar diagnóstico post-operación para id=%s.", order_id)
        except Exception:
            logging.exception("No se pudo liquidar la operación local id=%s.", order_id)

    try:
        with LOCAL_DB_LOCK:
            totals = local_conn.execute(
                """SELECT COUNT(*),
                          SUM(CASE WHEN outcome='win' THEN 1 ELSE 0 END),
                          SUM(CASE WHEN outcome='loss' THEN 1 ELSE 0 END),
                          SUM(CASE WHEN outcome='draw' THEN 1 ELSE 0 END),
                          COALESCE(SUM(result_profit), 0)
                   FROM worker_trades
                   WHERE status='accepted' AND outcome IS NOT NULL"""
            ).fetchone()
            by_pair = local_conn.execute(
                """SELECT pair, direction, COUNT(*),
                          SUM(CASE WHEN outcome='win' THEN 1 ELSE 0 END),
                          SUM(CASE WHEN outcome='loss' THEN 1 ELSE 0 END),
                          SUM(CASE WHEN outcome='draw' THEN 1 ELSE 0 END),
                          ROUND(100.0 * SUM(CASE WHEN outcome='win' THEN 1 ELSE 0 END)
                                / NULLIF(SUM(CASE WHEN outcome IN ('win','loss') THEN 1 ELSE 0 END), 0), 2),
                          ROUND(COALESCE(SUM(result_profit), 0), 2)
                   FROM worker_trades
                   WHERE status='accepted' AND outcome IS NOT NULL
                   GROUP BY pair, direction
                   ORDER BY pair, direction"""
            ).fetchall()
        total, wins, losses, draws, net_profit = totals
        logging.info(
            "ESTADISTICAS_TRADING_LOCAL | muestras=%s | ganadas=%s | perdidas=%s | empates=%s | beneficio_neto=%.2f",
            int(total or 0), int(wins or 0), int(losses or 0), int(draws or 0), float(net_profit or 0.0)
        )
        for row in by_pair:
            pair_name, side, samples, pair_wins, pair_losses, pair_draws, rate, pair_profit = row
            logging.info(
                "ESTADISTICA_PAR_DIRECCION | par=%s | dirección=%s | muestras=%s | ganadas=%s | perdidas=%s | empates=%s | acierto=%s%% | beneficio_neto=%.2f",
                pair_name, str(side).upper(), int(samples or 0), int(pair_wins or 0),
                int(pair_losses or 0), int(pair_draws or 0),
                "N/D" if rate is None else f"{float(rate):.2f}", float(pair_profit or 0.0)
            )
        try:
            learning_report = report_condition_learning(local_conn, min_samples=5)
            logging.info(
                "APRENDIZAJE_CONDICIONES | %s",
                json.dumps(learning_report, ensure_ascii=False, separators=(",", ":"), default=str)
            )
        except Exception:
            logging.exception("No se pudo generar el informe de aprendizaje por condiciones.")
    except Exception:
        logging.exception("No se pudieron calcular estadísticas del ledger SQLite.")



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


def get_panel_market_state():
    with PANEL_MARKET_STATE_LOCK:
        return {pair: dict(value) for pair, value in PANEL_MARKET_STATE.items()}


def heartbeat_worker():
    """Pulso de vida local y al panel privado; nunca envía órdenes ni secretos de IQ."""
    global TRADING_ENABLED, WORKER_PAUSED, BASE_AMOUNT, EXPIRATION
    global MARKET_MODE, CONFIGURED_PAIRS, MAX_PARES, CANDLE_STREAM_MODE, PANEL_EXECUTION_REQUEST
    global LAST_MAINTENANCE_RESULT, ACTIVE_STRATEGY
    panel_url = os.getenv("CONTROL_API_URL", "").strip().rstrip("/")
    panel_token = os.getenv("CONTROL_API_TOKEN", "").strip()
    while not TG_STOP.is_set():
        try:
            iq_connected = bool(iq is not None and iq.check_connect())
        except Exception:
            iq_connected = False
        if panel_url and panel_token:
            payload = {
                "process": "running",
                "iq_connected": iq_connected,
                "trading_enabled": bool(TRADING_ENABLED),
                "worker_paused": bool(WORKER_PAUSED),
                "account_mode": "PRACTICE",
                "market_mode": MARKET_MODE,
                "amount": float(BASE_AMOUNT),
                "active_strategy": ACTIVE_STRATEGY,
                "timeframe_seconds": int(TIMEFRAME),
                "expiry_minutes": int(EXPIRATION),
                "max_operations": int(MAX_OPERATIONS),
                "operations_executed": int(OPERATIONS_EXECUTED),
                "maintenance_result": LAST_MAINTENANCE_RESULT,
                "last_broker_ack": LAST_BROKER_ACK,
                "pair_count": len(PARES),
                "pairs": list(PARES)[:30],
                "configured_pairs": list(CONFIGURED_PAIRS)[:30],
                "recent_trades": get_recent_panel_trades(50),
                "ai_learning": get_panel_learning_state(),
                "market_data": get_panel_market_state(),
            }
            try:
                response = requests.post(
                    panel_url + "/api/worker/heartbeat",
                    json=payload,
                    headers={"Authorization": "Bearer " + panel_token},
                    timeout=4,
                )
                if response.status_code == 200:
                    try:
                        panel_reply = response.json()
                        command = panel_reply.get("command") if isinstance(panel_reply, dict) else None
                        if isinstance(command, dict):
                            action = command.get("action")
                            if action == "execute_signal":
                                request = command.get("request") or {}
                                pair = str(request.get("pair") or "").upper()
                                direction = str(request.get("direction") or "").lower()
                                try:
                                    candle_from = int(request.get("candle_from"))
                                except (TypeError, ValueError):
                                    candle_from = 0
                                if pair and direction in {"call", "put"} and candle_from > 0:
                                    with PANEL_EXECUTION_LOCK:
                                        PANEL_EXECUTION_REQUEST = {"pair": pair, "direction": direction, "candle_from": candle_from, "requested_at": time.time()}
                                    logging.warning("PANEL_EXECUTION_REQUEST_RECEIVED | par=%s | dirección=%s | vela=%s | final_validation=worker", pair, direction.upper(), candle_from)
                                else:
                                    logging.warning("PANEL_EXECUTION_REQUEST_REJECTED | motivo=payload_invalido")
                            elif action == "configure":
                                config = command.get("config") or {}
                                market = str(config.get("market_mode", "")).upper()
                                amount = float(config.get("amount", 0))
                                expiry = int(config.get("expiry_minutes", 0))
                                max_operations = int(config.get("max_operations", 0))
                                pairs = config.get("pairs", [])
                                valid_pairs = (
                                    isinstance(pairs, list) and len(pairs) <= 30
                                    and all(isinstance(pair, str) and pair.strip() for pair in pairs)
                                )
                                if (market in {"OTC", "REAL"} and math.isfinite(amount)
                                        and 1 <= amount <= 100 and expiry in {1, 2, 3, 5}
                                        and 0 <= max_operations <= 1000
                                        and valid_pairs and config.get("account_mode") == "PRACTICE"):
                                    if not set_operation_limit(max_operations, reset_count=True):
                                        raise RuntimeError("No se pudo guardar el límite de operaciones en SQLite.")
                                    BASE_AMOUNT = amount
                                    EXPIRATION = expiry
                                    MARKET_MODE = market
                                    CONFIGURED_PAIRS = list(dict.fromkeys(pair.strip().upper() for pair in pairs))
                                    MAX_PARES = len(CONFIGURED_PAIRS) if CONFIGURED_PAIRS else OTC_REQUIRED_PAIRS
                                    CANDLE_STREAM_MODE = False
                                    logging.warning(
                                        "PANEL_CONFIG_APPLIED | market=%s | amount=%.2f | expiry=%s | pairs=%s | account=PRACTICE",
                                        MARKET_MODE, BASE_AMOUNT, EXPIRATION, CONFIGURED_PAIRS or "ALL_AVAILABLE"
                                    )
                                else:
                                    logging.error("PANEL_CONFIG_REJECTED | configuración inválida; se conserva la anterior.")
                            elif action == "select_strategy":
                                selected = str(command.get("strategy") or "").strip().upper()
                                if selected in {"CONTINUIDAD", "RUPTURA", "REVERSIÓN", "PULLBACK", "CONFLUENCIA"}:
                                    try:
                                        os.makedirs(os.path.dirname(ACTIVE_STRATEGY_FILE), exist_ok=True)
                                        _strategy_tmp = ACTIVE_STRATEGY_FILE + ".tmp"
                                        with open(_strategy_tmp, "w", encoding="utf-8") as _strategy_file:
                                            json.dump({"strategy": selected, "updated_at": int(time.time())}, _strategy_file)
                                        os.replace(_strategy_tmp, ACTIVE_STRATEGY_FILE)
                                        ACTIVE_STRATEGY = selected
                                        logging.warning("PANEL_STRATEGY_APPLIED | strategy=%s | timeframe=M2 | persisted=true", ACTIVE_STRATEGY)
                                    except OSError:
                                        logging.exception("PANEL_STRATEGY_PERSIST_FAILED | strategy=%s", selected)
                                else:
                                    logging.error("PANEL_STRATEGY_REJECTED | invalid_strategy=%s", selected)
                            elif action == "clear_history":
                                result = clear_operation_history()
                                LAST_MAINTENANCE_RESULT = {
                                    "action": "clear_history",
                                    "command_id": command.get("command_id"),
                                    "status": "confirmed" if result.get("ok") else "rejected",
                                    "at": int(time.time()),
                                    **result,
                                }
                            elif action == "start":
                                WORKER_PAUSED = False
                                TRADING_ENABLED = True
                            elif action == "stop":
                                WORKER_PAUSED = True
                                TRADING_ENABLED = False
                            elif action == "pause":
                                WORKER_PAUSED = True
                            elif action == "resume":
                                WORKER_PAUSED = False
                            elif action == "trading_on":
                                TRADING_ENABLED = True
                            elif action == "trading_off":
                                TRADING_ENABLED = False
                            if action in {"start", "stop", "pause", "resume", "trading_on", "trading_off"}:
                                previous_state = (WORKER_PAUSED, TRADING_ENABLED)
                                persisted = persist_worker_control_state()
                                if not persisted:
                                    WORKER_PAUSED, TRADING_ENABLED = previous_state
                                    logging.error("PANEL_COMMAND_REJECTED | action=%s | reason=control_state_not_persisted", action)
                                else:
                                    logging.warning(
                                        "PANEL_COMMAND_APPLIED | action=%s | paused=%s | trading_enabled=%s | persisted=true",
                                        action, WORKER_PAUSED, TRADING_ENABLED
                                    )
                    except (ValueError, TypeError):
                        logging.warning("PANEL_COMMAND_INVALID | respuesta_no_json=true")
                    logging.info("PANEL_HEARTBEAT | enviado=true | iq_connected=%s", iq_connected)
                else:
                    logging.warning("PANEL_HEARTBEAT | rechazado | http=%s", response.status_code)
            except Exception as exc:
                logging.warning("PANEL_HEARTBEAT | no disponible | tipo=%s", type(exc).__name__)
        else:
            logging.info("PANEL_HEARTBEAT | desactivado | faltan CONTROL_API_URL o CONTROL_API_TOKEN")
        logging.info(
            "HEARTBEAT | proceso vivo | iq_connected=%s | hora_local_epoch=%s",
            iq_connected, int(time.time())
        )
        time.sleep(5)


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
        "Mercado OTC · M2 · Cuenta PRACTICE",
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
            result = candidate.connect()
            if not candidate.check_connect():
                raise ConnectionError(
                    "IQ Option no confirmó la conexión" +
                    (f" (respuesta={result!r})" if result is not None else "")
                )

            candidate.change_balance("PRACTICE")
            if not candidate.check_connect():
                raise ConnectionError("La conexión se perdió al seleccionar PRACTICE.")

            # Actualiza los códigos de activos desde IQ Option: la tabla estática
            # de algunas versiones de iqoptionapi solo contiene unos pocos OTC.
            refresh_opcodes = getattr(candidate, "update_ACTIVES_OPCODE", None)
            if callable(refresh_opcodes):
                def _refresh_opcodes_worker():
                    try:
                        refresh_opcodes()
                        logging.info(
                            "CATALOGO_ACTIVES_ACTUALIZADO | símbolos_reconocidos=%s",
                            len(candidate.get_all_ACTIVES_OPCODE() or {})
                        )
                    except Exception as exc:
                        logging.warning(
                            "CATALOGO_ACTIVES_REFRESH_INCOMPLETO | error=%s | "
                            "el ciclo M2 no espera esta actualización.",
                            str(exc)[:220]
                        )
                threading.Thread(
                    target=_refresh_opcodes_worker,
                    name="iq-active-opcodes-refresh",
                    daemon=True,
                ).start()
                logging.info(
                    "CATALOGO_ACTIVES_REFRESH_ASYNC | no_bloquea_conexion=true | "
                    "compatibilidad=validada_antes_de_operar"
                )
            else:
                logging.warning(
                    "CATALOGO_ACTIVES_REFRESH_NO_DISPONIBLE | iqoptionapi no expone "
                    "update_ACTIVES_OPCODE; la selección seguirá validando los diez activos con ACTIVES."
                )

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


def _candle_fetch_worker(par, server_time, generation, api_instance):
    """Consulta aislada; una respuesta vieja no puede pisar una consulta nueva."""
    global CANDLE_CALL_BUSY, CANDLE_CALL_RESULT, CANDLE_CALL_ERROR
    try:
        result = api_instance.get_candles(par, TIMEFRAME, 120, server_time)
        error = None
    except Exception as exc:
        result, error = None, exc
    with CANDLE_CALL_LOCK:
        if generation == CANDLE_CALL_GENERATION:
            CANDLE_CALL_RESULT = result
            CANDLE_CALL_ERROR = error
            CANDLE_CALL_BUSY = False
            CANDLE_CALL_READY.set()


def _recover_stuck_iq_connection():
    """Reconecta IQ Option en un hilo separado tras una consulta de velas colgada."""
    global IQ_RECONNECT_RUNNING
    try:
        logging.error("RECUPERACION_IQ | consulta de velas estancada; reconectando sesión PRACTICE.")
        connect()
    except Exception:
        logging.exception("RECUPERACION_IQ | fallo inesperado durante reconexión.")
    finally:
        with CANDLE_CALL_LOCK:
            IQ_RECONNECT_RUNNING = False


def get_df(par, server_time):
    """Descarga 120 velas M2; invalida consultas colgadas y recupera la sesión."""
    global CANDLE_CALL_BUSY, CANDLE_CALL_RESULT, CANDLE_CALL_ERROR
    global CANDLE_CALL_STARTED, CANDLE_CALL_GENERATION, IQ_RECONNECT_RUNNING
    with CANDLE_CALL_LOCK:
        if CANDLE_CALL_BUSY:
            elapsed = time.monotonic() - CANDLE_CALL_STARTED
            if elapsed >= CANDLE_STALE_RECOVERY_SECONDS and not IQ_RECONNECT_RUNNING:
                CANDLE_CALL_GENERATION += 1
                CANDLE_CALL_BUSY = False
                CANDLE_CALL_RESULT = None
                CANDLE_CALL_ERROR = None
                CANDLE_CALL_READY.set()
                IQ_RECONNECT_RUNNING = True
                logging.error(
                    "CANDLE_STALE_RECOVERY | par=%s | bloqueo=%.1fs | nueva_sesion=PRACTICE",
                    par, elapsed
                )
                threading.Thread(
                    target=_recover_stuck_iq_connection,
                    name="iq-stale-reconnect",
                    daemon=True,
                ).start()
            else:
                logging.warning(
                    "%s: consulta de velas en curso (%.1fs); se omite hasta recuperar IQ.",
                    par, elapsed
                )
            return pd.DataFrame()
        if IQ_RECONNECT_RUNNING or iq is None:
            logging.warning("%s: sesión IQ en recuperación; se omite esta lectura.", par)
            return pd.DataFrame()
        api_instance = iq
        CANDLE_CALL_GENERATION += 1
        generation = CANDLE_CALL_GENERATION
        CANDLE_CALL_BUSY = True
        CANDLE_CALL_RESULT = None
        CANDLE_CALL_ERROR = None
        CANDLE_CALL_STARTED = time.monotonic()
        CANDLE_CALL_READY.clear()
        threading.Thread(
            target=_candle_fetch_worker,
            args=(par, server_time, generation, api_instance),
            name=f"candles-{par}",
            daemon=True,
        ).start()

    if not CANDLE_CALL_READY.wait(CANDLE_CALL_TIMEOUT_SECONDS):
        logging.error(
            "%s: TIMEOUT descargando velas M2 después de %ss; se conserva la sesión para recuperación controlada.",
            par, CANDLE_CALL_TIMEOUT_SECONDS
        )
        return pd.DataFrame()

    with CANDLE_CALL_LOCK:
        candles = CANDLE_CALL_RESULT
        error = CANDLE_CALL_ERROR
    if error is not None:
        logging.warning("%s: iqoptionapi no pudo descargar velas M2: %s", par, error)
        return pd.DataFrame()
    if not candles:
        logging.warning("%s: IQ Option devolvió cero velas M2.", par)
        return pd.DataFrame()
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


def start_candle_streams(pairs):
    """Siembra 120 velas históricas y suscribe el socket M2 para cada par OTC."""
    global CANDLE_STREAM_HISTORY, CANDLE_STREAM_ACTIVE
    global CANDLE_STREAM_API_ID, CANDLE_STREAM_ATTEMPTED_API_ID, CANDLE_STREAM_MODE
    if not CANDLE_STREAM_ENABLED or iq is None:
        return False
    api_id = id(iq)
    if CANDLE_STREAM_API_ID == api_id and CANDLE_STREAM_MODE:
        return True
    required = list(pairs or [])
    if not required:
        logging.warning(
            "CANDLE_STREAM_DISABLED | no_hay_pares_disponibles"
        )
        return False
    if CANDLE_STREAM_ATTEMPTED_API_ID == api_id:
        return False
    # Marcar intento solo después de validar el universo. Si el sembrado falla,
    # liberar el intento para que el siguiente ciclo pueda recuperar el stream.
    CANDLE_STREAM_ATTEMPTED_API_ID = api_id
    if not all(callable(getattr(iq, name, None)) for name in (
        "start_candles_stream", "get_realtime_candles", "stop_candles_stream"
    )):
        logging.warning("CANDLE_STREAM_DISABLED | iqoptionapi_no_expone_stream_M2")
        CANDLE_STREAM_ATTEMPTED_API_ID = None
        return False

    seeded = {}
    for pair in required:
        history = get_df(pair, int(time.time()))
        if history is None or len(history) < 50:
            logging.warning(
                "CANDLE_STREAM_SEED_FAILED | par=%s | velas=%s | mínimo=50 | retry=true",
                pair, 0 if history is None else len(history)
            )
            CANDLE_STREAM_ATTEMPTED_API_ID = None
            return False
        seeded[pair] = history.tail(CANDLE_STREAM_MAXDICT).copy()

    started = []
    try:
        for pair in required:
            iq.start_candles_stream(pair, TIMEFRAME, CANDLE_STREAM_MAXDICT)
            started.append(pair)
    except Exception:
        logging.exception("CANDLE_STREAM_START_FAILED | se deshabilita streaming M2")
        for pair in started:
            try:
                iq.stop_candles_stream(pair, TIMEFRAME)
            except Exception:
                pass
        CANDLE_STREAM_ATTEMPTED_API_ID = None
        return False

    with CANDLE_STREAM_LOCK:
        CANDLE_STREAM_HISTORY = seeded
        CANDLE_STREAM_ACTIVE = set(started)
        CANDLE_STREAM_API_ID = api_id
        CANDLE_STREAM_MODE = len(started) == len(required)
    logging.info(
        "CANDLE_STREAM_READY | activos=%s/%s | timeframe=%ss | buffer=%s | modo=%s",
        len(started), len(required), TIMEFRAME, CANDLE_STREAM_MAXDICT,
        CANDLE_STREAM_MODE
    )
    return CANDLE_STREAM_MODE


def get_stream_df(pair, server_time):
    """Combina historial sembrado con el socket y devuelve solo velas M2 cerradas."""
    global CANDLE_STREAM_MODE
    if iq is None or id(iq) != CANDLE_STREAM_API_ID or pair not in CANDLE_STREAM_ACTIVE:
        return pd.DataFrame()
    try:
        live = iq.get_realtime_candles(pair, TIMEFRAME)
        if not isinstance(live, dict) or not live:
            raise RuntimeError("el socket todavía no entrega velas")
        items = list(live.items())
        records = []
        for timestamp, candle in items:
            if not isinstance(candle, dict):
                continue
            raw_from = candle.get("from", timestamp)
            start = int(float(raw_from))
            if start > 10**12:
                start //= 1000
            raw_to = candle.get("to", start + TIMEFRAME)
            end = int(float(raw_to))
            if end > 10**12:
                end //= 1000
            high = candle.get("max", candle.get("high"))
            low = candle.get("min", candle.get("low"))
            records.append({
                "from": start,
                "to": end,
                "open": float(candle["open"]),
                "high": float(high),
                "low": float(low),
                "close": float(candle["close"]),
                "volume": float(candle.get("volume", 0.0) or 0.0),
            })
        if not records:
            raise RuntimeError("el socket no entregó registros OHLC válidos")
        live_df = pd.DataFrame(records)
        with CANDLE_STREAM_LOCK:
            history = CANDLE_STREAM_HISTORY.get(pair)
            if history is None or history.empty:
                raise RuntimeError("no existe historial base sembrado")
            combined = pd.concat([history, live_df], ignore_index=True)
        combined["from"] = pd.to_numeric(combined["from"], errors="coerce")
        combined = combined.dropna(subset=["from"])
        combined = combined.drop_duplicates(subset=["from"], keep="last")
        combined = combined.loc[combined["from"] + TIMEFRAME <= int(server_time)].copy()
        combined = combined.sort_values("from").reset_index(drop=True)
        if len(combined) < 50:
            raise RuntimeError(f"historial cerrado insuficiente: {len(combined)} velas")
        expected_last = (int(server_time) // TIMEFRAME) * TIMEFRAME - TIMEFRAME
        actual_last = int(combined.iloc[-1]["from"])
        if actual_last < expected_last:
            raise RuntimeError(
                f"socket atrasado: última vela={actual_last}, esperada={expected_last}"
            )
        result = combined.tail(CANDLE_STREAM_MAXDICT).reset_index(drop=True)
        with CANDLE_STREAM_LOCK:
            CANDLE_STREAM_HISTORY[pair] = result.copy()
        return result
    except Exception as exc:
        with CANDLE_STREAM_LOCK:
            CANDLE_STREAM_MODE = False
            CANDLE_STREAM_ATTEMPTED_API_ID = None
        logging.warning(
            "CANDLE_STREAM_READ_FAILED | par=%s | motivo=%s | streaming desactivado; "
            "se reintentará sembrado en el siguiente ciclo M2.",
            pair, str(exc)[:220]
        )
        return pd.DataFrame()


def _intrabar_candle_summary(state):
    """Resume muestras de precio tomadas durante una vela M2 ya terminada."""
    samples = list(state.get("samples") or [])
    closes = [float(item[1]) for item in samples]
    if not closes:
        return {"status": "insufficient", "samples": 0}
    deltas = [b - a for a, b in zip(closes, closes[1:])]
    signs = [1 if value > 0 else -1 if value < 0 else 0 for value in deltas]
    nonzero = [value for value in signs if value]
    direction_changes = sum(
        1 for previous, current in zip(nonzero, nonzero[1:])
        if previous != current
    )
    path = sum(abs(value) for value in deltas)
    net = closes[-1] - closes[0]
    reference = float(state.get("open") or closes[0] or 0.0)
    highs = [float(item[2]) for item in samples]
    lows = [float(item[3]) for item in samples]
    high = max(highs) if highs else max(closes)
    low = min(lows) if lows else min(closes)
    scale = abs(reference) if reference else 0.0
    range_pct = ((high - low) / scale * 100.0) if scale else 0.0
    pullback_pct = ((high - closes[-1]) / scale * 100.0) if scale else 0.0
    rebound_pct = ((closes[-1] - low) / scale * 100.0) if scale else 0.0
    elapsed_seconds = max(0.0, samples[-1][0] - samples[0][0]) if len(samples) > 1 else 0.0
    coverage_pct = min(100.0, elapsed_seconds / float(TIMEFRAME) * 100.0)
    return {
        "status": "sampled" if len(samples) >= 20 else "insufficient",
        "samples": len(samples),
        "coverage_pct": round(coverage_pct, 1),
        "duration_seconds": round(max(0.0, samples[-1][0] - samples[0][0]), 2),
        "open": round(reference, 8),
        "last_sample_close": round(closes[-1], 8),
        "high_seen": round(high, 8),
        "low_seen": round(low, 8),
        "net_change_pct": round((net / scale) * 100.0, 5) if scale else 0.0,
        "range_pct": round(range_pct, 5),
        "path_efficiency": round(abs(net) / path, 4) if path else 0.0,
        "direction_changes": direction_changes,
        "pullback_from_high_pct": round(pullback_pct, 5),
        "rebound_from_low_pct": round(rebound_pct, 5),
        # Se conserva telemetría agregada; no serializar cada tick en logs/DB.
        "use": "shadow_observation_only",
    }


def poll_intrabar_candles():
    """Muestrea el OHLC vivo de cada par; nunca ejecuta órdenes."""
    global INTRABAR_LAST_POLL
    now = time.time()
    if now - INTRABAR_LAST_POLL < INTRABAR_SAMPLE_INTERVAL:
        return
    INTRABAR_LAST_POLL = now
    if (
        not CANDLE_STREAM_ENABLED or not CANDLE_STREAM_MODE or iq is None
        or id(iq) != CANDLE_STREAM_API_ID
    ):
        return
    with CANDLE_STREAM_LOCK:
        active_pairs = list(CANDLE_STREAM_ACTIVE)
    for pair in active_pairs:
        try:
            live = iq.get_realtime_candles(pair, TIMEFRAME)
            if not isinstance(live, dict) or not live:
                continue
            parsed = []
            for timestamp, candle in live.items():
                if not isinstance(candle, dict):
                    continue
                raw_start = candle.get("from", timestamp)
                start = int(float(raw_start))
                if start > 10**12:
                    start //= 1000
                high = candle.get("max", candle.get("high"))
                low = candle.get("min", candle.get("low"))
                parsed.append((
                    start,
                    float(candle["open"]),
                    float(high),
                    float(low),
                    float(candle["close"]),
                ))
            if not parsed:
                continue
            start, open_price, high, low, close = max(parsed, key=lambda item: item[0])
            sample = (now, close, high, low)
            with INTRABAR_LOCK:
                previous = INTRABAR_CURRENT.get(pair)
                if previous and int(previous.get("candle_from", -1)) != start:
                    summary = _intrabar_candle_summary(previous)
                    INTRABAR_COMPLETED[pair] = {
                        "candle_from": int(previous["candle_from"]),
                        **summary,
                    }
                    save_m5_intrabar_telemetry(pair, previous["candle_from"], summary)
                    logging.info(
                        "INTRABAR_CANDLE_COMPLETED | par=%s | vela=%s | telemetry=%s",
                        pair, previous["candle_from"],
                        json.dumps(summary, ensure_ascii=False, separators=(",", ":"), default=str)
                    )
                    if len(INTRABAR_COMPLETED) > OTC_REQUIRED_PAIRS * 3:
                        oldest = sorted(
                            INTRABAR_COMPLETED.items(),
                            key=lambda item: item[1].get("candle_from", 0)
                        )[:OTC_REQUIRED_PAIRS]
                        for old_pair, _ in oldest:
                            INTRABAR_COMPLETED.pop(old_pair, None)
                    previous = None
                if previous is None:
                    previous = {
                        "candle_from": start,
                        "open": open_price,
                        "samples": [],
                    }
                    INTRABAR_CURRENT[pair] = previous
                # Conserva cada lectura periódica, incluso si el precio no cambió.
                # Así duration/coverage miden el tiempo realmente observado y no solo
                # el intervalo entre ticks con precio distinto. Las métricas de recorrido
                # ignoran deltas cero y siguen exigiendo movimiento direccional real.
                previous["samples"].append(sample)
                if len(previous["samples"]) > 600:
                    previous["samples"] = previous["samples"][-600:]
                previous["high"] = max(float(previous.get("high", high)), high)
                previous["low"] = min(float(previous.get("low", low)), low)
        except Exception as exc:
            logging.debug("INTRABAR_SAMPLE_SKIPPED | par=%s | motivo=%s", pair, str(exc)[:160])



def intrabar_worker():
    """Mantiene la observación de velas M2 viva mientras el hilo principal analiza señales."""
    logging.info(
        "INTRABAR_WORKER_STARTED | intervalo=%.2fs | independiente_del_analisis=true",
        INTRABAR_SAMPLE_INTERVAL
    )
    while not TG_STOP.is_set():
        try:
            poll_intrabar_candles()
        except Exception:
            logging.exception("INTRABAR_WORKER_ERROR | el muestreo continuará en el siguiente ciclo.")
        time.sleep(0.10)



def finalize_intrabar_boundary(pairs, candle_from):
    """Cierra la observación M2 con las muestras ya capturadas al abrir el minuto siguiente.

    IQ Option puede tardar unos segundos en publicar la nueva vela en el socket.
    No esperamos esa publicación: congelamos una copia de las muestras de la vela
    que acaba de cerrar, para que el guard intravela esté disponible dentro de la
    ventana de entrada de los primeros dos segundos.
    """
    try:
        target = int(candle_from)
    except (TypeError, ValueError):
        logging.warning("INTRABAR_BOUNDARY_SYNC_SKIPPED | motivo=timestamp_invalido")
        return 0, 0

    finalized = 0
    available = 0
    missing = []
    with INTRABAR_LOCK:
        for pair in pairs:
            completed = INTRABAR_COMPLETED.get(pair)
            if completed and int(completed.get("candle_from", -1)) == target:
                available += 1
                continue

            state = INTRABAR_CURRENT.get(pair)
            if not state or int(state.get("candle_from", -1)) != target:
                missing.append(pair)
                continue

            summary = _intrabar_candle_summary(state)
            INTRABAR_COMPLETED[pair] = {
                "candle_from": target,
                **summary,
            }
            finalized += 1
            if summary.get("status") == "sampled":
                available += 1
            else:
                missing.append(pair)

    logging.info(
        "INTRABAR_BOUNDARY_SYNC | vela=%s | finalizadas=%s | disponibles=%s/%s | faltantes=%s",
        target, finalized, available, len(pairs), ",".join(missing) if missing else "ninguno"
    )
    return finalized, available

def get_intrabar_observation(pair, candle_from):
    """Devuelve el resumen de la vela intravela cerrada correspondiente."""
    try:
        target = int(candle_from)
    except (TypeError, ValueError):
        return {"status": "unavailable", "reason": "candle_timestamp_missing"}
    with INTRABAR_LOCK:
        item = INTRABAR_COMPLETED.get(pair)
        if item and int(item.get("candle_from", -1)) == target:
            return dict(item)
    return {
        "status": "unavailable",
        "candle_from": target,
        "reason": "stream_sample_not_available",
        "use": "shadow_observation_only",
    }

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
        if result is not None:
            _INIT_V2_RESULT = result
            _INIT_V2_ERROR = None
            _INIT_V2_FETCHED_AT = time.monotonic()
        else:
            _INIT_V2_ERROR = error or RuntimeError("IQ Option devolvió un catálogo vacío.")
        _INIT_V2_BUSY = False
        _INIT_V2_READY.set()


def _get_init_v2_with_timeout():
    """Usa caché reciente y refresca en segundo plano para no retrasar el ciclo M2."""
    global _INIT_V2_BUSY
    now = time.monotonic()
    with _INIT_V2_LOCK:
        cached = _INIT_V2_RESULT
        age = now - _INIT_V2_FETCHED_AT if cached is not None else float("inf")
        if cached is not None and age < _INIT_V2_CACHE_SECONDS:
            return cached
        if not _INIT_V2_BUSY:
            _INIT_V2_BUSY = True
            _INIT_V2_READY.clear()
            threading.Thread(
                target=_init_v2_fetch_worker,
                name="iqoption-init-v2",
                daemon=True,
            ).start()
        # Mientras el catálogo anterior siga dentro de su vida máxima,
        # se usa para el análisis y se refresca fuera del camino crítico.
        if cached is not None and age < _INIT_V2_MAX_STALE_SECONDS:
            logging.info(
                "CATALOGO_CACHE_REUTILIZADO | edad=%.1fs | refresco=segundo_plano",
                age
            )
            return cached
    if not _INIT_V2_READY.wait(_INIT_V2_TIMEOUT_SECONDS):
        logging.error(
            "TIMEOUT consultando catálogo TURBO de IQ Option (%ss). "
            "No existe catálogo reciente utilizable; compras bloqueadas.",
            _INIT_V2_TIMEOUT_SECONDS,
        )
        return None
    with _INIT_V2_LOCK:
        if _INIT_V2_ERROR is not None:
            logging.error("Error obteniendo catálogo TURBO: %s", _INIT_V2_ERROR)
            return None
        return _INIT_V2_RESULT


def _normalise_active_name(value):
    """Normaliza símbolos Forex normales y OTC sin aceptar IDs numéricos."""
    if not isinstance(value, str):
        return None
    name = value.strip().upper().removeprefix("FRONT.")
    # Los doce instrumentos autorizados son pares de seis letras sin sufijo OTC.
    # Se conserva el formato OTC para diagnóstico, pero no se confunde con Forex normal.
    if name.endswith("-OTC"):
        base = name[:-4]
        return name if len(base) == 6 and base.isalpha() else None
    return name if len(name) == 6 and name.isalpha() else None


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
    data = _get_open_time_with_timeout()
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


_OPEN_TIME_LOCK = threading.Lock()
_OPEN_TIME_READY = threading.Event()
_OPEN_TIME_BUSY = False
_OPEN_TIME_RESULT = None
_OPEN_TIME_ERROR = None
_OPEN_TIME_FETCHED_AT = 0.0
_OPEN_TIME_CACHE_SECONDS = 15.0
_OPEN_TIME_TIMEOUT_SECONDS = 4.0


def _open_time_fetch_worker(api_instance):
    global _OPEN_TIME_BUSY, _OPEN_TIME_RESULT, _OPEN_TIME_ERROR, _OPEN_TIME_FETCHED_AT
    try:
        result = api_instance.get_all_open_time()
        error = None
    except Exception as exc:
        result, error = None, exc
    with _OPEN_TIME_LOCK:
        _OPEN_TIME_RESULT = result
        _OPEN_TIME_ERROR = error
        _OPEN_TIME_FETCHED_AT = time.monotonic()
        _OPEN_TIME_BUSY = False
        _OPEN_TIME_READY.set()


def _get_open_time_with_timeout():
    """Evita que get_all_open_time bloquee el ciclo M2 indefinidamente."""
    global _OPEN_TIME_BUSY
    if iq is None or not hasattr(iq, "get_all_open_time"):
        return None
    with _OPEN_TIME_LOCK:
        fresh = (_OPEN_TIME_RESULT is not None and
                 time.monotonic() - _OPEN_TIME_FETCHED_AT < _OPEN_TIME_CACHE_SECONDS)
        if fresh:
            return _OPEN_TIME_RESULT
        if not _OPEN_TIME_BUSY:
            _OPEN_TIME_BUSY = True
            _OPEN_TIME_READY.clear()
            threading.Thread(
                target=_open_time_fetch_worker, args=(iq,),
                name="iq-open-time", daemon=True
            ).start()
    if not _OPEN_TIME_READY.wait(_OPEN_TIME_TIMEOUT_SECONDS):
        logging.warning("TIMEOUT get_all_open_time | segundos=%s | ciclo M2 continúa sin asumir disponibilidad.", _OPEN_TIME_TIMEOUT_SECONDS)
        return None
    with _OPEN_TIME_LOCK:
        if _OPEN_TIME_ERROR is not None:
            logging.warning("ERROR get_all_open_time | %s", _OPEN_TIME_ERROR)
            return None
        return _OPEN_TIME_RESULT


def get_open_turbo_assets(server_minute=None):
    """Combina las fuentes Turbo; un catálogo parcial OTC no oculta pares normales."""
    errors = []
    discovered = set()
    init_available = False
    try:
        if hasattr(iq, "get_all_init_v2"):
            logging.info("Consultando catálogo TURBO mediante init_v2...")
            payload = _get_init_v2_with_timeout()
            if payload is not None:
                init_available = True
                parsed = _parse_turbo_init_payload(payload)
                discovered.update(parsed)
                logging.info(
                    "CATALOGO_TURBO_INIT_V2 | simbolos=%s | pares=%s",
                    len(parsed), sorted(parsed)
                )
            else:
                errors.append("init_v2 no respondió dentro del tiempo límite")
        else:
            errors.append("iqoptionapi no ofrece get_all_init_v2()")
    except Exception as exc:
        errors.append(f"init_v2: {type(exc).__name__}: {exc}")
        logging.warning("Fallo al consultar init_v2: %s", exc)

    # init_v2 ya entrega los activos TURBO habilitados y no suspendidos.
    # Evitar get_all_open_time en el camino crítico: esta llamada suele agotar
    # 4 s y el mismo catálogo se consulta de nuevo antes de ejecutar.
    if not discovered:
        try:
            fallback = _fallback_turbo_open_time()
            discovered.update(fallback)
            logging.info(
                "CATALOGO_TURBO_OPEN_TIME | simbolos=%s | pares=%s",
                len(fallback), sorted(fallback)
            )
            if not fallback:
                errors.append("get_all_open_time()['turbo'] no devolvió símbolos reconocibles y abiertos")
        except Exception as exc:
            errors.append(f"open_time: {type(exc).__name__}: {exc}")
            logging.exception("Falló get_all_open_time()['turbo'].")
    else:
        logging.info("CATALOGO_TURBO_OPEN_TIME | omitido=true | motivo=init_v2_habilitado")

    if discovered:
        logging.info(
            "ACTIVOS_TURBO_UNIFICADOS | total=%s | normales=%s | otc=%s",
            len(discovered),
            sorted(x for x in discovered if not x.endswith("-OTC")),
            sorted(x for x in discovered if x.endswith("-OTC"))
        )
        return discovered

    logging.error(
        "DISPONIBILIDAD TURBO NO CONFIRMADA; compras bloqueadas | init_v2_respondio=%s | detalles=%s",
        init_available, " | ".join(errors)
    )
    return None


def get_supported_const_pairs():
    """Obtiene todos los símbolos que la constante ACTIVES de iqoptionapi reconoce.

    get_all_init_v2 puede listar activos nuevos que la biblioteca instalada aún
    no conoce. get_candles() falla con "Asset ... not found on consts" para esos
    símbolos; por eso se filtran antes de incluirlos en la rotación.
    """
    try:
        if hasattr(iq, "get_all_ACTIVES_OPCODE"):
            actives_map = iq.get_all_ACTIVES_OPCODE()
        else:
            # Compatibilidad con forks que no exponen el método en IQ_Option.
            from iqoptionapi import constants
            actives_map = getattr(constants, "ACTIVES", {})

        if not isinstance(actives_map, dict):
            raise RuntimeError("get_all_ACTIVES_OPCODE no devolvió un diccionario.")

        supported = set()
        for name in actives_map.keys():
            if isinstance(name, str):
                normalized = name.strip().upper().removeprefix("FRONT.")
                if normalized:
                    supported.add(normalized)
        return supported
    except Exception:
        logging.exception("No se pudo leer el catálogo ACTIVES de iqoptionapi.")
        return None


def get_all_available_pairs():
    """Selecciona pares Forex abiertos del mercado elegido y aplica la selección del panel."""
    global PARES
    opened = get_open_turbo_assets()
    if opened is None:
        logging.error("No se pudo confirmar disponibilidad TURBO; se omite este ciclo.")
        PARES = []
        return []
    symbols = {str(x).strip().upper().removeprefix("FRONT.") for x in opened}
    supported = get_supported_const_pairs()
    if supported is None:
        logging.error("No se pudo verificar el catálogo ACTIVES; se bloquea la selección de pares.")
        PARES = []
        return []
    market_symbols = {
        pair for pair in symbols.intersection(supported)
        if len(pair.removesuffix("-OTC")) == 6
        and pair.removesuffix("-OTC").isalpha()
        and pair.removesuffix("-OTC")[:3] in OTC_CURRENCY_CODES
        and pair.removesuffix("-OTC")[3:6] in OTC_CURRENCY_CODES
        and ((MARKET_MODE == "OTC" and pair.endswith("-OTC"))
             or (MARKET_MODE == "REAL" and not pair.endswith("-OTC")))
    }
    if CONFIGURED_PAIRS:
        requested = set(CONFIGURED_PAIRS)
        compatible = sorted(market_symbols.intersection(requested))
        missing = sorted(requested.difference(market_symbols))
        if missing:
            logging.warning("PANEL_PAIRS_NOT_OPEN | mercado=%s | no_disponibles=%s", MARKET_MODE, missing)
    else:
        compatible = sorted(market_symbols)[:OTC_REQUIRED_PAIRS]
    PARES = compatible
    logging.info(
        "UNIVERSO %s CONFIRMADO | seleccionados=%s | activos=%s",
        MARKET_MODE, len(compatible), compatible
    )
    return compatible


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
    """Envía análisis de contexto M2 multiescala y detalle de las últimas diez velas cerradas."""
    if df is None or df.empty:
        reason = "No se recibieron velas cerradas de IQ Option."
        tg(f"📊 ANÁLISIS M2 | {pair}\n{reason}")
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

    structure = (diagnostico or {}).get("entry_structure") or {}
    if structure:
        last_structure = structure.get("last_candle") or {}
        structure_text = (
            "\\n🧩 ESTRUCTURA DE ENTRADA M2"
            f"\\nSecuencia 5 velas: {' → '.join(structure.get('last_5_directions', []))}"
            f"\\nCuerpos %: {structure.get('last_5_body_ratio_pct', [])}"
            f"\\nMechas superiores %: {structure.get('last_5_upper_wick_pct', [])}"
            f"\\nMechas inferiores %: {structure.get('last_5_lower_wick_pct', [])}"
            f"\\nÚltima vela: {last_structure.get('direction', 'N/D')} | cuerpo {last_structure.get('body_ratio_pct', 0)}%"
            f"\\nRango vs mediana anterior: {last_structure.get('range_vs_previous_4_median', 'N/D')}"
        )
    else:
        structure_text = ""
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
    market_text = (
        "\n📐 CONTEXTO TÉCNICO\n"
        f"EMA 9/21/50: {market.get('ema_9', 0):.6f} / {market.get('ema_21', 0):.6f} / {market.get('ema_50', 0):.6f} ({market.get('ema_alignment', 'N/D')})\n"
        f"RSI 14: {market.get('rsi_14', 0):.1f} | MACD 12/26: {market.get('macd_12_26', 0):.8f} | ATR 14: {market.get('atr_14', 0):.8f}\n"
    ) if market else ""

    message = (
        f"📊 ANÁLISIS M2 | {pair}\n"
        f"Vela más reciente: {candle_time(last)} (hora Colombia)\n"
        f"Color: {m['color']}\n"
        f"Secuencia últimas 10: {sequence}\n"
        f"CONTEXTO ESTRUCTURAL: {len(context20)} velas / 20 y {len(context50)} velas / 50\n"
        f"Presión 20 velas: {sum(1 for _, r in context20.iterrows() if float(r['close']) > float(r['open']))} alcistas / "
        f"{sum(1 for _, r in context20.iterrows() if float(r['close']) < float(r['open']))} bajistas\n"
        f"Rango 50 velas: {float(context50['low'].min()):.6f} - {float(context50['high'].max()):.6f}\n\n"
        "🕯️ ÚLTIMAS 10 VELAS M2 CERRADAS\n"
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
        + market_text + structure_text + "\n"
        + signal_text
    )

    tg(message)
    report = diagnostico or {}
    logging.info(
        "INFORME_ANALISIS_COMPLETO | par=%s | resultado=%s | vela=%s | diagnostico=%s",
        pair, (resultado[0].upper() if resultado else "SIN_ENTRADA"),
        candle_time(last), json.dumps(report, ensure_ascii=False, default=str, separators=(",", ":"))
    )
    logging.info("%s: informe completo M2 enviado a Telegram/registro.", pair)



def risk_guard():
    """Protección local: ledger verificable, concurrencia y límite total configurado."""
    limit_state = get_operation_limit_state()
    maximum = int(limit_state.get("max_operations", 0) or 0)
    executed = int(limit_state.get("operations_executed", 0) or 0)
    if maximum and executed >= maximum:
        global WORKER_PAUSED, TRADING_ENABLED
        WORKER_PAUSED = True
        TRADING_ENABLED = False
        persist_worker_control_state()
        logging.warning("OPERATION_LIMIT_REACHED | executed=%s | limit=%s | bot_auto_stopped=true", executed, maximum)
        return False, f"Límite total alcanzado ({executed}/{maximum}); bot detenido automáticamente."
    if local_conn is None:
        return False, "El ledger SQLite del Worker no está disponible."
    if time.monotonic() - PROCESS_STARTED_AT < EXPIRATION * 60:
        return False, "Periodo de seguridad tras arranque: esperando completar una expiración M2."
    pending = _local_pending_count()
    if pending is None:
        return False, "No se pudo verificar la cola local de operaciones."
    if BATCH_EXECUTION_ACTIVE:
        if pending >= MAX_TRADES_PER_PERIOD:
            return False, f"Límite simultáneo alcanzado ({pending}/{MAX_TRADES_PER_PERIOD})."
        return True, "Ledger verificado; lote M2 disponible sin límite horario."
    if pending > 0:
        return False, f"Ya existe una operación pendiente en Worker ({pending})."
    last_order = _local_last_order_at()
    if last_order is None:
        return False, "No se pudo verificar el último envío de orden."
    if last_order and time.time() - last_order < TIMEFRAME:
        return False, "Límite protegido: ya se envió una operación durante el últimos dos minutos."
    return True, "Ledger SQLite verificado; sin operación pendiente y límite M2 disponible."

def live_entry_open_confirmation(pair, direction, now=None):
    """Valida una sola cotización de la vela recién abierta; nunca espera muestras."""
    now = time.time() if now is None else float(now)
    candle_from = int(now // TIMEFRAME) * TIMEFRAME
    second = now - candle_from

    if iq is None or not callable(getattr(iq, "get_realtime_candles", None)):
        return False, {"status": "realtime_candle_api_unavailable"}

    try:
        live = iq.get_realtime_candles(pair, TIMEFRAME)
    except Exception as exc:
        return False, {
            "status": "realtime_quote_error",
            "detail": f"{type(exc).__name__}: {str(exc)[:160]}",
        }

    records = []
    if isinstance(live, dict):
        for timestamp, candle in live.items():
            if not isinstance(candle, dict):
                continue
            try:
                raw_start = candle.get("from", timestamp)
                start = int(float(raw_start))
                if start > 10**12:
                    start //= 1000
                if start != candle_from:
                    continue
                candle_open = float(candle.get("open"))
                latest_price = float(candle.get("close"))
                if all(math.isfinite(value) and value > 0 for value in (candle_open, latest_price)):
                    records.append((start, candle_open, latest_price))
            except (TypeError, ValueError, OverflowError):
                continue

    if not records:
        return False, {
            "status": "new_candle_quote_unavailable",
            "candle_from": candle_from,
            "second_from_candle_open": round(second, 3),
        }

    _, candle_open, latest_price = max(records, key=lambda item: item[0])
    drift_pct = abs(latest_price - candle_open) / candle_open * 100.0
    max_open_drift_pct = 0.01
    price_near_open = drift_pct <= max_open_drift_pct
    details = {
        "status": "opening_price_validated" if price_near_open else "price_already_displaced",
        "source": "single_realtime_candle_snapshot",
        "candle_from": candle_from,
        "second_from_candle_open": round(time.time() - candle_from, 3),
        "direction": str(direction).lower(),
        "open_price": round(candle_open, 8),
        "price_at_validation": round(latest_price, 8),
        "open_drift_pct": round(drift_pct, 6),
        "maximum_open_drift_pct": max_open_drift_pct,
        "waited_for_intrabar_samples": False,
    }
    return bool(price_near_open), details


def ejecutar(par, direccion, signal_direction, fuerza, tipo, entry_reference_price=None, features=None):
    global WORKER_PAUSED, TRADING_ENABLED
    if WORKER_PAUSED:
        logging.info("MODO PAUSA: señal %s %s descartada; Worker pausado desde el panel.", par, direccion.upper())
        return False
    if not TRADING_ENABLED:
        logging.info("MODO OBSERVACION: senal %s %s descartada para ejecucion; TRADING_ENABLED=false.", par, direccion.upper())
        tg(f"🧪 SEÑAL EN OBSERVACIÓN | {par} | {direccion.upper()}\nNo se envió ninguna orden. El aprendizaje sombra continúa.")
        return False

    risk_ok, risk_reason = risk_guard()
    if not risk_ok:
        logging.warning("FRENO DE RIESGO | %s | %s", par, risk_reason)
        tg(f"🛑 ORDEN BLOQUEADA POR PROTECCIÓN DE RIESGO\nPar: {par}\nDirección analizada: {direccion.upper()}\nMotivo: {risk_reason}")
        return False

    features = dict(features or {})
    entry_structure = features.get("entry_structure") if isinstance(features.get("entry_structure"), dict) else {}
    strategy_mode = str(features.get("strategy_mode") or features.get("strategy") or "").upper()
    candidate_direction = str(features.get("candidate_direction") or "").lower()
    execution_direction = str(features.get("execution_direction") or "").lower()
    expected_structure = "REVERSIÓN ALCISTA" if str(direccion).lower() == "call" else "REVERSIÓN BAJISTA"
    market_structure = str(entry_structure.get("market_structure") or "").upper()

    try:
        price_close = float(entry_structure.get("close", 0.0) or 0.0)
        strategy_score = float(features.get("score", fuerza))
    except (TypeError, ValueError, OverflowError):
        logging.warning(
            "BLOQUEO_FINAL_ESTRATEGIA | par=%s | motivo=datos_de_señal_no_numéricos",
            par
        )
        return False

    strategy_signal_valid = (
        features.get("execution_ready") is True
        and strategy_mode in {"CONTINUIDAD", "RUPTURA", "REVERSIÓN", "PULLBACK", "CONFLUENCIA"}
        and strategy_mode == ACTIVE_STRATEGY
        and candidate_direction == str(direccion).lower()
        and execution_direction == str(direccion).lower()
        and features.get("weakness_confirmed") is True
        and features.get("reversal_confirmed") is True
        and market_structure.startswith(("REVERSIÓN", "CONTINUIDAD", "RUPTURA", "PULLBACK", "CONFLUENCIA"))
        and math.isfinite(price_close) and price_close > 0.0
        and math.isfinite(strategy_score) and strategy_score >= MIN_EXECUTION_SCORE
    )
    if not strategy_signal_valid:
        logging.warning(
            "BLOQUEO_FINAL_ESTRATEGIA | par=%s | dirección=%s | lista=%s | "
            "modo=%s | candidata=%s | dirección_ejecución=%s | score=%s | "
            "estructura=%s | motivo=%s",
            par, str(direccion).upper(), features.get("execution_ready"),
            strategy_mode, candidate_direction, execution_direction,
            strategy_score, market_structure,
            features.get("execution_block_reason", "validación_de_señal_no_superada")
        )
        return False

    logging.info(
        "ENTRY_STRATEGY_CONFIRMED | par=%s | dirección=%s | score=%.1f | "
        "estructura=%s | EMA100_CCI20=informativos | RSI14=no_requerido",
        par, str(direccion).upper(), strategy_score, market_structure
    )

    opening_valid, opening_details = live_entry_open_confirmation(par, direccion)
    logging.info(
        "ENTRY_OPEN_PRICE_VALIDATION | par=%s | dirección=%s | válido=%s | detalle=%s",
        par, str(direccion).upper(), opening_valid,
        json.dumps(opening_details, ensure_ascii=False, default=str, separators=(",", ":"))
    )
    if not opening_valid:
        logging.warning(
            "BLOQUEO_ENTRADA_TARDIA_O_PRECIO_DESPLAZADO | par=%s | dirección=%s | motivo=%s",
            par, str(direccion).upper(), opening_details.get("status", "unavailable")
        )
        return False

    entry_epoch = time.time()
    entry_second = round(entry_epoch % TIMEFRAME, 3)
    features["entry_timing"] = {
        "timeframe": "M2",
        "attempt_epoch": round(entry_epoch, 3),
        "second_from_candle_open": entry_second,
        "entry_window_start": ENTRY_START,
        "entry_window_end_exclusive": ENTRY_END,
        "open_price": opening_details.get("open_price"),
        "price_at_validation": opening_details.get("price_at_validation"),
        "open_drift_pct": opening_details.get("open_drift_pct"),
        "within_configured_open_window": None,
        "note": "Sin límite horario de entrada; se conserva validación de cotización y desplazamiento del precio.",
    }
    logging.info(
        "ENTRY_STRUCTURE_EXECUTION | par=%s | direccion=%s | segundo_apertura=%.3f | "
        "ventana_ok=%s | estructura=%s",
        par, direccion.upper(), entry_second,
        features["entry_timing"]["within_configured_open_window"],
        json.dumps(features.get("entry_structure", {}), ensure_ascii=False, default=str, separators=(",", ":"))
    )
    try:
        estado, id_op = iq.buy(BASE_AMOUNT, par, direccion, EXPIRATION)
    except Exception as exc:
        logging.exception("Error enviando orden a IQ Option.")
        save_trade(
            None, par, signal_direction, direccion, fuerza, tipo, False,
            reject_reason=f"Exception: {exc}",
            entry_reference_price=entry_reference_price, features=features
        )
        tg(
            f"❌ ERROR AL ENVIAR ORDEN\nPar: {par}\n"
            f"Dirección: {direccion.upper()}\nDetalle: {str(exc)[:250]}"
        )
        return False

    if estado and id_op is not None and str(id_op).strip():
        global LAST_BROKER_ACK
        LAST_BROKER_ACK = {
            "order_id": str(id_op), "pair": str(par),
            "direction": str(direccion).upper(), "amount": float(BASE_AMOUNT),
            "accepted_at": int(time.time()), "source": "iq.buy_ack"
        }
        opened_record = _socket_option_record("socket_option_opened", id_op)
        entry_found = _extract_named_broker_price(
            [opened_record], BROKER_ENTRY_PRICE_FIELDS
        )
        actual_entry_price = entry_found[0] if entry_found else None
        entry_price_source = entry_found[1] if entry_found else None
        logging.info(
            "OPERACIÓN ACEPTADA | %s | %s | ID=%s | importe=%.2f | expiración=%ss | cuenta=PRACTICE",
            direccion.upper(), par, id_op, BASE_AMOUNT, EXPIRATION * 60
        )
        logging.info(
            "PRECIO_ENTRADA_BROKER | id=%s | precio=%s | fuente=%s | estado=%s | referencia_vela=%s",
            id_op,
            actual_entry_price if actual_entry_price is not None else "no_disponible",
            entry_price_source or "no_disponible",
            "confirmado" if actual_entry_price is not None else "pendiente_de_confirmacion_en_liquidacion",
            entry_reference_price if entry_reference_price is not None else "no_disponible",
        )
        save_trade(
            id_op, par, signal_direction, direccion, fuerza, tipo, True,
            entry_reference_price=entry_reference_price, features=features,
            actual_entry_price=actual_entry_price, entry_price_source=entry_price_source
        )
        limit_state = get_operation_limit_state()
        max_operations = int(limit_state.get("max_operations", 0) or 0)
        operations_executed = int(limit_state.get("operations_executed", 0) or 0)
        limit_reached = bool(max_operations and operations_executed >= max_operations)
        tg(
            ("🛑 LÍMITE DE OPERACIONES ALCANZADO; BOT DETENIDO AUTOMÁTICAMENTE\n"
             if limit_reached else "✅ ENTRADA EJECUTADA\n")
            + f"ID: {id_op}\n"
            + f"Operaciones aceptadas: {operations_executed}/"
            + (str(max_operations) if max_operations else "sin límite")
            + "\n\n"
            + f"Par: {par}\n"
            + f"Dirección ejecutada: {direccion.upper()}\n"
            + f"Señal original: {signal_direction.upper()}\n"
            + f"Importe: {BASE_AMOUNT}\n"
            + f"Expiración: {EXPIRATION} minuto(s)\n"
            + f"Índice del análisis: {float(fuerza):.0f}/100\n"
            + f"Estrategia: {tipo}\n"
            + f"ID: {id_op}"
        )
        return True
    else:
        logging.error("Orden rechazada o sin acuse verificable | %s | %s | estado=%s | id=%s",
                      direccion.upper(), par, estado, id_op)
        rejection_reason = str(id_op) if id_op is not None else "IQ Option no devolvió un ID de orden verificable."
        save_trade(
            None, par, signal_direction, direccion, fuerza, tipo, False,
            reject_reason=rejection_reason,
            entry_reference_price=entry_reference_price, features=features
        )
        tg(
            f"⛔ ORDEN RECHAZADA\nPar: {par}\n"
            f"Dirección solicitada: {direccion.upper()}\n"
            f"Índice del análisis: {float(fuerza):.0f}/100\n"
            f"Motivo devuelto: {rejection_reason[:250]}"
        )
        return False


def run():
    """Analiza exclusivamente diez activos OTC M2 con reloj sincronizado."""
    global SEÑAL, ULTIMA_VELA, ULTIMA_VELA_ANALIZADA, PAIR_ROTATION_INDEX, PANEL_EXECUTION_REQUEST

    start_telegram()

    # Publicar el estado del proceso al panel desde el arranque, sin esperar
    # a que IQ Option complete el login o la inicialización de la base local.
    threading.Thread(target=heartbeat_worker, name="heartbeat", daemon=True).start()
    logging.info("PANEL_HEARTBEAT_START | iniciado_antes_de_iq_connect=true")

    connect()
    init_database()
    # Recalcular el informe descriptivo con todas las operaciones aceptadas y
    # liquidadas cada vez que arranca el Worker. Las pendientes se excluyen y
    # el informe no modifica por sí solo las reglas de ejecución.
    if local_conn is not None:
        try:
            startup_learning_report = report_condition_learning(local_conn, min_samples=5)
            logging.info(
                "APRENDIZAJE_INICIO_ACTUALIZADO | muestras=%s | condiciones=%s | estado=%s",
                int(startup_learning_report.get("settled_samples", 0) or 0),
                int(startup_learning_report.get("eligible_conditions", 0) or 0),
                str(startup_learning_report.get("status", "unavailable")),
            )
        except Exception:
            logging.exception("APRENDIZAJE_INICIO_FALLIDO | se conserva el último informe disponible")
    else:
        logging.warning("APRENDIZAJE_INICIO_OMITIDO | ledger_sqlite=no_disponible")
    if REDIS_URL:
        redis_connect()

    # Resolver el universo OTC antes del primer límite M2. Así el ciclo de
    # apertura reutiliza un catálogo caliente y no espera la consulta de activos.
    logging.info("PRECALENTAMIENTO_UNIVERSO_OTC | inicio=true")
    warm_pairs = get_all_available_pairs()
    if warm_pairs:
        logging.info(
            "PRECALENTAMIENTO_UNIVERSO_OTC | confirmado=%s | pares=%s",
            len(warm_pairs), warm_pairs
        )
    else:
        logging.warning(
            "PRECALENTAMIENTO_UNIVERSO_OTC | confirmado=%s/%s | se reintentará en el ciclo M2",
            len(warm_pairs), OTC_REQUIRED_PAIRS
        )
    stream_ready = start_candle_streams(warm_pairs) if warm_pairs else False
    logging.info("CANDLE_STREAM_PREWARM | activo=%s", stream_ready)

    threading.Thread(target=intrabar_worker, name="intrabar-sampler", daemon=True).start()
    logging.info(
        "Bot listo | OTC TURBO | pares requeridos=%s | máximo %s orden(es) por minuto | "
        "motor adaptativo OHLC M2 exclusivamente | PRACTICE | trading_habilitado=%s | "
        "PostgreSQL=deshabilitado | ledger=SQLite local | expiración=%s periodo(s) de dos minutos | "
        "aprendizaje histórico=solo lectura no disponible sin PostgreSQL.",
        OTC_REQUIRED_PAIRS, MAX_TRADES_PER_PERIOD, TRADING_ENABLED, EXPIRATION
    )
    tg("🤖 BOT IQ OPTION M2 INICIADO\nCuenta: PRACTICE\nMercado: SOLO OTC TURBO\n"
       "Universo: diez OTC abiertos y compatibles; si no se confirman los diez, no se opera.\n"
       "Memoria: cada vela cerrada y su secuencia siguiente. Aprendizaje/evolución: solo observación.\n"
       f"Trading habilitado: {TRADING_ENABLED}.\n"
       f"Expiración: {EXPIRATION} periodo(s) de dos minutos.")

    while True:
        try:
            # Revisa liquidaciones de forma continua, incluso entre ciclos de análisis.
            # settle_pending_trades aplica su propio intervalo de 10 s y se ejecuta
            # en un hilo aislado para no bloquear la lectura ni la ejecución de velas.
            schedule_settlement_check()
            if WORKER_PAUSED:
                time.sleep(0.5)
                continue
            global LAST_EVOLUTION_CHECK
            if False and EVOLUTION_ENABLED and db_conn is not None and time.time() - LAST_EVOLUTION_CHECK >= EVOLUTION_INTERVAL:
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
            current_period = int(local_epoch // TIMEFRAME)
            seconds = int(local_epoch % TIMEFRAME)
            schedule_daily_stats_check()

            if REDIS_URL and redis_client is None:
                logging.info("DIAGNÓSTICO | intentando reconectar Redis sin detener M2.")
                redis_connect()

            if (ANALYSIS_START <= seconds < ENTRY_END) and current_period != ULTIMA_VELA_ANALIZADA:
                logging.info(
                    "INICIO CICLO M2 | minuto_epoch=%s | segundo=%s | fuente_reloj=UTC_RAILWAY",
                    current_period, seconds
                )
                ULTIMA_VELA_ANALIZADA = current_period
                schedule_settlement_check()

                logging.info("ETAPA 1/4 | validando catálogo OTC TURBO.")
                pairs = get_all_available_pairs()
                logging.info("ETAPA 1/4 COMPLETADA | pares_confirmados=%s", len(pairs))
                if not pairs:
                    logging.warning(
                        "CICLO M2 SIN PARES | no se confirmó ningún par normal compatible; "
                        "se reintentará en el siguiente minuto."
                    )
                    time.sleep(0.25)
                    continue

                offset = PAIR_ROTATION_INDEX % len(pairs)
                ordered_pairs = pairs[offset:] + pairs[:offset]
                PAIR_ROTATION_INDEX = (offset + 1) % len(pairs)
                ordered_pairs = ordered_pairs[:MAX_PARES] if MAX_PARES > 0 else ordered_pairs
                # Si la sesión IQ cambió por reconexión, sembrar y suscribir
                # el stream fuera del camino de compra; este ciclo queda en observación.
                if (
                    CANDLE_STREAM_ENABLED and iq is not None
                    and CANDLE_STREAM_API_ID != id(iq)
                    and CANDLE_STREAM_ATTEMPTED_API_ID != id(iq)
                ):
                    start_candle_streams(ordered_pairs)
                stream_mode_this_cycle = bool(
                    CANDLE_STREAM_MODE and iq is not None
                    and CANDLE_STREAM_API_ID == id(iq)
                    and set(ordered_pairs).issubset(CANDLE_STREAM_ACTIVE)
                )
                logging.info("CANDLE_SOURCE_M2 | modo=%s", "STREAM" if stream_mode_this_cycle else "GET_CANDLES")
                # Sincroniza el resumen de la vela que acaba de cerrar antes de leer
                # señales; no espera al siguiente tick del socket ni amplía ENTRY_END.
                closed_candle_from = current_period * TIMEFRAME - TIMEFRAME
                if stream_mode_this_cycle:
                    finalize_intrabar_boundary(ordered_pairs, closed_candle_from)
                trades_this_minute = 0
                analyzed = 0
                signals = 0
                logging.info(
                    "ETAPA 2/4 | iniciando lectura M2 | pares=%s | primer_par=%s",
                    len(ordered_pairs), ordered_pairs[0]
                )

                candidates_to_trade = []
                analysis_started_at = time.monotonic()
                # El stream ya mantiene OHLC en memoria: preparar snapshots de todos
                # los pares en paralelo reduce la latencia de lectura sin hacer
                # llamadas concurrentes de red ni tocar el orden de validación/órdenes.
                stream_candle_cache = {}
                if stream_mode_this_cycle:
                    prefetch_started = time.monotonic()
                    prefetch_workers = min(12, max(2, len(ordered_pairs)))
                    with ThreadPoolExecutor(max_workers=prefetch_workers, thread_name_prefix="m2-stream-read") as pool:
                        futures = {
                            pair: pool.submit(get_stream_df, pair, int(time.time()))
                            for pair in ordered_pairs
                        }
                        for pair in ordered_pairs:
                            try:
                                stream_candle_cache[pair] = futures[pair].result(timeout=2.5)
                            except Exception as exc:
                                logging.warning("M2_STREAM_PREFETCH_FAILED | par=%s | error=%s", pair, str(exc)[:160])
                                stream_candle_cache[pair] = pd.DataFrame()
                    logging.info(
                        "M2_STREAM_PREFETCH | pares=%s | workers=%s | duracion_ms=%.1f",
                        len(ordered_pairs), prefetch_workers,
                        (time.monotonic() - prefetch_started) * 1000.0
                    )
                for index, pair in enumerate(ordered_pairs, start=1):
                    now = int(time.time())
                    if now // TIMEFRAME != current_period:
                        logging.info(
                            "CICLO M2 | se alcanzó el siguiente minuto después de %s/%s pares.",
                            index - 1, len(ordered_pairs)
                        )
                        break

                    logging.info("LECTURA M2 | par=%s | progreso=%s/%s", pair, index, len(ordered_pairs))
                    try:
                        df = stream_candle_cache.get(pair, pd.DataFrame()) if stream_mode_this_cycle else get_df(pair, now)
                        if df is None or len(df) < 110:
                            received = 0 if df is None else len(df)
                            reason = f"Se requieren 110 velas M2 cerradas para calcular EMA100 y RSI14; recibidas: {received}."
                            logging.warning("%s: %s", pair, reason)
                            send_pair_analysis(pair, df, None, {"reasons": [reason], "received_candles": received, "required_candles": 110})
                            continue

                        # Las velas se analizan en memoria; no se persisten en PostgreSQL.
                        analyzed += 1
                        ai_features = extract_features(df)
                        evo_cfg = active_config(db_conn) if EVOLUTION_ENABLED and db_conn is not None else {}
                        candle_from = candle_epoch(df.iloc[-1])
                        intrabar_observation = get_intrabar_observation(pair, candle_from)
                        # Diagnóstico y señal salen de una sola evaluación M2.
                        # Antes se ejecutaba _analyze dos veces por cada par.
                        analysis_result = analyze_selected_strategy(
                            df, selected=ACTIVE_STRATEGY, config=evo_cfg,
                            intrabar_observation=intrabar_observation
                        ) or {}
                        signal = analysis_result.pop("signal", None)
                        diag = analysis_result
                        # CSI clásico requiere margen, comisión y valor monetario del punto.
                        # IQ Option Turbo no expone esos datos; registramos componentes
                        # Wilder y un proxy normalizado, solo en observación, sin alterar score.
                        try:
                            diag["csi_metrics"] = calculate_csi_components(df, period=14)
                        except Exception:
                            logging.exception("No se pudo calcular CSI/ADXR/ATR para %s", pair)
                            diag["csi_metrics"] = {
                                "status": "calculation_error", "csi": None,
                                "csi_classic": None, "csi_proxy": None,
                                "adxr": None, "atr": None, "atr_pct": None,
                                "directional_bias": None, "confirmed": False,
                                "score_adjustment": 0.0,
                                "use": "shadow_observation_only",
                            }
                        # CSI clásico no está disponible en Turbo y el proxy no tiene
                        # escala calibrada. Se calcula y registra en sombra, pero nunca
                        # bloquea una señal hasta validar su escala con datos suficientes.
                        if signal:
                            diag["csi_entry_filter"] = csi_entry_filter(
                                signal[0], diag.get("csi_metrics") or {}
                            )
                            diag["csi_history_policy"] = csi_history_policy(
                                local_conn, pair, signal[0], diag.get("csi_metrics") or {}, min_samples=5
                            )
                            diag["csi_execution_effect"] = "shadow_only_uncalibrated_proxy"
                        # Telemetría visual; refleja la señal de estructura sin bloqueo CSI.
                        try:
                            rows = df.tail(120)[["from", "open", "high", "low", "close"]].to_dict("records")
                            live_candle = None
                            try:
                                live_feed = iq.get_realtime_candles(pair, TIMEFRAME) if iq is not None else {}
                                if isinstance(live_feed, dict) and live_feed:
                                    live_items = []
                                    for live_key, live_value in live_feed.items():
                                        if not isinstance(live_value, dict):
                                            continue
                                        live_from = int(float(live_value.get("from", live_key)))
                                        if live_from > 10**12:
                                            live_from //= 1000
                                        live_items.append({
                                            "from": live_from,
                                            "open": float(live_value["open"]),
                                            "high": float(live_value.get("max", live_value.get("high"))),
                                            "low": float(live_value.get("min", live_value.get("low"))),
                                            "close": float(live_value["close"]),
                                            "forming": live_from + TIMEFRAME > int(time.time()),
                                        })
                                    if live_items:
                                        live_candle = max(live_items, key=lambda item: item["from"])
                            except Exception:
                                logging.debug("PANEL_LIVE_CANDLE_UNAVAILABLE | par=%s", pair)
                            chart_rows = list(rows)
                            if live_candle and (not chart_rows or int(chart_rows[-1]["from"]) != live_candle["from"]):
                                chart_rows.append(live_candle)
                            elif live_candle and chart_rows:
                                chart_rows[-1] = live_candle
                            # Estado operativo por par: una orden aceptada sin liquidar
                            # tiene prioridad visual sobre la señal que pudo originarla.
                            pair_trades = [
                                trade for trade in get_recent_panel_trades(50)
                                if str(trade.get("pair") or "").upper() == str(pair).upper()
                                and str(trade.get("status") or "").lower() == "accepted"
                                and trade.get("outcome") is None
                            ]
                            pending_trade = pair_trades[0] if pair_trades else None
                            signal_active = bool(signal)
                            trade_state = "order_pending" if pending_trade else ("signal_active" if signal_active else "idle")
                            snapshot = {
                                "updated_at": time.time(),
                                "data_source": "IQ_OPTION_WORKER_REALTIME_CANDLES",
                                "timeframe_seconds": int(TIMEFRAME),
                                "candles": [
                                    {"from": int(row["from"]), "open": float(row["open"]),
                                     "high": float(row["high"]), "low": float(row["low"]),
                                     "close": float(row["close"]),
                                     **({"forming": bool(row.get("forming", False))} if "forming" in row else {})}
                                    for row in chart_rows
                                ],
                                "csi_metrics": diag.get("csi_metrics") or {},
                                "last_analysis": {
                                    "direction": (signal[0] if signal else diag.get("candidate_direction")),
                                    "candidate_direction": diag.get("candidate_direction"),
                                    "signal_active": signal_active,
                                    "trade_state": trade_state,
                                    "pending_order": ({
                                        "order_id": pending_trade.get("order_id"),
                                        "direction": pending_trade.get("direction"),
                                        "created_at": pending_trade.get("created_at"),
                                        "amount": pending_trade.get("amount"),
                                        "status": pending_trade.get("status"),
                                    } if pending_trade else None),
                                    "signal_type": ("CALL" if signal and str(signal[0]).lower() == "call" else "PUT" if signal else "NONE"),
                                    "signal_candle_from": int(candle_from) if signal else None,
                                    "score": diag.get("score"),
                                    "structure": diag.get("market_structure"),
                                    "reasons": (diag.get("reasons") or [])[:4],
                                },
                            }
                            with PANEL_MARKET_STATE_LOCK:
                                PANEL_MARKET_STATE[str(pair)] = snapshot
                        except Exception:
                            logging.exception("PANEL_MARKET_TELEMETRY_FAILED | par=%s", pair)

                        if diag.get("candidate_logic") in {"RUPTURA_ALCISTA", "RUPTURA_BAJISTA"}:
                            logging.info(
                                "BREAKOUT_EXHAUSTION_FILTER | par=%s | dirección=%s | bloqueada=%s | "
                                "riesgo=%s/5 | banderas=%s | espacio_rangos=%s | motivo=%s",
                                pair, diag.get("candidate_direction"),
                                diag.get("breakout_exhaustion_guard_blocked", False),
                                diag.get("breakout_exhaustion_risk_score", 0),
                                diag.get("breakout_exhaustion_flags", {}),
                                diag.get("breakout_exhaustion_room_ranges"),
                                diag.get("breakout_exhaustion_guard_reason", "")
                            )

                        try:
                            if db_conn is not None:
                                resolve_shadow_signals(db_conn, pair, df)
                        except Exception:
                            logging.exception("No se pudo resolver aprendizaje sombra de %s.", pair)

                        diag["intrabar_observation"] = intrabar_observation
                        csi_log = diag.get("csi_metrics") or {}
                        logging.info(
                            "CSI_ANALYSIS | par=%s | estado=%s | CSI_clasico=%s | CSI_proxy=%s | señal=%s | proxy_confirmado=%s | "
                            "ADXR=%s | ATR=%s | ATR_pct=%s | actividad=%s | sesgo_DI=%s | "
                            "confirmado=%s | uso=%s",
                            pair, csi_log.get("status"), csi_log.get("csi_classic"),
                            csi_log.get("csi_proxy"), csi_log.get("signal"),
                            csi_log.get("proxy_confirmed"), csi_log.get("adxr"),
                            csi_log.get("atr"), csi_log.get("atr_pct"),
                            csi_log.get("activity_ratio"), csi_log.get("directional_bias"),
                            csi_log.get("confirmed"), csi_log.get("use")
                        )
                        save_m5_telemetry(pair, candle_from, diag)
                        # Una línea JSON por par y vela: historial M2 completo recibido
                        # más diagnóstico intravela asociado, para exportación y análisis.
                        if os.getenv("CANDLE_TELEMETRY_ENABLED", "true").strip().lower() in {"1", "true", "yes", "on"}:
                            telemetry = {
                                "schema": "m2_pressure_reversal_telemetry_v2",
                                "pair": pair,
                                "candle_from": candle_from,
                                "received_candles": int(len(df)),
                                "candles": df.tail(5).to_dict("records"),
                                "intrabar": intrabar_observation,
                                "analysis": {
                                    "strategy_mode": diag.get("strategy_mode", "PRESION_DEBILIDAD_REVERSAL_M2"),
                                    "trend_direction": diag.get("trend_direction"),
                                    "trend_confirmed": diag.get("trend_confirmed", False),
                                    "continuity_confirmed": diag.get("continuity_confirmed", False),
                                    "continuity_score": diag.get("continuity_score"),
                                    "candidate_direction": diag.get("candidate_direction"),
                                    "score": diag.get("score"),
                                    "aligned_candles": diag.get("aligned_candles"),
                                    "context_candles": diag.get("context_candles"),
                                    "trend_efficiency": diag.get("trend_efficiency"),
                                    "last_force_pct": diag.get("last_force_pct"),
                                    "entry_structure": diag.get("entry_structure", {}),
                                    "reasons": diag.get("reasons", []),
                                    "intrabar_metrics": diag.get("intrabar_metrics", {}),
                                    "csi_metrics": diag.get("csi_metrics", {}),
                                    "csi_guard_blocked": diag.get("csi_guard_blocked", False),
                                },
                            }
                            logging.info(
                                "M2_CANDLE_TELEMETRY | %s",
                                json.dumps(telemetry, ensure_ascii=False, separators=(",", ":"), default=str)
                            )
                            logging.info(
                                "M2_CONTINUITY_STRUCTURE | par=%s | vela=%s | estructura=%s",
                                pair, candle_from,
                                json.dumps(diag.get("entry_structure", {}), ensure_ascii=False,
                                           separators=(",", ":"), default=str)
                            )
                        logging.info(
                            "INTRABAR_CONTEXT | par=%s | vela=%s | estado=%s | muestras=%s | "
                            "cambios_direccion=%s | rango_pct=%s | eficiencia=%s | "
                            "bloqueada=%s | penalizacion=%s | motivo=%s",
                            pair, candle_from, intrabar_observation.get("status"),
                            intrabar_observation.get("samples", 0),
                            intrabar_observation.get("direction_changes", 0),
                            intrabar_observation.get("range_pct", "N/D"),
                            intrabar_observation.get("path_efficiency", "N/D"),
                            diag.get("intrabar_guard_blocked", False),
                            diag.get("intrabar_penalty", 0.0),
                            diag.get("intrabar_guard_reason", "")
                        )
                        # Registrar también las candidatas que el nuevo guard deja
                        # en observación. Así se podrá medir qué habría ocurrido
                        # sin convertirlas en órdenes ni contaminar el P&L real.
                        candidate_direction = (
                            signal[0] if signal else
                            diag.get("candidate_direction") or
                            ((diag.get("candidates") or [{}])[0].get("direction")) or
                            "none"
                        )
                        try:
                            if db_conn is not None:
                                record_features(db_conn, pair, candle_from, candidate_direction, diag)
                        except Exception:
                            logging.exception("No se pudieron registrar features de %s.", pair)

                        if not signal:
                            if diag.get("continuation_guard"):
                                logging.info(
                                    "CONTINUATION_GUARD | par=%s | dirección=%s | lógica=%s | motivo=%s",
                                    pair, diag.get("candidate_direction"),
                                    diag.get("candidate_logic"),
                                    diag.get("continuation_guard_reason")
                                )
                                # Guardar la candidata bloqueada como operación sombra.
                                # Se resolverá con la siguiente vela M2, sin enviar orden
                                # ni mezclar su resultado con el P&L real del broker.
                                blocked_candidate = next(
                                    (item for item in (diag.get("candidates") or [])
                                     if item.get("blocked_by_guard")),
                                    None
                                )
                                shadow_direction = str(
                                    (blocked_candidate or {}).get("direction")
                                    or diag.get("candidate_direction") or ""
                                ).lower()
                                shadow_score = float(
                                    (blocked_candidate or {}).get("score")
                                    or diag.get("score") or 0.0
                                )
                                if db_conn is not None and shadow_direction in {"call", "put"} and candle_from:
                                    try:
                                        record_shadow_signal(
                                            db_conn, pair, candle_from, shadow_direction,
                                            shadow_score, float(df.iloc[-1]["close"]), diag
                                        )
                                        logging.info(
                                            "GUARDED_SIGNAL_SHADOW | par=%s | dirección=%s | score=%.1f | sin_orden=true",
                                            pair, shadow_direction, shadow_score
                                        )
                                    except Exception:
                                        logging.exception(
                                            "No se pudo registrar la señal bloqueada en sombra para %s.",
                                            pair
                                        )
                            send_pair_analysis(pair, df, None, diag)
                            logging.info("ANÁLISIS COMPLETADO | %s | sin señal", pair)
                            continue

                        direction, force, strategy_name = signal
                        force = float(force)
                        base_force = force
                        history_adjustment, history_samples, history_rate = local_adaptive_score_adjustment(
                            pair, direction
                        )
                        # Pausa combinaciones con evidencia adversa reciente; la muestra
                        # mínima evita descartar estrategias por una racha corta aislada.
                        history_guard = {"blocked": False, "samples": history_samples}
                        if local_conn is not None:
                            with LOCAL_DB_LOCK:
                                recent_rows = local_conn.execute(
                                    """SELECT outcome FROM worker_trades
                                       WHERE status='accepted' AND outcome IN ('win', 'loss')
                                         AND pair=? AND direction=?
                                       ORDER BY closed_at DESC LIMIT 12""",
                                    (str(pair), str(direction).lower()),
                                ).fetchall()
                            history_guard = history_guard_decision(
                                [row[0] for row in recent_rows],
                                min_samples=4, max_win_rate=0.55, consecutive_losses=4
                            )
                        diag["history_guard"] = history_guard
                        if history_guard.get("blocked"):
                            logging.warning(
                                "HISTORIAL_BLOQUEA_ENTRADA | par=%s | dirección=%s | "
                                "muestras=%s | acierto=%.1f%% | racha_perdidas=%s | motivo=%s",
                                pair, direction.upper(), history_guard.get("samples", 0),
                                history_guard.get("win_rate_pct", 0.0),
                                history_guard.get("consecutive_losses", 0),
                                history_guard.get("reason", "")
                            )
                            send_pair_analysis(pair, df, None, diag)
                            continue
                        force = max(0.0, min(100.0, force + history_adjustment))
                        diag["local_history_adjustment"] = history_adjustment
                        diag["local_history_samples"] = history_samples
                        diag["local_history_smoothed_win_rate"] = history_rate
                        diag["score"] = round(force, 1)
                        diag["force_pct"] = round(force, 1)
                        diag["confidence"] = round(force, 1)
                        if force < MIN_EXECUTION_SCORE:
                            logging.info(
                                "HISTORIAL_SCORE_FILTRA_ENTRADA | par=%s | dirección=%s | "
                                "score_base=%.1f | ajuste=%+.2f | score_final=%.1f | mínimo=%.1f",
                                pair, direction.upper(), base_force, history_adjustment,
                                force, MIN_EXECUTION_SCORE
                            )
                            send_pair_analysis(pair, df, None, diag)
                            continue
                        if history_samples >= 3:
                            logging.info(
                                "ADAPTIVE_LOCAL_SCORE | par=%s | dirección=%s | muestras=%s | "
                                "tasa_suavizada=%.1f%% | score_base=%.1f | ajuste=%+.2f | score_final=%.1f",
                                pair, direction.upper(), history_samples, history_rate,
                                base_force, history_adjustment, force
                            )
                        ai_prediction = predict_shadow(db_conn, ai_features) if (db_conn is not None and ai_features) else {"status":"disabled_without_postgresql"}
                        if ai_prediction.get("status") == "shadow_only":
                            logging.info("IA SOMBRA | par=%s | score_win=%s%% | muestras=%s | no autoriza operaciones",
                                         pair, ai_prediction.get("win_score_pct"), ai_prediction.get("samples"))
                        global LAST_AI_FEATURES, LAST_AI_CANDLE
                        LAST_AI_FEATURES = ai_features
                        signals += 1
                        LAST_AI_CANDLE = candle_from
                        entry_price = float(df.iloc[-1]["close"])
                        try:
                            if db_conn is not None:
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
                        if local_conn is not None:
                            try:
                                with LOCAL_DB_LOCK:
                                    local_conn.execute(
                                        "INSERT OR IGNORE INTO worker_signals VALUES (?, ?, ?, ?, ?, ?)",
                                        ("|".join(map(str, key)), pair, direction.lower(), force, strategy_name, time.time())
                                    )
                                    local_conn.commit()
                            except Exception:
                                logging.exception("No se pudo registrar señal en ledger local.")
                        candidates_to_trade.append({
                            "pair": pair, "direction": direction.lower(),
                            "signal_direction": direction, "score": force,
                            "strategy": strategy_name, "df": df, "key": key,
                            "diag": diag, "candle_from": candle_from,
                        })
                        logging.info(
                            "CANDIDATA_GLOBAL | par=%s | dirección=%s | score=%.1f | lógica=%s",
                            pair, direction.upper(), force, strategy_name
                        )

                    except Exception:
                        logging.exception("Error analizando el par %s; se continúa con el siguiente.", pair)
                        continue

                logging.info(
                    "M2_ANALYSIS_BATCH | pares_validos=%s/%s | duracion_ms=%.1f | fuente=%s",
                    analyzed, len(ordered_pairs),
                    (time.monotonic() - analysis_started_at) * 1000.0,
                    "STREAM" if stream_mode_this_cycle else "GET_CANDLES"
                )

                # El universo solo queda habilitado si todos los pares seleccionados
                # entregaron al menos 50 velas M2 válidas en este mismo ciclo.
                if analyzed != len(ordered_pairs):
                    logging.error(
                        "OTC_PREFLIGHT_INCOMPLETO | requeridos=%s | pares_seleccionados=%s | "
                        "pares_con_velas_validas=%s | trading_bloqueado=true",
                        OTC_REQUIRED_PAIRS, len(ordered_pairs), analyzed
                    )
                    candidates_to_trade.clear()

                # Ordenar por puntuación y probar hasta tres candidatas. Una señal
                # que falle la confirmación final no debe descartar automáticamente
                # las demás señales válidas del mismo ciclo M2.
                if candidates_to_trade:
                    ranked_candidates = sorted(
                        candidates_to_trade, key=lambda item: item["score"], reverse=True
                    )
                    max_candidate_attempts = len(ranked_candidates)
                    accepted_count = 0
                    global BATCH_EXECUTION_ACTIVE, BATCH_EXECUTION_PERIOD
                    BATCH_EXECUTION_ACTIVE = True
                    BATCH_EXECUTION_PERIOD = current_period
                    for candidate_rank, best in enumerate(ranked_candidates, start=1):
                        pair = best["pair"]
                        key = best["key"]
                        with PANEL_EXECUTION_LOCK:
                            panel_request = dict(PANEL_EXECUTION_REQUEST) if PANEL_EXECUTION_REQUEST else None
                        if panel_request and time.time() - float(panel_request.get("requested_at", 0)) > 30:
                            with PANEL_EXECUTION_LOCK:
                                PANEL_EXECUTION_REQUEST = None
                            panel_request = None
                        if panel_request and (str(panel_request.get("pair")) != str(pair).upper() or str(panel_request.get("direction")) != str(best["direction"]).lower() or int(panel_request.get("candle_from", 0)) != int(best["candle_from"])):
                            logging.info("PANEL_EXECUTION_REQUEST_NOT_MATCHED | par=%s | vela=%s | validación Worker conservada", pair, best["candle_from"])
                        direction = best["direction"]
                        force = best["score"]
                        strategy_name = best["strategy"]
                        logging.info(
                            "OPORTUNIDAD_M2_EVALUADA | rango=%s | candidatas=%s | par=%s | %s | score=%.1f",
                            candidate_rank, len(candidates_to_trade), pair, direction.upper(), force
                        )
                        # El catálogo de pares abiertos se validó en este ciclo.
                        opened_now = set(PARES)
                        if pair not in opened_now:
                            logging.warning("PAIR_PROFILE_BLOCK | par_no_autorizado_o_cerrado=%s", pair)
                            continue
                        if not claim_signal_once(key):
                            logging.warning("Señal duplicada o no reservada: %s", key)
                            continue

                        SEÑAL = (pair, direction, force, strategy_name, best["df"], key)
                        with PANEL_EXECUTION_LOCK:
                            if PANEL_EXECUTION_REQUEST and str(PANEL_EXECUTION_REQUEST.get("pair")) == str(pair).upper() and str(PANEL_EXECUTION_REQUEST.get("direction")) == str(direction).lower() and int(PANEL_EXECUTION_REQUEST.get("candle_from", 0)) == int(best["candle_from"]):
                                logging.warning("PANEL_REQUEST_MATCHED_WORKER_CANDIDATE | par=%s | dirección=%s | vela=%s", pair, direction.upper(), best["candle_from"])
                                PANEL_EXECUTION_REQUEST = None
                        trades_this_minute += 1
                        order_accepted = ejecutar(
                            pair, direction, best["signal_direction"], force, strategy_name,
                            entry_reference_price=float(best["df"].iloc[-1]["close"]),
                            features=best.get("diag") or {}
                        )
                        SEÑAL = None
                        if order_accepted:
                            accepted_count += 1
                            ULTIMA_VELA = current_period
                            logging.info(
                                "ORDEN_ACEPTADA_CANDIDATA_M2 | rango=%s | par=%s | score=%.1f | total_aceptadas=%s",
                                candidate_rank, pair, force, accepted_count
                            )
                        else:
                            logging.warning(
                                "CANDIDATA_M2_NO_ACEPTADA | rango=%s | par=%s | se_evalua_siguiente=%s",
                                candidate_rank, pair, candidate_rank < max_candidate_attempts
                            )
                    BATCH_EXECUTION_ACTIVE = False
                    BATCH_EXECUTION_PERIOD = None
                    logging.info("LOTE_CANDIDATAS_COMPLETADO | candidatas=%s | órdenes_aceptadas=%s",
                                 len(ranked_candidates), accepted_count)
                elif candidates_to_trade:
                    logging.warning("Candidatas M2 no ejecutadas por estado del lote.")

                logging.info(
                    "CICLO M2 FINALIZADO | analizados=%s | señales=%s | "
                    "candidatas=%s | intentos_orden=%s | universo=%s",
                    analyzed, signals, len(candidates_to_trade), trades_this_minute, len(pairs)
                )
            else:
                # Mensaje de espera de baja frecuencia para diferenciar espera normal de bloqueo.
                global LAST_WAIT_LOG
                if time.monotonic() - LAST_WAIT_LOG >= 15:
                    logging.info(
                        "ESPERANDO SIGUIENTE VENTANA M2 | segundo_periodo=%s | "
                        "proximo_ciclo_en=%ss",
                        seconds, max(0, 60 - seconds)
                    )
                    LAST_WAIT_LOG = time.monotonic()
            time.sleep(0.2)

        except Exception:
            logging.exception("ERROR EN CICLO PRINCIPAL M2; se reintentará sin reiniciar el proceso.")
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
