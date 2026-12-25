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
from learning import init_learning, record_shadow_signal, resolve_shadow_signals, shadow_pair_stats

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
BASE_AMOUNT = float(os.getenv("BASE_AMOUNT", "365"))
EXPIRATION = 1
TIMEFRAME = 60
ENTRY_START = 0
ENTRY_END = 2
ANALYSIS_START = 1
ENTRY_DEADLINE = 59  # Se permite entrar durante el minuto de la señal; nunca en un minuto posterior.

# Universo dinámico: todos los activos OTC que IQ Option confirme abiertos en TURBO.
# TURBO corresponde a opciones binarias de 1 minuto; se consulta en cada ciclo M1.
PARES_PREFERIDOS = []
MAX_PARES = 50  # Analiza hasta 50 pares OTC compatibles por ciclo M1.
MAX_TRADES_PER_MINUTE = 1  # Límite de seguridad: máximo una orden real por minuto.
PAIR_ROTATION_INDEX = 0  # Rotación round-robin para repartir primero los pares.
PARES = []  # Se actualiza con los activos abiertos detectados.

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
REDIS_ENABLED = bool(REDIS_URL)
REDIS_LAST_ATTEMPT = 0.0
LEARNING_MIN_TRADES = max(1, int(os.getenv("LEARNING_MIN_TRADES", "10")))
RESULT_CHECK_INTERVAL = 3.0
LAST_RESULT_CHECK = 0.0
LAST_IQ_RECONNECT_ATTEMPT = 0.0
LAST_HEARTBEAT = 0.0
IQ_RECONNECT_INTERVAL = max(5.0, float(os.getenv("IQ_RECONNECT_INTERVAL", "15")))
SETTLEMENT_WORKER_STARTED = False
SETTLEMENT_WORKER_STOP = threading.Event()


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
    """Encola mensajes de análisis, señales, operaciones y avisos en Telegram."""
    text_message = str(message).strip()
    if not text_message:
        return False
    if not TELEGRAM_API or not TELEGRAM_CHAT_ID:
        logging.error("Mensaje Telegram omitido: falta TELEGRAM_TOKEN o TELEGRAM_CHAT_ID.")
        return False
    chunks = []
    remaining = text_message
    while len(remaining) > 3900:
        cut = remaining.rfind("\n", 0, 3900)
        if cut < 1000:
            cut = 3900
        chunks.append(remaining[:cut])
        remaining = remaining[cut:].lstrip("\n")
    chunks.append(remaining)
    for chunk in chunks:
        try:
            TG_QUEUE.put_nowait(chunk)
        except queue.Full:
            logging.error("Cola Telegram llena; se descartó un mensaje.")
            return False
    logging.info("Telegram: %s bloque(s) agregado(s) a la cola.", len(chunks))
    return True


def start_telegram():
    if getattr(start_telegram, "started", False):
        return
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
    start_telegram.started = True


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

    if not init_learning(db_conn):
        logging.warning("Aprendizaje en observación no disponible; el bot seguirá sin modificar la estrategia.")
    logging.info("Tablas PostgreSQL, estadísticas y aprendizaje en observación listas.")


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
    force, strategy_name, accepted, reject_reason=None
):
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


def settle_pending_trades():
    """Poll accepted 1-minute orders and persist final outcomes in PostgreSQL."""
    global LAST_RESULT_CHECK
    now = time.time()
    if now - LAST_RESULT_CHECK < RESULT_CHECK_INTERVAL:
        return
    LAST_RESULT_CHECK = now
    if iq is None or not db_connect():
        return

    try:
        with db_conn.cursor() as cur:
            cur.execute(
                """SELECT iq_order_id, pair, created_at
                   FROM trade_history
                   WHERE status='accepted' AND outcome IS NULL
                     AND iq_order_id IS NOT NULL
                   ORDER BY created_at LIMIT 100"""
            )
            pending = [
                {"order_id": row[0], "pair": row[1], "created_at": row[2]}
                for row in cur.fetchall()
            ]
    except Exception:
        logging.exception("No se pudieron leer operaciones pendientes en PostgreSQL.")
        try:
            db_conn.rollback()
        except Exception:
            pass
        return

    for trade in pending:
        order_id = trade.get("order_id")
        if order_id is None:
            continue
        created = trade.get("created_at")
        try:
            if created is not None:
                if created.tzinfo is None:
                    created = created.replace(tzinfo=timezone.utc)
                age = (datetime.now(timezone.utc) - created).total_seconds()
                if age < (EXPIRATION * 60 + 5):
                    continue
            profit = iq.check_win_v4(int(order_id))
            if profit is None:
                continue
            # Algunas versiones/forks devuelven (beneficio, metadatos).
            if isinstance(profit, (tuple, list)):
                if not profit:
                    continue
                profit = profit[0]
            if profit is None:
                continue
            profit = float(profit)
            outcome = "win" if profit > 0 else ("loss" if profit < 0 else "draw")
            closed_at = datetime.now(timezone.utc)
            if db_execute(
                """UPDATE trade_history
                   SET outcome=%s, result_profit=%s, closed_at=%s
                   WHERE iq_order_id=%s AND outcome IS NULL""",
                (outcome, profit, closed_at, str(order_id)),
            ):
                logging.info(
                    "OPERACIÓN CERRADA | id=%s | par=%s | resultado=%s | beneficio=%s",
                    order_id, trade.get("pair"), outcome, profit
                )
        except Exception:
            logging.exception("No se pudo consultar/cerrar el resultado de la orden %s.", order_id)


def settlement_worker():
    """Consulta resultados fuera del bucle M1 para que una llamada lenta no lo bloquee.

    Usa una conexión PostgreSQL propia; nunca comparte el cursor/conexión principal.
    Si check_win_v4 queda esperando, solo queda detenido este hilo auxiliar.
    """
    logging.info("SETTLEMENT WORKER | iniciado en segundo plano")
    while not SETTLEMENT_WORKER_STOP.is_set():
        conn = None
        try:
            if not DATABASE_URL or psycopg2 is None or iq is None or not iq.check_connect():
                SETTLEMENT_WORKER_STOP.wait(5)
                continue
            conn = psycopg2.connect(
                DATABASE_URL,
                connect_timeout=5,
                sslmode=os.getenv("PGSSLMODE", "require"),
                options="-c statement_timeout=5000",
            )
            with conn.cursor() as cur:
                cur.execute(
                    """SELECT iq_order_id, pair, created_at FROM trade_history
                       WHERE status='accepted' AND outcome IS NULL
                         AND iq_order_id IS NOT NULL
                       ORDER BY created_at LIMIT 10"""
                )
                pending = cur.fetchall()
            for order_id, pair, created in pending:
                if SETTLEMENT_WORKER_STOP.is_set():
                    break
                if created is not None:
                    if created.tzinfo is None:
                        created = created.replace(tzinfo=timezone.utc)
                    age = (datetime.now(timezone.utc) - created).total_seconds()
                    if age < EXPIRATION * 60 + 5:
                        continue
                try:
                    profit_result = iq.check_win_v4(int(order_id))
                    if isinstance(profit_result, (tuple, list)):
                        profit_result = profit_result[0] if profit_result else None
                    if profit_result is None:
                        continue
                    profit = float(profit_result)
                    outcome = "win" if profit > 0 else ("loss" if profit < 0 else "draw")
                    with conn.cursor() as cur:
                        cur.execute(
                            """UPDATE trade_history SET outcome=%s, result_profit=%s,
                               closed_at=%s WHERE iq_order_id=%s AND outcome IS NULL""",
                            (outcome, profit, datetime.now(timezone.utc), str(order_id)),
                        )
                    conn.commit()
                    logging.info(
                        "OPERACIÓN CERRADA | id=%s | par=%s | resultado=%s | beneficio=%s",
                        order_id, pair, outcome, profit,
                    )
                except Exception:
                    logging.exception("SETTLEMENT WORKER | error consultando orden %s", order_id)
                    try:
                        conn.rollback()
                    except Exception:
                        pass
        except Exception:
            logging.exception("SETTLEMENT WORKER | error de consulta; se reintentará")
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
        SETTLEMENT_WORKER_STOP.wait(10)


def start_settlement_worker():
    global SETTLEMENT_WORKER_STARTED
    if SETTLEMENT_WORKER_STARTED:
        return
    thread = threading.Thread(
        target=settlement_worker,
        name="iq-settlement-worker",
        daemon=True,
    )
    thread.start()
    SETTLEMENT_WORKER_STARTED = True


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


def connect():
    """Conecta IQ Option y fija PRACTICE; nunca cambia a cuenta REAL."""
    global iq, LAST_IQ_RECONNECT_ATTEMPT
    LAST_IQ_RECONNECT_ATTEMPT = time.time()
    candidate = IQ_Option(EMAIL, PASSWORD)

    # Este bot opera Binary/Turbo; no necesita datos Digital.
    def safe_digital_underlying_data(*args, **kwargs):
        return {"underlying": []}

    candidate.get_digital_underlying_list_data = safe_digital_underlying_data
    result = candidate.connect()
    if isinstance(result, tuple) and result and result[0] is False:
        raise ConnectionError(f"IQ Option rechazó la conexión: {result}")
    if not candidate.check_connect():
        raise ConnectionError("IQ Option no confirmó la conexión.")

    balance_result = candidate.change_balance("PRACTICE")
    if balance_result is False:
        raise ConnectionError("No se pudo seleccionar la cuenta PRACTICE.")
    iq = candidate
    logging.info("Conectado a IQ Option en cuenta PRACTICE.")
    tg("🟢 Conexión con IQ Option establecida. Cuenta: PRACTICE.")


def get_server_timestamp_safe():
    """Obtiene hora del servidor; usa reloj local como respaldo temporal."""
    try:
        value = iq.get_server_timestamp()
        if value is not None:
            stamp = int(float(value))
            if stamp > 0:
                return stamp
    except Exception:
        logging.exception("No se pudo leer la hora del servidor IQ Option.")
    fallback = int(time.time())
    logging.warning("Usando hora local temporalmente para el ciclo M1: %s", fallback)
    return fallback


def get_df(par, server_time):
    """Descarga 120 velas M1 y conserva únicamente velas completamente cerradas."""
    try:
        candles = iq.get_candles(par, TIMEFRAME, 120, server_time)
    except Exception as exc:
        logging.warning("%s: iqoptionapi no pudo descargar velas M1: %s", par, exc)
        return pd.DataFrame()

    if not candles:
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



def get_open_turbo_assets(server_minute=None):
    """Obtiene activos TURBO desde init_v2 sin invocar get_all_open_time/Digital.

    Devuelve nombres de activos TURBO habilitados; None indica que no se pudo
    confirmar disponibilidad y por seguridad no se intenta comprar.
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
            enabled_ok = enabled is True or enabled == 1 or str(enabled).strip().lower() in ("1", "true", "yes")
            suspended_yes = suspended is True or suspended == 1 or str(suspended).strip().lower() in ("1", "true", "yes")
            if not enabled_ok or suspended_yes:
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

                # Este bot debe analizar exclusivamente activos OTC del mercado
                # Binary/TURBO. Los activos normales se descartan aquí.
                if not normalized.endswith("-OTC"):
                    continue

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


def get_supported_const_pairs():
    """Obtiene los símbolos que la constante ACTIVES de iqoptionapi reconoce.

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
                if normalized.endswith("-OTC"):
                    supported.add(normalized)
        return supported
    except Exception:
        logging.exception("No se pudo leer el catálogo ACTIVES de iqoptionapi.")
        return None


def get_all_available_pairs():
    """Devuelve pares OTC TURBO abiertos y reconocidos por iqoptionapi."""
    global PARES
    opened = get_open_turbo_assets()
    if opened is None:
        logging.error("No se pudo confirmar disponibilidad TURBO; se omite este ciclo.")
        PARES = []
        return []

    normalized = sorted({
        str(x).strip().upper().removeprefix("FRONT.")
        for x in opened
        if str(x).strip() and str(x).strip().upper().removeprefix("FRONT.").endswith("-OTC")
    })

    supported = get_supported_const_pairs()
    if supported is None:
        logging.error("No se pudo verificar el catálogo ACTIVES; se bloquea la selección de pares.")
        PARES = []
        return []

    compatible = [pair for pair in normalized if pair in supported]
    unsupported = [pair for pair in normalized if pair not in supported]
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
        "UNIVERSO OTC UTILIZABLE | TURBO_abiertos=%s | reconocidos_por_api=%s | "
        "limite_analisis=%s | seleccionados=%s | pares=%s",
        total_turbo, total_compatibles, MAX_PARES, len(pares_seleccionados), pares_seleccionados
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
            f"Índice interno del análisis: {float(force):.0f}/100"
        )
        signal_text += "\nDecisión basada en continuidad de 5 velas y filtro de agotamiento. El índice no es una probabilidad de acierto."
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
                f"\nFiltro agotamiento: {'SÍ' if diagnostico.get('exhaustion') else 'NO'}"
            )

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
        + f"Cuerpo: {m['body']:.8f}\n"
        + f"Mecha superior: {m['upper']:.8f}\n"
        + f"Mecha inferior: {m['lower']:.8f}\n\n"
        + signal_text
    )

    tg(message)
    logging.info("%s: análisis M1 enviado a Telegram.", pair)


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
            f"Índice del análisis: {float(fuerza):.0f}/100\n"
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
            f"Índice del análisis: {float(fuerza):.0f}/100\n"
            f"Motivo devuelto: {rejection_reason[:250]}"
        )
        return False


def run():
    """Analiza hasta MAX_PARES por minuto y permite una sola entrada real por minuto."""
    global SEÑAL, ULTIMA_VELA, ULTIMA_VELA_ANALIZADA, PAIR_ROTATION_INDEX

    start_telegram()
    connect()
    init_database()
    start_settlement_worker()
    if REDIS_URL:
        redis_connect()

    logging.info(
        "Bot listo | OTC TURBO | análisis de hasta %s pares por minuto | "
        "sin filtros de confirmación de patrón | máximo %s orden por minuto | "
        "PRACTICE | expiración %s minuto.",
        MAX_PARES, MAX_TRADES_PER_MINUTE, EXPIRATION
    )
    tg("🤖 BOT IQ OPTION M1 INICIADO\nCuenta: PRACTICE\nMercado: OTC TURBO\n"
       f"Análisis: hasta {MAX_PARES} pares por minuto\n"
       "Entradas: sin filtros adicionales de confirmación; una orden máxima por minuto.\n"
       f"Expiración: {EXPIRATION} minuto(s).")

    while True:
        try:
            global LAST_HEARTBEAT, LAST_IQ_RECONNECT_ATTEMPT
            # Emitir latido ANTES de cualquier llamada de red. Así Railway muestra
            # exactamente la última etapa alcanzada incluso si el socket de IQ Option
            # se queda esperando una respuesta.
            loop_now = time.time()
            if loop_now - LAST_HEARTBEAT >= 10:
                logging.info("BOT HEARTBEAT | etapa=entrada_bucle | iq_objeto=%s | pares_configurados=%s",
                             iq is not None, len(PARES))
                LAST_HEARTBEAT = loop_now

            if iq is None:
                logging.warning("IQ Option no tiene objeto de conexión; se intentará conectar.")
                if time.time() - LAST_IQ_RECONNECT_ATTEMPT >= IQ_RECONNECT_INTERVAL:
                    connect()
                time.sleep(1.0)
                continue

            logging.info("DIAGNOSTICO | comprobando_estado_conexion_iq")
            try:
                connected = bool(iq.check_connect())
            except Exception:
                logging.exception("DIAGNOSTICO | check_connect lanzó una excepción.")
                connected = False

            if not connected:
                logging.warning("Conexión IQ Option no confirmada; se intentará reconectar.")
                if time.time() - LAST_IQ_RECONNECT_ATTEMPT >= IQ_RECONNECT_INTERVAL:
                    connect()
                time.sleep(1.0)
                continue
            logging.info("DIAGNOSTICO | conexion_iq_confirmada")

            logging.info("DIAGNOSTICO | iniciando_tareas_auxiliares")
            # Estas tareas no deben bloquear el ciclo M1. La liquidación de órdenes
            # corre en su propio hilo y usa una conexión PostgreSQL independiente.
            try:
                maybe_send_daily_statistics()
            except Exception:
                logging.exception("DIAGNOSTICO | fallo en estadísticas diarias; se continúa")
            if REDIS_URL and redis_client is None:
                try:
                    redis_connect()
                except Exception:
                    logging.exception("DIAGNOSTICO | fallo Redis; se continúa sin reservar señales")
            logging.info("DIAGNOSTICO | tareas_auxiliares_finalizadas")

            logging.info("DIAGNOSTICO | solicitando_hora_servidor_iq")
            server_time = get_server_timestamp_safe()
            logging.info("DIAGNOSTICO | hora_servidor_obtenida=%s", server_time)
            current_minute = server_time // 60
            seconds = server_time % 60
            logging.info("RELOJ M1 | epoch=%s | segundo_del_minuto=%s | minuto=%s",
                         server_time, seconds, current_minute)

            if seconds >= ANALYSIS_START and current_minute != ULTIMA_VELA_ANALIZADA:
                logging.info("INICIO CICLO M1 | minuto=%s | segundo=%s", current_minute, seconds)
                ULTIMA_VELA_ANALIZADA = current_minute
                logging.info("DIAGNOSTICO | consultando_universo_otc_turbo")
                pairs = get_all_available_pairs()
                logging.info("DIAGNOSTICO | universo_otc_consultado | pares=%s", len(pairs or []))
                if not pairs:
                    logging.warning("No hay pares OTC confirmados y compatibles para analizar.")
                    time.sleep(0.2)
                    continue

                # Round-robin: rota el orden inicial, pero examina todos los pares seleccionados.
                offset = PAIR_ROTATION_INDEX % len(pairs)
                ordered_pairs = pairs[offset:] + pairs[:offset]
                PAIR_ROTATION_INDEX = (offset + 1) % len(pairs)
                ordered_pairs = ordered_pairs[:MAX_PARES] if MAX_PARES > 0 else ordered_pairs
                trades_this_minute = 0
                analyzed = 0
                signals = 0

                logging.info("CICLO OTC M1 | pares_disponibles=%s | pares_a_analizar=%s | orden_inicial=%s",
                             len(pairs), len(ordered_pairs), ordered_pairs[0])

                for pair in ordered_pairs:
                    now = get_server_timestamp_safe()
                    if now // 60 != current_minute:
                        logging.info("Ciclo detenido: comenzó el siguiente minuto.")
                        break

                    try:
                        logging.info("DIAGNOSTICO | descargando_velas_m1 | par=%s", pair)
                        df = get_df(pair, now)
                        if df is None or len(df) < 5:
                            logging.info("%s: se omite; faltan velas M1 cerradas válidas.", pair)
                            continue

                        logging.info("DIAGNOSTICO | velas_m1_recibidas | par=%s | cantidad=%s", pair, len(df))
                        save_candles(pair, df)
                        analyzed += 1
                        diag = get_reversal_diagnostics(df) or {}
                        signal = get_reversal_signal(df)

                        # Aprendizaje estadístico en sombra: registra y resuelve resultados,
                        # nunca modifica la estrategia ni autoriza/desautoriza órdenes.
                        try:
                            resolve_shadow_signals(db_conn, pair, df)
                        except Exception:
                            logging.exception("No se pudo resolver aprendizaje sombra de %s.", pair)

                        if not signal:
                            send_pair_analysis(pair, df, None, diag)
                            continue

                        direction, force, strategy_name = signal
                        force = float(force)
                        signals += 1
                        candle_from = candle_epoch(df.iloc[-1])
                        entry_price = float(df.iloc[-1]["close"])
                        try:
                            record_shadow_signal(db_conn, pair, candle_from, direction, force,
                                                 entry_price, diag)
                        except Exception:
                            logging.exception("No se pudo registrar aprendizaje sombra de %s.", pair)

                        send_pair_analysis(pair, df, signal, diag)
                        key = (pair, candle_from, direction.lower(), strategy_name)
                        if key in PROCESSED_SIGNAL_KEYS:
                            logging.info("Señal repetida omitida: %s", key)
                            continue
                        save_signal(pair, df, direction, force, strategy_name)

                        # Se analiza todo el universo, pero se limita a una sola orden por minuto.
                        if trades_this_minute >= MAX_TRADES_PER_MINUTE:
                            logging.info("Señal %s detectada; límite de órdenes de este minuto alcanzado.", pair)
                            continue

                        now = get_server_timestamp_safe()
                        if now // 60 != current_minute:
                            logging.info("Señal vencida antes de validar compra: %s", key)
                            break
                        opened_now = get_open_turbo_assets(current_minute)
                        if opened_now is None or pair not in opened_now:
                            logging.info("%s: señal detectada pero el activo no está confirmado abierto en TURBO.", pair)
                            continue

                        if not claim_signal_once(key):
                            logging.info("Señal duplicada o bloqueada por Redis: %s", key)
                            continue

                        SEÑAL = (pair, direction, force, strategy_name, df, key)
                        ULTIMA_VELA = current_minute
                        logging.info("ORDEN M1 | %s | %s | índice_análisis=%.1f/100 | %s",
                                     pair, direction.upper(), force, strategy_name)
                        # Cuenta el intento, no solo la aceptación: evita enviar varias
                        # órdenes si IQ Option rechaza la primera por disponibilidad.
                        trades_this_minute += 1
                        accepted = ejecutar(pair, direction.lower(), direction, force, strategy_name)
                        SEÑAL = None
                        if not accepted:
                            logging.warning("IQ Option rechazó la orden de %s.", pair)

                    except Exception:
                        logging.exception("Error analizando el par %s.", pair)
                        continue

                logging.info("CICLO M1 FINALIZADO | analizados=%s | señales=%s | intentos_orden=%s | universo=%s",
                             analyzed, signals, trades_this_minute, len(pairs))

            time.sleep(0.15)

        except Exception:
            logging.exception("Error en el ciclo principal; el proceso seguirá vivo y reintentará.")
            time.sleep(2)
            if time.time() - LAST_IQ_RECONNECT_ATTEMPT >= IQ_RECONNECT_INTERVAL:
                try:
                    connect()
                except Exception:
                    logging.exception("No se pudo restablecer IQ Option; se reintentará más tarde.")
                    time.sleep(5)
            if REDIS_URL and redis_client is None:
                redis_connect()


if __name__ == "__main__":
    if not EMAIL or not PASSWORD:
        logging.error("Faltan IQ_EMAIL o IQ_PASSWORD.")
        tg("❌ No se puede iniciar: faltan IQ_EMAIL o IQ_PASSWORD en Railway.")
    else:
        run()
