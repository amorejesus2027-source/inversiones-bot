import time
import os
import logging
import queue
import threading
import sqlite3
from pathlib import Path
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from iqoptionapi.stable_api import IQ_Option

# Keep the strategy module filename exactly as strategy.py in GitHub/Railway.
from strategy import get_reversal_signal, get_reversal_diagnostics

from learning import (
    init_learning, execute_learning_trade, settle_learning_trades,
    learning_daily_stats, learning_can_trade, recommend_learning, learning_should_trade,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

EMAIL = os.getenv("IQ_EMAIL")
PASSWORD = os.getenv("IQ_PASSWORD")
DB_PATH = os.getenv("SQLITE_PATH", "/data/iqbot.sqlite3")

TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
TELEGRAM_API = (
    f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    if TELEGRAM_TOKEN else None
)

# ÚNICO sistema autorizado a comprar: motor adaptativo en PRACTICE.
# La compra original de 189 USD queda desactivada.
LEARNING_AMOUNT = float(os.getenv("LEARNING_AMOUNT", "90"))
BASE_AMOUNT = 0.0  # Solo compatibilidad con reportes históricos; no hay función de compra original.
EXPIRATION = 1
TIMEFRAME = 60
ENTRY_START = 0
ENTRY_END = 2
ANALYSIS_START = 1
ENTRY_DEADLINE = 59  # Se permite entrar durante el minuto de la señal; nunca en un minuto posterior.

# Universo dinámico: todos los activos OTC que IQ Option confirme abiertos en TURBO.
# TURBO corresponde a opciones binarias de 1 minuto; se consulta en cada ciclo M1.
PARES_PREFERIDOS = []
MAX_PARES = 30  # Universo máximo; se analiza un solo par por minuto.
PAIR_ROTATION_INDEX = 0  # Rotación round-robin entre los pares OTC disponibles.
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
LEARNING_MIN_TRADES = max(1, int(os.getenv("LEARNING_MIN_TRADES", "10")))
RESULT_CHECK_INTERVAL = 3.0
LAST_RESULT_CHECK = 0.0


def claim_signal_once(signal_key):
    """Reserva cada señal en SQLite para impedir compras duplicadas tras reinicios."""
    if signal_key in PROCESSED_SIGNAL_KEYS:
        return False
    if not db_connect():
        logging.error("Compra bloqueada: SQLite no está disponible para deduplicar señales.")
        return False
    try:
        with db_conn:
            db_conn.execute(
                "INSERT INTO processed_signals(signal_key, created_at) VALUES (?, ?)",
                ("|".join(map(str, signal_key)), datetime.now(timezone.utc).isoformat()),
            )
        PROCESSED_SIGNAL_KEYS.add(signal_key)
        return True
    except sqlite3.IntegrityError:
        logging.info("Señal ya procesada; se omite: %s", signal_key)
        PROCESSED_SIGNAL_KEYS.add(signal_key)
        return False
    except Exception:
        logging.exception("No se pudo reservar la señal en SQLite; compra bloqueada.")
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
    allowed_prefixes = ("✅ ENTRADA EJECUTADA\n", "🧠 ENTRADA APRENDIZAJE\n", "🤖 BOT IQ OPTION M1 INICIADO\n", "🟢 Conexión con IQ Option establecida.")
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
        "Mercado: OTC Binary/TURBO | universo dinámico según disponibilidad del broker.\n"
        "Sistema original: 189 USD | aprendizaje: 90 USD por señal elegible."
    )


def db_connect():
    """Abre SQLite local; en Railway usar un volumen montado en /data."""
    global db_conn
    try:
        if db_conn is not None:
            db_conn.execute("SELECT 1")
            return True
        db_file = Path(DB_PATH)
        db_file.parent.mkdir(parents=True, exist_ok=True)
        db_conn = sqlite3.connect(str(db_file), timeout=30, check_same_thread=False)
        db_conn.row_factory = sqlite3.Row
        db_conn.execute("PRAGMA journal_mode=WAL")
        db_conn.execute("PRAGMA synchronous=FULL")
        db_conn.execute("PRAGMA busy_timeout=30000")
        logging.info("SQLite conectado: %s", db_file)
        return True
    except Exception:
        logging.exception("No se pudo abrir SQLite en %s.", DB_PATH)
        db_conn = None
        return False


def db_execute(query, params=None, many=None):
    """Ejecuta SQL compatible con SQLite y confirma cada escritura."""
    if not db_connect():
        return False
    try:
        with db_conn:
            if many is not None:
                if "VALUES %s" in query:
                    width = len(many[0]) if many else 0
                    sql = query.replace("VALUES %s", "VALUES (" + ",".join("?" for _ in range(width)) + ")")
                else:
                    sql = query.replace("%s", "?")
                db_conn.executemany(sql, many)
            else:
                db_conn.execute(query.replace("%s", "?"), params or ())
        return True
    except Exception:
        logging.exception("Error guardando datos en SQLite.")
        return False


def init_database():
    if not db_connect():
        raise RuntimeError("SQLite no está disponible; el bot no iniciará operaciones sin historial persistente.")
    statements = [
        "CREATE TABLE IF NOT EXISTS candle_history (pair TEXT NOT NULL, candle_from INTEGER NOT NULL, candle_to INTEGER, open REAL, high REAL, low REAL, close REAL, volume REAL, saved_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY(pair,candle_from))",
        "CREATE TABLE IF NOT EXISTS signal_history (id INTEGER PRIMARY KEY AUTOINCREMENT, pair TEXT NOT NULL, candle_from INTEGER, signal_direction TEXT NOT NULL, execution_direction TEXT, force REAL, strategy TEXT, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, UNIQUE(pair,candle_from,signal_direction,strategy))",
        "CREATE TABLE IF NOT EXISTS trade_history (id INTEGER PRIMARY KEY AUTOINCREMENT, iq_order_id TEXT UNIQUE, pair TEXT NOT NULL, signal_direction TEXT, execution_direction TEXT NOT NULL, amount REAL NOT NULL, expiration_minutes INTEGER NOT NULL, force REAL, strategy TEXT, status TEXT NOT NULL, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, result_profit REAL, outcome TEXT, closed_at TEXT, reject_reason TEXT)",
        "CREATE TABLE IF NOT EXISTS processed_signals (signal_key TEXT PRIMARY KEY, created_at TEXT NOT NULL)",
    ]
    for statement in statements:
        if not db_execute(statement):
            raise RuntimeError("No se pudo crear el esquema SQLite.")
    init_learning(DB_PATH)
    logging.info("SQLite y tablas de aprendizaje listas; PostgreSQL y MongoDB no se usan.")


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
            rows.append((pair, epoch, int(row["to"]) if pd.notna(row.get("to")) else None,
                         float(row["open"]), float(row["high"]), float(row["low"]),
                         float(row["close"]), float(row["volume"]) if pd.notna(row.get("volume")) else None))
        except (KeyError, TypeError, ValueError):
            continue
    if rows:
        db_execute("INSERT INTO candle_history(pair,candle_from,candle_to,open,high,low,close,volume) VALUES %s ON CONFLICT(pair,candle_from) DO UPDATE SET candle_to=excluded.candle_to,open=excluded.open,high=excluded.high,low=excluded.low,close=excluded.close,volume=excluded.volume,saved_at=CURRENT_TIMESTAMP", many=rows)


def save_signal(pair, df, direction, force, strategy_name):
    epoch = candle_epoch(df.iloc[-1]) if df is not None and not df.empty else None
    db_execute("INSERT INTO signal_history(pair,candle_from,signal_direction,execution_direction,force,strategy) VALUES(?,?,?,?,?,?) ON CONFLICT(pair,candle_from,signal_direction,strategy) DO UPDATE SET execution_direction=excluded.execution_direction", (pair, epoch, direction.upper(), direction.lower(), float(force), strategy_name))


def save_trade(order_id, pair, signal_direction, execution_direction, force, strategy_name, accepted, reject_reason=None, amount=None):
    stake = BASE_AMOUNT if amount is None else float(amount)
    db_execute("INSERT OR IGNORE INTO trade_history(iq_order_id,pair,signal_direction,execution_direction,amount,expiration_minutes,force,strategy,status,reject_reason) VALUES(?,?,?,?,?,?,?,?,?,?)", (str(order_id) if order_id is not None else None, pair, signal_direction, execution_direction, stake, EXPIRATION, float(force), strategy_name, "accepted" if accepted else "rejected", str(reject_reason)[:500] if reject_reason else None))


def get_pair_win_rate(pair):
    if not db_connect():
        return None
    row = db_conn.execute("SELECT SUM(outcome='win'),SUM(outcome='loss') FROM trade_history WHERE pair=? AND status='accepted'", (pair,)).fetchone()
    wins, losses = int(row[0] or 0), int(row[1] or 0)
    total = wins + losses
    if total < LEARNING_MIN_TRADES:
        return None
    return round(100 * wins / total)


def settle_pending_trades():
    global LAST_RESULT_CHECK
    now = time.time()
    if now - LAST_RESULT_CHECK < RESULT_CHECK_INTERVAL:
        return
    LAST_RESULT_CHECK = now
    if iq is None or not db_connect():
        return
    pending = db_conn.execute("SELECT iq_order_id,pair,created_at FROM trade_history WHERE status='accepted' AND outcome IS NULL AND iq_order_id IS NOT NULL ORDER BY created_at LIMIT 100").fetchall()
    for trade in pending:
        try:
            created = datetime.fromisoformat(str(trade["created_at"]).replace("Z", "+00:00"))
            if created.tzinfo is None:
                created = created.replace(tzinfo=timezone.utc)
            if (datetime.now(timezone.utc) - created).total_seconds() < EXPIRATION * 60 + 5:
                continue
            profit = iq.check_win_v4(int(trade["iq_order_id"]))
            if profit is None:
                continue
            profit = float(profit)
            outcome = "win" if profit > 0 else ("loss" if profit < 0 else "draw")
            db_execute("UPDATE trade_history SET outcome=?,result_profit=?,closed_at=? WHERE iq_order_id=? AND outcome IS NULL", (outcome, profit, datetime.now(timezone.utc).isoformat(), str(trade["iq_order_id"])))
            logging.info("OPERACIÓN ORIGINAL CERRADA | %s | %s | beneficio=%s", trade["pair"], outcome, profit)
        except Exception:
            logging.exception("No se pudo liquidar la operación original %s", trade["iq_order_id"])
    settle_learning_trades(iq)


def get_daily_statistics(report_date):
    if not db_connect():
        return None
    day = report_date.isoformat()
    signals = db_conn.execute("SELECT pair,COUNT(*),AVG(force) FROM signal_history WHERE substr(created_at,1,10)=? GROUP BY pair ORDER BY pair", (day,)).fetchall()
    trades = db_conn.execute("SELECT pair,COUNT(*),SUM(status='accepted'),SUM(status='rejected'),SUM(status='accepted' AND outcome IS NULL),SUM(outcome='win'),SUM(outcome='loss'),SUM(outcome='draw'),SUM(CASE WHEN status='accepted' THEN amount ELSE 0 END),SUM(COALESCE(result_profit,0)) FROM trade_history WHERE substr(created_at,1,10)=? GROUP BY pair ORDER BY pair", (day,)).fetchall()
    return {"signals": signals, "trades": trades, "rejects": []}


def send_daily_statistics(report_date):
    stats = get_daily_statistics(report_date)
    if stats is None:
        return False
    signal_map = {r[0]: {"count": int(r[1] or 0), "avg_force": r[2]} for r in stats["signals"]}
    trade_map = {r[0]: {"attempts":int(r[1] or 0),"accepted":int(r[2] or 0),"rejected":int(r[3] or 0),"pending":int(r[4] or 0),"wins":int(r[5] or 0),"losses":int(r[6] or 0),"draws":int(r[7] or 0),"invested":float(r[8] or 0),"net":float(r[9] or 0)} for r in stats["trades"]}
    total_wins = sum(x["wins"] for x in trade_map.values())
    total_losses = sum(x["losses"] for x in trade_map.values())
    total = total_wins + total_losses
    lines = [f"📈 ESTADÍSTICAS DIARIAS | {report_date:%d/%m/%Y}", "Cuenta PRACTICE | SQLite", f"Ganadas originales: {total_wins} | Perdidas: {total_losses}", f"Acierto original: {100*total_wins/total:.1f}%" if total else "Acierto original: sin muestra", "", "DESGLOSE POR PAR"]
    for pair in sorted(set(signal_map) | set(trade_map)):
        sg = signal_map.get(pair, {"count":0,"avg_force":None})
        tr = trade_map.get(pair, {"accepted":0,"rejected":0,"wins":0,"losses":0,"net":0})
        lines.append(f"{pair}: señales {sg['count']} | aceptadas {tr['accepted']} | rechazadas {tr['rejected']} | W/L {tr['wins']}/{tr['losses']} | neto {tr['net']:.2f}")
    learner = learning_daily_stats()
    lines.extend(["", f"🧠 APRENDIZAJE: operaciones {learner['total']} | W/L {learner['wins']}/{learner['losses']} | neto {learner['net']:.2f}"])
    return tg("\n".join(lines))


def maybe_send_daily_statistics():
    global STATS_LAST_CHECK_MINUTE, STATS_LAST_REPORTED_DATE
    now = datetime.now(ZoneInfo("America/Bogota"))
    minute_key = now.strftime("%Y-%m-%d %H:%M")
    if minute_key == STATS_LAST_CHECK_MINUTE:
        return
    STATS_LAST_CHECK_MINUTE = minute_key
    if now.hour == 0 and now.minute >= 5 and STATS_LAST_REPORTED_DATE != now.date():
        from datetime import timedelta
        if send_daily_statistics(now.date() - timedelta(days=1)):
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

    # Por diseño, los análisis completos se conservan solo en logs; Telegram
    # se reserva para señales válidas y entradas aceptadas.
    logging.info("%s: análisis detallado generado; no se envía a Telegram por configuración.", pair)


def ejecutar_aprendizaje(par, direccion, fuerza, estrategia, candle_from, adaptive=None):
    """Única función de compra habilitada: ejecuta el importe del motor adaptativo."""
    if not learning_can_trade():
        logging.warning("APRENDIZAJE detenido por límite diario o por máximo de operaciones.")
        return False
    try:
        accepted, order_id = iq.buy(LEARNING_AMOUNT, par, direccion, EXPIRATION)
    except Exception as exc:
        logging.exception("Error ejecutando orden de aprendizaje.")
        tg(f"⚠️ APRENDIZAJE: error de orden en {par}: {str(exc)[:180]}")
        return False
    if not accepted:
        logging.warning("Orden de aprendizaje rechazada | %s | %s", par, order_id)
        return False
    features = {"force": float(fuerza), "strategy": str(estrategia), "source": "adaptive_learning",
                "threshold_used": float((adaptive or {}).get("threshold", LEARNING_MIN_FORCE)),
                "adaptive_samples": int((adaptive or {}).get("samples", 0)),
                "adaptive_win_rate": float((adaptive or {}).get("win_rate", 0.0))}
    execute_learning_trade(str(order_id), par, direccion, LEARNING_AMOUNT, EXPIRATION, candle_from, features)
    tg("🧠 ENTRADA MOTOR ADAPTATIVO\n" + f"Par: {par}\nDirección: {direccion.upper()}\nImporte: {LEARNING_AMOUNT} USD\nExpiración: {EXPIRATION} minuto\nFuerza: {float(fuerza):.1f}/100\nUmbral adaptativo: {features['threshold_used']:.1f}\nID: {order_id}")
    logging.info("ORDEN APRENDIZAJE ACEPTADA | %s | %s | %s USD | ID=%s", par, direccion.upper(), LEARNING_AMOUNT, order_id)
    return True


def run():
    """Analiza M1 por par y procesa una señal inmediatamente si es válida."""
    global SEÑAL, ULTIMA_VELA, ULTIMA_VELA_ANALIZADA, PAIR_ROTATION_INDEX

    start_telegram()
    connect()
    init_database()

    logging.info(
        "Bot listo en modo SOLO APRENDIZAJE: estrategia OHLC genera candidatas, umbral adaptativo decide; "
        "NO se ejecutan órdenes originales. Cuenta PRACTICE; importe aprendizaje=%.2f USD; expiración=%s minuto.",
        LEARNING_AMOUNT, EXPIRATION
    )

    while True:
        try:
            maybe_send_daily_statistics()
            settle_pending_trades()
            server_time = int(iq.get_server_timestamp())
            segundos = server_time % 60
            vela = server_time // 60

            if segundos >= ANALYSIS_START and vela != ULTIMA_VELA_ANALIZADA:
                ULTIMA_VELA_ANALIZADA = vela
                executed = False

                # Obtiene el universo OTC y selecciona SOLO un par en este minuto.
                pares_disponibles = get_all_available_pairs()
                if pares_disponibles:
                    indice = PAIR_ROTATION_INDEX % len(pares_disponibles)
                    par_seleccionado = pares_disponibles[indice]
                    PAIR_ROTATION_INDEX = (indice + 1) % len(pares_disponibles)
                    pares_ciclo = [par_seleccionado]
                    logging.info(
                        "ROTACIÓN M1 | par=%s | posición=%s/%s | análisis de un solo par",
                        par_seleccionado, indice + 1, len(pares_disponibles)
                    )
                else:
                    pares_ciclo = []
                    logging.warning("No hay pares TURBO OTC cuya disponibilidad se haya podido confirmar; se omite este minuto.")

                # El bucle recibe una lista de un único elemento por diseño.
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

                        # La estrategia inteligente utiliza únicamente las cinco velas
                        # M1 cerradas más recientes para decidir la entrada en la sexta.

                        logging.info(
                            "ANÁLISIS M1 | par=%s | velas_cerradas=%s | última_vela=%s",
                            par, len(df), last_epoch
                        )

                        diagnostico = get_reversal_diagnostics(df) or {}
                        resultado = get_reversal_signal(df)
                        if not resultado:
                            razones = diagnostico.get("reasons", [])
                            logging.info(
                                "SIN SEÑAL | %s | patrón sin confirmación | color_ultima=%s | "
                                "color_anterior=%s | motivos=%s",
                                par,
                                diagnostico.get("last_color"),
                                diagnostico.get("previous_color"),
                                " ; ".join(str(x) for x in razones) or "sin diagnóstico"
                            )
                            continue

                        direccion_senal, fuerza_real, tipo = resultado
                        fuerza_real = float(fuerza_real)  # índice interno de confianza, NO probabilidad de acierto.
                        logging.info(
                            "SEÑAL VÁLIDA DETECTADA | %s | %s | confianza_modelo=%s/100 | estrategia=%s",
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

                        # SQLite reserva la señal y evita duplicados tras reinicios del proceso.
                        if not claim_signal_once(key):
                            logging.info("Señal no ejecutada por bloqueo de duplicados: %s", key)
                            continue

                        direccion = direccion_senal.lower()  # Sin inversión.
                        SEÑAL = (par, direccion_senal, fuerza_real, tipo, df, key)
                        ULTIMA_VELA = vela

                        allowed, adaptive = learning_should_trade(par, fuerza_real)
                        logging.info(
                            "DECISIÓN APRENDIZAJE | par=%s | fuerza=%.1f | umbral=%.1f | muestra=%s | win_rate=%.1f%% | permitido=%s | motivo=%s",
                            par, fuerza_real, adaptive["threshold"], adaptive["samples"],
                            adaptive["win_rate"], allowed, adaptive["reason"]
                        )
                        if not allowed:
                            SEÑAL = None
                            continue

                        logging.info(
                            "ÚNICA ORDEN HABILITADA: motor adaptativo | %s | %s | importe=%.2f USD",
                            par, direccion.upper(), LEARNING_AMOUNT
                        )
                        accepted = ejecutar_aprendizaje(
                            par, direccion, fuerza_real, tipo, candle_from, adaptive
                        )
                        SEÑAL = None
                        if accepted:
                            executed = True
                        else:
                            logging.warning("El motor adaptativo no pudo ejecutar la orden para %s.", par)

                    except Exception:
                        logging.exception("Error analizando/operando %s.", par)
                        continue

                logging.info(
                    "Ciclo M1 terminado | minuto=%s | par_analizado=%s | universo_disponible=%s | entrada_aceptada=%s.",
                    vela, (pares_ciclo[0] if pares_ciclo else "NINGUNO"), len(pares_disponibles), executed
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


if __name__ == "__main__":
    if not EMAIL or not PASSWORD:
        logging.error("Faltan IQ_EMAIL o IQ_PASSWORD.")
        tg("❌ No se puede iniciar: faltan IQ_EMAIL o IQ_PASSWORD en Railway.")
    else:
        run()
