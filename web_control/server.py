"""Private authenticated control API for the IQ Option Worker."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import json
import os
import time
import threading
import secrets
import hmac
import urllib.request
import urllib.error

WORKER_STATE = None
WORKER_LAST_SEEN = 0.0
PENDING_COMMAND = None
LAST_COMMAND_RESULT = None
COMMAND_LOCK = threading.Lock()
WORKER_LOCK = threading.Lock()

ROOT = Path(__file__).resolve().parent
TOKEN = os.environ.get("CONTROL_API_TOKEN", "")
ACADEMY_ACCESS_TOKEN = os.environ.get("ACADEMY_ACCESS_TOKEN", "")
ACADEMY_OWNER_EMAIL = os.environ.get("ACADEMY_OWNER_EMAIL", "").strip().lower()
DATABASE_URL = os.environ.get("DATABASE_URL", "")
REFERRAL_URL = "https://affiliate.iqoption.net/redir/?aff=840202&aff_model=revenue&afftrack=academia_webcontrol"

def db_connect():
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL no configurado")
    import psycopg2
    return psycopg2.connect(DATABASE_URL, connect_timeout=5)

def trigger_worker_railway_deployment():
    """Trigger a fresh Railway build for the Worker when the panel starts the bot."""
    token = os.environ.get("RAILWAY_API_TOKEN", "").strip()
    project_id = os.environ.get("RAILWAY_PROJECT_ID", "").strip()
    environment_id = os.environ.get("RAILWAY_ENVIRONMENT_ID", "").strip()
    worker_service_id = os.environ.get(
        "RAILWAY_WORKER_SERVICE_ID",
        "619361e6-98a6-4c6a-aa85-371ffaeb1225",
    ).strip()
    if not token:
        raise RuntimeError("Falta RAILWAY_API_TOKEN en las variables de WebControl.")
    if not project_id or not environment_id or not worker_service_id:
        raise RuntimeError("Faltan los identificadores del proyecto, entorno o Worker de Railway.")
    query = (
        "mutation TriggerWorkerDeploy($input: DeploymentTriggerInput!) { "
        "deploymentTrigger(input: $input) { id status } }"
    )
    body = json.dumps({
        "query": query,
        "variables": {"input": {
            "serviceId": worker_service_id,
            "environmentId": environment_id,
            "latestCommit": True,
        }},
    }).encode("utf-8")
    request = urllib.request.Request(
        "https://backboard.railway.com/graphql/v2",
        data=body,
        headers={
            "Authorization": "Bearer " + token,
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            raw_body = response.read().decode("utf-8", "replace")
            try:
                result = json.loads(raw_body)
            except json.JSONDecodeError:
                print("WORKER_DEPLOY_API_ERROR | status=" + str(response.status) +
                      " | respuesta_no_json=" + raw_body[:800], flush=True)
                raise RuntimeError("Railway devolvió una respuesta no válida (HTTP " + str(response.status) + ").")
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace")[:800]
        # Railway's error body is logged for diagnosis; the Authorization header/token is never logged.
        print("WORKER_DEPLOY_API_HTTP_ERROR | status=" + str(exc.code) +
              " | detail=" + detail, flush=True)
        raise RuntimeError("Railway rechazó el despliegue (HTTP " + str(exc.code) + "): " + detail)
    except urllib.error.URLError as exc:
        reason = str(getattr(exc, "reason", exc))[:300]
        print("WORKER_DEPLOY_API_NETWORK_ERROR | reason=" + reason, flush=True)
        raise RuntimeError("No se pudo conectar con Railway: " + reason)
    except Exception as exc:
        print("WORKER_DEPLOY_API_EXCEPTION | type=" + type(exc).__name__ +
              " | detail=" + str(exc)[:500], flush=True)
        raise RuntimeError("No se pudo solicitar el despliegue a Railway: " + str(exc)[:300])
    if result.get("errors"):
        detail = str(result["errors"])[:800]
        print("WORKER_DEPLOY_API_GRAPHQL_ERROR | detail=" + detail, flush=True)
        raise RuntimeError("Railway API: " + detail)
    deployment = ((result.get("data") or {}).get("deploymentTrigger") or {})
    if not deployment.get("id"):
        print("WORKER_DEPLOY_API_EMPTY_RESULT | keys=" + str(list(result.keys()))[:300], flush=True)
        raise RuntimeError("Railway no devolvió un identificador de despliegue.")
    print("WORKER_DEPLOY_API_ACCEPTED | deployment_id=" + deployment["id"] +
          " | status=" + str(deployment.get("status", "unknown")), flush=True)
    return deployment

def init_academy_db():
    if not DATABASE_URL:
        print("DATABASE_URL no configurado: registro de academia deshabilitado.", flush=True)
        return
    try:
        with db_connect() as conn:
            with conn.cursor() as cur:
                cur.execute("CREATE TABLE IF NOT EXISTS academy_access_requests (id BIGSERIAL PRIMARY KEY, request_key TEXT UNIQUE NOT NULL, email TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','approved','rejected')), created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), reviewed_at TIMESTAMPTZ)")
                cur.execute("CREATE INDEX IF NOT EXISTS academy_access_requests_status_idx ON academy_access_requests(status, created_at DESC)")
                cur.execute("CREATE TABLE IF NOT EXISTS affstore_postback_events (id BIGSERIAL PRIMARY KEY, event_type TEXT NOT NULL, received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), event_id TEXT, clickid TEXT, afftrack TEXT, country_code TEXT, trader_id TEXT, payload JSONB NOT NULL DEFAULT '{}'::jsonb)")
                cur.execute("CREATE INDEX IF NOT EXISTS affstore_postback_events_type_idx ON affstore_postback_events(event_type, received_at DESC)")
        print("Base de datos de academia inicializada.", flush=True)
    except Exception as exc:
        print("No se pudo inicializar la base de datos de academia: " + str(exc), flush=True)

def academy_request_status(request_key):
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT status FROM academy_access_requests WHERE request_key=%s", (request_key,))
            row = cur.fetchone()
            return row[0] if row else None
HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", "8080"))


class Handler(BaseHTTPRequestHandler):
    def _json(self, status, payload):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _authorized(self):
        supplied = self.headers.get("Authorization", "")
        return bool(TOKEN) and supplied == "Bearer " + TOKEN

    def do_GET(self):
        if self.path.startswith("/api/affstore/postback/"):
            from urllib.parse import urlparse, parse_qs
            parsed = urlparse(self.path)
            supplied = parse_qs(parsed.query).get("key", [""])[0]
            expected = os.environ.get("AFFSTORE_POSTBACK_SECRET", "")
            event_type = parsed.path.rsplit("/", 1)[-1].strip().lower()
            if not expected or not hmac.compare_digest(supplied, expected):
                self._json(401, {"received": False, "error": "unauthorized"})
                return
            if event_type not in {"registration", "first_deposit", "deposit"}:
                self._json(400, {"received": False, "error": "unsupported_event"})
                return
            params = parse_qs(parsed.query, keep_blank_values=True)
            payload = {k: v[-1] for k, v in params.items() if k != "key"}
            try:
                with db_connect() as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            "INSERT INTO affstore_postback_events(event_type,event_id,clickid,afftrack,country_code,trader_id,payload) VALUES (%s,%s,%s,%s,%s,%s,%s::jsonb)",
                            (event_type, payload.get("event_id"), payload.get("clickid"), payload.get("afftrack"), payload.get("country_code"), payload.get("trader_id"), json.dumps(payload))
                        )
                self._json(200, {"received": True, "event": event_type})
            except Exception as exc:
                print("Error guardando postback Affstore: " + str(exc), flush=True)
                self._json(503, {"received": False, "error": "storage_unavailable"})
            return
        if self.path.startswith("/api/academy/owner-content?"):
            from urllib.parse import urlparse, parse_qs
            email = parse_qs(urlparse(self.path).query).get("email", [""])[0].strip().lower()
            if not ACADEMY_OWNER_EMAIL or not hmac.compare_digest(email, ACADEMY_OWNER_EMAIL):
                self._json(403, {"error": "email_not_authorized"})
                return
            page = (ROOT / "guide_content.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(page)))
            self.end_headers()
            self.wfile.write(page)
            return
        if self.path == "/api/academy/validate-token":
            supplied = self.headers.get("X-Academy-Token", "")
            valid = bool(ACADEMY_ACCESS_TOKEN) and hmac.compare_digest(supplied, ACADEMY_ACCESS_TOKEN)
            self._json(200 if valid else 401, {"valid": valid, "referral_url": REFERRAL_URL if valid else None})
            return
        if self.path.startswith("/api/academy/request-status?"):
            from urllib.parse import urlparse, parse_qs
            key = parse_qs(urlparse(self.path).query).get("id", [""])[0]
            try:
                status = academy_request_status(key) if key and len(key) <= 128 else None
                if status is None:
                    self._json(404, {"error": "request_not_found"})
                elif status == "approved":
                    self._json(200, {"status": status, "content_url": "/api/academy/content?id=" + key})
                else:
                    self._json(200, {"status": status})
            except Exception:
                self._json(503, {"error": "database_unavailable"})
            return
        if self.path.startswith("/api/academy/content?"):
            from urllib.parse import urlparse, parse_qs
            key = parse_qs(urlparse(self.path).query).get("id", [""])[0]
            try:
                if not key or academy_request_status(key) != "approved":
                    self._json(403, {"error": "academy_access_not_approved"})
                    return
                page = (ROOT / "guide_content.html").read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(page)))
                self.end_headers()
                self.wfile.write(page)
            except Exception:
                self._json(503, {"error": "database_unavailable"})
            return
        if self.path == "/":
            page = (ROOT / "index.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(page)))
            self.end_headers()
            self.wfile.write(page)
            return
        if self.path == "/guia":
            page = (ROOT / "guide.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(page)))
            self.end_headers()
            self.wfile.write(page)
            return
        if self.path == "/estrategia-bot":
            page = (ROOT / "strategy.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(page)))
            self.end_headers()
            self.wfile.write(page)
            return
        if self.path == "/api/strategy-content":
            if not self._authorized():
                self._json(401, {"error": "unauthorized", "message": "Token privado no autorizado."})
                return
            page = (ROOT / "strategy_content.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(page)))
            self.end_headers()
            self.wfile.write(page)
            return
        if self.path == "/api/guide-content":
            if not self._authorized():
                self._json(401, {"error": "unauthorized", "message": "Token privado no autorizado."})
                return
            page = (ROOT / "guide_content.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(page)))
            self.end_headers()
            self.wfile.write(page)
            return
        if self.path == "/api/health":
            with WORKER_LOCK:
                age = time.time() - WORKER_LAST_SEEN if WORKER_LAST_SEEN else None
            self._json(200, {
                "web_api": "online",
                "worker_connected": age is not None and age <= 90
            })
            return
        if self.path not in ("/api/status", "/api/config", "/api/trades"):
            self._json(404, {"error": "not_found"})
            return
        if not self._authorized():
            self._json(401, {"error": "unauthorized"})
            return
        if self.path == "/api/trades":
            with WORKER_LOCK:
                age = time.time() - WORKER_LAST_SEEN if WORKER_LAST_SEEN else None
                trades = list((WORKER_STATE or {}).get("recent_trades", []))
            self._json(200, {"worker_connected": age is not None and age <= 90,
                             "trades": trades if age is not None and age <= 90 else []})
            return
        if self.path == "/api/status":
            with WORKER_LOCK:
                age = time.time() - WORKER_LAST_SEEN if WORKER_LAST_SEEN else None
                state = dict(WORKER_STATE) if WORKER_STATE else None
            connected = age is not None and age <= 90
            self._json(200, {
                "web_api": "online",
                "worker_connected": connected,
                "worker_last_seen_seconds": round(age, 1) if age is not None else None,
                "control_enabled": True,
                "pending_command": bool(PENDING_COMMAND),
                "last_command_result": LAST_COMMAND_RESULT,
                "worker": state if connected else None,
                "message": (
                    "Worker conectado; estado y controles remotos disponibles."
                    if connected else
                    "API web online; esperando el pulso autenticado del Worker."
                )
            })
            return
        if self.path == "/api/config":
            with WORKER_LOCK:
                age = time.time() - WORKER_LAST_SEEN if WORKER_LAST_SEEN else None
                state = dict(WORKER_STATE) if WORKER_STATE else {}
            self._json(200, {
                "editable": age is not None and age <= 90,
                "worker_connected": age is not None and age <= 90,
                "message": "Configuración editable; los cambios esperan confirmación del Worker." if age is not None and age <= 90 else "Worker sin conexión reciente.",
                "worker_config": {key: state.get(key) for key in ("market_mode", "amount", "expiry_minutes", "configured_pairs", "max_operations", "operations_executed")}
            })

    def do_POST(self):
        global PENDING_COMMAND, WORKER_STATE, WORKER_LAST_SEEN, LAST_COMMAND_RESULT
        if self.path == "/api/academy/owner-access":
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length < 1 or length > 2048:
                    self._json(400, {"error": "invalid_payload_size"})
                    return
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                email = str(payload.get("email", "")).strip().lower()
                if not ACADEMY_OWNER_EMAIL or not hmac.compare_digest(email, ACADEMY_OWNER_EMAIL):
                    self._json(403, {"error": "email_not_authorized"})
                    return
                page = (ROOT / "guide_content.html").read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(page)))
                self.end_headers()
                self.wfile.write(page)
            except Exception as exc:
                print("Error abriendo academia del propietario: " + str(exc), flush=True)
                self._json(400, {"error": "invalid_request"})
            return
        if self.path == "/api/academy/request":
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length < 1 or length > 4096:
                    self._json(400, {"error": "invalid_payload_size"})
                    return
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                email = str(payload.get("email", "")).strip().lower()
                supplied = str(payload.get("token", ""))
                if not ACADEMY_ACCESS_TOKEN or not hmac.compare_digest(supplied, ACADEMY_ACCESS_TOKEN):
                    self._json(401, {"error": "invalid_academy_token"})
                    return
                if len(email) > 254 or "@" not in email or email.startswith("@") or email.endswith("@"):
                    self._json(400, {"error": "invalid_email"})
                    return
                key = secrets.token_urlsafe(32)
                initial_status = "approved" if ACADEMY_OWNER_EMAIL and hmac.compare_digest(email, ACADEMY_OWNER_EMAIL) else "pending"
                with db_connect() as conn:
                    with conn.cursor() as cur:
                        cur.execute("INSERT INTO academy_access_requests(request_key,email,status) VALUES (%s,%s,%s) RETURNING id", (key,email,initial_status))
                        request_number = cur.fetchone()[0]
                        if initial_status == "approved":
                            cur.execute("UPDATE academy_access_requests SET reviewed_at=NOW() WHERE id=%s", (request_number,))
                self._json(201, {"submitted": True, "request_id": key, "request_number": request_number, "status": initial_status, "message": "Acceso habilitado." if initial_status == "approved" else "Solicitud recibida. El acceso se habilitará después de la revisión."})
            except Exception as exc:
                print("Error creando solicitud de academia: " + str(exc), flush=True)
                self._json(503, {"error": "request_unavailable"})
            return
        if self.path == "/api/academy/admin":
            if not self._authorized():
                self._json(401, {"error": "unauthorized"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length < 1 or length > 4096:
                    self._json(400, {"error": "invalid_payload_size"})
                    return
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                action = payload.get("action")
                with db_connect() as conn:
                    with conn.cursor() as cur:
                        if action == "list":
                            cur.execute("SELECT id,email,status,created_at FROM academy_access_requests ORDER BY created_at DESC LIMIT 100")
                            rows = cur.fetchall()
                            self._json(200, {"requests":[{"id":x[0],"email":x[1],"status":x[2],"created_at":x[3].isoformat()} for x in rows]})
                            return
                        if action in {"approve","reject"}:
                            request_number = int(payload.get("id",0))
                            cur.execute("UPDATE academy_access_requests SET status=%s, reviewed_at=NOW() WHERE id=%s AND status='pending' RETURNING id,email,status", ("approved" if action=="approve" else "rejected",request_number))
                            row = cur.fetchone()
                            if not row:
                                self._json(404, {"error":"pending_request_not_found"})
                            else:
                                self._json(200, {"updated":True,"id":row[0],"email":row[1],"status":row[2]})
                            return
                self._json(400, {"error":"invalid_action"})
            except Exception:
                self._json(400, {"error":"invalid_request"})
            return
        if not self._authorized():
            self._json(401, {"error": "unauthorized"})
            return
        if self.path == "/api/worker/heartbeat":
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length < 1 or length > 2097152:
                    self._json(400, {"error": "invalid_payload_size"})
                    return
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                allowed = ("process", "iq_connected", "trading_enabled", "worker_paused",
                           "account_mode", "market_mode", "amount", "timeframe_seconds",
                           "expiry_minutes", "max_operations", "operations_executed", "maintenance_result", "last_broker_ack", "pair_count", "pairs", "configured_pairs", "recent_trades", "market_data", "ai_learning")
                state = {key: payload[key] for key in allowed if key in payload}
                if state.get("process") != "running":
                    self._json(400, {"error": "invalid_process_state"})
                    return
                if "amount" in state and (not isinstance(state["amount"], (int, float)) or state["amount"] <= 0):
                    self._json(400, {"error": "invalid_amount"})
                    return
                if "pairs" in state and (not isinstance(state["pairs"], list) or len(state["pairs"]) > 30):
                    self._json(400, {"error": "invalid_pairs"})
                    return
                with WORKER_LOCK:
                    WORKER_STATE = state
                    WORKER_LAST_SEEN = time.time()
                with COMMAND_LOCK:
                    command = PENDING_COMMAND
                    if isinstance(command, dict):
                        action = command.get("action")
                        confirmed = False
                        if action == "execute_signal":
                            LAST_COMMAND_RESULT = {
                                "action": action, "status": "delivered_to_worker",
                                "delivered_at": int(time.time()),
                                "pair": (command.get("request") or {}).get("pair"),
                                "direction": (command.get("request") or {}).get("direction"),
                                "candle_from": (command.get("request") or {}).get("candle_from"),
                            }
                            PENDING_COMMAND = None
                            command = None
                        elif action == "start":
                            confirmed = state.get("trading_enabled") is True and state.get("worker_paused") is False
                        elif action == "select_strategy":
                            confirmed = state.get("active_strategy") == command.get("strategy")
                            if confirmed:
                                LAST_COMMAND_RESULT = {
                                    "action": action, "strategy": command.get("strategy"),
                                    "command_id": command.get("command_id"),
                                    "status": "confirmed", "at": int(time.time()),
                                    "deployment_id": command.get("deployment_id"),
                                }
                                PENDING_COMMAND = None
                                command = None
                        elif action == "stop":
                            confirmed = state.get("trading_enabled") is False and state.get("worker_paused") is True
                        elif action == "pause":
                            confirmed = state.get("worker_paused") is True
                        elif action == "resume":
                            confirmed = state.get("worker_paused") is False
                        elif action == "trading_on":
                            confirmed = state.get("trading_enabled") is True
                        elif action == "trading_off":
                            confirmed = state.get("trading_enabled") is False
                        elif action == "clear_history":
                            maintenance = state.get("maintenance_result") or {}
                            if (maintenance.get("action") == "clear_history"
                                    and maintenance.get("command_id") == command.get("command_id")
                                    and maintenance.get("status") == "rejected"):
                                LAST_COMMAND_RESULT = {
                                    "action": action, "status": "rejected",
                                    "reason": maintenance.get("reason"),
                                    "at": maintenance.get("at"),
                                }
                                PENDING_COMMAND = None
                                command = None
                            else:
                                confirmed = (
                                    maintenance.get("action") == "clear_history"
                                    and maintenance.get("command_id") == command.get("command_id")
                                    and maintenance.get("status") == "confirmed"
                                    and maintenance.get("operations_executed") == 0
                                    and maintenance.get("cleared") is True
                                )
                        elif action == "configure":
                            cfg = command.get("config") or {}
                            confirmed = (
                                state.get("market_mode") == cfg.get("market_mode")
                                and state.get("amount") == cfg.get("amount")
                                and state.get("expiry_minutes") == cfg.get("expiry_minutes")
                                and state.get("configured_pairs") == cfg.get("pairs")
                                and state.get("max_operations") == cfg.get("max_operations")
                                and state.get("operations_executed") == 0
                            )
                        if confirmed:
                            LAST_COMMAND_RESULT = {
                                "action": action, "status": "confirmed",
                                "command_id": command.get("command_id"),
                                "deployment_id": command.get("deployment_id"),
                                "strategy": command.get("strategy"),
                                "confirmed_at": int(time.time()),
                                "trading_enabled": state.get("trading_enabled"),
                                "worker_paused": state.get("worker_paused")
                            }
                            PENDING_COMMAND = None
                            command = None
                    elif LAST_COMMAND_RESULT is None:
                        LAST_COMMAND_RESULT = {"status": "idle"}
                self._json(200, {"accepted": True, "command": command})
            except (ValueError, UnicodeDecodeError, TypeError):
                self._json(400, {"error": "invalid_json"})
            return
        if self.path == "/api/execute":
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length < 1 or length > 2048:
                    self._json(400, {"error": "invalid_payload_size"})
                    return
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                pair = str(payload.get("pair", "")).strip().upper()
                direction = str(payload.get("direction", "")).strip().lower()
                try:
                    candle_from = int(payload.get("candle_from", 0))
                except (TypeError, ValueError):
                    candle_from = 0
                if not pair or len(pair) > 20 or direction not in {"call", "put"} or candle_from <= 0:
                    self._json(400, {"error": "invalid_signal"})
                    return
                with WORKER_LOCK:
                    age = time.time() - WORKER_LAST_SEEN if WORKER_LAST_SEEN else None
                    state = dict(WORKER_STATE) if WORKER_STATE else {}
                if age is None or age > 30 or state.get("iq_connected") is not True:
                    self._json(503, {"error": "worker_offline_or_iq_disconnected"})
                    return
                market_data = state.get("market_data") or {}
                snapshot = market_data.get(pair) or {}
                analysis = snapshot.get("last_analysis") or {}
                if (analysis.get("signal_active") is not True
                        or str(analysis.get("direction", "")).lower() != direction
                        or int(analysis.get("signal_candle_from") or 0) != candle_from):
                    self._json(409, {"error": "signal_not_current", "message": "La señal ya no está activa o no coincide con el análisis reciente del Worker."})
                    return
                with COMMAND_LOCK:
                    if PENDING_COMMAND is not None:
                        self._json(409, {"error": "command_pending"})
                        return
                    PENDING_COMMAND = {"action": "execute_signal", "request": {
                        "pair": pair, "direction": direction, "candle_from": candle_from
                    }, "issued_at": int(time.time())}
                    LAST_COMMAND_RESULT = {"action": "execute_signal", "status": "queued",
                                           "pair": pair, "direction": direction,
                                           "candle_from": candle_from, "issued_at": int(time.time())}
                self._json(202, {"accepted": True, "queued": True,
                                 "message": "Solicitud enviada al Worker para validación final. La solicitud no equivale a una orden aceptada."})
            except (ValueError, UnicodeDecodeError, TypeError):
                self._json(400, {"error": "invalid_json"})
            return
        if self.path == "/api/config":
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length < 1 or length > 8192:
                    self._json(400, {"error": "invalid_payload_size"})
                    return
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                market = str(payload.get("market_mode", "")).upper()
                amount = float(payload.get("amount", 0))
                expiry = int(payload.get("expiry_minutes", 0))
                max_operations = int(payload.get("max_operations", 0))
                pairs = payload.get("pairs")
                if market not in {"OTC", "REAL"}:
                    self._json(400, {"error": "invalid_market_mode"})
                    return
                if not (1 <= amount <= 100) or not (amount == amount):
                    self._json(400, {"error": "invalid_amount"})
                    return
                if expiry not in {1, 2, 3, 5}:
                    self._json(400, {"error": "invalid_expiry"})
                    return
                if max_operations < 0 or max_operations > 1000:
                    self._json(400, {"error": "invalid_max_operations", "message": "El límite debe estar entre 0 y 1000."})
                    return
                if not isinstance(pairs, list) or len(pairs) > 30 or any(
                    not isinstance(pair, str) or not pair.strip() or len(pair.strip()) > 20
                    for pair in pairs
                ):
                    self._json(400, {"error": "invalid_pairs"})
                    return
                pairs = list(dict.fromkeys(pair.strip().upper() for pair in pairs))
                with WORKER_LOCK:
                    age = time.time() - WORKER_LAST_SEEN if WORKER_LAST_SEEN else None
                if age is None or age > 90:
                    self._json(503, {"error": "worker_offline", "message": "Worker sin heartbeat reciente; no se guardó la configuración."})
                    return
                config = {"market_mode": market, "amount": amount,
                          "expiry_minutes": expiry, "pairs": pairs,
                          "max_operations": max_operations,
                          "account_mode": "PRACTICE"}
                with COMMAND_LOCK:
                    if PENDING_COMMAND is not None:
                        self._json(409, {"error": "command_pending", "message": "Hay otro comando pendiente de confirmación."})
                        return
                try:
                    deployment = trigger_worker_railway_deployment()
                except Exception as exc:
                    self._json(503, {"error": "railway_deploy_not_triggered", "message": str(exc)[:500]})
                    return
                command_id = secrets.token_hex(12)
                with COMMAND_LOCK:
                    if PENDING_COMMAND is not None:
                        self._json(409, {"error": "command_pending", "message": "Otro comando se adelantó; configuración no encolada."})
                        return
                    PENDING_COMMAND = {"action": "configure", "config": config,
                                       "command_id": command_id, "deployment_id": deployment.get("id"),
                                       "issued_at": int(time.time())}
                    LAST_COMMAND_RESULT = {"action": "configure", "command_id": command_id,
                                           "deployment_id": deployment.get("id"), "status": "queued",
                                           "issued_at": int(time.time())}
                print("PANEL_CONFIG_DEPLOY_QUEUED | deployment_id=" + deployment["id"], flush=True)
                self._json(202, {"accepted": True, "queued": True, "config": config,
                                 "command_id": command_id, "deployment_id": deployment.get("id"),
                                 "deployment_status": deployment.get("status")})
            except (ValueError, UnicodeDecodeError, TypeError):
                self._json(400, {"error": "invalid_json_or_values"})
            return
        if self.path == "/api/maintenance":
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length < 1 or length > 1024:
                    self._json(400, {"error": "invalid_payload_size"})
                    return
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                action = payload.get("action") if isinstance(payload, dict) else None
                if action != "clear_history":
                    self._json(400, {"error": "invalid_action"})
                    return
                with WORKER_LOCK:
                    age = time.time() - WORKER_LAST_SEEN if WORKER_LAST_SEEN else None
                    current_state = dict(WORKER_STATE) if WORKER_STATE else {}
                if age is None or age > 30 or current_state.get("iq_connected") is not True:
                    self._json(503, {"error": "worker_offline_or_iq_disconnected",
                                     "message": "Se requiere Worker reciente e IQ Option conectado."})
                    return
                with COMMAND_LOCK:
                    if PENDING_COMMAND is not None:
                        self._json(409, {"error": "command_pending", "message": "Hay otro comando pendiente."})
                        return
                    command_id = secrets.token_hex(12)
                    PENDING_COMMAND = {"action": "clear_history", "command_id": command_id, "issued_at": int(time.time())}
                    LAST_COMMAND_RESULT = {"action": "clear_history", "command_id": command_id, "status": "queued", "issued_at": int(time.time())}
                print("PANEL_CLEAR_HISTORY_QUEUED | command_id=" + command_id, flush=True)
                self._json(202, {"accepted": True, "queued": True, "command_id": command_id,
                                 "message": "Limpieza solicitada; se confirmará cuando el Worker responda."})
            except (ValueError, UnicodeDecodeError, TypeError):
                self._json(400, {"error": "invalid_json"})
            return
        if self.path == "/api/strategy":
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length < 1 or length > 1024:
                    self._json(400, {"error": "invalid_payload_size"})
                    return
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                strategy = str(payload.get("strategy") or "").strip().upper() if isinstance(payload, dict) else ""
                allowed = {"CONTINUIDAD", "RUPTURA", "REVERSIÓN", "PULLBACK", "CONFLUENCIA"}
                if strategy not in allowed:
                    self._json(400, {"error": "invalid_strategy", "message": "Estrategia no válida."})
                    return
                with WORKER_LOCK:
                    age = time.time() - WORKER_LAST_SEEN if WORKER_LAST_SEEN else None
                    current_state = dict(WORKER_STATE) if WORKER_STATE else {}
                if age is None or age > 90:
                    self._json(503, {"error": "worker_offline", "message": "Worker sin heartbeat reciente."})
                    return
                with COMMAND_LOCK:
                    if PENDING_COMMAND is not None:
                        self._json(409, {"error": "command_pending", "message": "Hay otro comando esperando confirmación."})
                        return
                # Deploy first. If Railway token is absent or API rejects the request,
                # do not switch the live strategy in the current Worker.
                try:
                    deployment = trigger_worker_railway_deployment()
                except Exception as exc:
                    self._json(503, {"error": "railway_deploy_not_triggered", "message": str(exc)[:500]})
                    return
                command_id = secrets.token_hex(12)
                with COMMAND_LOCK:
                    if PENDING_COMMAND is not None:
                        self._json(409, {"error": "command_pending", "message": "Otro comando se adelantó; no se cambió la estrategia."})
                        return
                    PENDING_COMMAND = {
                        "action": "select_strategy", "strategy": strategy,
                        "command_id": command_id, "deployment_id": deployment.get("id"),
                        "issued_at": int(time.time()),
                    }
                    LAST_COMMAND_RESULT = {
                        "action": "select_strategy", "strategy": strategy,
                        "command_id": command_id, "deployment_id": deployment.get("id"),
                        "status": "queued", "issued_at": int(time.time()),
                    }
                print("PANEL_STRATEGY_DEPLOY_QUEUED | strategy=" + strategy + " | deployment_id=" + deployment["id"], flush=True)
                self._json(202, {"accepted": True, "queued": True, "strategy": strategy,
                                 "deployment_id": deployment.get("id"),
                                 "deployment_status": deployment.get("status"),
                                 "command_id": command_id})
            except (ValueError, UnicodeDecodeError, TypeError):
                self._json(400, {"error": "invalid_json"})
            return
        if self.path == "/api/control":
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length < 1 or length > 1024:
                    self._json(400, {"error": "invalid_payload_size"})
                    return
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                action = payload.get("action") if isinstance(payload, dict) else None
                if action not in {"start", "stop", "pause", "resume", "trading_on", "trading_off"}:
                    self._json(400, {"error": "invalid_action"})
                    return
                with WORKER_LOCK:
                    age = time.time() - WORKER_LAST_SEEN if WORKER_LAST_SEEN else None
                    current_state = dict(WORKER_STATE) if WORKER_STATE else {}
                if age is None or age > 90:
                    self._json(503, {"error": "worker_offline", "message": "Worker sin heartbeat reciente; no se envió el comando."})
                    return
                with COMMAND_LOCK:
                    if action == "start" and current_state.get("trading_enabled") is True and current_state.get("worker_paused") is False:
                        self._json(200, {"accepted": False, "already_started": True, "message": "Ya está iniciado."})
                        return
                    if PENDING_COMMAND is not None:
                        if action == "start" and PENDING_COMMAND.get("action") == "start":
                            self._json(200, {"accepted": False, "already_started": True, "starting": True, "message": "El inicio ya fue solicitado; no se puede iniciar dos veces."})
                            return
                        self._json(409, {"error": "command_pending", "message": "Hay otro comando esperando confirmación del Worker."})
                        return
                    command_id = secrets.token_hex(12)
                    PENDING_COMMAND = {"action": action, "command_id": command_id, "issued_at": int(time.time())}
                    LAST_COMMAND_RESULT = {"action": action, "command_id": command_id, "status": "queued", "issued_at": int(time.time())}
                deployment = None
                if action == "start":
                    try:
                        deployment = trigger_worker_railway_deployment()
                        print("PANEL_START_DEPLOY_TRIGGERED | deployment_id=" + deployment["id"], flush=True)
                    except Exception as exc:
                        with COMMAND_LOCK:
                            if isinstance(PENDING_COMMAND, dict) and PENDING_COMMAND.get("command_id") == command_id:
                                PENDING_COMMAND = None
                            LAST_COMMAND_RESULT = {"action": action, "command_id": command_id, "status": "rejected", "reason": str(exc)[:500], "at": int(time.time())}
                        self._json(503, {"error": "railway_deploy_not_triggered", "message": str(exc)[:500]})
                        return
                self._json(202, {"accepted": True, "queued": True, "action": action,
                                 "deployment_id": deployment.get("id") if deployment else None,
                                 "deployment_status": deployment.get("status") if deployment else None})
            except (ValueError, UnicodeDecodeError, TypeError):
                self._json(400, {"error": "invalid_json"})
            return
        self._json(404, {"error": "not_found"})

    def log_message(self, fmt, *args):
        # Avoid logging authorization headers or request bodies.
        super().log_message(fmt, *args)


if not TOKEN:
    print("CONTROL_API_TOKEN no configurado: endpoints privados permanecen bloqueados.", flush=True)

init_academy_db()
ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()
