"""Private authenticated control API for the IQ Option Worker."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import json
import os
import time
import threading

WORKER_STATE = None
WORKER_LAST_SEEN = 0.0
PENDING_COMMAND = None
LAST_COMMAND_RESULT = None
COMMAND_LOCK = threading.Lock()
WORKER_LOCK = threading.Lock()

ROOT = Path(__file__).resolve().parent
TOKEN = os.environ.get("CONTROL_API_TOKEN", "")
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
                            if maintenance.get("action") == "clear_history" and maintenance.get("status") == "rejected":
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
                    PENDING_COMMAND = {"action": "configure", "config": config, "issued_at": int(time.time())}
                self._json(202, {"accepted": True, "queued": True, "config": config})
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
                    PENDING_COMMAND = {"action": "clear_history", "issued_at": int(time.time())}
                    LAST_COMMAND_RESULT = {"action": "clear_history", "status": "queued", "issued_at": int(time.time())}
                self._json(202, {"accepted": True, "queued": True,
                                 "message": "Limpieza solicitada; se confirmará cuando el Worker responda."})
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
                    PENDING_COMMAND = {"action": action, "issued_at": int(time.time())}
                    LAST_COMMAND_RESULT = {"action": action, "status": "queued", "issued_at": int(time.time())}
                self._json(202, {"accepted": True, "queued": True, "action": action})
            except (ValueError, UnicodeDecodeError, TypeError):
                self._json(400, {"error": "invalid_json"})
            return
        self._json(404, {"error": "not_found"})

    def log_message(self, fmt, *args):
        # Avoid logging authorization headers or request bodies.
        super().log_message(fmt, *args)


if not TOKEN:
    print("CONTROL_API_TOKEN no configurado: endpoints privados permanecen bloqueados.", flush=True)

ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()
