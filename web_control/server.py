"""Private web-control scaffold. It intentionally does not control the trading worker yet."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import json
import os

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
        if self.path not in ("/api/status", "/api/config"):
            self._json(404, {"error": "not_found"})
            return
        if self.path == "/api/status":
            self._json(200, {
                "web_api": "online",
                "worker_connected": False,
                "control_enabled": False,
                "message": "El panel web está disponible; el Worker de trading aún no está conectado."
            })
            return
        if not self._authorized():
            self._json(401, {"error": "unauthorized"})
            return
        if self.path == "/api/config":
            self._json(200, {
                "editable": False,
                "message": "Configuración en modo lectura hasta implementar un canal autenticado con el Worker.",
                "worker_config": None
            })

    def do_POST(self):
        if not self._authorized():
            self._json(401, {"error": "unauthorized"})
            return
        self._json(503, {
            "error": "worker_not_connected",
            "message": "No se aceptan cambios: el Worker todavía no recibe comandos de este panel."
        })

    def log_message(self, fmt, *args):
        # Avoid logging authorization headers or request bodies.
        super().log_message(fmt, *args)


if not TOKEN:
    print("CONTROL_API_TOKEN no configurado: endpoints privados permanecen bloqueados.", flush=True)

ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()
