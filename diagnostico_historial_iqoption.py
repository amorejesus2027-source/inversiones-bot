#!/usr/bin/env python3
"""Read-only IQ Option PRACTICE history diagnostic.

Connects to the account, explicitly selects PRACTICE, requests recent binary/turbo
option history, and writes a redacted JSON sample. It never places an order.
"""
import getpass
import json
import os
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from iqoptionapi.stable_api import IQ_Option

SENSITIVE_KEY = re.compile(
    r"(password|passwd|token|cookie|authorization|email|balance_id|account_id|user_id|ssid|session)",
    re.IGNORECASE,
)


def redact(value):
    if isinstance(value, dict):
        clean = {}
        for key, item in value.items():
            if SENSITIVE_KEY.search(str(key)):
                clean[str(key)] = "[REDACTED]"
            else:
                clean[str(key)] = redact(item)
        return clean
    if isinstance(value, list):
        return [redact(item) for item in value]
    if isinstance(value, tuple):
        return [redact(item) for item in value]
    return value


def main():
    if os.getenv("IQ_DIAGNOSTIC_ALLOW_PRACTICE") != "YES":
        print("Bloqueado: define IQ_DIAGNOSTIC_ALLOW_PRACTICE=YES para confirmar PRACTICE.")
        return 2

    email = os.getenv("IQ_EMAIL") or input("Correo IQ Option: ").strip()
    password = os.getenv("IQ_PASSWORD") or getpass.getpass("Contraseña IQ Option (no se mostrará): ")
    if not email or not password:
        print("Faltan credenciales.")
        return 2

    iq = IQ_Option(email, password, "PRACTICE")
    try:
        connected, reason = iq.connect()
        if not connected:
            print("No se pudo conectar:", str(reason)[:200])
            return 1

        iq.change_balance("PRACTICE")
        # The library's stable wrapper busy-waits indefinitely. Use the lower
        # level request and a bounded poll instead; no trading method is called.
        iq.api.get_options_v2_data = None
        iq.api.get_options_v2(10, "binary,turbo")
        deadline = time.monotonic() + 15.0
        response = None
        while time.monotonic() < deadline:
            response = iq.api.get_options_v2_data
            if response is not None:
                break
            time.sleep(0.1)

        if response is None:
            print("Timeout: IQ Option no devolvió historial en 15 segundos.")
            return 1

        output = {
            "diagnostic": "iqoption_recent_options_read_only",
            "captured_at_utc": datetime.now(timezone.utc).isoformat(),
            "account_mode": "PRACTICE",
            "requested_limit": 10,
            "instrument_type": "binary,turbo",
            "response": redact(response),
        }
        filename = Path("iqoption_history_practice_redacted.json")
        filename.write_text(
            json.dumps(output, ensure_ascii=False, indent=2, default=str),
            encoding="utf-8",
        )
        print("Muestra saneada guardada en:", filename.resolve())
        print("No se envió ninguna orden.")
        return 0
    finally:
        try:
            iq.api.close()
        except Exception:
            pass


if __name__ == "__main__":
    raise SystemExit(main())
