#!/usr/bin/env python3
"""Read-only IQ Option PRACTICE history diagnostic.

Connects to the account, explicitly selects PRACTICE, requests recent binary/turbo
option history, and writes a redacted JSON sample. It never places an order.
"""
import getpass
import json
import os
import re
import socket
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from iqoptionapi.stable_api import IQ_Option

SENSITIVE_KEY = re.compile(
    r"(password|passwd|token|cookie|authorization|email|balance|account_id|user_id|ssid|session|phone|nickname|full_name)",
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

    # Bound socket operations and the complete connect/account-selection sequence.
    # A daemon worker lets the diagnostic exit even if the library stalls internally.
    socket.setdefaulttimeout(10.0)
    iq = IQ_Option(email, password, "PRACTICE")
    connect_result = {}
    connect_done = threading.Event()

    def connect_practice():
        try:
            connected, reason = iq.connect()
            if connected:
                iq.change_balance("PRACTICE")
            connect_result["connected"] = bool(connected)
            connect_result["reason"] = str(reason)[:200]
        except Exception as exc:
            connect_result["error"] = str(exc)[:200]
        finally:
            connect_done.set()

    threading.Thread(target=connect_practice, name="iq-practice-connect", daemon=True).start()
    if not connect_done.wait(20.0):
        print("Timeout: conexión/selección PRACTICE excedió 20 segundos; diagnóstico cancelado.")
        return 1
    if "error" in connect_result:
        print("Error al conectar en PRACTICE:", connect_result["error"])
        return 1
    if not connect_result.get("connected"):
        print("No se pudo conectar:", connect_result.get("reason", "sin detalle"))
        return 1

    try:
        selected_mode = iq.get_balance_mode()
        if selected_mode != "PRACTICE":
            print(
                "Bloqueado: la cuenta activa no confirmó PRACTICE "
                f"(modo informado: {selected_mode!r}). No se consultará historial."
            )
            return 1

        # The pinned iqoptionapi commit defines get_options_v2_data and sends
        # the get-options request, but has no websocket receiver that assigns
        # its response. That path therefore times out even when the socket works.
        # Use the legacy binary-history request, whose receiver is present in
        # this exact pinned commit. Its wrapper can busy-wait, so isolate it in
        # a daemon thread and enforce a hard deadline from this process.
        history_result = {}
        history_done = threading.Event()

        def request_history():
            try:
                history_result["response"] = iq.get_optioninfo(10)
            except Exception as exc:
                history_result["error"] = str(exc)[:200]
            finally:
                history_done.set()

        threading.Thread(
            target=request_history,
            name="iq-practice-history",
            daemon=True,
        ).start()

        if not history_done.wait(15.0):
            print("Timeout: historial binario no recibido en 15 segundos.")
            return 1
        if "error" in history_result:
            print("Error consultando historial:", history_result["error"])
            return 1

        response = history_result.get("response")
        if response is None:
            print("Respuesta vacía del historial de IQ Option.")
            return 1

        # Compare the aggregate closed-options history with the individual
        # betinfo lookup used by the settlement worker. Only query one exact
        # closed order ID, and isolate the library call behind a hard timeout.
        msg = response.get("msg") if isinstance(response, dict) else None
        result = msg.get("result") if isinstance(msg, dict) else None
        closed_options = result.get("closed_options") if isinstance(result, dict) else None
        sample_order_id = None
        if isinstance(closed_options, list):
            for option in closed_options:
                if not isinstance(option, dict):
                    continue
                raw_id = option.get("id")
                candidate_ids = raw_id if isinstance(raw_id, (list, tuple)) else [raw_id]
                sample_order_id = next(
                    (value for value in candidate_ids
                     if value is not None and not isinstance(value, bool)),
                    None,
                )
                if sample_order_id is not None:
                    break

        individual_result = {
            "requested": sample_order_id is not None,
            "order_id": sample_order_id,
        }
        if sample_order_id is not None:
            betinfo_result = {}
            betinfo_done = threading.Event()

            def request_betinfo():
                try:
                    betinfo_result["response"] = iq.get_betinfo(int(sample_order_id))
                except Exception as exc:
                    betinfo_result["error"] = str(exc)[:200]
                finally:
                    betinfo_done.set()

            threading.Thread(
                target=request_betinfo,
                name="iq-practice-individual-betinfo",
                daemon=True,
            ).start()
            if not betinfo_done.wait(15.0):
                individual_result["timeout"] = True
                individual_result["error"] = "individual betinfo exceeded 15 seconds"
            elif "error" in betinfo_result:
                individual_result["error"] = betinfo_result["error"]
            else:
                individual_result["response"] = redact(betinfo_result.get("response"))
        else:
            individual_result["error"] = "no closed option ID was available in history"

        output = {
            "diagnostic": "iqoption_recent_options_read_only",
            "captured_at_utc": datetime.now(timezone.utc).isoformat(),
            "account_mode": "PRACTICE",
            "requested_limit": 10,
            "instrument_type": "binary,turbo (legacy history endpoint)",
            "response": redact(response),
            "individual_betinfo": individual_result,
        }
        print("BEGIN_REDACTED_IQOPTION_HISTORY_JSON")
        print(json.dumps(output, ensure_ascii=False, indent=2, default=str))
        print("END_REDACTED_IQOPTION_HISTORY_JSON")
        print("No se envió ninguna orden.")
        return 0
    finally:
        try:
            iq.api.close()
        except Exception:
            pass


if __name__ == "__main__":
    raise SystemExit(main())
