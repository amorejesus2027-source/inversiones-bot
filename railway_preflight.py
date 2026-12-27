"""Preflight de despliegue: valida imports antes de iniciar el worker."""
from pathlib import Path
import importlib
import sys

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

mod = importlib.import_module("evolution")
required = ("init_evolution", "active_config", "record_features", "run_evolution")
missing = [name for name in required if not callable(getattr(mod, name, None))]
if missing:
    raise SystemExit(
        "DEPLOY_PREFLIGHT_FAILED: evolution.py incompatible; faltan: " + ", ".join(missing)
    )
print(f"DEPLOY_PREFLIGHT_OK | evolution={Path(mod.__file__).resolve()} | API={','.join(required)}")
