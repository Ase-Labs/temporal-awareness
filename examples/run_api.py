from pathlib import Path
import os
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

"""FastAPI entry point for the local Temporal Awareness dashboard.

Run from the project root:
    python examples/run_api.py

Optional environment variables:
    TA_API_HOST=127.0.0.1
    TA_API_PORT=8000
    TA_DB_PATH=data/temporal_awareness.db

Direct uvicorn alternative:
    python -m uvicorn temporal_awareness.api:create_app --factory --host 127.0.0.1 --port 8000
"""

from temporal_awareness.api import create_app
from temporal_awareness.product import DISPLAY_NAME, EDITION
from temporal_awareness.version import VERSION

DB_PATH = os.getenv("TA_DB_PATH", "data/temporal_awareness.db")
app = create_app(db_path=DB_PATH)


def main() -> None:
    try:
        import uvicorn
    except Exception as exc:  # pragma: no cover - optional dependency guard
        raise SystemExit("FastAPI API runner requires: pip install fastapi uvicorn") from exc

    host = os.getenv("TA_API_HOST", "127.0.0.1")
    port_text = os.getenv("TA_API_PORT", "8000")
    try:
        port = int(port_text)
    except ValueError as exc:
        raise SystemExit(f"Invalid TA_API_PORT: {port_text!r}") from exc

    print(f"{DISPLAY_NAME} API v{VERSION} — {EDITION}")
    print(f"Storage: {DB_PATH}")
    print(f"Dashboard: http://{host}:{port}/dashboard")
    print("Stop with CTRL+C")
    uvicorn.run(app, host=host, port=port, log_level="info")


if __name__ == "__main__":
    main()
