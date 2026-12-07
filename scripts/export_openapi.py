from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Export the Temporal Awareness FastAPI OpenAPI schema.")
    parser.add_argument("--out", default="docs/openapi.json", help="Output JSON path. Default: docs/openapi.json")
    args = parser.parse_args(argv)

    try:
        from temporal_awareness.api import create_app, VERSION
    except Exception as exc:  # pragma: no cover - dependency/environment dependent
        print(f"[FAIL] cannot import API app: {exc}", file=sys.stderr)
        return 1

    app = create_app(db_path=":memory:")
    schema = app.openapi()
    schema.setdefault("info", {})["version"] = VERSION

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(schema, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"[OK] OpenAPI schema exported to {out}")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
