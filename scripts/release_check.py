from __future__ import annotations

import re
import sys
import zipfile
from pathlib import Path

VERSION = "4.4.1"
FORBIDDEN_PARTS = {".pytest_cache", "__pycache__", ".ruff_cache", ".venv", "venv", "build", "dist", "htmlcov"}
FORBIDDEN_SUFFIXES = {".pyc", ".pyo", ".pyd", ".db", ".sqlite", ".sqlite3"}
FORBIDDEN_NAMES = {".coverage", ".env", "Thumbs.db", ".DS_Store"}
BASE_REQUIRED = {
    "README.md", "NOTICE.md", "pyproject.toml", "requirements.txt", "requirements-dev.txt",
    "temporal_awareness/api.py", "temporal_awareness/cli.py", "temporal_awareness/version.py",
    "frontend/index.html", "examples/run_api.py", "scripts/package_check.py",
    "temporal_awareness/product.py", "ASE_LABS_PRODUCT_IDENTITY.md", "TRADEMARKS.md",
}
PUBLIC_REQUIRED = BASE_REQUIRED | {"LICENSE.md", "COMMERCIAL_LICENSING.md", "demo_cases/test_future_leak.json"}
COMMERCIAL_REQUIRED = BASE_REQUIRED | {
    "LICENSE_PROPRIETARY.md", "README_FIRST.md", "customer/PILOT_SCOPE.md",
    "customer/ACCEPTANCE_CRITERIA.md", "docs/verification/RELEASE_VERIFICATION_v4_4_1.md",
}
PINNED_REQ_RE = re.compile(r"^[A-Za-z0-9_.-]+(\[[A-Za-z0-9_,.-]+\])?==[^\s#]+")

class View:
    def __init__(self, path: Path):
        self.path = path
        self.zf = zipfile.ZipFile(path) if path.is_file() and path.suffix.lower() == ".zip" else None
        if self.zf:
            raw_names = [i.filename.rstrip("/") for i in self.zf.infolist() if not i.is_dir()]
            first_parts = {Path(name).parts[0] for name in raw_names if Path(name).parts}
            candidate = next(iter(first_parts)) if len(first_parts) == 1 else ""
            # A single hidden/forbidden directory is content, not an archive root.
            # Otherwise a ZIP containing only .ruff_cache/... would be normalized
            # to CACHEDIR.TAG and evade the forbidden-directory check.
            self.prefix = (
                candidate + "/"
                if candidate and not candidate.startswith(".") and candidate not in FORBIDDEN_PARTS
                else ""
            )
            self.names = {name[len(self.prefix):] if self.prefix and name.startswith(self.prefix) else name for name in raw_names}
        else:
            self.prefix = ""
            self.names = {p.relative_to(path).as_posix() for p in path.rglob("*") if p.is_file()}
    def read(self, name: str) -> str | None:
        try:
            if self.zf:
                archive_name = self.prefix + name if self.prefix else name
                return self.zf.read(archive_name).decode("utf-8")
            p = self.path / name
            return p.read_text(encoding="utf-8") if p.exists() else None
        except Exception:
            return None
    def close(self):
        if self.zf: self.zf.close()

def main() -> int:
    path = Path(sys.argv[1] if len(sys.argv) > 1 else ".").resolve()
    if not path.exists():
        print(f"[FAIL] release target not found: {path}")
        return 1
    view = View(path)
    errors: list[str] = []
    try:
        is_commercial = "customer/PILOT_SCOPE.md" in view.names
        required = COMMERCIAL_REQUIRED if is_commercial else PUBLIC_REQUIRED
        for name in sorted(required - view.names):
            errors.append(f"missing required file: {name}")
        for name in sorted(view.names):
            p = Path(name)
            hit = set(p.parts) & FORBIDDEN_PARTS
            if hit: errors.append(f"forbidden directory part: {sorted(hit)[0]} in {name}")
            if p.name in FORBIDDEN_NAMES: errors.append(f"forbidden file name: {name}")
            if p.suffix.lower() in FORBIDDEN_SUFFIXES: errors.append(f"forbidden suffix: {name}")
        version_text = view.read("temporal_awareness/version.py") or ""
        if f'VERSION = "{VERSION}"' not in version_text:
            errors.append("temporal_awareness/version.py does not declare the expected version")
        pyproject = view.read("pyproject.toml") or ""
        if 'dynamic = ["version"]' not in pyproject and f'version = "{VERSION}"' not in pyproject:
            errors.append("pyproject.toml has no supported version declaration")
        for req_name in ("requirements.txt", "requirements-dev.txt"):
            text = view.read(req_name) or ""
            for idx, raw in enumerate(text.splitlines(), 1):
                line = raw.strip()
                if not line or line.startswith("#") or line.startswith("-r ") or line.startswith("-c "):
                    continue
                if not PINNED_REQ_RE.match(line):
                    errors.append(f"{req_name}:{idx}: dependency is not pinned with ==: {line}")
        brand_surfaces = ("README.md", "NOTICE.md", "pyproject.toml", "temporal_awareness/product.py", "frontend/index.html", "Start.bat")
        for name in brand_surfaces:
            content = view.read(name) or ""
            if "Ase Labs" not in content:
                errors.append(f"missing Ase Labs product branding in: {name}")
        product_module = view.read("temporal_awareness/product.py") or ""
        if f'VERSION = "{VERSION}"' in product_module:
            errors.append("product.py must use the central version module, not duplicate VERSION")
        readme = view.read("README.md") or ""
        if is_commercial and ("PolyForm" in readme or "LICENSE.md" in readme):
            errors.append("commercial README contains Public Demo licensing language")
        if not is_commercial and "proprietary, confidential" in readme.lower():
            errors.append("public README contains Commercial Pilot confidentiality language")

        if errors:
            print(f"[FAIL] {path} failed release checks:")
            for e in errors: print(f"  - {e}")
            return 1
        print(f"[OK] {path} passed release checks for v{VERSION}")
        return 0
    finally:
        view.close()

if __name__ == "__main__":
    raise SystemExit(main())
