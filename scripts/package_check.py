from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(sys.argv[1] if len(sys.argv) > 1 else '.').resolve()
REQUIRED = {'NOTICE.md', 'frontend/index.html', 'README.md', 'LICENSING_REVIEW_REQUIRED.md', 'LICENSE.md', 'pyproject.toml', 'temporal_awareness/api.py', 'examples/run_api.py', 'examples/run_demo.py', 'temporal_awareness/version.py', 'COMMERCIAL_LICENSING.md', 'demo_cases/test_future_leak.json', 'SECURITY.md'}
FORBIDDEN_PARTS = {'__pycache__', '.pytest_cache', '.venv', 'venv', 'build', 'dist'}
FORBIDDEN_SUFFIXES = {'.pyc', '.pyo', '.db', '.sqlite', '.sqlite3'}
SENSITIVE_PATTERNS = [
    re.compile(r'(?i)[A-Z]:\\\\(?:Users|Lokal_Modelle|Tools)\\\\'),
    re.compile(r'(?i)token=abcdef123456'),
    re.compile(r'(?i)change-me-before-running'),
    re.compile(r'(?i)Qwen.*Uncensored'),
]

errors = []
for name in sorted(REQUIRED):
    if not (ROOT / name).exists():
        errors.append(f'missing required file: {name}')

for p in ROOT.rglob('*'):
    if not p.is_file():
        continue
    rel = p.relative_to(ROOT)
    if set(rel.parts) & FORBIDDEN_PARTS:
        errors.append(f'forbidden generated directory: {rel}')
    if p.suffix.lower() in FORBIDDEN_SUFFIXES:
        errors.append(f'forbidden generated file: {rel}')
    if p.stat().st_size > 5_000_000:
        errors.append(f'unexpected file larger than 5 MB: {rel}')
    if rel.as_posix() == 'scripts/package_check.py':
        continue
    if p.suffix.lower() in {'.md', '.txt', '.toml', '.json', '.py', '.ps1', '.bat', '.yml', '.yaml', '.html'}:
        try:
            text = p.read_text(encoding='utf-8')
        except Exception:
            continue
        for pattern in SENSITIVE_PATTERNS:
            if pattern.search(text):
                errors.append(f'sensitive/local value in {rel}: {pattern.pattern}')

if errors:
    print('PACKAGE CHECK FAILED')
    for error in errors:
        print('-', error)
    raise SystemExit(1)
print('PACKAGE CHECK PASSED')
