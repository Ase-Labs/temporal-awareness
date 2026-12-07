# Ase Labs Temporal Awareness v4.4.1

**Temporal Incident Intelligence** for reconstructing what was actually known at a specific point in time.

Temporal Awareness separates event time, capture time and analysis time, creates reproducible historical checkpoints, preserves hypothesis revisions and corrections, and links operational actions to later observed outcomes.

It complements existing monitoring and incident-management systems. It is not an alerting replacement and does not execute external remediation automatically.

## Core capabilities

- persistent Workspace → Incident → Stream hierarchy;
- independent provenance-aware incident streams;
- historical checkpoints without future-information leakage;
- versioned hypotheses, contradictions and controlled rollbacks;
- incident-pinned declarative domain packages;
- action, observation-window and outcome feedback loop;
- local SQLite persistence and optional local llama.cpp-compatible models;
- API, CLI, local dashboard and governance export.

## Quick start

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# Linux/macOS: source .venv/bin/activate
python -m pip install -e ".[api]"
ta about
python examples/run_api.py
```

Open `http://127.0.0.1:8000/dashboard`.

## Publisher and rights

**Publisher/product brand:** Ase Labs  
**Product:** Temporal Awareness  
**Copyright and licensor:** Ahmet Ase, unless a signed agreement names a different legal entity.
