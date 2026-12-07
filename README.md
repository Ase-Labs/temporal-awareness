# Ase Labs Temporal Awareness v4.4.1

## Public Demo Edition

> **Source-available Alpha:** für Evaluation, Lernen, Forschung und die unter der PolyForm Noncommercial License erlaubte nichtkommerzielle Nutzung. Kein autonomes Behebungssystem und keine produktionszertifizierte Incident-Plattform.

Temporal Awareness hält fest, **was zu einem bestimmten Zeitpunkt tatsächlich bekannt war**, welche Hypothesen daraus entstanden und wodurch sie später geändert, verworfen oder bestätigt wurden.

## Was die Demo zeigt

- getrennte Ereignis-, Erfassungs- und Analysezeit;
- reproduzierbare historische Checkpoints;
- Hypothesenverlauf, Widersprüche und kontrollierte Rollbacks;
- Workspace-, Incident- und Stream-Struktur;
- Maßnahmen, Beobachtungsfenster und Ergebnisse;
- lokale API, CLI und Browseroberfläche.

## 60-Sekunden-Start

### Windows

```text
Start.bat
```

### Plattformunabhängig

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# Linux/macOS: source .venv/bin/activate
python -m pip install -e ".[api]"
ta about
python examples/run_demo.py
python examples/run_api.py
```

Dashboard: `http://127.0.0.1:8000/dashboard`

## Öffentliche Verifikation

```bash
python -m pip install -e ".[dev]"
python -m pytest -q
python scripts/package_check.py .
python scripts/release_check.py .
```

Die Public Demo enthält einen ausgewählten Regressionstest-Satz und synthetische Demofälle. Interne Pilotfälle und die vollständige kommerzielle Bewertungsbasis sind nicht enthalten.

## Produktgrenze

Bundled benchmark and validation reports are **internal deterministic validation** and **not an independent external proof** of superiority over third-party systems. A **separate external benchmark** is required for broader comparative claims. The included **Benchmark & Evidence Pack** can generate `external_prompt_pack.jsonl`, but **General superiority over real external LLM** systems is not claimed.

Keine Alarmierungs- oder Bereitschaftsplattform, keine automatische Ausführung externer Maßnahmen, keine kryptografische Beweiskette, keine Hochverfügbarkeit und keine Produktionszertifizierung.

## Lizenz und kommerzielle Nutzung

`LICENSE.md` enthält die PolyForm Noncommercial License 1.0.0. Kommerzielle Bereitstellung, Einbindung in bezahlte Produkte oder Dienstleistungen und geschäftliche Pilotnutzung erfordern eine gesonderte schriftliche Vereinbarung; siehe `COMMERCIAL_LICENSING.md`.

**Ase Labs** ist die Produkt- und Herausgebermarke. Copyright und Lizenzierung liegen bei Ahmet Ase, solange keine konkrete juristische Ase-Labs-Gesellschaft schriftlich als Rechteinhaber oder Vertragspartner benannt ist.

Copyright © 2026 Ahmet Ase. Alle Rechte außerhalb der ausdrücklich erteilten Lizenz bleiben vorbehalten.
