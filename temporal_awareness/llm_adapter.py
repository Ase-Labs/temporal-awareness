from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from .consistency_guard import ConsistencyGuard
from .models import TemporalState


class LLMClient(Protocol):
    def generate(self, prompt: str) -> str:
        ...


@dataclass
class MockLLMClient:
    """Deterministic mock for tests and demos."""

    def generate(self, prompt: str) -> str:
        return "Temporal analysis generated from checked input only."


class LLMExplanationLayer:
    """Optional explanation layer.

    It receives only allowed events and checked state. The output is guarded again.
    """

    def __init__(self, client: LLMClient, guard: ConsistencyGuard) -> None:
        self.client = client
        self.guard = guard

    def explain(self, state: TemporalState, allowed_event_payloads: list[dict]) -> dict:
        prompt = build_prompt(state, allowed_event_payloads)
        output = self.client.generate(prompt)
        validation = self.guard.validate_llm_output(state.analysis_time, output)
        return {"text": output, "validation": validation}


def build_prompt(state: TemporalState, allowed_event_payloads: list[dict]) -> str:
    return f"""
Du bist die Erklärungsschicht eines Temporal-Awareness-Systems.
Du darfst nur die angegebenen erlaubten Events verwenden.
Du musst Event, State, Hypothese, Szenario und bewiesene Kausalität trennen.

analysis_time: {state.analysis_time.isoformat()}
state: {state.to_dict()}
allowed_events: {allowed_event_payloads}

Antwortformat:
- Zustand
- Veränderung
- Evidenz
- Hypothesen
- Rollback
- Unsicherheit
- Szenarien
- Warnungen
""".strip()

from .extraction.schema_validator import StrictExtractionValidator


def validate_extracted_event_payload(payload: dict) -> dict:
    """Convenience function for strict LLM extraction checks."""
    return StrictExtractionValidator().validate(payload)
