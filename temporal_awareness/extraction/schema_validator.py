from __future__ import annotations

from typing import Any


REQUIRED_EXTRACTED_EVENT_FIELDS = {
    "event_id",
    "content",
    "event_time",
    "capture_time",
    "source",
    "evidence_strength",
    "uncertainty",
    "relations_to_previous_events",
}


class StrictExtractionValidator:
    """Rejects incomplete LLM extraction payloads before they enter the ledger."""

    def validate(self, payload: dict[str, Any]) -> dict[str, Any]:
        missing = sorted(REQUIRED_EXTRACTED_EVENT_FIELDS - set(payload.keys()))
        if missing:
            raise ValueError(f"invalid LLM extraction: missing fields {missing}")
        if "observation_type" not in payload:
            raise ValueError("invalid LLM extraction: missing canonical observation_type")
        if "observation_types" in payload and not isinstance(payload.get("observation_types"), list):
            raise ValueError("invalid LLM extraction: observation_types must be a list")
        source = payload.get("source")
        if not isinstance(source, dict) or not source.get("type") or not source.get("name"):
            raise ValueError("invalid LLM extraction: source.type and source.name required")
        return payload
