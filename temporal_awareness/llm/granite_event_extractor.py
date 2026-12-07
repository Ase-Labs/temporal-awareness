from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from temporal_awareness.extraction.schema_validator import StrictExtractionValidator
from temporal_awareness.models import TemporalEvent

from .event_normalizer import EventNormalizer
from .json_tools import extract_json_object


class ChatClient(Protocol):
    def chat(self, messages: list[dict[str, str]], **overrides) -> str:
        ...


@dataclass
class GraniteEventExtractor:
    """Local Granite/llama.cpp text-to-event extraction pipeline.

    The LLM returns a flexible candidate. The normalizer converts it into the
    strict event schema. StrictExtractionValidator then catches missing fields.
    Add the returned payload through EventLedger.add_event() to calibrate
    evidence and infer contradictions deterministically.
    """

    client: ChatClient
    normalizer: EventNormalizer | None = None
    validator: StrictExtractionValidator | None = None

    def __post_init__(self) -> None:
        self.normalizer = self.normalizer or EventNormalizer()
        self.validator = self.validator or StrictExtractionValidator()

    def extract_payload(self, text: str, *, event_id: str = "LLM-001") -> dict:
        response = self.client.chat(self.messages(text), temperature=0.0, max_tokens=700)
        candidate = extract_json_object(response)
        payload = self.normalizer.normalize(candidate, event_id=event_id)
        return self.validator.validate(payload)

    def extract_event(self, text: str, *, event_id: str = "LLM-001") -> TemporalEvent:
        return TemporalEvent.from_dict(self.extract_payload(text, event_id=event_id))

    def messages(self, text: str) -> list[dict[str, str]]:
        return [
            {
                "role": "system",
                "content": (
                    "You are a precise JSON extraction layer for a Temporal-Awareness system. "
                    "Answer only with valid JSON, no markdown. Do not explain. "
                    "Use ISO-8601 timestamps. Use numeric values as decimals, for example 2% = 0.02. "
                    "If the text contains multiple signals, return all of them in observation_types. "
                    "Do not copy placeholder scores. Set evidence_strength_candidate, uncertainty_candidate, "
                    "and extraction_confidence to non-zero values between 0.1 and 1.0 when the text contains a clear signal."
                ),
            },
            {
                "role": "user",
                "content": f"""
Extract one Temporal-Awareness event from this text.

Text:
{text}

Return exactly this JSON object shape:
{{
  "content": "...",
  "event_time": "2026-06-01T12:00:00+02:00",
  "capture_time": "2026-06-01T12:05:00+02:00",
  "source": {{
    "type": "manual",
    "name": "admin_report",
    "reliability": "medium"
  }},
  "numeric_values": {{}},
  "categorical_states": {{}},
  "observation_type": "primary_observation",
  "observation_types": ["observation_1", "observation_2"],
  "evidence_strength_candidate": 0.75,
  "uncertainty_candidate": 0.35,
  "extraction_confidence": 0.85
}}
""".strip(),
            },
        ]
