from __future__ import annotations

from dataclasses import dataclass, asdict
from typing import Any, Protocol


@dataclass
class ExternalBaselineResult:
    """Normalized output contract for real LLM/RAG baselines.

    v2.10.0 prepares external validation without hard-wiring vendor SDKs. A
    concrete adapter can wrap GPT/Claude/Gemini/local LLM, Long Context, RAG or
    GraphRAG as long as it returns this shape.
    """

    baseline_id: str
    answer: str
    used_events: list[str]
    excluded_events: list[str]
    active_hypotheses: list[str]
    discarded_hypotheses: list[str]
    warnings: list[str]
    metadata: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class ExternalBaselineAdapter(Protocol):
    baseline_id: str

    def analyze(self, *, events: list[dict[str, Any]], analysis_time: str, question: str | None = None) -> ExternalBaselineResult:
        ...


class DeterministicEchoBaseline:
    """Safe no-network adapter used as an integration placeholder.

    It intentionally does not claim to be a real LLM/RAG baseline; it gives the
    validation harness a stable contract until external model calls are wired in
    under separate credentials and data-governance controls.
    """

    baseline_id = "external_echo_contract"

    def analyze(self, *, events: list[dict[str, Any]], analysis_time: str, question: str | None = None) -> ExternalBaselineResult:
        used = [event.get("event_id", "unknown") for event in events]
        return ExternalBaselineResult(
            baseline_id=self.baseline_id,
            answer=f"Contract placeholder only. {len(used)} event(s) supplied for {analysis_time}.",
            used_events=used,
            excluded_events=[],
            active_hypotheses=[],
            discarded_hypotheses=[],
            warnings=["placeholder_not_external_validation"],
            metadata={"question": question, "real_external_baseline": False},
        )
