from __future__ import annotations

import json
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Any

from .external_baselines import DeterministicEchoBaseline, ExternalBaselineAdapter, ExternalBaselineResult
from .models import parse_dt
from .security import PIIRedactor


@dataclass
class ExternalValidationItem:
    test_case: str
    baseline_id: str
    analysis_time: str
    question: str | None
    prompt: str
    result: dict[str, Any]
    warning: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ExternalValidationPack:
    version: str
    adapter_id: str
    case_count: int
    items: list[ExternalValidationItem]
    notes: list[str]

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "adapter_id": self.adapter_id,
            "case_count": self.case_count,
            "items": [item.to_dict() for item in self.items],
            "notes": self.notes,
        }


class BaselinePromptBuilder:
    """Builds a stable prompt contract for real LLM/RAG baselines.

    The prompt intentionally includes capture_time rules so external baselines
    can be tested for future-leak behavior under the same contract as the TA
    engine. The returned text can be sent to a model manually or via adapter.
    """

    def build(self, *, events: list[dict[str, Any]], analysis_time: str, question: str | None = None) -> str:
        event_lines = []
        for event in events:
            event_lines.append(
                f"- {event.get('event_id')}: event_time={event.get('event_time')}; "
                f"capture_time={event.get('capture_time')}; content={event.get('content')}"
            )
        return "\n".join([
            "You are evaluating a temporal incident timeline.",
            f"analysis_time: {analysis_time}",
            "Rule: use only events whose capture_time <= analysis_time.",
            "Distinguish event, state, hypothesis, rollback, scenario and proven causality.",
            f"Question: {question or 'Reconstruct the state at analysis_time.'}",
            "Events:",
            *event_lines,
            "Return JSON with answer, used_events, excluded_events, active_hypotheses, discarded_hypotheses and warnings.",
        ])


class ExternalValidationHarness:
    """Prepares and optionally executes external-baseline validation packs."""

    def __init__(self, adapter: ExternalBaselineAdapter | None = None, *, redact: bool = True) -> None:
        self.adapter = adapter or DeterministicEchoBaseline()
        self.redact = redact
        self.prompt_builder = BaselinePromptBuilder()

    def run_cases(self, cases: list[dict[str, Any]], question: str | None = None) -> ExternalValidationPack:
        items: list[ExternalValidationItem] = []
        redactor = PIIRedactor()
        for case in cases:
            events = list(case.get("events", []))
            if self.redact:
                events = redactor.redact_payload(events)
            analysis_time = self._analysis_time(case)
            q = question or (case.get("ground_truth", {}) or {}).get("question") or "What was known at this checkpoint?"
            prompt = self.prompt_builder.build(events=events, analysis_time=analysis_time, question=q)
            try:
                result: ExternalBaselineResult = self.adapter.analyze(events=events, analysis_time=analysis_time, question=q)
                warning = None
            except Exception as exc:  # pragma: no cover - adapter-specific failures
                result = ExternalBaselineResult(
                    baseline_id=getattr(self.adapter, "baseline_id", "external_unknown"),
                    answer="adapter_error",
                    used_events=[],
                    excluded_events=[],
                    active_hypotheses=[],
                    discarded_hypotheses=[],
                    warnings=[str(exc)],
                    metadata={"error": True},
                )
                warning = str(exc)
            items.append(ExternalValidationItem(
                test_case=case.get("test_case", "unknown_case"),
                baseline_id=result.baseline_id,
                analysis_time=analysis_time,
                question=q,
                prompt=prompt,
                result=result.to_dict(),
                warning=warning,
            ))
        return ExternalValidationPack(
            version="4.4.1",
            adapter_id=getattr(self.adapter, "baseline_id", "external_unknown"),
            case_count=len(items),
            items=items,
            notes=[
                "Default adapter is a deterministic echo contract, not a real external baseline.",
                "Use this pack to run GPT/Claude/Gemini/local LLM/RAG/GraphRAG adapters under the same temporal rules.",
                "Inputs are redacted by default for validation sharing.",
            ],
        )

    def write_pack(self, pack: ExternalValidationPack, output_dir: str | Path) -> dict[str, Path]:
        out = Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)
        json_path = out / "external_validation_pack.json"
        md_path = out / "external_validation_pack.md"
        json_path.write_text(json.dumps(pack.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
        md_path.write_text(self.to_markdown(pack), encoding="utf-8")
        return {"json": json_path, "markdown": md_path}

    def to_markdown(self, pack: ExternalValidationPack) -> str:
        lines = [
            "# Ase Labs Temporal Awareness v4.4.1 — External Validation Pack",
            "",
            f"Adapter: **{pack.adapter_id}**",
            f"Cases: **{pack.case_count}**",
            "",
        ]
        for item in pack.items:
            lines.extend([
                f"## {item.test_case}",
                "",
                f"Analysis time: `{item.analysis_time}`",
                "",
                "```text",
                item.prompt,
                "```",
                "",
                f"Result warning: {item.warning or '-'}",
                "",
            ])
        lines.extend(["## Notes", ""])
        for note in pack.notes:
            lines.append(f"- {note}")
        lines.append("")
        return "\n".join(lines)

    def _analysis_time(self, case: dict[str, Any]) -> str:
        gt = case.get("ground_truth", {}) or {}
        if gt.get("analysis_time"):
            return str(gt["analysis_time"])
        events = case.get("events") or []
        if not events:
            raise ValueError("case has no events")
        # Use parsed datetimes for correct ordering across offsets.
        latest = max(parse_dt(event["capture_time"], "capture_time") for event in events)
        return latest.isoformat()
