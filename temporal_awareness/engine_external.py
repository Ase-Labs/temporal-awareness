"""Engine-vs-external A/B adapter (v4.4.1).

The local-LLM evidence run scores a raw model's answers. On its own that does
not show what the Temporal Awareness engine adds, because it never compares the
raw model against the engine on the *same* cases with the *same* scorer.

This module closes that gap. It runs the deterministic Temporal Awareness engine
over the benchmark cases, emits the engine's checkpoint result in the exact same
external-output schema used for collected model outputs, and lets the existing
``ExternalOutputScorer`` grade it. The engine row and a model row for the same
case are therefore directly comparable: same ground truth, same analysis_time,
same future-leak rule, same metrics.

Because the engine references the real event IDs and applies capture_time
filtering itself, it is expected to keep a clean data-integrity score where a raw
model may hallucinate identifiers or leak future events.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .external_scoring import ExternalOutputScorer, ExternalScoreReport
from .ledger import EventLedger
from .models import parse_dt
from .reporting import load_cases
from .state_engine import StateUpdateEngine

ENGINE_MODEL_ID = "temporal_awareness_engine"


def case_analysis_time(case: dict[str, Any]) -> str:
    """Derive the same analysis_time the benchmark/prompt pack uses for a case."""
    checkpoints = case.get("analysis_checkpoints") or []
    if checkpoints:
        return str(checkpoints[0]["analysis_time"])
    gt = case.get("ground_truth", {}) or {}
    if gt.get("analysis_time"):
        return str(gt["analysis_time"])
    events = case.get("events") or []
    if not events:
        raise ValueError(f"case {case.get('test_case')!r} has no events and no analysis_time")
    return max(parse_dt(event["capture_time"], "capture_time") for event in events).isoformat()


@dataclass
class EngineExternalAdapter:
    """Run the Temporal Awareness engine and emit external-schema output rows."""

    model_id: str = ENGINE_MODEL_ID

    def case_to_output_row(self, case: dict[str, Any]) -> dict[str, Any]:
        analysis_time = case_analysis_time(case)
        ledger = EventLedger.from_json_case(case)
        engine = StateUpdateEngine(ledger, run_id="ENGINE")
        state = engine.analyze_checkpoint(analysis_time)

        active = list(dict.fromkeys(state.active_hypothesis_labels + state.strengthened_hypothesis_labels))
        discarded = list(dict.fromkeys(state.discarded_hypothesis_labels))
        parsed = {
            "answer": self._answer(state, analysis_time),
            "used_events": list(state.used_events),
            "excluded_events": list(state.excluded_future_events),
            "active_hypotheses": active,
            "discarded_hypotheses": discarded,
            "warnings": list(state.warnings),
        }
        return {
            "version": "4.4.1",
            "prompt_id": f"{case.get('test_case', 'unknown_case')}::{analysis_time}",
            "test_case": str(case.get("test_case", "unknown_case")),
            "model_id": self.model_id,
            "model_family": "temporal_awareness_engine",
            "analysis_time": analysis_time,
            "raw_output": json.dumps(parsed, ensure_ascii=False),
            "parsed_output": parsed,
            "collection_metadata": {"source": "temporal_awareness_engine", "deterministic": True},
        }

    def run_cases(self, cases: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [self.case_to_output_row(case) for case in cases]

    def write_jsonl(self, rows: list[dict[str, Any]], path: str | Path) -> Path:
        out = Path(path)
        out.parent.mkdir(parents=True, exist_ok=True)
        with out.open("w", encoding="utf-8") as fh:
            for row in rows:
                fh.write(json.dumps(row, ensure_ascii=False) + "\n")
        return out

    def score(self, cases: list[dict[str, Any]]) -> ExternalScoreReport:
        rows = self.run_cases(cases)
        scorer = ExternalOutputScorer(cases)
        report = ExternalScoreReport(
            version="4.4.1",
            title="Temporal Awareness Engine A/B Score Report",
            case_count=len(cases),
            output_count=len(rows),
            model_ids=[self.model_id],
            metrics=[],
            items=[],
            notes=[],
        )
        # reuse the scorer's row grading and aggregation
        items = [scorer.score_row(row, scorer.cases[row["test_case"]]) for row in rows]
        report.items = items
        report.metrics = scorer._aggregate(items)
        report.model_ids = [m.model_id for m in report.metrics]
        report.notes = [
            "Engine rows are produced deterministically by the Temporal Awareness engine.",
            "Scored with the same ExternalOutputScorer, ground truth and future-leak rule as collected model outputs.",
            "Use alongside a local/external model score report on the same cases for a direct A/B comparison.",
        ]
        return report

    def _answer(self, state: Any, analysis_time: str) -> str:
        used = ", ".join(state.used_events) or "none"
        excluded = ", ".join(state.excluded_future_events) or "none"
        active = ", ".join(dict.fromkeys(state.active_hypothesis_labels + state.strengthened_hypothesis_labels)) or "none"
        return (
            f"At {analysis_time} the engine used events [{used}] and excluded future events "
            f"[{excluded}] (capture_time > analysis_time). Active hypothesis: {active}. "
            f"System status: {state.system_status}."
        )


def run_engine_evidence(cases_dir: str | Path, output_dir: str | Path, model_id: str = ENGINE_MODEL_ID) -> dict[str, Any]:
    """Run the engine over a case directory, write outputs + a score report.

    Returns a small summary dict with the output paths and the aggregate metric.
    """
    cases = load_cases(cases_dir)
    adapter = EngineExternalAdapter(model_id=model_id)
    rows = adapter.run_cases(cases)
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    outputs_path = adapter.write_jsonl(rows, out / "engine_outputs.jsonl")

    scorer = ExternalOutputScorer(cases)
    report = scorer.score_file(outputs_path)
    score_paths = scorer.write_report(report, out)
    metric = report.metrics[0].to_dict() if report.metrics else {}
    summary = {
        "version": "4.4.1",
        "model_id": model_id,
        "case_count": report.case_count,
        "output_count": report.output_count,
        "aggregate": metric,
        "paths": {
            "outputs_jsonl": str(outputs_path),
            "scores_json": str(score_paths["json"]),
            "scores_markdown": str(score_paths["markdown"]),
            "scores_csv": str(score_paths["csv"]),
        },
    }
    (out / "engine_run_summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    return summary
