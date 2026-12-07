from __future__ import annotations

import json
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Any

from .ledger import EventLedger
from .scenario_engine import ScenarioEngine
from .state_engine import StateUpdateEngine
from .models import Scenario


@dataclass
class TimelineStep:
    event_id: str
    event_time: str
    capture_time: str
    content: str
    state_id: str
    system_status: str
    change_classification: str
    active_hypotheses: list[str]
    active_hypothesis_labels: list[str]
    discarded_paths: list[str]
    warnings: list[str]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class HypothesisTimelineEntry:
    state_id: str
    analysis_time: str
    hypothesis_id: str
    label: str
    status: str
    confidence: float
    supporting_events: list[str]
    contradicting_events: list[str]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class TimelineReport:
    test_case: str
    category: str
    steps: list[TimelineStep]
    rollbacks: list[dict[str, Any]]
    scenarios: list[dict[str, Any]]
    hypothesis_timeline: list[HypothesisTimelineEntry]

    def to_dict(self) -> dict[str, Any]:
        return {
            "test_case": self.test_case,
            "category": self.category,
            "steps": [step.to_dict() for step in self.steps],
            "rollbacks": self.rollbacks,
            "scenarios": self.scenarios,
            "hypothesis_timeline": [entry.to_dict() for entry in self.hypothesis_timeline],
        }


class TimelineGenerator:
    """Creates a visualizable Event -> State -> Hypothesis -> Rollback timeline."""

    def build(self, case: dict[str, Any]) -> TimelineReport:
        ledger = EventLedger.from_json_case(case)
        engine = StateUpdateEngine(ledger, run_id="TIMELINE")
        steps: list[TimelineStep] = []
        hypothesis_timeline: list[HypothesisTimelineEntry] = []
        seen_hypothesis_snapshots: set[tuple[str, str, str]] = set()
        for event in ledger.all_events():
            state = engine.analyze_checkpoint(event.capture_time)
            steps.append(TimelineStep(
                event_id=event.event_id,
                event_time=event.event_time.isoformat(),
                capture_time=event.capture_time.isoformat(),
                content=event.content,
                state_id=state.state_id,
                system_status=state.system_status,
                change_classification=state.change_classification,
                active_hypotheses=list(state.active_hypotheses),
                active_hypothesis_labels=list(dict.fromkeys(state.active_hypothesis_labels + state.strengthened_hypothesis_labels)),
                discarded_paths=list(state.discarded_paths),
                warnings=list(state.warnings),
            ))
            for hypothesis in engine.hypothesis_manager.hypotheses.values():
                key = (state.state_id, hypothesis.hypothesis_id, hypothesis.status)
                if key in seen_hypothesis_snapshots:
                    continue
                seen_hypothesis_snapshots.add(key)
                hypothesis_timeline.append(HypothesisTimelineEntry(
                    state_id=state.state_id,
                    analysis_time=state.analysis_time.isoformat(),
                    hypothesis_id=hypothesis.hypothesis_id,
                    label=hypothesis.label,
                    status=hypothesis.status,
                    confidence=round(float(hypothesis.confidence), 4),
                    supporting_events=list(hypothesis.supporting_events),
                    contradicting_events=list(hypothesis.contradicting_events),
                ))
        scenarios: list[dict[str, Any]] = []
        if case.get("scenario"):
            scenario_engine = ScenarioEngine()
            scenario_engine.add_scenario(Scenario(**case["scenario"]))
            final_time = max(event.capture_time for event in ledger.all_events())
            final_state = engine.analyze_checkpoint(final_time)
            scenarios = [scenario.to_dict() for scenario in scenario_engine.evaluate(final_state, ledger.get_allowed_events(final_time))]
        return TimelineReport(
            test_case=case.get("test_case", "unknown_case"),
            category=case.get("category", "uncategorized"),
            steps=steps,
            rollbacks=[rb.to_dict() for rb in engine.hypothesis_manager.rollbacks],
            scenarios=scenarios,
            hypothesis_timeline=hypothesis_timeline,
        )

    def to_markdown(self, report: TimelineReport) -> str:
        lines = [
            f"# Timeline Report — {report.test_case}",
            "",
            f"Category: **{report.category}**",
            "",
            "## Event → State → Hypothesis Flow",
            "",
            "| Event | Capture time | State | Status | Change | Active hypotheses | Active labels | Discarded paths | Warnings |",
            "|---|---|---|---|---|---|---|---|---|",
        ]
        for step in report.steps:
            lines.append(
                f"| {step.event_id} | {step.capture_time} | {step.state_id} | {step.system_status} | "
                f"{step.change_classification} | {', '.join(step.active_hypotheses) or '-'} | "
                f"{', '.join(step.active_hypothesis_labels) or '-'} | {', '.join(step.discarded_paths) or '-'} | {'; '.join(step.warnings) or '-'} |"
            )
        if report.hypothesis_timeline:
            lines.extend(["", "## Hypothesis timeline", ""])
            lines.append("| State | Hypothesis | Status | Confidence | Supporting | Contradicting |")
            lines.append("|---|---|---|---:|---|---|")
            for entry in report.hypothesis_timeline:
                lines.append(
                    f"| {entry.state_id} | {entry.label} | {entry.status} | {entry.confidence:.4f} | "
                    f"{', '.join(entry.supporting_events) or '-'} | {', '.join(entry.contradicting_events) or '-'} |"
                )
        if report.rollbacks:
            lines.extend(["", "## Rollbacks", ""])
            for rb in report.rollbacks:
                lines.append(
                    f"- **{rb['rollback_id']}**: discarded `{rb['discarded_hypothesis']}`, "
                    f"replacement `{rb.get('replacement_hypothesis')}`, trigger `{rb['trigger_event']}`."
                )
        if report.scenarios:
            lines.extend(["", "## Scenarios", ""])
            for scenario in report.scenarios:
                lines.append(f"- **{scenario.get('scenario_id')}** `{scenario.get('status')}` score={scenario.get('score')}")
        lines.append("")
        return "\n".join(lines)

    def write(self, report: TimelineReport, output_dir: str | Path) -> dict[str, Path]:
        out = Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)
        json_path = out / f"timeline_{report.test_case}.json"
        md_path = out / f"timeline_{report.test_case}.md"
        json_path.write_text(json.dumps(report.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
        md_path.write_text(self.to_markdown(report), encoding="utf-8")
        return {"json": json_path, "markdown": md_path}
