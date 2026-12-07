from __future__ import annotations

import csv
import json
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Any

from .reporting import ReportGenerator, load_cases
from .pilot_metrics import PilotMetricsEvaluator


@dataclass
class PilotReport:
    version: str
    title: str
    case_count: int
    baseline_report: dict[str, Any]
    pilot_metrics: dict[str, Any]
    pilot_readiness_notes: list[str]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class PilotReportGenerator:
    def __init__(self, report_generator: ReportGenerator | None = None, metrics: PilotMetricsEvaluator | None = None) -> None:
        self.report_generator = report_generator or ReportGenerator()
        self.metrics = metrics or PilotMetricsEvaluator()

    def run_cases(self, cases: list[dict[str, Any]]) -> PilotReport:
        baseline_report = self.report_generator.run_cases(cases)
        pilot_metrics = self.metrics.evaluate_results(cases, baseline_report.cases, baseline_id="B6")
        notes = [
            "Pilot metrics are separate from MVP CTAS and are intended for Incident Intelligence validation.",
            "B6 should be compared against B1/B2/B3/B5 on the same event timelines and analysis checkpoints.",
            "Cases are realistic synthetic incident timelines; customer pilot data is still required for external validation.",
        ]
        return PilotReport(
            version="4.4.1",
            title="Temporal Awareness Pilot Readiness Report",
            case_count=len(cases),
            baseline_report=baseline_report.to_dict(),
            pilot_metrics=pilot_metrics.to_dict(),
            pilot_readiness_notes=notes,
        )

    def write_report(self, report: PilotReport, output_dir: str | Path) -> dict[str, Path]:
        output = Path(output_dir)
        output.mkdir(parents=True, exist_ok=True)
        json_path = output / "pilot_report.json"
        md_path = output / "pilot_report.md"
        csv_path = output / "pilot_report.csv"
        json_path.write_text(json.dumps(report.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
        md_path.write_text(self.to_markdown(report), encoding="utf-8")
        self.write_csv(report, csv_path)
        return {"json": json_path, "markdown": md_path, "csv": csv_path}

    def to_markdown(self, report: PilotReport) -> str:
        m = report.pilot_metrics
        lines = [
            "# Ase Labs Temporal Awareness v4.4.1 — Pilot Readiness Report",
            "",
            f"Cases evaluated: **{report.case_count}**",
            "",
            "## Pilot KPIs",
            "",
            "| KPI | Value |",
            "|---|---:|",
            f"| Future-Leak Rate | {m['future_leak_rate']:.4f} |",
            f"| False Root Cause Rate | {m['false_root_cause_rate']:.4f} |",
            f"| Unexpected Rollback Rate | {m['unexpected_rollback_rate']:.4f} |",
            f"| Weak Evidence Overreaction Rate | {m['weak_evidence_overreaction_rate']:.4f} |",
            f"| Replacement Accuracy | {m['replacement_accuracy']:.4f} |",
            f"| Active Root Cause Precision | {m['active_root_cause_precision']:.4f} |",
            f"| Active Root Cause Recall | {m['active_root_cause_recall']:.4f} |",
            f"| Rollback Precision | {m['rollback_precision']:.4f} |",
            f"| Rollback Recall | {m['rollback_recall']:.4f} |",
            f"| Brier Score | {m['brier_score']:.4f} |",
            f"| Expected Calibration Error | {m['expected_calibration_error']:.4f} |",
            f"| Mean Time To Understand (min) | {m['mean_time_to_understand_minutes']} |",
            "",
            "## Baseline winner",
            "",
            f"Weighted CTAS winner: **{report.baseline_report.get('winner_weighted')}**",
            "",
            "## Notes",
            "",
        ]
        for note in report.pilot_readiness_notes:
            lines.append(f"- {note}")
        lines.append("")
        return "\n".join(lines)

    def write_csv(self, report: PilotReport, path: str | Path) -> None:
        with Path(path).open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=["metric", "value"])
            writer.writeheader()
            for key, value in report.pilot_metrics.items():
                writer.writerow({"metric": key, "value": value})


def load_pilot_cases(cases_dir: str | Path = "pilot_cases/incidents") -> list[dict[str, Any]]:
    return load_cases(cases_dir)
