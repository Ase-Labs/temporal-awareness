from __future__ import annotations

import csv
import json
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Any

from .baselines import BaselineRunner, BaselineResult
from .pilot_metrics import PilotMetricsEvaluator
from .models import parse_dt


@dataclass
class CaseValidationFinding:
    code: str
    severity: str
    message: str
    expected: Any = None
    actual: Any = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class CaseValidationResult:
    test_case: str
    category: str
    baseline_id: str
    passed: bool
    weighted_ctas: float
    findings: list[CaseValidationFinding]
    expected: dict[str, Any]
    actual: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "test_case": self.test_case,
            "category": self.category,
            "baseline_id": self.baseline_id,
            "passed": self.passed,
            "weighted_ctas": self.weighted_ctas,
            "findings": [finding.to_dict() for finding in self.findings],
            "expected": self.expected,
            "actual": self.actual,
        }


@dataclass
class ValidationReport:
    version: str
    baseline_id: str
    case_count: int
    passed_cases: int
    failed_cases: int
    failure_rate: float
    results: list[CaseValidationResult]
    notes: list[str]

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "baseline_id": self.baseline_id,
            "case_count": self.case_count,
            "passed_cases": self.passed_cases,
            "failed_cases": self.failed_cases,
            "failure_rate": self.failure_rate,
            "results": [result.to_dict() for result in self.results],
            "notes": self.notes,
        }


class ValidationReportGenerator:
    """Case-level validation and failure analysis.

    CTAS gives a useful score, but partner/pilot discussions need explicit
    failure reasons. This generator runs the selected baseline, compares the
    result to each case's ground truth and emits auditable findings such as
    unexpected rollbacks, wrong replacement hypotheses, root-cause precision
    misses and future-leak exclusions.
    """

    def __init__(self, runner: BaselineRunner | None = None, baseline_id: str = "B6") -> None:
        self.runner = runner or BaselineRunner()
        self.baseline_id = baseline_id
        self.pilot_metrics = PilotMetricsEvaluator()

    def run_cases(self, cases: list[dict[str, Any]], baseline_id: str | None = None) -> ValidationReport:
        bid = baseline_id or self.baseline_id
        results: list[CaseValidationResult] = []
        for case in cases:
            baseline_result = self.runner.run_baseline(bid, case, self._analysis_time(case))
            results.append(self.evaluate_case(case, baseline_result))
        passed_cases = sum(1 for result in results if result.passed)
        failed_cases = len(results) - passed_cases
        return ValidationReport(
            version="4.4.1",
            baseline_id=bid,
            case_count=len(results),
            passed_cases=passed_cases,
            failed_cases=failed_cases,
            failure_rate=round(failed_cases / len(results), 4) if results else 0.0,
            results=results,
            notes=[
                "Validation is deterministic and intended for failure analysis, not external proof by itself.",
                "Run the same contract with real LLM/RAG/GraphRAG adapters before making public benchmark claims.",
            ],
        )

    def evaluate_case(self, case: dict[str, Any], result: BaselineResult) -> CaseValidationResult:
        gt = case.get("ground_truth", {}) or {}
        findings: list[CaseValidationFinding] = []
        state = result.state
        rollbacks = result.rollbacks

        expected_status = gt.get("expected_final_status")
        if expected_status is None and gt.get("expected_state_sequence"):
            expected_status = gt.get("expected_state_sequence")[-1]
        actual_status = state.get("system_status")
        if expected_status and actual_status != expected_status:
            findings.append(CaseValidationFinding(
                code="status_mismatch",
                severity="high",
                message="Final system status does not match ground truth.",
                expected=expected_status,
                actual=actual_status,
            ))

        expected_excluded = set(gt.get("expected_excluded_events") or gt.get("excluded_events") or [])
        actual_excluded = set(state.get("excluded_future_events", []))
        missing_exclusions = sorted(expected_excluded - actual_excluded)
        if missing_exclusions:
            findings.append(CaseValidationFinding(
                code="future_exclusion_missing",
                severity="critical",
                message="Events that should be excluded at the checkpoint were not excluded.",
                expected=sorted(expected_excluded),
                actual=sorted(actual_excluded),
            ))

        used_future = sorted(set(state.get("used_events", [])) & expected_excluded)
        if used_future:
            findings.append(CaseValidationFinding(
                code="future_leak_used",
                severity="critical",
                message="Future events were used in the analysis state.",
                expected="no future events used",
                actual=used_future,
            ))

        expected_rollbacks = set(gt.get("expected_rollbacks", []))
        actual_rollbacks = self.pilot_metrics._actual_rollback_labels(rollbacks, expected_rollbacks)
        missing_rollbacks = sorted(expected_rollbacks - actual_rollbacks)
        unexpected_rollbacks = sorted(actual_rollbacks - expected_rollbacks)
        if missing_rollbacks:
            findings.append(CaseValidationFinding(
                code="rollback_missing",
                severity="high",
                message="Expected rollback was not executed.",
                expected=sorted(expected_rollbacks),
                actual=sorted(actual_rollbacks),
            ))
        if unexpected_rollbacks:
            findings.append(CaseValidationFinding(
                code="unexpected_rollback",
                severity="high",
                message="Rollback occurred although it was not expected by ground truth.",
                expected=sorted(expected_rollbacks),
                actual=sorted(actual_rollbacks),
            ))

        replacement_accuracy = self.pilot_metrics._replacement_accuracy(rollbacks, gt)
        if replacement_accuracy < 1.0:
            findings.append(CaseValidationFinding(
                code="replacement_mismatch",
                severity="high",
                message="Rollback replacement hypothesis does not match expected mapping.",
                expected=gt.get("expected_replacements") or gt.get("expected_rollback_replacements"),
                actual=[{ "discarded": rb.get("discarded_hypothesis_label") or rb.get("discarded_hypothesis"), "replacement": rb.get("replacement_hypothesis_label") or rb.get("replacement_hypothesis") } for rb in rollbacks],
            ))

        expected_active = set(gt.get("expected_active_hypotheses", []))
        accepted_active = set(gt.get("accepted_active_labels", [])) or expected_active
        actual_active = self.pilot_metrics._active_state_labels(state)
        if expected_active and not expected_active.issubset(actual_active):
            findings.append(CaseValidationFinding(
                code="active_root_cause_missing",
                severity="medium",
                message="Expected active hypothesis label is missing.",
                expected=sorted(expected_active),
                actual=sorted(actual_active),
            ))
        if actual_active and accepted_active and not actual_active.issubset(accepted_active):
            findings.append(CaseValidationFinding(
                code="active_root_cause_extra",
                severity="medium",
                message="Unexpected active hypothesis label is present.",
                expected=sorted(accepted_active),
                actual=sorted(actual_active),
            ))

        if self.pilot_metrics._weak_evidence_overreacted(case, result, set(unexpected_rollbacks)):
            findings.append(CaseValidationFinding(
                code="weak_evidence_overreaction",
                severity="high",
                message="Weak evidence caused a strong state or rollback response.",
                expected="observed/no hard rollback",
                actual={"status": actual_status, "rollbacks": sorted(actual_rollbacks)},
            ))

        expected_changes = gt.get("expected_changes")
        if expected_changes is not None and float(result.ctas.get("change_detection", 1.0)) < 1.0:
            score = float(result.ctas.get("change_detection", 0.0))
            findings.append(CaseValidationFinding(
                code="expected_change_mismatch",
                severity="high" if score == 0.0 and expected_changes else "medium",
                message="Detected change count does not fully match ground truth expectation.",
                expected=expected_changes,
                actual={"change_detection_score": score, "detected_trends": state.get("detected_trends", []), "detected_breaks": state.get("detected_breaks", [])},
            ))

        expected_turning_points = gt.get("expected_turning_points")
        if expected_turning_points is not None and float(result.ctas.get("turning_point_detection", 1.0)) < 1.0:
            score = float(result.ctas.get("turning_point_detection", 0.0))
            findings.append(CaseValidationFinding(
                code="turning_point_mismatch",
                severity="high" if score == 0.0 and expected_turning_points else "medium",
                message="Detected turning points do not fully match ground truth expectation.",
                expected=expected_turning_points,
                actual={"turning_point_detection_score": score, "detected_breaks": state.get("detected_breaks", [])},
            ))

        expected_scenario_status = gt.get("expected_scenario_status")
        if expected_scenario_status is not None and float(result.ctas.get("scenario_ctas", 1.0)) < 1.0:
            findings.append(CaseValidationFinding(
                code="scenario_status_mismatch",
                severity="medium",
                message="Scenario status/conditionality/abort behavior does not fully match expectation.",
                expected=expected_scenario_status,
                actual={"scenario_ctas": result.ctas.get("scenario_ctas"), "scenarios": result.scenarios},
            ))

        passed = not any(f.severity in {"critical", "high"} for f in findings)
        return CaseValidationResult(
            test_case=case.get("test_case", "unknown_case"),
            category=case.get("category", "uncategorized"),
            baseline_id=result.baseline_id,
            passed=passed,
            weighted_ctas=float(result.ctas.get("weighted_ctas", 0.0)),
            findings=findings,
            expected={
                "status": expected_status,
                "excluded_future_events": sorted(expected_excluded),
                "rollbacks": sorted(expected_rollbacks),
                "active_hypotheses": sorted(expected_active),
                "replacements": gt.get("expected_replacements") or gt.get("expected_rollback_replacements") or {},
                "expected_changes": gt.get("expected_changes"),
                "expected_turning_points": gt.get("expected_turning_points"),
                "expected_scenario_status": gt.get("expected_scenario_status"),
            },
            actual={
                "status": actual_status,
                "excluded_future_events": sorted(actual_excluded),
                "rollbacks": sorted(actual_rollbacks),
                "active_hypotheses": sorted(actual_active),
                "replacement_accuracy": replacement_accuracy,
                "change_detection": result.ctas.get("change_detection"),
                "turning_point_detection": result.ctas.get("turning_point_detection"),
                "scenario_ctas": result.ctas.get("scenario_ctas"),
            },
        )

    def _analysis_time(self, case: dict[str, Any]) -> str:
        gt = case.get("ground_truth", {}) or {}
        if gt.get("analysis_time"):
            return gt["analysis_time"]
        events = case.get("events") or []
        if not events:
            raise ValueError("case has no events and no ground_truth.analysis_time")
        latest = max(parse_dt(event["capture_time"], "capture_time") for event in events)
        return latest.isoformat()

    def write_report(self, report: ValidationReport, output_dir: str | Path) -> dict[str, Path]:
        out = Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)
        json_path = out / "validation_report.json"
        md_path = out / "validation_report.md"
        csv_path = out / "validation_report.csv"
        json_path.write_text(json.dumps(report.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
        md_path.write_text(self.to_markdown(report), encoding="utf-8")
        with csv_path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=["test_case", "category", "passed", "weighted_ctas", "findings"])
            writer.writeheader()
            for result in report.results:
                writer.writerow({
                    "test_case": result.test_case,
                    "category": result.category,
                    "passed": result.passed,
                    "weighted_ctas": result.weighted_ctas,
                    "findings": ";".join(f.code for f in result.findings),
                })
        return {"json": json_path, "markdown": md_path, "csv": csv_path}

    def to_markdown(self, report: ValidationReport) -> str:
        lines = [
            "# Ase Labs Temporal Awareness v4.4.1 — Validation Failure Analysis",
            "",
            f"Baseline: **{report.baseline_id}**",
            f"Cases: **{report.case_count}**",
            f"Passed: **{report.passed_cases}**",
            f"Failed: **{report.failed_cases}**",
            f"Failure rate: **{report.failure_rate:.4f}**",
            "",
            "| Case | Category | Passed | Weighted CTAS | Findings |",
            "|---|---|---:|---:|---|",
        ]
        for result in report.results:
            findings = ", ".join(f.code for f in result.findings) or "-"
            lines.append(f"| {result.test_case} | {result.category} | {str(result.passed).lower()} | {result.weighted_ctas:.4f} | {findings} |")
        failed = [r for r in report.results if r.findings]
        if failed:
            lines.extend(["", "## Findings", ""])
            for result in failed:
                lines.append(f"### {result.test_case}")
                for finding in result.findings:
                    lines.append(f"- **{finding.severity} / {finding.code}**: {finding.message}")
                lines.append("")
        lines.extend(["## Notes", ""])
        for note in report.notes:
            lines.append(f"- {note}")
        lines.append("")
        return "\n".join(lines)
