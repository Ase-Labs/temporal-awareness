from __future__ import annotations

import csv
import json
from dataclasses import dataclass, asdict
from pathlib import Path
from statistics import mean
from typing import Any

from .baselines import BaselineResult, BaselineRunner


CTAS_COMPONENTS = [
    "change_detection",
    "trend_fidelity",
    "turning_point_detection",
    "uncertainty_calibration",
    "counterfactual_consistency",
    "explanation_quality",
    "rollback_reliability",
    "data_integrity",
    "temporal_hallucination_rate",
    "engine_ctas",
    "explanation_ctas",
    "scenario_conditionality",
    "scenario_abort_accuracy",
    "scenario_ctas",
    "incident_rollback_ctas",
]


@dataclass
class BaselineAggregate:
    baseline_id: str
    label: str
    cases: int
    weighted_ctas_mean: float
    equal_weight_ctas_mean: float
    data_integrity_mean: float
    rollback_reliability_mean: float
    temporal_hallucination_rate_mean: float
    wins_weighted: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class CategoryAggregate:
    category: str
    cases: int
    winner_weighted: str
    baseline_weighted_ctas: dict[str, float]
    baseline_equal_ctas: dict[str, float]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ComponentAggregate:
    baseline_id: str
    components: dict[str, float]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class BaselineReport:
    version: str
    case_count: int
    aggregate: list[BaselineAggregate]
    cases: dict[str, list[BaselineResult]]
    winner_weighted: str
    notes: list[str]
    category_aggregate: list[CategoryAggregate] | None = None
    component_aggregate: list[ComponentAggregate] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "case_count": self.case_count,
            "aggregate": [item.to_dict() for item in self.aggregate],
            "category_aggregate": [item.to_dict() for item in (self.category_aggregate or [])],
            "component_aggregate": [item.to_dict() for item in (self.component_aggregate or [])],
            "cases": {
                case_name: [result.to_dict() for result in results]
                for case_name, results in self.cases.items()
            },
            "winner_weighted": self.winner_weighted,
            "notes": self.notes,
        }


class ReportGenerator:
    """Generates machine-readable and human-readable CTAS baseline reports.

    v2.4 adds category aggregation and explicit CTAS component breakdowns so the
    evaluation is easier to audit and harder to hide behind one aggregate number.
    """

    def __init__(self, runner: BaselineRunner | None = None) -> None:
        self.runner = runner or BaselineRunner()

    def run_cases(self, cases: list[dict[str, Any]]) -> BaselineReport:
        results_by_case: dict[str, list[BaselineResult]] = {}
        category_by_case: dict[str, str] = {}
        for case in cases:
            baseline_results = self.runner.run_all(case)
            case_name = case.get("test_case", "unknown_case")
            results_by_case[case_name] = baseline_results
            category_by_case[case_name] = case.get("category", self.infer_category(case))
        aggregate = self.aggregate(results_by_case)
        category_aggregate = self.aggregate_by_category(results_by_case, category_by_case)
        component_aggregate = self.aggregate_components(results_by_case)
        winner = max(aggregate, key=lambda item: item.weighted_ctas_mean).baseline_id if aggregate else "n/a"
        return BaselineReport(
            version="4.4.1",
            case_count=len(cases),
            aggregate=aggregate,
            category_aggregate=category_aggregate,
            component_aggregate=component_aggregate,
            cases=results_by_case,
            winner_weighted=winner,
            notes=[
                "B2 intentionally uses complete history to expose future-leak risk.",
                "B6 is the full Temporal Awareness system under test.",
                "Both weighted and equal-weight CTAS are reported to reduce metric-tuning risk.",
                "v2.8.0 separates Engine CTAS from Explanation CTAS and reports case-failure details for pilot validation.",
                "v2.9-v2.11 add scenario CTAS, incident rollback CTAS and stricter API/security/governance controls; v2.13 adds workstation compatibility fixes.",
            ],
        )

    def infer_category(self, case: dict[str, Any]) -> str:
        name = case.get("test_case", "").lower()
        desc = case.get("description", "").lower()
        text = f"{name} {desc}"
        for key in ["rollback", "future_leak", "weak_evidence", "scenario", "break", "drift", "rebuild"]:
            if key in text:
                return key
        return "uncategorized"

    def aggregate(self, results_by_case: dict[str, list[BaselineResult]]) -> list[BaselineAggregate]:
        flat = [result for results in results_by_case.values() for result in results]
        by_id: dict[str, list[BaselineResult]] = {}
        for result in flat:
            by_id.setdefault(result.baseline_id, []).append(result)

        wins: dict[str, int] = {baseline_id: 0 for baseline_id in by_id}
        for results in results_by_case.values():
            if not results:
                continue
            top = max(result.ctas["weighted_ctas"] for result in results)
            leaders = [r for r in results if abs(r.ctas["weighted_ctas"] - top) <= 1e-9]
            # Only a strict, unique winner is credited. Ties are shared and counted
            # for nobody, so a baseline can never "win" a case it merely tied on.
            if len(leaders) == 1:
                wins[leaders[0].baseline_id] = wins.get(leaders[0].baseline_id, 0) + 1

        aggregate: list[BaselineAggregate] = []
        for baseline_id, results in sorted(by_id.items()):
            aggregate.append(BaselineAggregate(
                baseline_id=baseline_id,
                label=results[0].label,
                cases=len(results),
                weighted_ctas_mean=round(mean(r.ctas["weighted_ctas"] for r in results), 4),
                equal_weight_ctas_mean=round(mean(r.ctas["equal_weight_ctas"] for r in results), 4),
                data_integrity_mean=round(mean(r.ctas["data_integrity"] for r in results), 4),
                rollback_reliability_mean=round(mean(r.ctas["rollback_reliability"] for r in results), 4),
                temporal_hallucination_rate_mean=round(mean(r.ctas["temporal_hallucination_rate"] for r in results), 4),
                wins_weighted=wins.get(baseline_id, 0),
            ))
        return aggregate

    def aggregate_by_category(self, results_by_case: dict[str, list[BaselineResult]], category_by_case: dict[str, str]) -> list[CategoryAggregate]:
        categories = sorted(set(category_by_case.values()))
        output: list[CategoryAggregate] = []
        for category in categories:
            case_names = [case for case, cat in category_by_case.items() if cat == category]
            results = [result for case in case_names for result in results_by_case.get(case, [])]
            by_id: dict[str, list[BaselineResult]] = {}
            for result in results:
                by_id.setdefault(result.baseline_id, []).append(result)
            weighted = {bid: round(mean(r.ctas["weighted_ctas"] for r in rs), 4) for bid, rs in sorted(by_id.items())}
            equal = {bid: round(mean(r.ctas["equal_weight_ctas"] for r in rs), 4) for bid, rs in sorted(by_id.items())}
            winner = max(weighted.items(), key=lambda item: item[1])[0] if weighted else "n/a"
            output.append(CategoryAggregate(
                category=category,
                cases=len(case_names),
                winner_weighted=winner,
                baseline_weighted_ctas=weighted,
                baseline_equal_ctas=equal,
            ))
        return output

    def aggregate_components(self, results_by_case: dict[str, list[BaselineResult]]) -> list[ComponentAggregate]:
        by_id: dict[str, list[BaselineResult]] = {}
        for results in results_by_case.values():
            for result in results:
                by_id.setdefault(result.baseline_id, []).append(result)
        output: list[ComponentAggregate] = []
        for baseline_id, results in sorted(by_id.items()):
            components = {
                component: round(mean(float(r.ctas.get(component, 0.0)) for r in results), 4)
                for component in CTAS_COMPONENTS
            }
            output.append(ComponentAggregate(baseline_id=baseline_id, components=components))
        return output

    def write_report(self, report: BaselineReport, output_dir: str | Path) -> dict[str, Path]:
        output = Path(output_dir)
        output.mkdir(parents=True, exist_ok=True)
        json_path = output / "baseline_report.json"
        md_path = output / "baseline_report.md"
        csv_path = output / "baseline_report.csv"
        json_path.write_text(json.dumps(report.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
        md_path.write_text(self.to_markdown(report), encoding="utf-8")
        self.write_csv(report, csv_path)
        return {"json": json_path, "markdown": md_path, "csv": csv_path}

    def to_markdown(self, report: BaselineReport) -> str:
        lines = [
            "# Ase Labs Temporal Awareness v4.4.1 — Baseline & CTAS Report",
            "",
            f"Cases evaluated: **{report.case_count}**",
            f"Weighted CTAS winner: **{report.winner_weighted}**",
            "",
            "## Aggregate",
            "",
            "| Baseline | Label | Weighted CTAS | Equal CTAS | Data Integrity | Rollback Reliability | Temporal Hallucination | Wins |",
            "|---|---|---:|---:|---:|---:|---:|---:|",
        ]
        for item in report.aggregate:
            lines.append(
                f"| {item.baseline_id} | {item.label} | {item.weighted_ctas_mean:.4f} | {item.equal_weight_ctas_mean:.4f} | "
                f"{item.data_integrity_mean:.4f} | {item.rollback_reliability_mean:.4f} | "
                f"{item.temporal_hallucination_rate_mean:.4f} | {item.wins_weighted} |"
            )
        if report.category_aggregate:
            lines.extend(["", "## Category aggregate", ""])
            lines.append("| Category | Cases | Winner | B1 | B2 | B3 | B4 | B5 | B6 |")
            lines.append("|---|---:|---|---:|---:|---:|---:|---:|---:|")
            for cat in report.category_aggregate:
                scores = cat.baseline_weighted_ctas
                lines.append(
                    f"| {cat.category} | {cat.cases} | {cat.winner_weighted} | "
                    f"{scores.get('B1', 0.0):.4f} | {scores.get('B2', 0.0):.4f} | {scores.get('B3', 0.0):.4f} | "
                    f"{scores.get('B4', 0.0):.4f} | {scores.get('B5', 0.0):.4f} | {scores.get('B6', 0.0):.4f} |"
                )
        if report.component_aggregate:
            lines.extend(["", "## CTAS component breakdown", ""])
            lines.append("| Baseline | Change | Trend | Turning point | Uncertainty | Counterfactual | Explanation | Rollback | Data integrity | Hallucination |")
            lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
            for item in report.component_aggregate:
                c = item.components
                lines.append(
                    f"| {item.baseline_id} | {c['change_detection']:.4f} | {c['trend_fidelity']:.4f} | "
                    f"{c['turning_point_detection']:.4f} | {c['uncertainty_calibration']:.4f} | "
                    f"{c['counterfactual_consistency']:.4f} | {c['explanation_quality']:.4f} | "
                    f"{c['rollback_reliability']:.4f} | {c['data_integrity']:.4f} | {c['temporal_hallucination_rate']:.4f} |"
                )
        lines.extend(["", "## Per-case weighted CTAS", ""])
        for case_name, results in report.cases.items():
            lines.append(f"### {case_name}")
            lines.append("")
            lines.append("| Baseline | Weighted CTAS | Equal CTAS | Status | Change | Rollbacks | Notes |")
            lines.append("|---|---:|---:|---|---|---:|---|")
            for result in results:
                lines.append(
                    f"| {result.baseline_id} | {result.ctas['weighted_ctas']:.4f} | {result.ctas['equal_weight_ctas']:.4f} | "
                    f"{result.state.get('system_status')} | {result.state.get('change_classification')} | "
                    f"{len(result.rollbacks)} | {'; '.join(result.notes)} |"
                )
            lines.append("")
        lines.extend(["## Notes", ""])
        for note in report.notes:
            lines.append(f"- {note}")
        lines.append("")
        return "\n".join(lines)

    def write_csv(self, report: BaselineReport, path: str | Path) -> None:
        with Path(path).open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=[
                "test_case", "baseline_id", "label", "weighted_ctas", "equal_weight_ctas",
                *CTAS_COMPONENTS,
                "system_status", "change_classification", "rollbacks", "notes",
            ])
            writer.writeheader()
            for case_name, results in report.cases.items():
                for result in results:
                    writer.writerow({
                        "test_case": case_name,
                        "baseline_id": result.baseline_id,
                        "label": result.label,
                        "weighted_ctas": result.ctas["weighted_ctas"],
                        "equal_weight_ctas": result.ctas["equal_weight_ctas"],
                        **{component: result.ctas.get(component) for component in CTAS_COMPONENTS},
                        "system_status": result.state.get("system_status"),
                        "change_classification": result.state.get("change_classification"),
                        "rollbacks": len(result.rollbacks),
                        "notes": ";".join(result.notes),
                    })


def load_cases(cases_dir: str | Path) -> list[dict[str, Any]]:
    cases_path = Path(cases_dir)
    return [json.loads(path.read_text(encoding="utf-8")) for path in sorted(cases_path.glob("*.json"))]
