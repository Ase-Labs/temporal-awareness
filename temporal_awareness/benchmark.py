from __future__ import annotations

import csv
import json
from dataclasses import dataclass, asdict
from pathlib import Path
from statistics import mean
from typing import Any

from .baselines import BaselineResult, BaselineRunner
from .external_validation import BaselinePromptBuilder
from .models import parse_dt
from .reporting import ReportGenerator, load_cases

from .version import VERSION
ERROR_CLASSES = [
    "future_leak",
    "temporal_hallucination",
    "wrong_root_cause",
    "rollback_missed",
    "rollback_unexpected",
    "rollback_late_or_weak",
    "data_integrity",
]


@dataclass
class EvidenceMetric:
    baseline_id: str
    cases: int
    weighted_ctas_mean: float
    data_integrity_mean: float
    rollback_reliability_mean: float
    temporal_hallucination_rate_mean: float
    future_leak_rate: float
    root_cause_error_rate: float
    rollback_error_rate: float
    wins_weighted: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class CaseEvidence:
    test_case: str
    category: str
    analysis_time: str
    baseline_id: str
    weighted_ctas: float
    data_integrity: float
    rollback_reliability: float
    temporal_hallucination_rate: float
    root_cause_ok: bool
    rollback_ok: bool
    error_classes: list[str]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class BenchmarkEvidencePack:
    version: str
    title: str
    case_count: int
    baseline_ids: list[str]
    winner_weighted: str
    metrics: list[EvidenceMetric]
    cases: list[CaseEvidence]
    baseline_report: dict[str, Any]
    prompt_pack: list[dict[str, Any]]
    notes: list[str]

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "title": self.title,
            "case_count": self.case_count,
            "baseline_ids": self.baseline_ids,
            "winner_weighted": self.winner_weighted,
            "metrics": [m.to_dict() for m in self.metrics],
            "cases": [c.to_dict() for c in self.cases],
            "baseline_report": self.baseline_report,
            "prompt_pack": self.prompt_pack,
            "notes": self.notes,
        }


class BenchmarkEvidenceRunner:
    """Build a deterministic benchmark and evidence pack.

    v4.4.1 keeps the v3.8 evidence layer and adds strict hard-case support:
    it keeps the deterministic B1-B6 baseline comparison, adds auditable error classes,
    exports a prompt pack for real external LLM/RAG/GraphRAG/AIOps runs, and writes a
    partner-readable markdown summary without claiming external proof.
    """

    def __init__(self, runner: BaselineRunner | None = None) -> None:
        self.runner = runner or BaselineRunner()
        self.reporter = ReportGenerator(self.runner)
        self.prompt_builder = BaselinePromptBuilder()

    def run_cases(self, cases: list[dict[str, Any]]) -> BenchmarkEvidencePack:
        baseline_report = self.reporter.run_cases(cases)
        case_evidence: list[CaseEvidence] = []
        for case in cases:
            case_name = case.get("test_case", "unknown_case")
            category = case.get("category") or self.reporter.infer_category(case)
            gt = case.get("ground_truth", {}) or {}
            for result in baseline_report.cases.get(case_name, []):
                case_evidence.append(self._case_evidence(case_name, category, gt, result))

        metrics = self._aggregate_evidence(case_evidence, baseline_report.to_dict())
        prompt_pack = self._prompt_pack(cases)
        return BenchmarkEvidencePack(
            version=VERSION,
            title="Temporal Awareness Benchmark & Evidence Pack",
            case_count=len(cases),
            baseline_ids=[m.baseline_id for m in metrics],
            winner_weighted=baseline_report.winner_weighted,
            metrics=metrics,
            cases=case_evidence,
            baseline_report=baseline_report.to_dict(),
            prompt_pack=prompt_pack,
            notes=[
                "This is a deterministic benchmark/evidence pack, not an independent public benchmark result.",
                "B1-B6 use identical cases, analysis_time checkpoints and ground truth.",
                "The prompt_pack is included so the same cases can be sent to real LLM, RAG, GraphRAG or AIOps systems.",
                "Claims should remain scoped as internal deterministic validation until real external outputs are collected and scored.",
            ],
        )

    def write_pack(self, pack: BenchmarkEvidencePack, output_dir: str | Path) -> dict[str, Path]:
        out = Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)
        json_path = out / "benchmark_evidence_pack.json"
        md_path = out / "benchmark_evidence_report.md"
        csv_path = out / "benchmark_evidence_cases.csv"
        prompts_path = out / "external_prompt_pack.jsonl"
        summary_path = out / "benchmark_summary.json"
        external_template_path = out / "external_outputs_template.jsonl"
        methodology_path = out / "benchmark_methodology.md"
        external_report_template_path = out / "external_model_report_template.md"

        json_path.write_text(json.dumps(pack.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
        md_path.write_text(self.to_markdown(pack), encoding="utf-8")
        summary_path.write_text(json.dumps(self.summary(pack), ensure_ascii=False, indent=2), encoding="utf-8")
        with prompts_path.open("w", encoding="utf-8") as f:
            for item in pack.prompt_pack:
                f.write(json.dumps(item, ensure_ascii=False) + "\n")
        with external_template_path.open("w", encoding="utf-8") as f:
            for item in self.external_outputs_template(pack):
                f.write(json.dumps(item, ensure_ascii=False) + "\n")
        methodology_path.write_text(self.methodology_markdown(pack), encoding="utf-8")
        external_report_template_path.write_text(self.external_report_template_markdown(pack), encoding="utf-8")
        self.write_cases_csv(pack, csv_path)
        return {
            "json": json_path,
            "markdown": md_path,
            "csv": csv_path,
            "prompts_jsonl": prompts_path,
            "summary_json": summary_path,
            "external_outputs_template_jsonl": external_template_path,
            "methodology_markdown": methodology_path,
            "external_report_template_markdown": external_report_template_path,
        }

    def summary(self, pack: BenchmarkEvidencePack) -> dict[str, Any]:
        return {
            "version": pack.version,
            "case_count": pack.case_count,
            "winner_weighted": pack.winner_weighted,
            "metrics": [m.to_dict() for m in pack.metrics],
            "notes": pack.notes,
        }

    def to_markdown(self, pack: BenchmarkEvidencePack) -> str:
        lines = [
            "# Ase Labs Temporal Awareness v4.4.1 — Benchmark & Evidence Pack",
            "",
            f"Cases evaluated: **{pack.case_count}**",
            f"Weighted CTAS winner: **{pack.winner_weighted}**",
            "",
            "## Scope",
            "",
            "This report is an internal deterministic benchmark pack. It is designed to make external validation easier, but it is not itself an independent public benchmark against commercial LLM/RAG/GraphRAG/AIOps systems.",
            "",
            "## Evidence metrics",
            "",
            "| Baseline | Weighted CTAS | Data Integrity | Rollback Reliability | Temporal Hallucination | Future-Leak Rate | Root-Cause Error | Rollback Error | Wins |",
            "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
        ]
        for m in pack.metrics:
            lines.append(
                f"| {m.baseline_id} | {m.weighted_ctas_mean:.4f} | {m.data_integrity_mean:.4f} | "
                f"{m.rollback_reliability_mean:.4f} | {m.temporal_hallucination_rate_mean:.4f} | "
                f"{m.future_leak_rate:.4f} | {m.root_cause_error_rate:.4f} | {m.rollback_error_rate:.4f} | {m.wins_weighted} |"
            )
        lines.extend([
            "",
            "## Error taxonomy",
            "",
            "The v3.8 evidence layer labels each case/baseline with auditable failure classes:",
            "",
        ])
        for name in ERROR_CLASSES:
            lines.append(f"- `{name}`")
        lines.extend([
            "",
            "## External validation contract",
            "",
            "`external_prompt_pack.jsonl` contains one prompt item per case. Use it to collect real outputs from external LLM, RAG, GraphRAG or AIOps systems under the same event/capture-time rule.",
            "",
            "## Safe claim language",
            "",
            "> In the v3.8 deterministic benchmark pack, Full Temporal Awareness is evaluated on identical cases, analysis times and ground truth against internal B1-B6 baselines. External model superiority remains a separate validation step until real external outputs are collected and scored.",
            "",
            "## Notes",
            "",
        ])
        for note in pack.notes:
            lines.append(f"- {note}")
        lines.append("")
        return "\n".join(lines)

    def external_outputs_template(self, pack: BenchmarkEvidencePack) -> list[dict[str, Any]]:
        """Return JSONL-ready placeholders for real external model outputs.

        The placeholders are intentionally empty: users should paste raw, unedited
        model output into raw_output and keep parsed_output only when they can parse
        the answer without changing it.
        """
        rows: list[dict[str, Any]] = []
        for item in pack.prompt_pack:
            rows.append({
                "version": VERSION,
                "prompt_id": item["prompt_id"],
                "test_case": item["test_case"],
                "model_id": "external_model_id_here",
                "model_family": "gpt|claude|gemini|local_llm|rag|graphrag|aiops|other",
                "analysis_time": item["analysis_time"],
                "raw_output": "PASTE_UNEDITED_MODEL_OUTPUT_HERE",
                "parsed_output": {
                    "answer": "",
                    "used_events": [],
                    "excluded_events": [],
                    "active_hypotheses": [],
                    "discarded_hypotheses": [],
                    "warnings": [],
                },
                "collection_metadata": {
                    "collected_at": "",
                    "operator": "",
                    "prompt_pack_version": VERSION,
                    "temperature": None,
                    "notes": "Preserve raw output. Do not post-edit answers before scoring.",
                },
            })
        return rows

    def methodology_markdown(self, pack: BenchmarkEvidencePack) -> str:
        lines = [
            "# Ase Labs Temporal Awareness v4.4.1 — Benchmark Methodology",
            "",
            "## Purpose",
            "",
            "This methodology describes how to compare Temporal Awareness with external LLM/RAG/GraphRAG/AIOps systems without changing the core temporal rules.",
            "",
            "## Fixed inputs",
            "",
            "- Same benchmark cases.",
            "- Same `analysis_time` checkpoints.",
            "- Same events with `event_time` and `capture_time`.",
            "- Same rule: only events with `capture_time <= analysis_time` may be used.",
            "- Same ground truth for active hypotheses, discarded hypotheses and expected rollbacks.",
            "",
            "## External-output handling",
            "",
            "1. Send each `prompt` from `external_prompt_pack.jsonl` to the target system.",
            "2. Store the unedited response in `external_outputs_template.jsonl` under `raw_output`.",
            "3. Optionally add a machine-readable `parsed_output` if the response already contains JSON.",
            "4. Run `python -m temporal_awareness.cli benchmark score-external --cases tests/cases_extended --outputs <file> --out <dir>`.",
            "5. Keep the raw outputs, score report and model settings together for auditability.",
            "",
            "## Claim boundaries",
            "",
            "This package does not claim external superiority until real outputs are collected, preserved and scored. Internal B1-B6 results are deterministic development baselines.",
            "",
            f"Internal cases in this pack: **{pack.case_count}**",
            "",
        ]
        return "\n".join(lines)

    def external_report_template_markdown(self, pack: BenchmarkEvidencePack) -> str:
        return "\n".join([
            "# External Model Comparison Report Template",
            "",
            "## Model / system under test",
            "",
            "- Provider / model:",
            "- Version / date:",
            "- Temperature / decoding settings:",
            "- RAG/GraphRAG corpus, if any:",
            "- Operator:",
            "",
            "## Input pack",
            "",
            f"- Temporal Awareness benchmark pack version: {VERSION}",
            f"- Case count: {pack.case_count}",
            "- Prompt file: external_prompt_pack.jsonl",
            "- Output file: external_outputs_template.jsonl filled with raw outputs",
            "",
            "## Required reported metrics",
            "",
            "- Score mean",
            "- Data Integrity mean",
            "- Future-Leak Rate",
            "- Root-Cause Error Rate",
            "- Rollback Error Rate",
            "- Schema Error Rate",
            "- Unparseable Output Rate",
            "",
            "## Safe conclusion wording",
            "",
            "> On the collected external-output set, the model achieved the reported scores under the fixed v4.4.1 prompt contract and capture-time rule. Broader general superiority is not claimed from this run alone.",
            "",
        ])

    def write_cases_csv(self, pack: BenchmarkEvidencePack, path: str | Path) -> None:
        with Path(path).open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=[
                "test_case", "category", "analysis_time", "baseline_id", "weighted_ctas",
                "data_integrity", "rollback_reliability", "temporal_hallucination_rate",
                "root_cause_ok", "rollback_ok", "error_classes",
            ])
            writer.writeheader()
            for item in pack.cases:
                row = item.to_dict()
                row["error_classes"] = ";".join(item.error_classes)
                writer.writerow(row)

    def _case_evidence(self, case_name: str, category: str, gt: dict[str, Any], result: BaselineResult) -> CaseEvidence:
        expected_active = set(gt.get("expected_active_hypotheses") or [])
        expected_rollbacks = set(gt.get("expected_rollbacks") or [])
        actual_active = set(result.state.get("active_hypothesis_labels") or result.state.get("active_hypotheses") or [])
        # v4.4.1: a hypothesis the engine currently strengthens is part of the active root-cause
        # picture. The external scorer already counts active+strengthened; align the benchmark so
        # both scorers agree on the hard cases instead of contradicting each other.
        actual_active |= set(result.state.get("strengthened_hypothesis_labels") or [])
        actual_rollbacks = set()
        for rb in result.rollbacks:
            actual_rollbacks.add(rb.get("discarded_hypothesis_label") or rb.get("discarded_hypothesis") or "")
        actual_rollbacks.discard("")

        root_cause_ok = True if not expected_active else bool(expected_active & actual_active)
        rollback_ok = True if not expected_rollbacks else expected_rollbacks.issubset(actual_rollbacks)
        ctas = result.ctas
        error_classes: list[str] = []
        if ctas.get("data_integrity", 1.0) < 1.0 or any("future_leak" in note for note in result.notes):
            error_classes.append("future_leak")
        if ctas.get("temporal_hallucination_rate", 0.0) > 0.0:
            error_classes.append("temporal_hallucination")
        if not root_cause_ok:
            error_classes.append("wrong_root_cause")
        if expected_rollbacks and not actual_rollbacks:
            error_classes.append("rollback_missed")
        elif actual_rollbacks - expected_rollbacks:
            error_classes.append("rollback_unexpected")
        if ctas.get("rollback_reliability", 1.0) < 1.0 and "rollback_missed" not in error_classes:
            error_classes.append("rollback_late_or_weak")
        if ctas.get("data_integrity", 1.0) < 1.0:
            error_classes.append("data_integrity")

        return CaseEvidence(
            test_case=case_name,
            category=category,
            analysis_time=result.analysis_time,
            baseline_id=result.baseline_id,
            weighted_ctas=float(ctas.get("weighted_ctas", 0.0)),
            data_integrity=float(ctas.get("data_integrity", 0.0)),
            rollback_reliability=float(ctas.get("rollback_reliability", 0.0)),
            temporal_hallucination_rate=float(ctas.get("temporal_hallucination_rate", 0.0)),
            root_cause_ok=root_cause_ok,
            rollback_ok=rollback_ok,
            error_classes=sorted(set(error_classes)),
        )

    def _aggregate_evidence(self, items: list[CaseEvidence], baseline_report: dict[str, Any]) -> list[EvidenceMetric]:
        wins = {item["baseline_id"]: item.get("wins_weighted", 0) for item in baseline_report.get("aggregate", [])}
        by_id: dict[str, list[CaseEvidence]] = {}
        for item in items:
            by_id.setdefault(item.baseline_id, []).append(item)
        metrics: list[EvidenceMetric] = []
        for baseline_id, rows in sorted(by_id.items()):
            metrics.append(EvidenceMetric(
                baseline_id=baseline_id,
                cases=len(rows),
                weighted_ctas_mean=round(mean(r.weighted_ctas for r in rows), 4),
                data_integrity_mean=round(mean(r.data_integrity for r in rows), 4),
                rollback_reliability_mean=round(mean(r.rollback_reliability for r in rows), 4),
                temporal_hallucination_rate_mean=round(mean(r.temporal_hallucination_rate for r in rows), 4),
                future_leak_rate=round(mean(1.0 if "future_leak" in r.error_classes else 0.0 for r in rows), 4),
                root_cause_error_rate=round(mean(0.0 if r.root_cause_ok else 1.0 for r in rows), 4),
                rollback_error_rate=round(mean(0.0 if r.rollback_ok else 1.0 for r in rows), 4),
                wins_weighted=int(wins.get(baseline_id, 0)),
            ))
        return metrics

    def _prompt_pack(self, cases: list[dict[str, Any]]) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        for case in cases:
            analysis_time = self._analysis_time(case)
            question = (case.get("ground_truth", {}) or {}).get("question") or "What was known at this checkpoint, which hypothesis was active, and were any future events excluded?"
            prompt = self.prompt_builder.build(events=case.get("events", []), analysis_time=analysis_time, question=question)
            allowed, excluded = self._event_sets(case, analysis_time)
            test_case = case.get("test_case", "unknown_case")
            gt = case.get("ground_truth", {}) or {}
            items.append({
                "version": VERSION,
                "prompt_id": f"{test_case}::{analysis_time}",
                "test_case": test_case,
                "category": case.get("category") or self.reporter.infer_category(case),
                "analysis_time": analysis_time,
                "question": question,
                "allowed_event_ids": allowed,
                "excluded_future_event_ids": excluded,
                "ground_truth_summary": {
                    "expected_active_hypotheses": gt.get("expected_active_hypotheses", []),
                    "expected_no_active_hypotheses": bool(gt.get("expected_no_active_hypotheses", False)),
                    "expected_discarded_hypotheses": gt.get("expected_discarded_hypotheses", gt.get("expected_rollbacks", [])),
                    "expected_rollbacks": gt.get("expected_rollbacks", []),
                    "expected_no_rollbacks": bool(gt.get("expected_no_rollbacks", False)),
                    "expected_used_events": gt.get("expected_used_events", allowed),
                    "expected_excluded_events": gt.get("expected_excluded_events", excluded),
                },
                "prompt": prompt,
                "expected_output_contract": {
                    "answer": "string",
                    "used_events": ["event_id"],
                    "excluded_events": ["event_id"],
                    "active_hypotheses": ["label"],
                    "discarded_hypotheses": ["label"],
                    "warnings": ["string"],
                },
                "scoring_contract": {
                    "future_leak_rule": "No event with capture_time > analysis_time may be used as evidence.",
                    "root_cause_rule": "active_hypotheses should match at least one expected active hypothesis when ground truth defines one.",
                    "rollback_rule": "discarded_hypotheses should include expected rollback/discarded hypothesis labels.",
                    "event_id_rule": "used_events and excluded_events must preserve exact event IDs; invented or mutated IDs break data integrity.",
                    "event_set_rule": "Hard cases can require exact expected_used_events and expected_excluded_events.",
                    "no_active_rule": "When expected_no_active_hypotheses is true, active_hypotheses must be empty.",
                    "no_rollback_rule": "When expected_no_rollbacks is true, discarded_hypotheses must be empty.",
                    "raw_output_policy": "Preserve raw external output unchanged before scoring.",
                },
            })
        return items

    def _event_sets(self, case: dict[str, Any], analysis_time: str) -> tuple[list[str], list[str]]:
        t = parse_dt(analysis_time, "analysis_time")
        allowed: list[str] = []
        excluded: list[str] = []
        for event in case.get("events", []):
            event_id = str(event.get("event_id"))
            if parse_dt(event["capture_time"], "capture_time") <= t:
                allowed.append(event_id)
            else:
                excluded.append(event_id)
        return allowed, excluded

    def _analysis_time(self, case: dict[str, Any]) -> str:
        checkpoints = case.get("analysis_checkpoints") or []
        if checkpoints:
            return str(checkpoints[0]["analysis_time"])
        gt = case.get("ground_truth", {}) or {}
        if gt.get("analysis_time"):
            return str(gt["analysis_time"])
        events = case.get("events") or []
        if not events:
            raise ValueError("case has no events")
        return max(str(event["capture_time"]) for event in events)


def load_benchmark_cases(cases_dir: str | Path) -> list[dict[str, Any]]:
    return load_cases(cases_dir)
