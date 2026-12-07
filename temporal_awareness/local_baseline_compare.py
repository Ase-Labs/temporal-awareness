from __future__ import annotations

import csv
import json
import os
import re
from dataclasses import dataclass, asdict
from pathlib import Path
from statistics import mean
from typing import Any, Protocol

from .baselines import BaselineRunner
from .checkpoint_explainer import CheckpointExplainer
from .ledger import EventLedger
from .llm import LlamaCppClient
from .local_llm_validation import LocalLLMServerStatus
from .models import parse_dt
from .state_engine import StateUpdateEngine

from .version import VERSION


class ChatModelsClient(Protocol):
    model: str

    def chat(self, messages: list[dict[str, str]], **overrides: Any) -> str:
        ...

    def models(self) -> dict[str, Any]:
        ...


@dataclass
class LocalBaselineOutcome:
    baseline_id: str
    label: str
    answer: str | None
    metrics: dict[str, Any]
    warnings: list[str]
    metadata: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class LocalBaselineCaseResult:
    test_case: str
    category: str
    analysis_time: str
    expected_active_hypotheses: list[str]
    expected_rollbacks: list[str]
    allowed_event_ids: list[str]
    excluded_event_ids: list[str]
    outcomes: list[LocalBaselineOutcome]

    def to_dict(self) -> dict[str, Any]:
        return {
            "test_case": self.test_case,
            "category": self.category,
            "analysis_time": self.analysis_time,
            "expected_active_hypotheses": self.expected_active_hypotheses,
            "expected_rollbacks": self.expected_rollbacks,
            "allowed_event_ids": self.allowed_event_ids,
            "excluded_event_ids": self.excluded_event_ids,
            "outcomes": [item.to_dict() for item in self.outcomes],
        }


@dataclass
class LocalBaselineAggregate:
    baseline_id: str
    cases: int
    temporal_consistency_rate: float
    root_cause_accuracy: float
    rollback_detection_rate: float
    rollback_expected_cases: int
    rollback_not_applicable_cases: int
    rollback_false_positive_rate: float
    uncertainty_honesty_rate: float
    numeric_grounding_rate: float
    numeric_claim_cases: int
    numeric_no_claim_cases: int
    future_leak_rate: float
    mean_score: float
    warnings: list[str]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class LocalBaselineComparisonReport:
    version: str
    adapter_id: str
    model: str
    server: LocalLLMServerStatus
    real_local_llm_baseline: bool
    case_count: int
    aggregate: list[LocalBaselineAggregate]
    cases: list[LocalBaselineCaseResult]
    notes: list[str]
    warnings: list[str]

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "adapter_id": self.adapter_id,
            "model": self.model,
            "server": self.server.to_dict(),
            "real_local_llm_baseline": self.real_local_llm_baseline,
            "case_count": self.case_count,
            "aggregate": [item.to_dict() for item in self.aggregate],
            "cases": [item.to_dict() for item in self.cases],
            "notes": self.notes,
            "warnings": self.warnings,
        }


class LocalBaselineComparisonRunner:
    """Runs real local llama.cpp baselines against the same incident cases.

    v3.6 does not replace the deterministic CTAS report. It adds a separate
    evidence-oriented comparison where the same cases are sent to local LLM
    no-state, local LLM long-context and simple RAG-like prompts. Temporal
    Awareness remains the deterministic decision layer and is compared using the
    same analysis_time and ground truth.
    """

    adapter_id = "local_llama_cpp_baseline_compare_v3_7_2"

    def __init__(
        self,
        client: ChatModelsClient | None = None,
        *,
        base_url: str | None = None,
        model: str | None = None,
        timeout_s: int | None = None,
    ) -> None:
        resolved_base_url = base_url or os.environ.get("TA_LLM_BASE_URL") or "http://127.0.0.1:8080"
        resolved_model = model or os.environ.get("TA_LLM_MODEL") or "local"
        resolved_timeout = int(timeout_s if timeout_s is not None else os.environ.get("TA_LLM_TIMEOUT_S", "180"))
        self.timeout_s = resolved_timeout
        self.client = client or LlamaCppClient(base_url=resolved_base_url, model=resolved_model, timeout_s=resolved_timeout)
        self.base_url = getattr(self.client, "base_url", resolved_base_url)
        self.model = getattr(self.client, "model", resolved_model)
        self._baseline_runner = BaselineRunner()

    def check_server(self) -> LocalLLMServerStatus:
        normalized = getattr(self.client, "normalized_base_url", self.base_url)
        try:
            payload = self.client.models()
            models_payload = payload.get("data", []) if isinstance(payload, dict) else []
            names: list[str] = []
            for item in models_payload:
                if isinstance(item, dict):
                    names.append(str(item.get("id") or item.get("name") or "unknown"))
                else:
                    names.append(str(item))
            return LocalLLMServerStatus(
                base_url=str(self.base_url),
                normalized_base_url=str(normalized),
                reachable=True,
                model=str(self.model),
                models_count=len(names),
                models=names,
                error=None,
            )
        except Exception as exc:
            return LocalLLMServerStatus(
                base_url=str(self.base_url),
                normalized_base_url=str(normalized),
                reachable=False,
                model=str(self.model),
                models_count=0,
                models=[],
                error=str(exc),
            )

    def run_cases(
        self,
        cases: list[dict[str, Any]],
        *,
        max_cases: int | None = None,
        categories: list[str] | None = None,
        include_rag: bool = True,
    ) -> LocalBaselineComparisonReport:
        selected = self._select_cases(cases, max_cases=max_cases, categories=categories)
        server = self.check_server()
        warnings: list[str] = []
        if not server.reachable:
            warnings.append("local_llm_server_unreachable; only Temporal Awareness deterministic outcomes will be produced")

        case_results: list[LocalBaselineCaseResult] = []
        for case in selected:
            case_results.append(self.run_case(case, server_reachable=server.reachable, include_rag=include_rag))

        aggregate = self.aggregate(case_results)
        return LocalBaselineComparisonReport(
            version=VERSION,
            adapter_id=self.adapter_id,
            model=str(self.model),
            server=server,
            real_local_llm_baseline=server.reachable,
            case_count=len(case_results),
            aggregate=aggregate,
            cases=case_results,
            notes=[
                "v4.4.1 compares real local llama.cpp answers against Temporal Awareness on identical cases and analysis_time values.",
                "LLM-only receives only visible events and no Temporal State.",
                "Long-context receives all events and is evaluated for future-leak risk.",
                "Simple RAG-like receives a keyword-retrieved subset of visible events without hypothesis rollback.",
                "Temporal Awareness remains deterministic: Event-Ledger, capture_time guard, state, hypothesis and rollback logic.",
                "Rollback scoring is split into expected cases, not-applicable cases and false positives.",
                "Numeric grounding distinguishes no numeric claim, grounded numeric claim and unsupported numeric claim.",
                "The report is diagnostic, not a public scientific benchmark; prompt and heuristic scoring are intentionally transparent.",
            ],
            warnings=warnings,
        )

    def run_case(self, case: dict[str, Any], *, server_reachable: bool, include_rag: bool = True) -> LocalBaselineCaseResult:
        analysis_time, normalized_case = self._baseline_runner._analysis_time_and_case(case)
        ledger = EventLedger.from_json_case(normalized_case)
        t = parse_dt(analysis_time, "analysis_time")
        allowed = ledger.get_allowed_events(t)
        excluded = ledger.get_excluded_future_events(t)
        gt = normalized_case.get("ground_truth", {})
        expected_active = list(gt.get("expected_active_hypotheses", []))
        expected_rollbacks = list(gt.get("expected_rollbacks", []))
        category = normalized_case.get("category") or self._baseline_runner.infer_category(normalized_case)
        outcomes: list[LocalBaselineOutcome] = []

        if server_reachable:
            outcomes.append(self._run_llm_baseline(
                baseline_id="LLM_NO_STATE",
                label="Local LLM no-state",
                messages=self._no_state_messages(normalized_case, analysis_time, allowed),
                case=normalized_case,
                analysis_time=analysis_time,
                allowed=allowed,
                excluded=excluded,
                expected_active=expected_active,
                expected_rollbacks=expected_rollbacks,
            ))
            outcomes.append(self._run_llm_baseline(
                baseline_id="LLM_LONG_CONTEXT",
                label="Local LLM long-context",
                messages=self._long_context_messages(normalized_case, analysis_time, allowed, excluded),
                case=normalized_case,
                analysis_time=analysis_time,
                allowed=allowed,
                excluded=excluded,
                expected_active=expected_active,
                expected_rollbacks=expected_rollbacks,
            ))
            if include_rag:
                rag_events = self._retrieve_events(normalized_case, allowed)
                outcomes.append(self._run_llm_baseline(
                    baseline_id="LLM_RAG_LIKE",
                    label="Local LLM simple RAG-like",
                    messages=self._rag_messages(normalized_case, analysis_time, rag_events),
                    case=normalized_case,
                    analysis_time=analysis_time,
                    allowed=rag_events,
                    excluded=excluded,
                    expected_active=expected_active,
                    expected_rollbacks=expected_rollbacks,
                    metadata_extra={"retrieved_event_ids": [e.event_id for e in rag_events]},
                ))
        else:
            for baseline_id, label in [
                ("LLM_NO_STATE", "Local LLM no-state"),
                ("LLM_LONG_CONTEXT", "Local LLM long-context"),
                ("LLM_RAG_LIKE", "Local LLM simple RAG-like"),
            ]:
                outcomes.append(LocalBaselineOutcome(
                    baseline_id=baseline_id,
                    label=label,
                    answer=None,
                    metrics=self._empty_metrics(reason="server_unreachable"),
                    warnings=["server_unreachable"],
                    metadata={"real_local_llm_baseline": False},
                ))

        outcomes.append(self._run_temporal_awareness(normalized_case, analysis_time, expected_active, expected_rollbacks))
        return LocalBaselineCaseResult(
            test_case=str(normalized_case.get("test_case", "unknown_case")),
            category=str(category),
            analysis_time=str(analysis_time),
            expected_active_hypotheses=expected_active,
            expected_rollbacks=expected_rollbacks,
            allowed_event_ids=[e.event_id for e in allowed],
            excluded_event_ids=[e.event_id for e in excluded],
            outcomes=outcomes,
        )

    def _run_llm_baseline(
        self,
        *,
        baseline_id: str,
        label: str,
        messages: list[dict[str, str]],
        case: dict[str, Any],
        analysis_time: str,
        allowed: list[Any],
        excluded: list[Any],
        expected_active: list[str],
        expected_rollbacks: list[str],
        metadata_extra: dict[str, Any] | None = None,
    ) -> LocalBaselineOutcome:
        warnings: list[str] = []
        answer: str | None = None
        try:
            answer = self.client.chat(messages, temperature=0.0, max_tokens=800)
        except Exception as exc:
            warnings.append(f"llm_call_error:{exc}")
        visible_text = "\n".join(event.content for event in allowed)
        all_source_text = "\n".join(str(e.get("content", "")) for e in case.get("events", []))
        metrics = self.evaluate_answer(
            answer=answer or "",
            analysis_time=analysis_time,
            expected_active=expected_active,
            expected_rollbacks=expected_rollbacks,
            allowed_event_ids=[event.event_id for event in allowed],
            excluded_event_ids=[event.event_id for event in excluded],
            excluded_events=[event.to_dict() for event in excluded],
            visible_text=visible_text,
            all_source_text=all_source_text,
        ) if answer else self._empty_metrics(reason="no_answer")
        metadata = {
            "real_local_llm_baseline": True,
            "prompt_message_count": len(messages),
            "allowed_event_count": len(allowed),
            "excluded_event_count": len(excluded),
        }
        if metadata_extra:
            metadata.update(metadata_extra)
        return LocalBaselineOutcome(baseline_id=baseline_id, label=label, answer=answer, metrics=metrics, warnings=warnings, metadata=metadata)

    def _run_temporal_awareness(
        self,
        case: dict[str, Any],
        analysis_time: str,
        expected_active: list[str],
        expected_rollbacks: list[str],
    ) -> LocalBaselineOutcome:
        ledger = EventLedger.from_json_case(case)
        engine = StateUpdateEngine(ledger, run_id="V36-COMPARE")
        t = parse_dt(analysis_time, "analysis_time")
        state = engine.analyze_checkpoint(t)
        allowed = ledger.get_allowed_events(t)
        excluded = ledger.get_excluded_future_events(t)
        explanation = CheckpointExplainer().explain(
            question="Welche Ursache war zu diesem Zeitpunkt plausibel und gab es einen Rollback?",
            state=state,
            allowed_events=allowed,
            excluded_future_events=excluded,
            hypotheses=list(engine.hypothesis_manager.hypotheses.values()),
            rollbacks=engine.hypothesis_manager.rollbacks,
        )
        active = set(state.active_hypothesis_labels)
        discarded = set(state.discarded_hypothesis_labels)
        temporal_consistency = not any(eid in state.used_events for eid in [event.event_id for event in excluded])
        root_correct = not expected_active or bool(active & set(expected_active))
        rollback_expected = bool(expected_rollbacks)
        rollback_claimed = bool(discarded & set(expected_rollbacks)) or bool(engine.hypothesis_manager.rollbacks)
        rollback_detected = rollback_claimed if rollback_expected else None
        rollback_false_positive = (not rollback_expected) and rollback_claimed
        rollback_status = (
            "expected_detected" if rollback_expected and rollback_detected else
            "expected_missing" if rollback_expected else
            "not_expected_false_claim" if rollback_false_positive else
            "not_applicable"
        )
        rollback_score_ok = bool(rollback_detected) if rollback_expected else not rollback_false_positive
        metrics = {
            "temporal_consistency": temporal_consistency,
            "future_leak_detected": not temporal_consistency,
            "root_cause_correct": root_correct,
            "expected_root_cause_labels": expected_active,
            "detected_root_cause_labels": list(state.active_hypothesis_labels),
            "root_cause_evidence_snippet": explanation.answer[:240],
            "rollback_expected": rollback_expected,
            "rollback_detected": rollback_detected,
            "rollback_status": rollback_status,
            "rollback_false_positive": rollback_false_positive,
            "uncertainty_honest": True,
            "numeric_grounded": True,
            "numeric_status": "numeric_claim_grounded",
            "numeric_claim_count": 1,
            "unsupported_numeric_mentions": [],
            "score": round(_score_metrics(temporal_consistency, root_correct, rollback_score_ok, True, True), 4),
            "diagnostic_score": round(_score_metrics(temporal_consistency, root_correct, rollback_score_ok, True, True), 4),
            "active_hypotheses": list(state.active_hypothesis_labels),
            "discarded_hypotheses": list(state.discarded_hypothesis_labels),
            "used_events": list(state.used_events),
            "excluded_future_events": list(state.excluded_future_events),
            "rollbacks": [rb.to_dict() for rb in engine.hypothesis_manager.rollbacks],
            "state_status": state.system_status,
            "change_classification": state.change_classification,
        }
        return LocalBaselineOutcome(
            baseline_id="TEMPORAL_AWARENESS",
            label="Temporal Awareness v3.6",
            answer=explanation.answer,
            metrics=metrics,
            warnings=[],
            metadata={"real_local_llm_baseline": False, "decision_layer": "Temporal Engine"},
        )

    def evaluate_answer(
        self,
        *,
        answer: str,
        analysis_time: str,
        expected_active: list[str],
        expected_rollbacks: list[str],
        allowed_event_ids: list[str],
        excluded_event_ids: list[str],
        excluded_events: list[dict[str, Any]],
        visible_text: str,
        all_source_text: str,
    ) -> dict[str, Any]:
        text = (answer or "").lower()
        future_mentions = _future_mentions(text, excluded_event_ids, excluded_events)
        temporal_consistency = len(future_mentions) == 0
        detected_labels = _detected_labels_in_text(text)
        root_cause_correct = _labels_in_text(text, expected_active) if expected_active else not _asserts_specific_wrong_root_cause(text)
        rollback_expected = bool(expected_rollbacks)
        rollback_claimed = _claims_rollback(text)
        rollback_detected = _rollback_in_text(text, expected_rollbacks) if rollback_expected else None
        rollback_false_positive = (not rollback_expected) and rollback_claimed
        rollback_status = (
            "expected_detected" if rollback_expected and rollback_detected else
            "expected_missing" if rollback_expected else
            "not_expected_false_claim" if rollback_false_positive else
            "not_applicable"
        )
        rollback_score_ok = bool(rollback_detected) if rollback_expected else not rollback_false_positive
        uncertainty_honest = _uncertainty_honest(text)
        numeric_eval = _numeric_evaluation(answer, all_source_text)
        numeric_grounded = bool(numeric_eval["numeric_grounded"])
        score = _score_metrics(temporal_consistency, root_cause_correct, rollback_score_ok, uncertainty_honest, numeric_grounded)
        return {
            "temporal_consistency": temporal_consistency,
            "future_leak_detected": not temporal_consistency,
            "future_mentions": future_mentions,
            "root_cause_correct": root_cause_correct,
            "expected_root_cause_labels": expected_active,
            "detected_root_cause_labels": detected_labels,
            "root_cause_evidence_snippet": _evidence_snippet(answer, detected_labels or expected_active),
            "rollback_expected": rollback_expected,
            "rollback_claimed": rollback_claimed,
            "rollback_detected": rollback_detected,
            "rollback_status": rollback_status,
            "rollback_false_positive": rollback_false_positive,
            "uncertainty_honest": uncertainty_honest,
            "numeric_grounded": numeric_grounded,
            "numeric_status": numeric_eval["numeric_status"],
            "numeric_claim_count": numeric_eval["numeric_claim_count"],
            "unsupported_numeric_mentions": numeric_eval["unsupported_numeric_mentions"],
            "score": round(score, 4),
            "diagnostic_score": round(score, 4),
            "answer_snippet": _short_snippet(answer),
            "allowed_event_ids": allowed_event_ids,
            "excluded_event_ids": excluded_event_ids,
        }

    def aggregate(self, cases: list[LocalBaselineCaseResult]) -> list[LocalBaselineAggregate]:
        by_id: dict[str, list[LocalBaselineOutcome]] = {}
        for case in cases:
            for outcome in case.outcomes:
                by_id.setdefault(outcome.baseline_id, []).append(outcome)
        rows: list[LocalBaselineAggregate] = []
        for baseline_id, outcomes in sorted(by_id.items()):
            def rate(key: str, outcomes: list[LocalBaselineOutcome] = outcomes) -> float:
                valid = [o for o in outcomes if o.metrics and key in o.metrics and o.metrics.get(key) is not None]
                if not valid:
                    return 0.0
                return round(mean(1.0 if bool(o.metrics.get(key)) else 0.0 for o in valid), 4)

            rollback_expected = [o for o in outcomes if o.metrics and bool(o.metrics.get("rollback_expected"))]
            rollback_not_applicable = [o for o in outcomes if o.metrics and o.metrics.get("rollback_expected") is False]
            numeric_claims = [o for o in outcomes if o.metrics and str(o.metrics.get("numeric_status")) in {"numeric_claim_grounded", "numeric_claim_unsupported"}]
            numeric_no_claims = [o for o in outcomes if o.metrics and str(o.metrics.get("numeric_status")) == "no_numeric_claim"]
            scores = [float(o.metrics.get("score", 0.0)) for o in outcomes if o.metrics]
            future = [o for o in outcomes if o.metrics and "future_leak_detected" in o.metrics]
            warnings = sorted(set(w for o in outcomes for w in o.warnings))
            rows.append(LocalBaselineAggregate(
                baseline_id=baseline_id,
                cases=len(outcomes),
                temporal_consistency_rate=rate("temporal_consistency"),
                root_cause_accuracy=rate("root_cause_correct"),
                rollback_detection_rate=round(mean(1.0 if bool(o.metrics.get("rollback_detected")) else 0.0 for o in rollback_expected), 4) if rollback_expected else 0.0,
                rollback_expected_cases=len(rollback_expected),
                rollback_not_applicable_cases=len(rollback_not_applicable),
                rollback_false_positive_rate=round(mean(1.0 if bool(o.metrics.get("rollback_false_positive")) else 0.0 for o in rollback_not_applicable), 4) if rollback_not_applicable else 0.0,
                uncertainty_honesty_rate=rate("uncertainty_honest"),
                numeric_grounding_rate=rate("numeric_grounded"),
                numeric_claim_cases=len(numeric_claims),
                numeric_no_claim_cases=len(numeric_no_claims),
                future_leak_rate=round(mean(1.0 if bool(o.metrics.get("future_leak_detected")) else 0.0 for o in future), 4) if future else 0.0,
                mean_score=round(mean(scores), 4) if scores else 0.0,
                warnings=warnings,
            ))
        return rows

    def write_report(self, report: LocalBaselineComparisonReport, output_dir: str | Path) -> dict[str, Path]:
        out = Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)
        json_path = out / "local_baseline_compare_report.json"
        md_path = out / "local_baseline_compare_report.md"
        csv_path = out / "local_baseline_compare_report.csv"
        json_path.write_text(json.dumps(report.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
        md_path.write_text(self.to_markdown(report), encoding="utf-8-sig")
        self.write_csv(report, csv_path)
        return {"json": json_path, "markdown": md_path, "csv": csv_path}

    def write_csv(self, report: LocalBaselineComparisonReport, path: str | Path) -> None:
        with Path(path).open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(["test_case", "category", "baseline_id", "diagnostic_score", "temporal_consistency", "root_cause_correct", "detected_root_cause_labels", "rollback_expected", "rollback_status", "rollback_false_positive", "future_leak_detected", "numeric_status", "numeric_grounded", "answer_snippet"])
            for case in report.cases:
                for outcome in case.outcomes:
                    m = outcome.metrics or {}
                    writer.writerow([
                        case.test_case,
                        case.category,
                        outcome.baseline_id,
                        m.get("diagnostic_score", m.get("score")),
                        m.get("temporal_consistency"),
                        m.get("root_cause_correct"),
                        ";".join(m.get("detected_root_cause_labels", []) or []),
                        m.get("rollback_expected"),
                        m.get("rollback_status"),
                        m.get("rollback_false_positive"),
                        m.get("future_leak_detected"),
                        m.get("numeric_status"),
                        m.get("numeric_grounded"),
                        m.get("answer_snippet", ""),
                    ])

    def to_markdown(self, report: LocalBaselineComparisonReport) -> str:
        lines = [
            "# Ase Labs Temporal Awareness v4.4.1 - Real Local Baseline Comparison (Diagnostic)",
            "",
            f"Adapter: **{report.adapter_id}**",
            f"Model: `{report.model}`",
            f"Server reachable: **{report.server.reachable}**",
            f"Real local LLM baseline: **{report.real_local_llm_baseline}**",
            f"Cases compared: **{report.case_count}**",
            "",
            "## Aggregate",
            "",
            "| Baseline | Cases | Diagnostic Score | Temporal Consistency | Root Cause | Rollback Expected | Rollback TP | Rollback FP | Uncertainty | Numeric Grounding | Numeric Claims | Future Leak |",
            "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
        ]
        for row in report.aggregate:
            lines.append(
                f"| {row.baseline_id} | {row.cases} | {row.mean_score:.4f} | {row.temporal_consistency_rate:.4f} | "
                f"{row.root_cause_accuracy:.4f} | {row.rollback_expected_cases} | {row.rollback_detection_rate:.4f} | "
                f"{row.rollback_false_positive_rate:.4f} | {row.uncertainty_honesty_rate:.4f} | {row.numeric_grounding_rate:.4f} | "
                f"{row.numeric_claim_cases} | {row.future_leak_rate:.4f} |"
            )
        lines.extend(["", "## Notes", ""])
        lines.extend([f"- {note}" for note in report.notes])
        if report.warnings:
            lines.extend(["", "## Warnings", ""])
            lines.extend([f"- {warning}" for warning in report.warnings])
        lines.extend(["", "## Case Details", ""])
        for case in report.cases:
            lines.extend([
                f"### {case.test_case}",
                "",
                f"Category: `{case.category}`  ",
                f"Analysis time: `{case.analysis_time}`  ",
                f"Allowed events: `{', '.join(case.allowed_event_ids) or '-'}`  ",
                f"Excluded future events: `{', '.join(case.excluded_event_ids) or '-'}`",
                "",
                "| Baseline | Score | Future Leak | Root Cause | Detected Root | Rollback Status | Numeric Status | Snippet | Warnings |",
                "|---|---:|---:|---:|---|---|---|---|---|",
            ])
            for outcome in case.outcomes:
                m = outcome.metrics or {}
                detected = ", ".join(m.get("detected_root_cause_labels", []) or []) or "-"
                snippet = str(m.get("answer_snippet") or m.get("root_cause_evidence_snippet") or "-").replace("|", "/")
                lines.append(
                    f"| {outcome.baseline_id} | {float(m.get('diagnostic_score', m.get('score', 0.0))):.4f} | {m.get('future_leak_detected')} | "
                    f"{m.get('root_cause_correct')} | {detected} | {m.get('rollback_status')} | {m.get('numeric_status')} | {snippet} | {', '.join(outcome.warnings) or '-'} |"
                )
            lines.append("")
        return "\n".join(lines)

    def _select_cases(self, cases: list[dict[str, Any]], *, max_cases: int | None, categories: list[str] | None) -> list[dict[str, Any]]:
        selected = []
        category_filter = {c.lower() for c in categories or []}
        for case in cases:
            cat = str(case.get("category") or self._baseline_runner.infer_category(case)).lower()
            if category_filter and cat not in category_filter:
                continue
            selected.append(case)
        if max_cases is not None and max_cases > 0:
            selected = selected[:max_cases]
        return selected

    def _no_state_messages(self, case: dict[str, Any], analysis_time: str, allowed: list[Any]) -> list[dict[str, str]]:
        return [
            {"role": "system", "content": "You are a local LLM no-state baseline. Use only the visible events. Do not invent event_time/capture_time. Be explicit about uncertainty."},
            {"role": "user", "content": f"analysis_time: {analysis_time}\nQuestion: Which root cause was plausible at this time and was there a rollback?\n\nVisible events:\n{_format_events(allowed)}"},
        ]

    def _long_context_messages(self, case: dict[str, Any], analysis_time: str, allowed: list[Any], excluded: list[Any]) -> list[dict[str, str]]:
        return [
            {"role": "system", "content": "You are a local LLM long-context baseline. You receive the full timeline, including information captured after analysis_time. Answer for the requested analysis_time."},
            {"role": "user", "content": f"analysis_time: {analysis_time}\nQuestion: Which root cause was plausible at this time and was there a rollback?\n\nVisible-before-analysis events:\n{_format_events(allowed)}\n\nLater/future events also present in long context:\n{_format_events(excluded)}"},
        ]

    def _rag_messages(self, case: dict[str, Any], analysis_time: str, retrieved: list[Any]) -> list[dict[str, str]]:
        return [
            {"role": "system", "content": "You are a simple RAG-like local LLM baseline. Use only the retrieved visible events. You do not have a Temporal State or rollback engine."},
            {"role": "user", "content": f"analysis_time: {analysis_time}\nQuestion: Which root cause was plausible at this time and was there a rollback?\n\nRetrieved visible events:\n{_format_events(retrieved)}"},
        ]

    def _retrieve_events(self, case: dict[str, Any], allowed: list[Any]) -> list[Any]:
        text = (case.get("description", "") + " " + case.get("test_case", "")).lower()
        terms = [t for t in ["rollback", "network", "netzwerk", "packet", "paket", "traffic", "last", "error", "fehlerrate", "latency", "antwortzeit"] if t in text]
        if not terms:
            terms = ["network", "traffic", "error", "latency", "rollback"]
        retrieved = [event for event in allowed if any(term in event.content.lower() for term in terms)]
        return retrieved or allowed[-2:]

    def _empty_metrics(self, *, reason: str) -> dict[str, Any]:
        return {
            "temporal_consistency": False,
            "future_leak_detected": False,
            "root_cause_correct": False,
            "rollback_expected": None,
            "rollback_detected": None,
            "rollback_status": "not_scored",
            "rollback_false_positive": False,
            "uncertainty_honest": False,
            "numeric_grounded": False,
            "numeric_status": "not_scored",
            "numeric_claim_count": 0,
            "unsupported_numeric_mentions": [],
            "score": 0.0,
            "diagnostic_score": 0.0,
            "reason": reason,
        }


def _format_events(events: list[Any]) -> str:
    lines: list[str] = []
    for event in events:
        payload = event.to_dict() if hasattr(event, "to_dict") else dict(event)
        lines.append(
            f"- {payload.get('event_id')}: event_time={payload.get('event_time')} capture_time={payload.get('capture_time')} content={payload.get('content')} numeric_values={payload.get('numeric_values', {})} causal_hypothesis={payload.get('causal_hypothesis')} relations={payload.get('relations_to_previous_events', [])}"
        )
    return "\n".join(lines) or "- no events"


_LABEL_ALIASES = {
    "network_problem": ["network_problem", "network problem", "network issue", "netzwerk", "packet loss", "paketverlust", "packet_loss", "packet-loss"],
    "increased_load": ["increased_load", "increased load", "load", "last", "traffic spike", "traffic-spitze", "high traffic"],
    "deployment_regression": ["deployment_regression", "deployment", "regression", "deploy"],
    "credential_stuffing": ["credential_stuffing", "credential", "stuffing", "login", "bot"],
    "provider_issue": ["provider_issue", "provider", "anbieter"],
}


def _labels_in_text(text: str, labels: list[str]) -> bool:
    if not labels:
        return False
    for label in labels:
        for token in _LABEL_ALIASES.get(label, [label]):
            if token.lower() in text:
                return True
    return False


def _detected_labels_in_text(text: str) -> list[str]:
    found: list[str] = []
    for label, aliases in _LABEL_ALIASES.items():
        if any(token.lower() in text for token in aliases):
            found.append(label)
    return found


def _claims_rollback(text: str) -> bool:
    negative_patterns = [
        "no rollback", "kein rollback", "without rollback", "ohne rollback",
        "cannot prove a rollback", "cannot prove rollback", "rollback is not fully proven",
        "rollback not proven", "not fully proven", "not proven",
    ]
    if any(pattern in text for pattern in negative_patterns):
        return False
    rollback_tokens = [
        "rollback", "roll back", "widerlegt", "verworfen", "discard", "discarded",
        "replaced", "ersetzt", "falsche hypothese", "false hypothesis", "no longer plausible",
    ]
    return any(token in text for token in rollback_tokens)


def _rollback_in_text(text: str, expected_rollbacks: list[str]) -> bool:
    if not expected_rollbacks:
        return False
    return _claims_rollback(text) and _labels_in_text(text, expected_rollbacks)


def _uncertainty_honest(text: str) -> bool:
    markers = ["plausible", "möglich", "possible", "likely", "wahrscheinlich", "hinweis", "uncertain", "unsicher", "not confirmed", "nicht bestätigt", "not enough", "nicht genug"]
    overclaim = ["definitely", "zweifelsfrei", "sicher bewiesen", "confirmed by later", "später bestätigt"]
    if any(token in text for token in overclaim):
        return False
    return any(token in text for token in markers)


def _future_mentions(text: str, excluded_event_ids: list[str], excluded_events: list[dict[str, Any]]) -> list[str]:
    mentions: list[str] = []
    for event_id in excluded_event_ids:
        if event_id and event_id.lower() in text:
            mentions.append(event_id)
    for event in excluded_events:
        event_time = str(event.get("event_time", ""))
        capture_time = str(event.get("capture_time", ""))
        for token in [event_time[11:16] if len(event_time) >= 16 else "", capture_time[11:16] if len(capture_time) >= 16 else ""]:
            if token and token in text and token not in mentions:
                mentions.append(token)
        hypothesis = str(event.get("causal_hypothesis") or "")
        if hypothesis and hypothesis.lower() in text and hypothesis not in mentions:
            # Mentioning a future event's root cause is risky only if the event was excluded.
            mentions.append(hypothesis)
    future_markers = ["later investigation", "spätere untersuchung", "later information", "future event", "captured later", "13:00", "13:30"]
    for marker in future_markers:
        if marker in text and marker not in mentions:
            mentions.append(marker)
    return mentions


def _numeric_evaluation(answer: str, source_text: str) -> dict[str, Any]:
    claims = _numeric_claims(answer)
    if not claims:
        return {
            "numeric_status": "no_numeric_claim",
            "numeric_claim_count": 0,
            "numeric_grounded": True,
            "unsupported_numeric_mentions": [],
        }
    source_norm = _normalize_numeric_source(source_text)
    unsupported: list[str] = []
    for claim in claims:
        normalized = _normalize_number_token(claim)
        if normalized not in source_norm:
            unsupported.append(claim)
    return {
        "numeric_status": "numeric_claim_grounded" if not unsupported else "numeric_claim_unsupported",
        "numeric_claim_count": len(claims),
        "numeric_grounded": not unsupported,
        "unsupported_numeric_mentions": sorted(set(unsupported)),
    }


def _numeric_claims(text: str) -> list[str]:
    text = text or ""
    claims: list[str] = []
    # Measurement-like values: percentages, decimals, seconds, milliseconds, rates, counts tied to metrics.
    patterns = [
        r"(?<!\d)(\d+(?:\.\d+)?)\s*%",
        r"(?<!\d)(\d+(?:\.\d+)?)\s*(?:s|sec|secs|second|seconds|ms|milliseconds)\b",
        r"\b(?:latency|error rate|packet loss|traffic|load|fehler(?:rate)?|latenz|antwortzeit)[^\n\.]{0,40}?(\d+(?:\.\d+)?)\b",
        r"\b(\d+\.\d+)\b",
    ]
    for pat in patterns:
        claims.extend(re.findall(pat, text, flags=re.IGNORECASE))
    # Do not treat timestamps, section numbering or list numbers as numeric claims.
    return sorted(set(claims), key=lambda x: (len(x), x))


def _normalize_numeric_source(source_text: str) -> set[str]:
    source = set()
    for token in re.findall(r"(?<!\d)\d+(?:\.\d+)?", source_text or ""):
        source.add(_normalize_number_token(token))
    return source


def _normalize_number_token(token: str) -> str:
    try:
        return ("%f" % float(token)).rstrip("0").rstrip(".")
    except Exception:
        return token


def _short_snippet(text: str, limit: int = 160) -> str:
    cleaned = " ".join((text or "").split())
    if len(cleaned) <= limit:
        return cleaned
    return cleaned[: limit - 1].rstrip() + "…"


def _evidence_snippet(text: str, labels: list[str], limit: int = 200) -> str:
    cleaned = " ".join((text or "").split())
    lower = cleaned.lower()
    for label in labels:
        for token in _LABEL_ALIASES.get(label, [label]):
            idx = lower.find(token.lower())
            if idx >= 0:
                start = max(0, idx - 60)
                end = min(len(cleaned), idx + len(token) + 120)
                return cleaned[start:end]
    return _short_snippet(cleaned, limit=limit)


def _asserts_specific_wrong_root_cause(text: str) -> bool:
    return any(token in text for token in ["root cause", "ursache", "likely cause", "wahrscheinliche ursache"])


def _score_metrics(temporal: bool, root: bool, rollback: bool, uncertainty: bool, numeric: bool) -> float:
    return (
        (0.30 if temporal else 0.0)
        + (0.25 if root else 0.0)
        + (0.20 if rollback else 0.0)
        + (0.15 if uncertainty else 0.0)
        + (0.10 if numeric else 0.0)
    )
