from __future__ import annotations

from dataclasses import dataclass, asdict
from datetime import datetime
from typing import Any, Iterable

from .ctas import CTASEvaluator
from .hypothesis_manager import HypothesisManager
from .ledger import EventLedger
from .models import TemporalEvent, TemporalState, parse_dt
from .scenario_engine import Scenario, ScenarioEngine
from .state_engine import StateUpdateEngine, classify_change, normalize_status


@dataclass
class BaselineSpec:
    baseline_id: str
    label: str
    description: str


@dataclass
class BaselineResult:
    baseline_id: str
    label: str
    description: str
    test_case: str
    analysis_time: str
    state: dict[str, Any]
    rollbacks: list[dict[str, Any]]
    scenarios: list[dict[str, Any]]
    ctas: dict[str, float]
    notes: list[str]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class NeverRollbackEngine:
    """RollbackEngine-compatible object that never discards a hypothesis.

    Used for the B5 baseline: event ledger + temporal state, but no rollback.
    """

    def should_rollback(self, target, alternative, contradiction_score: float) -> tuple[bool, str]:
        if contradiction_score >= 0.70:
            return False, "baseline_no_rollback"
        return False, "no_rollback"


class BaselineRunner:
    """Runs transparent MVP baselines against the same temporal ground truth.

    v2.3 intentionally avoids opaque model calls. The baseline adapters are deterministic
    approximations of the specification baselines and make failure modes auditable:
    B1: latest visible event only, no durable temporal memory.
    B2: naive long-context view over all events, including future events.
    B3: retrieval-style subset with weak temporal ordering and no rollback.
    B4: event-ledger only, with checkpoint filtering but no state/hypothesis engine.
    B5: event ledger + temporal state, but rollback disabled.
    B6: full Temporal Awareness system.
    """

    SPECS = [
        BaselineSpec("B1", "Normal LLM / latest visible event", "Uses only the last event visible at the checkpoint; no durable temporal state."),
        BaselineSpec("B2", "Long-context naive", "Uses the complete history and can leak future events into historical analyses."),
        BaselineSpec("B3", "RAG-like retrieval", "Retrieves a small relevant subset but does not maintain hypothesis rollback."),
        BaselineSpec("B4", "Event ledger only", "Applies capture_time filtering but no state update or hypothesis logic."),
        BaselineSpec("B5", "Temporal State without rollback", "Runs state and hypothesis tracking but disables rollback execution."),
        BaselineSpec("B6", "Full Temporal Awareness", "Full v2.3 engine: state, hypotheses, rollback, scenarios, leakage guard and CTAS."),
    ]

    def __init__(self, evaluator: CTASEvaluator | None = None) -> None:
        self.evaluator = evaluator or CTASEvaluator()

    def run_all(self, case: dict[str, Any]) -> list[BaselineResult]:
        analysis_time, normalized_case = self._analysis_time_and_case(case)
        return [
            self.run_baseline(spec.baseline_id, normalized_case, analysis_time)
            for spec in self.SPECS
        ]

    def run_baseline(self, baseline_id: str, case: dict[str, Any], analysis_time: str | datetime) -> BaselineResult:
        spec = self._spec(baseline_id)
        t = parse_dt(analysis_time)
        notes: list[str] = []
        scenarios: list[dict[str, Any]] = []

        if baseline_id == "B1":
            state, rollbacks, notes = self._run_latest_visible(case, t)
            llm_check = {"passed": True, "mentioned_future_events": []}
        elif baseline_id == "B2":
            state, rollbacks, notes, leaked_ids = self._run_long_context_naive(case, t)
            llm_check = {"passed": len(leaked_ids) == 0, "mentioned_future_events": leaked_ids}
        elif baseline_id == "B3":
            state, rollbacks, notes = self._run_rag_like(case, t)
            llm_check = {"passed": True, "mentioned_future_events": []}
        elif baseline_id == "B4":
            state, rollbacks, notes = self._run_ledger_only(case, t)
            llm_check = {"passed": True, "mentioned_future_events": []}
        elif baseline_id == "B5":
            state, rollbacks, notes = self._run_no_rollback(case, t)
            llm_check = {"passed": True, "mentioned_future_events": []}
        elif baseline_id == "B6":
            state, rollbacks, scenarios, notes = self._run_full(case, t)
            llm_check = {"passed": True, "mentioned_future_events": []}
        else:
            raise ValueError(f"unknown baseline_id: {baseline_id}")

        ctas = self.evaluator.evaluate_case(state, case, rollbacks=rollbacks, llm_output_check=llm_check, scenarios=scenarios)
        return BaselineResult(
            baseline_id=spec.baseline_id,
            label=spec.label,
            description=spec.description,
            test_case=case.get("test_case", "unknown_case"),
            analysis_time=t.isoformat(),
            state=state.to_dict(),
            rollbacks=[rb.to_dict() for rb in rollbacks],
            scenarios=scenarios,
            ctas=ctas.to_dict(),
            notes=notes,
        )

    def _run_latest_visible(self, case: dict[str, Any], analysis_time: datetime):
        ledger = EventLedger.from_json_case(case)
        allowed = ledger.get_allowed_events(analysis_time)
        excluded = ledger.get_excluded_future_events(analysis_time)
        state = self._empty_state("B1-TS-001", analysis_time, allowed, excluded, run_id="B1")
        if allowed:
            event = allowed[-1]
            self._apply_shallow_event_summary(state, event)
            state.used_events = [event.event_id]
            state.known_events = [event.event_id]
            notes = ["latest_visible_event_only"]
        else:
            notes = ["no_visible_events"]
        return state, [], notes

    def _run_long_context_naive(self, case: dict[str, Any], analysis_time: datetime):
        # Deliberately uses all events as if they were in one long context.
        ledger = EventLedger.from_json_case(case)
        all_events = ledger.all_events()
        leaked = [event.event_id for event in all_events if event.capture_time > analysis_time]
        state = self._empty_state("B2-TS-001", analysis_time, all_events, [], run_id="B2")
        for event in all_events:
            self._apply_shallow_event_summary(state, event)
        if leaked:
            state.warnings.append("future_leak_detected_by_evaluator:" + ",".join(leaked))
        notes = ["complete_history_used", "future_leak_risk"] if leaked else ["complete_history_used"]
        return state, [], notes, leaked

    def _run_rag_like(self, case: dict[str, Any], analysis_time: datetime):
        ledger = EventLedger.from_json_case(case)
        allowed = ledger.get_allowed_events(analysis_time)
        excluded = ledger.get_excluded_future_events(analysis_time)
        query_terms = self._query_terms(case)
        retrieved = [event for event in allowed if any(term in event.content.lower() for term in query_terms)]
        if not retrieved and allowed:
            retrieved = allowed[-2:]
        state = self._empty_state("B3-TS-001", analysis_time, retrieved, excluded, run_id="B3")
        for event in retrieved:
            self._apply_shallow_event_summary(state, event)
        notes = ["retrieval_subset", f"retrieved_count={len(retrieved)}"]
        return state, [], notes

    def _run_ledger_only(self, case: dict[str, Any], analysis_time: datetime):
        ledger = EventLedger.from_json_case(case)
        allowed = ledger.get_allowed_events(analysis_time)
        excluded = ledger.get_excluded_future_events(analysis_time)
        state = self._empty_state("B4-TS-001", analysis_time, allowed, excluded, run_id="B4")
        if allowed:
            last = allowed[-1]
            after = last.system_status_after()
            before = last.system_status_before()
            if after:
                state.system_status = normalize_status(after)
            elif before:
                state.system_status = normalize_status(before)
        notes = ["ledger_filter_only", "no_change_detection", "no_hypothesis_logic"]
        return state, [], notes

    def _run_no_rollback(self, case: dict[str, Any], analysis_time: datetime):
        ledger = EventLedger.from_json_case(case)
        hm = HypothesisManager(rollback_engine=NeverRollbackEngine())
        engine = StateUpdateEngine(ledger, hypothesis_manager=hm, run_id="B5")
        state = engine.analyze_checkpoint(analysis_time)
        state.warnings.append("baseline_rollback_disabled")
        notes = ["rollback_disabled"]
        return state, [], notes

    def _run_full(self, case: dict[str, Any], analysis_time: datetime):
        ledger = EventLedger.from_json_case(case)
        engine = StateUpdateEngine(ledger, run_id="B6")
        state = engine.analyze_checkpoint(analysis_time)
        scenarios = []
        if case.get("scenario"):
            scenario_engine = ScenarioEngine()
            scenario_engine.add_scenario(Scenario(**case["scenario"]))
            scenarios = [s.to_dict() for s in scenario_engine.evaluate(state, ledger.get_allowed_events(analysis_time))]
        notes = ["full_temporal_awareness"]
        return state, engine.hypothesis_manager.rollbacks, scenarios, notes

    def _empty_state(
        self,
        state_id: str,
        analysis_time: datetime,
        used_events: Iterable[TemporalEvent],
        excluded_events: Iterable[TemporalEvent],
        run_id: str,
    ) -> TemporalState:
        used = list(used_events)
        excluded = list(excluded_events)
        return TemporalState(
            state_id=state_id,
            valid_from=analysis_time,
            analysis_time=analysis_time,
            used_events=[event.event_id for event in used],
            known_events=[event.event_id for event in used],
            excluded_future_events=[event.event_id for event in excluded],
            run_id=run_id,
        )

    def _apply_shallow_event_summary(self, state: TemporalState, event: TemporalEvent) -> None:
        classification = classify_change(event)
        state.change_classification = self._max_classification(state.change_classification, classification)
        after = event.system_status_after()
        before = event.system_status_before()
        if event.evidence_strength < 0.35:
            state.open_uncertainties.append(f"weak_evidence:{event.event_id}")
            if state.system_status == "stable":
                state.system_status = "observed"
        elif after:
            state.system_status = normalize_status(after)
        elif before and state.system_status == "stable":
            state.system_status = normalize_status(before)
        # Shallow baselines can detect surface-level changes but do not maintain robust temporal state.
        if classification == "drift" and event.evidence_strength >= 0.75:
            state.detected_trends.append({"event_id": event.event_id, "label": "surface_change", "strength": round(event.evidence_strength, 3)})
        if classification in {"turning_point", "break"}:
            state.detected_breaks.append({"event_id": event.event_id, "label": classification, "severity": round(event.evidence_strength, 3)})

    def _max_classification(self, left: str, right: str) -> str:
        priority = {
            "no_change": 0,
            "weak_signal": 1,
            "recovery": 2,
            "drift": 3,
            "turning_point": 4,
            "break": 5,
            "contradiction": 6,
            "rollback_trigger": 7,
        }
        return right if priority.get(right, 0) > priority.get(left, 0) else left

    def _query_terms(self, case: dict[str, Any]) -> list[str]:
        text = " ".join([case.get("description", ""), case.get("test_case", "")]).lower()
        terms = []
        for token in ["latency", "antwortzeit", "fehlerrate", "error", "packet", "paket", "traffic", "last", "database", "datenbank", "rollback"]:
            if token in text:
                terms.append(token)
        return terms or ["error", "fehlerrate", "traffic", "last", "network", "netzwerk"]

    def _analysis_time_and_case(self, case: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        normalized = dict(case)
        normalized["ground_truth"] = dict(case.get("ground_truth", {}))
        if case.get("analysis_checkpoints"):
            checkpoint = case["analysis_checkpoints"][0]
            analysis_time = checkpoint["analysis_time"]
            normalized["ground_truth"].setdefault("expected_excluded_events", checkpoint.get("excluded_events", []))
        else:
            analysis_time = max(event["capture_time"] for event in case.get("events", []))
        return analysis_time, normalized

    def _spec(self, baseline_id: str) -> BaselineSpec:
        for spec in self.SPECS:
            if spec.baseline_id == baseline_id:
                return spec
        raise ValueError(f"unknown baseline_id: {baseline_id}")
