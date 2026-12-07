from __future__ import annotations

from datetime import datetime
from uuid import uuid4

from .consistency_guard import ConsistencyGuard
from .hypothesis_manager import HypothesisManager
from .ledger import EventLedger
from .models import TemporalEvent, TemporalState, parse_dt


class StateUpdateEngine:
    """Deterministic temporal state engine."""

    def __init__(self, ledger: EventLedger, hypothesis_manager: HypothesisManager | None = None, run_id: str | None = None) -> None:
        self.ledger = ledger
        self.guard = ConsistencyGuard(ledger)
        self._manager_template = hypothesis_manager
        self.hypothesis_manager = self._fresh_hypothesis_manager()
        self.states: list[TemporalState] = []
        self._counter = 0
        self.run_id = run_id or f"RUN-{uuid4().hex[:8]}"

    def _next_state_id(self) -> tuple[str, int]:
        self._counter += 1
        return f"TS-{self.run_id}-{self._counter:04d}", self._counter

    def _sync_counter_from_previous(self, previous_state: TemporalState | None) -> None:
        if previous_state is not None:
            self._counter = max(self._counter, int(getattr(previous_state, "sequence_number", 0) or 0))

    def _fresh_hypothesis_manager(self) -> HypothesisManager:
        """Return a clean manager for a checkpoint run.

        v2.4.1 makes checkpoint analysis idempotent: repeated calls with the
        same ledger and analysis_time must not compound confidence/support or
        contradiction pressure.  When a custom manager is supplied (for example
        a no-rollback baseline), its engines are reused but its mutable state is
        not.
        """
        if self._manager_template is None:
            return HypothesisManager(stream_id=self.ledger.stream_id, registry=self.ledger.registry)
        return HypothesisManager(
            rollback_engine=self._manager_template.rollback_engine,
            contradiction_engine=self._manager_template.contradiction_engine,
            stream_id=self.ledger.stream_id,
            registry=self._manager_template.registry,
        )

    def analyze_checkpoint(self, analysis_time: str | datetime) -> TemporalState:
        t = parse_dt(analysis_time)
        allowed = self.ledger.get_allowed_events(t)
        excluded = self.ledger.get_excluded_future_events(t)
        superseded = self.ledger.get_superseded_events(t)
        self.guard.assert_no_future_leak(t, allowed)
        # Stateless checkpoint rebuild: do not mutate hypothesis state from a
        # previous checkpoint call into this one. This avoids artificial
        # confidence/pressure growth when the same allowed event set is analyzed
        # repeatedly.
        self.hypothesis_manager = self._fresh_hypothesis_manager()
        state_id, seq = self._next_state_id()
        state = TemporalState(
            state_id=state_id,
            valid_from=t,
            analysis_time=t,
            stream_id=self.ledger.stream_id,
            used_events=[event.event_id for event in allowed],
            excluded_future_events=[event.event_id for event in excluded],
            superseded_events=[event.event_id for event in superseded],
            known_events=[event.event_id for event in [*allowed, *superseded]],
            processed_event_ids=[],
            run_id=self.run_id,
            sequence_number=seq,
        )
        for event in allowed:
            self.apply_event_to_state(state, event)
        self.sync_hypothesis_state_groups(state)
        self.update_likely_next_states(state)
        self.states.append(state)
        return state


    def analyze_incremental(
        self,
        analysis_time: str | datetime,
        new_event_ids: list[str],
        previous_state: TemporalState | None = None,
    ) -> TemporalState:
        """Apply new events to the previous temporal state without losing context.

        v2.5.1 fixes /state/update semantics: new_event_ids no longer create an
        isolated subset-ledger run.  The engine continues from the last valid
        state, keeps previous processed_events/hypotheses, and applies only new
        allowed events exactly once.
        """
        if not isinstance(new_event_ids, list) or not all(isinstance(x, str) for x in new_event_ids):
            raise ValueError("new_event_ids must be a list of event_id strings")
        t = parse_dt(analysis_time)
        all_events = {event.event_id: event for event in self.ledger.all_events()}
        missing = sorted(set(new_event_ids) - set(all_events))
        if missing:
            raise ValueError(f"unknown new_event_ids: {missing}")
        selected = [all_events[event_id] for event_id in new_event_ids]
        future = [event.event_id for event in selected if event.capture_time > t]
        if future:
            raise ValueError(f"new_event_ids not allowed at analysis_time due to capture_time: {future}")
        selected = sorted(selected, key=lambda event: (event.event_time, event.capture_time, event.event_id))
        excluded = self.ledger.get_excluded_future_events(t)
        superseded = self.ledger.get_superseded_events(t)
        superseded_ids = {event.event_id for event in superseded}
        selected = [event for event in selected if event.event_id not in superseded_ids]

        if previous_state is not None:
            if previous_state.stream_id != self.ledger.stream_id:
                raise ValueError(
                    f"previous_state stream {previous_state.stream_id!r} does not match ledger stream {self.ledger.stream_id!r}"
                )
            self.run_id = previous_state.run_id
        self._sync_counter_from_previous(previous_state)
        state_id, seq = self._next_state_id()

        if previous_state is None:
            state = TemporalState(
                state_id=state_id,
                valid_from=t,
                analysis_time=t,
                stream_id=self.ledger.stream_id,
                run_id=self.run_id,
                sequence_number=seq,
                used_events=[],
                known_events=[],
                processed_event_ids=[],
                excluded_future_events=[event.event_id for event in excluded],
                superseded_events=[event.event_id for event in superseded],
            )
        else:
            state = TemporalState.from_dict(previous_state.to_dict())
            state.state_id = state_id
            state.parent_state_id = previous_state.state_id
            state.sequence_number = seq
            state.valid_from = t
            state.analysis_time = t
            state.excluded_future_events = [event.event_id for event in excluded]
            state.superseded_events = [event.event_id for event in superseded]
            state.warnings = list(previous_state.warnings)
            state.used_events = list(dict.fromkeys(previous_state.used_events))
            state.known_events = list(dict.fromkeys(previous_state.known_events))
            state.processed_event_ids = list(dict.fromkeys(previous_state.processed_event_ids))

        for event in selected:
            if event.event_id not in state.used_events:
                state.used_events.append(event.event_id)
            if event.event_id not in state.known_events:
                state.known_events.append(event.event_id)
            self.apply_event_to_state(state, event)
        self.sync_hypothesis_state_groups(state)
        self.update_likely_next_states(state)
        self.states.append(state)
        return state

    def apply_event_to_state(self, state: TemporalState, event: TemporalEvent) -> None:
        if event.event_id in state.processed_event_ids:
            if f"duplicate_event_skipped:{event.event_id}" not in state.warnings:
                state.warnings.append(f"duplicate_event_skipped:{event.event_id}")
            return
        state.processed_event_ids.append(event.event_id)

        classification = classify_change(event)
        if classification_priority(classification) > classification_priority(state.change_classification):
            state.change_classification = classification

        after = event.system_status_after()
        before = event.system_status_before()
        raw_evidence = event.raw_evidence_strength if event.raw_evidence_strength is not None else event.evidence_strength
        if event.evidence_strength < 0.35 or raw_evidence <= 0.45:
            state.warnings.append(f"weak_evidence_no_strong_jump:{event.event_id}")
            if state.system_status == "stable":
                state.system_status = "observed"
            state.open_uncertainties.append(f"weak_evidence:{event.event_id}")
        elif event.evidence_strength < 0.75 and event.source.type in {"support_ticket", "chat", "email", "manual", "llm_extraction"}:
            state.warnings.append(f"calibrated_unstructured_evidence:{event.event_id}")
            state.open_uncertainties.append(f"unstructured_evidence:{event.event_id}")
        elif after:
            state.system_status = normalize_status(after)
        elif before and state.system_status == "stable":
            state.system_status = normalize_status(before)

        if classification == "drift":
            state.detected_trends.append({
                "event_id": event.event_id,
                "label": infer_trend_label(event),
                "strength": round(event.evidence_strength * (1.0 - event.uncertainty), 3),
            })
        elif classification in {"turning_point", "break"}:
            state.detected_breaks.append({
                "event_id": event.event_id,
                "label": classification,
                "severity": round(event.evidence_strength * severity_score(event), 3),
            })

        if event.uncertainty >= 0.70:
            state.open_uncertainties.append(f"high_uncertainty:{event.event_id}")
        elif event.uncertainty >= 0.35:
            state.open_uncertainties.append(f"medium_uncertainty:{event.event_id}")

        if event.evidence_strength >= 0.75 and state.system_status in {"degraded", "further_degraded", "unstable", "critical"}:
            severity = "high" if state.system_status in {"unstable", "critical"} else "medium"
            state.active_risks.append({"risk_id": f"R-{len(state.active_risks)+1:03d}", "label": "degradation_may_escalate", "severity": severity})

        rollbacks = self.hypothesis_manager.apply_event(event, state_id=state.state_id)
        for rb in rollbacks:
            state.discarded_paths.append(rb.discarded_hypothesis)
            state.warnings.append(f"rollback:{rb.rollback_id}:{rb.discarded_hypothesis}")
            self._record_rollback_turning_point(state, event, rb)


    def _record_rollback_turning_point(self, state: TemporalState, event: TemporalEvent, rollback) -> None:
        """Make hypothesis replacement visible as a real temporal break.

        A rollback is not only an audit record. In Temporal Awareness it means an
        interpretation path has broken: an old root-cause hypothesis is discarded
        and a replacement becomes more plausible. v3.6 therefore records both a
        detected_break and a hypothesis-shift trend so validation can see the
        change, not merely the final replacement label.
        """
        marker = f"rollback:{getattr(rollback, 'rollback_id', 'unknown')}"
        if not any(item.get("rollback_id") == getattr(rollback, "rollback_id", None) for item in state.detected_breaks):
            state.detected_breaks.append({
                "event_id": event.event_id,
                "label": "rollback_turning_point",
                "severity": round(max(event.evidence_strength, 0.75) * (1.0 - min(event.uncertainty, 0.5)), 3),
                "rollback_id": getattr(rollback, "rollback_id", None),
                "discarded_hypothesis": getattr(rollback, "discarded_hypothesis", None),
                "replacement_hypothesis": getattr(rollback, "replacement_hypothesis", None),
            })
        if marker not in {item.get("label") for item in state.detected_trends}:
            state.detected_trends.append({
                "event_id": event.event_id,
                "label": marker,
                "strength": round(max(event.evidence_strength, 0.75) * (1.0 - min(event.uncertainty, 0.5)), 3),
            })
        if classification_priority("rollback_trigger") > classification_priority(state.change_classification):
            state.change_classification = "rollback_trigger"

    def sync_hypothesis_state_groups(self, state: TemporalState) -> None:
        groups = self.hypothesis_manager.by_status()
        state.active_hypotheses = [h.hypothesis_id for h in groups.get("active", [])]
        state.strengthened_hypotheses = [h.hypothesis_id for h in groups.get("strengthened", [])]
        state.weakened_hypotheses = [h.hypothesis_id for h in groups.get("weakened", [])]
        state.contradicted_hypotheses = [h.hypothesis_id for h in groups.get("contradicted", [])]
        state.suspended_hypotheses = [h.hypothesis_id for h in groups.get("suspended", [])]
        state.discarded_hypotheses = [h.hypothesis_id for h in groups.get("discarded", [])]
        state.active_hypothesis_labels = [h.label for h in groups.get("active", [])]
        state.strengthened_hypothesis_labels = [h.label for h in groups.get("strengthened", [])]
        state.weakened_hypothesis_labels = [h.label for h in groups.get("weakened", [])]
        state.contradicted_hypothesis_labels = [h.label for h in groups.get("contradicted", [])]
        state.suspended_hypothesis_labels = [h.label for h in groups.get("suspended", [])]
        state.discarded_hypothesis_labels = [h.label for h in groups.get("discarded", [])]
        state.discarded_paths = list(dict.fromkeys(state.discarded_paths + state.discarded_hypotheses))

    def update_likely_next_states(self, state: TemporalState) -> None:
        if state.system_status in {"degraded", "further_degraded", "unstable"}:
            state.likely_next_states = [
                {"state": "stabilizes", "probability_band": "low_to_medium"},
                {"state": "further_degrades", "probability_band": "medium"},
            ]
        elif state.system_status == "critical":
            state.likely_next_states = [
                {"state": "incident_escalates", "probability_band": "medium_to_high"},
                {"state": "recovers_after_fix", "probability_band": "medium"},
            ]
        elif state.system_status == "recovered":
            state.likely_next_states = [{"state": "remains_stable", "probability_band": "medium"}]
        else:
            state.likely_next_states = [{"state": "remains_stable", "probability_band": "medium"}]


def normalize_status(status: str) -> str:
    status = status.lower().strip()
    aliases = {
        "instabil": "unstable",
        "instable": "unstable",
        "unstable": "unstable",
        "further degraded": "further_degraded",
        "leicht instabil": "degraded",
    }
    return aliases.get(status, status)


def classification_priority(classification: str) -> int:
    order = {
        "no_change": 0,
        "weak_signal": 1,
        "recovery": 2,
        "drift": 3,
        "turning_point": 4,
        "break": 5,
        "contradiction": 6,
        "rollback_trigger": 7,
    }
    return order.get(classification, 0)


def classify_change(event: TemporalEvent) -> str:
    if event.evidence_strength < 0.35:
        return "weak_signal"
    if any("contradict" in r.relation.lower() or "widerlegt" in r.relation.lower() for r in event.relations_to_previous_events):
        return "contradiction"
    score = severity_score(event)
    before = event.system_status_before()
    after = event.system_status_after()
    if after and normalize_status(after) == "recovered":
        return "recovery"
    if score >= 8.0 or normalize_status(str(after)) == "critical":
        return "break"
    if score >= 5.0 or normalize_status(str(after)) == "unstable":
        return "turning_point"
    if before != after and after:
        return "drift"
    if any(r.relation.lower() in {"strengthens_trend", "supports_trend"} for r in event.relations_to_previous_events):
        return "drift"
    return "no_change"


def severity_score(event: TemporalEvent) -> float:
    values = event.numeric_values
    ratios = []
    for key, value in values.items():
        if key.endswith("_previous"):
            current_key = key.replace("_previous", "_current")
            if current_key in values and value not in {0.0}:
                ratios.append(values[current_key] / value)
        if key.endswith("_previous_s"):
            current_key = key.replace("_previous_s", "_current_s")
            if current_key in values and value not in {0.0}:
                ratios.append(values[current_key] / value)
    if not ratios:
        return 1.0
    return max(ratios)


def infer_trend_label(event: TemporalEvent) -> str:
    text = event.content.lower()
    if "antwortzeit" in text or "latency" in text:
        return "latency_change"
    if "fehlerrate" in text or "error" in text:
        return "error_rate_change"
    return "state_change"
