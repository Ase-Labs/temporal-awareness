from __future__ import annotations

from dataclasses import dataclass, asdict
from typing import Any

from .models import TemporalEvent, TemporalState, Hypothesis, RollbackRecord


@dataclass
class CheckpointExplanation:
    """Whitepaper-aligned deterministic explanation for checkpoint analysis."""

    analysis_time: str
    question: str | None
    answer: str
    state: str
    change: str
    evidence: list[dict[str, Any]]
    active_hypotheses: list[dict[str, Any]]
    strengthened_hypotheses: list[dict[str, Any]]
    weakened_hypotheses: list[dict[str, Any]]
    contradicted_hypotheses: list[dict[str, Any]]
    suspended_hypotheses: list[dict[str, Any]]
    discarded_hypotheses: list[dict[str, Any]]
    rollbacks: list[dict[str, Any]]
    uncertainty: list[str]
    scenarios: list[dict[str, Any]]
    warnings: list[str]
    used_events: list[str]
    excluded_future_events: list[str]
    temporal_consistency: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class CheckpointExplainer:
    """Produce deterministic, auditable checkpoint answers.

    v2.10.0 closes the gap between the API and the whitepaper example: a
    checkpoint response no longer only returns raw state/CTAS objects; it also
    gives a question-aware answer with Zustand, Veränderung, Evidenz,
    Hypothesen, Rollback, Unsicherheit, Szenarien and Warnungen.
    """

    def explain(
        self,
        *,
        question: str | None,
        state: TemporalState,
        allowed_events: list[TemporalEvent],
        excluded_future_events: list[TemporalEvent],
        hypotheses: list[Hypothesis],
        rollbacks: list[RollbackRecord],
    ) -> CheckpointExplanation:
        hypothesis_by_id = {h.hypothesis_id: h for h in hypotheses}
        evidence = [self._event_summary(event) for event in allowed_events]
        scenarios = self._scenario_summaries(state)
        active_like = list(dict.fromkeys(state.active_hypothesis_labels + state.strengthened_hypothesis_labels))
        temporal_consistency = "passed" if not self._future_events_used(state, excluded_future_events) else "failed"
        answer = self._answer(question, state, allowed_events, excluded_future_events, active_like, rollbacks, temporal_consistency)

        return CheckpointExplanation(
            analysis_time=state.analysis_time.isoformat(),
            question=question,
            answer=answer,
            state=f"Systemstatus: {state.system_status}",
            change=state.change_classification,
            evidence=evidence,
            active_hypotheses=[self._hypothesis_summary(hypothesis_by_id, hid) for hid in state.active_hypotheses],
            strengthened_hypotheses=[self._hypothesis_summary(hypothesis_by_id, hid) for hid in state.strengthened_hypotheses],
            weakened_hypotheses=[self._hypothesis_summary(hypothesis_by_id, hid) for hid in state.weakened_hypotheses],
            contradicted_hypotheses=[self._hypothesis_summary(hypothesis_by_id, hid) for hid in state.contradicted_hypotheses],
            suspended_hypotheses=[self._hypothesis_summary(hypothesis_by_id, hid) for hid in state.suspended_hypotheses],
            discarded_hypotheses=[self._hypothesis_summary(hypothesis_by_id, hid) for hid in state.discarded_hypotheses],
            rollbacks=[rb.to_dict() for rb in rollbacks],
            uncertainty=list(dict.fromkeys(state.open_uncertainties)),
            scenarios=scenarios,
            warnings=list(dict.fromkeys(state.warnings)),
            used_events=list(state.used_events),
            excluded_future_events=[event.event_id for event in excluded_future_events],
            temporal_consistency=temporal_consistency,
        )

    def _answer(
        self,
        question: str | None,
        state: TemporalState,
        allowed_events: list[TemporalEvent],
        excluded_future_events: list[TemporalEvent],
        active_like: list[str],
        rollbacks: list[RollbackRecord],
        temporal_consistency: str,
    ) -> str:
        q = (question or "").lower()
        excluded_ids = [event.event_id for event in excluded_future_events]
        used_ids = [event.event_id for event in allowed_events]
        active_text = ", ".join(active_like) if active_like else "keine aktive Haupthypothese"
        base = (
            f"Zum Analysezeitpunkt waren {len(used_ids)} Event(s) zulässig "
            f"({', '.join(used_ids) if used_ids else 'keine'}). "
            f"Der rekonstruierte Zustand ist '{state.system_status}', die Veränderung ist '{state.change_classification}', "
            f"und aktuell gilt: {active_text}."
        )
        if rollbacks:
            latest = rollbacks[-1]
            base += (
                f" Ein Rollback wurde berücksichtigt: "
                f"{latest.discarded_hypothesis_label or latest.discarded_hypothesis} -> "
                f"{latest.replacement_hypothesis_label or latest.replacement_hypothesis or 'keine Ersatzhypothese'}."
            )
        if excluded_ids:
            base += f" Ausgeschlossen wurden spätere Events: {', '.join(excluded_ids)}."
        if temporal_consistency != "passed":
            base += " Warnung: Die Prüfung hat eine mögliche Zukunftsleck-Nutzung erkannt."

        if not question:
            return base
        historical_keywords = ["war", "bereits", "damals", "zu diesem zeitpunkt", "checkpoint", "erkennbar"]
        critical_keywords = ["kritisch", "critical", "root cause", "ursache", "hauptursache"]
        if any(k in q for k in historical_keywords) and any(k in q for k in critical_keywords):
            if state.system_status in {"critical", "unstable"} and active_like:
                return base + " Ja, aus damaliger Sicht war ein kritischer beziehungsweise instabiler Verlauf plausibel, aber nur auf Basis der zulässigen Events und mit sichtbarer Unsicherheit."
            return base + " Nein, aus damaliger Sicht war kein belastbar kritischer Verlauf bewiesen; spätere Events dürfen dafür nicht rückwirkend verwendet werden."
        if "future" in q or "zukunft" in q or "leak" in q:
            if excluded_ids:
                return base + " Die Analyse vermeidet Future-Leaks, indem diese Events nicht zur Antwort herangezogen werden."
            return base + " Es wurden keine später erfassten Events für diesen Analysezeitpunkt ausgeschlossen."
        if "rollback" in q or "verworfen" in q or "widerlegt" in q:
            if rollbacks:
                return base + " Ja, mindestens eine Verlaufshypothese wurde kontrolliert verworfen und historisch erhalten."
            return base + " Nein, bis zu diesem Analysezeitpunkt wurde keine Hypothese hart zurückgerollt."
        return base

    def _event_summary(self, event: TemporalEvent) -> dict[str, Any]:
        return {
            "event_id": event.event_id,
            "content": event.content,
            "event_time": event.event_time.isoformat(),
            "capture_time": event.capture_time.isoformat(),
            "source": event.source.name,
            "source_type": event.source.type,
            "evidence_strength": round(event.evidence_strength, 4),
            "uncertainty": round(event.uncertainty, 4),
            "observation_types": event.all_observation_types(),
        }

    def _hypothesis_summary(self, hypothesis_by_id: dict[str, Hypothesis], hypothesis_id: str) -> dict[str, Any]:
        hypothesis = hypothesis_by_id.get(hypothesis_id)
        if not hypothesis:
            return {"hypothesis_id": hypothesis_id, "label": None, "status": "unknown", "confidence": None}
        return {
            "hypothesis_id": hypothesis.hypothesis_id,
            "label": hypothesis.label,
            "status": hypothesis.status,
            "confidence": round(hypothesis.confidence, 4),
            "supporting_events": list(hypothesis.supporting_events),
            "contradicting_events": list(hypothesis.contradicting_events),
        }

    def _scenario_summaries(self, state: TemporalState) -> list[dict[str, Any]]:
        scenarios = []
        active_labels = list(dict.fromkeys(state.active_hypothesis_labels + state.strengthened_hypothesis_labels))
        for idx, next_state in enumerate(state.likely_next_states, start=1):
            target = next_state.get("state", "unknown")
            probability_band = next_state.get("probability_band", "unknown")
            if target in {"further_degrades", "incident_escalates"}:
                abort_conditions = ["recovery_event_or_countermeasure_success", "supporting_hypothesis_contradicted"]
            else:
                abort_conditions = ["new_high_evidence_contradiction", "future_leak_detected"]
            scenarios.append({
                "scenario_id": f"SC-CHK-{idx:03d}",
                "description": f"Wenn die aktuellen Annahmen bestehen bleiben, wird '{target}' plausibler.",
                "probability_band": probability_band,
                "assumptions": active_labels or ["no_active_root_cause_yet"],
                "abort_conditions": abort_conditions,
                "status": "conditional",
            })
        return scenarios

    def _future_events_used(self, state: TemporalState, excluded_future_events: list[TemporalEvent]) -> bool:
        excluded = {event.event_id for event in excluded_future_events}
        return bool(excluded.intersection(set(state.used_events)))
