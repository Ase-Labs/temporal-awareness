from __future__ import annotations

"""Deterministic bridge from temporal interpretation to operational action.

v4.2 adds explicit effect contracts to every proposed action.  An action now
states what it intends to change, which observations can close the loop and
which observations mean that the action failed or must be reconsidered.
"""

import hashlib

from .domain_registry import ActionSpec, DomainRegistry, get_domain_registry
from .models import ActionItem, Hypothesis, RollbackRecord, TemporalState


# Backward-compatible snapshot for callers that imported ACTION_SPECS directly.
# Runtime proposal logic queries the registry dynamically so external packages
# configured through TA_DOMAIN_PACK_DIRS are available without Python changes.
ACTION_SPECS: dict[str, ActionSpec] = get_domain_registry().action_specs


class ActionEngine:
    """Create explainable proposals without executing external side effects."""

    def __init__(self, registry: DomainRegistry | None = None) -> None:
        self.registry = registry or get_domain_registry()

    def _action_id(
        self,
        state: TemporalState,
        action_type: str,
        title: str,
        hypothesis_label: str | None,
    ) -> str:
        raw = "\0".join([
            state.stream_id,
            state.state_id,
            action_type,
            hypothesis_label or "",
            title,
        ])
        return f"ACT-{hashlib.sha256(raw.encode('utf-8')).hexdigest()[:18].upper()}"

    @staticmethod
    def _priority(state: TemporalState, default: str) -> str:
        if state.system_status in {"critical", "unstable"}:
            return "critical"
        if state.system_status in {"degraded", "further_degraded"} and default in {"low", "medium"}:
            return "high"
        return default

    def _build(
        self,
        state: TemporalState,
        *,
        action_type: str,
        title: str,
        rationale: str,
        priority: str,
        hypothesis_label: str | None = None,
        evidence_event_ids: list[str] | None = None,
        intended_effect: str = "",
        success_observations: list[str] | tuple[str, ...] | None = None,
        failure_observations: list[str] | tuple[str, ...] | None = None,
        observation_window_seconds: int | None = None,
    ) -> ActionItem:
        return ActionItem(
            action_id=self._action_id(state, action_type, title, hypothesis_label),
            stream_id=state.stream_id,
            state_id=state.state_id,
            action_type=action_type,
            title=title,
            rationale=rationale,
            priority=self._priority(state, priority),
            hypothesis_label=hypothesis_label,
            evidence_event_ids=list(dict.fromkeys(evidence_event_ids or [])),
            intended_effect=intended_effect,
            success_observations=list(dict.fromkeys(success_observations or [])),
            failure_observations=list(dict.fromkeys(failure_observations or [])),
            observation_window_seconds=observation_window_seconds,
            created_at=state.analysis_time,
            updated_at=state.analysis_time,
        )

    def propose(
        self,
        state: TemporalState,
        hypotheses: list[Hypothesis],
        rollbacks: list[RollbackRecord],
    ) -> list[ActionItem]:
        actions: list[ActionItem] = []
        active = sorted(
            (item for item in hypotheses if item.status in {"active", "strengthened"}),
            key=lambda item: (-item.confidence, item.label),
        )
        for hypothesis in active:
            spec = self.registry.action_for(hypothesis.label)
            if spec is None:
                decisive_observations = list(dict.fromkeys([
                    *hypothesis.expected_observations,
                    *hypothesis.contradicting_observations,
                ]))
                spec = ActionSpec(
                    "verify_hypothesis",
                    f"Hypothese „{hypothesis.label}“ verifizieren",
                    "Gezielte Messung definieren, die diese Hypothese bestätigt oder widerlegt.",
                    "medium",
                    "Eine neue Beobachtung entscheidet zwischen Unterstützung, Widerspruch und offener Unsicherheit.",
                    tuple(decisive_observations),
                )
            actions.append(self._build(
                state,
                action_type=spec.action_type,
                title=spec.title,
                rationale=(
                    f"Aktive Hypothese {hypothesis.label} mit Konfidenz "
                    f"{hypothesis.confidence:.2f}. {spec.guidance}"
                ),
                priority=spec.priority,
                hypothesis_label=hypothesis.label,
                evidence_event_ids=hypothesis.supporting_events,
                intended_effect=spec.intended_effect,
                success_observations=spec.success_observations,
                failure_observations=spec.failure_observations,
                observation_window_seconds=spec.observation_window_seconds,
            ))

        visible_rollbacks = [
            item for item in rollbacks
            if item.stream_id == state.stream_id
            and state.state_id in set(item.affected_states)
            and item.trigger_event in set(state.used_events)
            and item.rollback_time <= state.analysis_time
        ]
        for rollback in visible_rollbacks:
            discarded = rollback.discarded_hypothesis_label or rollback.discarded_hypothesis
            replacement = rollback.replacement_hypothesis_label or rollback.replacement_hypothesis or "offene Alternative"
            actions.append(self._build(
                state,
                action_type="pivot_investigation",
                title="Untersuchungspfad nach Rollback neu ausrichten",
                rationale=f"Pfad {discarded} wurde verworfen; {replacement} ist kontrolliert zu prüfen.",
                priority="high",
                hypothesis_label=rollback.replacement_hypothesis_label,
                evidence_event_ids=[rollback.trigger_event],
                intended_effect="Der verworfene Pfad wird nicht weiter verfolgt; der Ersatzpfad erhält gezielte neue Evidenz.",
                success_observations=["investigation_pivoted", "alternative_evidence_collected"],
                failure_observations=["discarded_path_reused", "evidence_unavailable"],
                observation_window_seconds=1800,
            ))

        if state.open_uncertainties:
            actions.append(self._build(
                state,
                action_type="collect_evidence",
                title="Fehlende Evidenz gezielt erfassen",
                rationale=(
                    f"{len(state.open_uncertainties)} offene Unsicherheiten verhindern eine robuste Entscheidung. "
                    "Messgröße, Verantwortlichen und erwartetes Ergebnis festlegen."
                ),
                priority="medium",
                evidence_event_ids=state.used_events,
                intended_effect="Mindestens eine offene Unsicherheit wird durch eine neue belastbare Beobachtung reduziert.",
                success_observations=["evidence_collected", "uncertainty_reduced"],
                failure_observations=["measurement_failed", "evidence_unavailable"],
                observation_window_seconds=1800,
            ))

        if state.system_status in {"critical", "unstable"}:
            actions.append(self._build(
                state,
                action_type="escalate_incident",
                title="Incident-Verantwortung und Eskalation bestätigen",
                rationale=f"Systemstatus {state.system_status} erfordert klare Ownership und ein dokumentiertes nächstes Update.",
                priority="critical",
                evidence_event_ids=state.used_events,
                intended_effect="Ownership, Kommunikationsrhythmus und nächster Entscheidungspunkt sind verbindlich gesetzt.",
                success_observations=["incident_owner_assigned", "escalation_confirmed", "next_update_scheduled"],
                failure_observations=["ownership_missing", "escalation_failed"],
                observation_window_seconds=600,
            ))
        elif not active and state.system_status in {"degraded", "further_degraded"}:
            actions.append(self._build(
                state,
                action_type="triage_unknown_cause",
                title="Ursache systematisch eingrenzen",
                rationale="Der Zustand ist beeinträchtigt, aber keine aktive Ursache ist ausreichend gestützt.",
                priority="high",
                evidence_event_ids=state.used_events,
                intended_effect="Die unbekannte Ursache wird durch eine neue, kanonische Beobachtung auf mindestens einen Pfad eingegrenzt.",
                success_observations=["evidence_collected", "candidate_cause_identified", "uncertainty_reduced"],
                failure_observations=["measurement_failed", "evidence_unavailable"],
                observation_window_seconds=1800,
            ))

        unique: dict[str, ActionItem] = {}
        for action in actions:
            unique[action.action_id] = action
        return list(unique.values())
