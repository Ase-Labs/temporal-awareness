from __future__ import annotations

"""Closed temporal action-feedback loop.

The loop does not execute external commands.  It connects an already selected
operational action with a factual outcome event, evaluates the action contract,
updates the action lifecycle and advances the exact persisted temporal state in
one SQLite transaction.
"""

import hashlib
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterable

from .action_engine import ActionEngine
from .hypothesis_manager import HypothesisManager
from .ledger import EventLedger
from .domain_registry import DomainRegistry, get_domain_registry
from .models import (
    ActionItem,
    ActionOutcome,
    ActionOutcomeVerdict,
    EventRelation,
    Hypothesis,
    RollbackRecord,
    TemporalEvent,
    TemporalState,
    normalize_stream_id,
    parse_dt,
)
from .runtime import hypothesis_manager_for_state
from .state_engine import StateUpdateEngine, normalize_status
from .storage import SQLiteRepository


FINAL_ACTION_STATUSES = {"completed", "dismissed", "superseded"}
BASE_DIAGNOSTIC_ACTION_TYPES = {
    "diagnose_capacity",
    "isolate_network_path",
    "diagnose_database",
    "control_change",
    "verify_hypothesis",
    "pivot_investigation",
    "collect_evidence",
    "triage_unknown_cause",
}


def is_diagnostic_action(action_type: str, registry: DomainRegistry | None = None) -> bool:
    """Resolve package-provided diagnostic actions at evaluation time.

    Domain packages can be reloaded while the API is running, so this must not
    be frozen at module import.
    """
    registry = registry or get_domain_registry()
    return action_type in BASE_DIAGNOSTIC_ACTION_TYPES or action_type in {
        spec.action_type for spec in registry.action_specs.values()
    }


@dataclass
class WorkLoopResult:
    action: ActionItem
    outcome: ActionOutcome
    state: TemporalState
    hypotheses: list[Hypothesis]
    rollbacks: list[RollbackRecord]
    proposed_actions: list[ActionItem]

    def to_dict(self) -> dict:
        return {
            "action": self.action.to_dict(),
            "outcome": self.outcome.to_dict(),
            "state": self.state.to_dict(),
            "hypotheses": [item.to_dict() for item in self.hypotheses],
            "rollbacks": [item.to_dict() for item in self.rollbacks],
            "proposed_actions": [item.to_dict() for item in self.proposed_actions],
        }


class ActionOutcomeEvaluator:
    """Evaluate observed facts against the effect contract of an action."""

    def __init__(self, registry: DomainRegistry | None = None) -> None:
        self.registry = registry or get_domain_registry()

    def evaluate(
        self,
        action: ActionItem,
        events: Iterable[TemporalEvent],
        *,
        actor: str,
        note: str = "",
        declared_verdict: ActionOutcomeVerdict | None = None,
        recorded_at: datetime | None = None,
    ) -> ActionOutcome:
        events = list(events)
        if not events:
            raise ValueError("at least one outcome event is required")
        if any(event.stream_id != action.stream_id for event in events):
            raise ValueError("outcome events and action must belong to the same stream")

        observations = {
            observation
            for event in events
            for observation in event.all_observation_types()
        }
        success = sorted(observations & set(action.success_observations))
        failure = sorted(observations & set(action.failure_observations))
        status_after = {
            normalize_status(value)
            for value in (event.system_status_after() for event in events)
            if value
        }

        evaluation_mode = "actor_declared" if declared_verdict else "automatic"
        if declared_verdict:
            verdict = declared_verdict
            rationale = f"Outcome was explicitly declared as {verdict} by {actor}."
        else:
            verdict, rationale = self._automatic_verdict(
                action,
                events,
                observations,
                success,
                failure,
                status_after,
            )

        recorded_at = recorded_at or datetime.now(timezone.utc)
        observed_at = max(event.capture_time for event in events)
        event_ids = sorted({event.event_id for event in events})
        raw = "\0".join([
            action.action_id,
            str(action.version),
            verdict,
            *event_ids,
        ])
        outcome_id = f"OUT-{hashlib.sha256(raw.encode('utf-8')).hexdigest()[:18].upper()}"
        return ActionOutcome(
            outcome_id=outcome_id,
            action_id=action.action_id,
            stream_id=action.stream_id,
            source_state_id=action.state_id,
            outcome_event_ids=event_ids,
            verdict=verdict,
            rationale=rationale,
            matched_success_observations=success,
            matched_failure_observations=failure,
            observed_at=observed_at,
            recorded_at=recorded_at,
            actor=actor,
            note=note,
            evaluation_mode=evaluation_mode,
            action_version_before=action.version,
            action_version_after=action.version + 1,
        )

    def _automatic_verdict(
        self,
        action: ActionItem,
        events: list[TemporalEvent],
        observations: set[str],
        success: list[str],
        failure: list[str],
        status_after: set[str],
    ) -> tuple[ActionOutcomeVerdict, str]:
        if success and failure:
            return (
                "partial",
                f"Success observations {success} and failure observations {failure} occurred together.",
            )
        if failure:
            return "failed", f"Failure observations matched: {failure}."
        if success:
            return "succeeded", f"Success observations matched: {success}."

        diagnostic = is_diagnostic_action(action.action_type, self.registry)
        if not diagnostic and status_after & {"recovered", "stable"}:
            return "succeeded", f"The linked event reports a recovered/stable status: {sorted(status_after)}."
        if not diagnostic and status_after & {"critical", "unstable", "further_degraded"}:
            return "failed", f"The linked event reports continued or increased degradation: {sorted(status_after)}."

        return (
            "inconclusive",
            "The linked facts do not yet satisfy a success or failure observation in the action contract.",
        )

    @staticmethod
    def apply_to_action(action: ActionItem, outcome: ActionOutcome) -> ActionItem:
        if action.status in FINAL_ACTION_STATUSES:
            raise ValueError(f"cannot record an outcome for final action status: {action.status}")
        updated = ActionItem.from_dict(action.to_dict())
        target_status = {
            "succeeded": "completed",
            "failed": "blocked",
            "partial": "in_progress",
            "inconclusive": "in_progress",
        }[outcome.verdict]
        changed_at = outcome.recorded_at or datetime.now(timezone.utc)
        updated.transition_history.append({
            "from": updated.status,
            "to": target_status,
            "actor": outcome.actor,
            "note": f"outcome:{outcome.outcome_id}:{outcome.verdict} {outcome.note}".strip(),
            "changed_at": changed_at.isoformat(),
        })
        updated.status = target_status
        updated.outcome_ids = list(dict.fromkeys([*updated.outcome_ids, outcome.outcome_id]))
        updated.last_outcome_verdict = outcome.verdict
        updated.last_outcome_at = outcome.observed_at
        updated.updated_at = changed_at
        updated.version += 1
        outcome.action_version_after = updated.version
        return updated


class TemporalWorkLoop:
    """Record an outcome event and advance the temporal runtime atomically."""

    def __init__(self, repository: SQLiteRepository, stream_id: str) -> None:
        self.repository = repository
        self.stream_id = normalize_stream_id(stream_id)
        self.registry = repository.domain_registry_for_stream(self.stream_id)
        self.ledger = EventLedger(repository=repository, stream_id=self.stream_id, registry=self.registry)
        self.evaluator = ActionOutcomeEvaluator(self.registry)

    def record_outcome(
        self,
        action_id: str,
        event: TemporalEvent | dict,
        *,
        expected_version: int,
        actor: str,
        note: str = "",
        declared_verdict: ActionOutcomeVerdict | None = None,
        analysis_time: str | datetime | None = None,
    ) -> WorkLoopResult:
        actor = str(actor or "").strip()
        if not actor:
            raise ValueError("actor must not be empty")

        prepared = self.ledger.prepare_event(event)
        if not any(
            relation.relation == "outcome_of_action" and relation.target == action_id
            for relation in prepared.relations_to_previous_events
        ):
            prepared.relations_to_previous_events.append(EventRelation("outcome_of_action", action_id))

        with self.repository.atomic():
            action = self.repository.get_action(action_id, stream_id=self.stream_id)
            if action is None:
                raise ValueError(f"action not found in stream {self.stream_id!r}: {action_id}")
            if action.version != int(expected_version):
                raise ValueError(
                    f"action version conflict: expected {expected_version}, current {action.version}"
                )
            if action.status in FINAL_ACTION_STATUSES:
                raise ValueError(f"cannot record an outcome for final action status: {action.status}")

            latest_state = self.repository.latest_state(stream_id=self.stream_id)
            if analysis_time is None:
                effective_time = prepared.capture_time
                if latest_state and latest_state.analysis_time > effective_time:
                    effective_time = latest_state.analysis_time
            else:
                effective_time = parse_dt(analysis_time, "analysis_time")
                if effective_time < prepared.capture_time:
                    raise ValueError("analysis_time must not be earlier than the outcome event capture_time")
                if latest_state and effective_time < latest_state.analysis_time:
                    raise ValueError(
                        "analysis_time precedes the latest runtime state; use controlled rebuild for late outcome evidence"
                    )

            self.repository._insert_event_no_commit(prepared)
            outcome = self.evaluator.evaluate(
                action,
                [prepared],
                actor=actor,
                note=note,
                declared_verdict=declared_verdict,
            )
            updated_action = self.evaluator.apply_to_action(action, outcome)
            self.repository._update_action_no_commit(updated_action, expected_version=expected_version)

            previous_state = self.repository.latest_state(
                effective_time.isoformat(),
                stream_id=self.stream_id,
            )
            manager = (
                hypothesis_manager_for_state(self.repository, previous_state)
                if previous_state
                else HypothesisManager(stream_id=self.stream_id, registry=self.registry)
            )
            run_id = previous_state.run_id if previous_state else None
            engine = StateUpdateEngine(self.ledger, hypothesis_manager=manager, run_id=run_id)
            engine.hypothesis_manager = manager
            state = engine.analyze_incremental(
                effective_time,
                [prepared.event_id],
                previous_state=previous_state,
            )
            state.action_outcome_ids = list(dict.fromkeys([*state.action_outcome_ids, outcome.outcome_id]))
            state.triggering_action_ids = list(dict.fromkeys([*state.triggering_action_ids, action.action_id]))
            state.warnings.append(f"action_outcome:{outcome.outcome_id}:{outcome.verdict}")

            hypotheses = list(engine.hypothesis_manager.hypotheses.values())
            rollbacks = list(engine.hypothesis_manager.rollbacks)
            proposed_actions = ActionEngine(self.registry).propose(state, hypotheses, rollbacks)
            outcome.resulting_state_id = state.state_id
            self.repository._insert_action_outcome_no_commit(outcome)
            self.repository._resolve_observation_plans_for_action_no_commit(
                action.action_id,
                stream_id=self.stream_id,
                outcome_id=outcome.outcome_id,
                resolved_at=outcome.recorded_at or datetime.now(timezone.utc),
                status="resolved",
                note=f"Resolved by action outcome {outcome.outcome_id} ({outcome.verdict}).",
            )
            if outcome.verdict in {"partial", "inconclusive"} and updated_action.observation_window_seconds:
                from .observation_controller import ObservationController
                next_plan = ObservationController.build_plan(
                    updated_action,
                    start_at=outcome.recorded_at or datetime.now(timezone.utc),
                )
                if next_plan is not None:
                    self.repository._insert_observation_plan_no_commit(next_plan)
            self.repository._save_engine_run_no_commit(
                state,
                hypotheses,
                rollbacks,
                proposed_actions,
            )

        return WorkLoopResult(
            action=updated_action,
            outcome=outcome,
            state=state,
            hypotheses=hypotheses,
            rollbacks=rollbacks,
            proposed_actions=proposed_actions,
        )
