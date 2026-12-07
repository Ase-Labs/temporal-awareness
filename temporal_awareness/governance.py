from __future__ import annotations

from dataclasses import dataclass, asdict
from datetime import datetime, timezone, timedelta
from typing import Any

from .version import VERSION
from .models import DEFAULT_STREAM_ID, normalize_stream_id, parse_dt
from .security import PIIRedactor
from .storage import SQLiteRepository


@dataclass
class RetentionPreview:
    cutoff: str
    older_than_days: int
    events_before_cutoff: int
    states_before_cutoff: int
    hypothesis_versions_before_cutoff: int
    rollbacks_before_cutoff: int
    action_outcomes_before_cutoff: int
    observation_plans_before_cutoff: int
    audit_entries_before_cutoff: int
    note: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class GovernanceManager:
    """Governance-prep helpers.

    This is not a production compliance layer. It gives pilots explicit export,
    retention-preview and deletion primitives so sensitive-data handling can be
    discussed and tested before broader deployment work.
    """

    def __init__(self, repository: SQLiteRepository, stream_id: str = DEFAULT_STREAM_ID) -> None:
        self.repository = repository
        self.stream_id = normalize_stream_id(stream_id)

    def export_bundle(self, *, redact: bool = True, include_audit: bool = True, audit_limit: int = 1000) -> dict[str, Any]:
        context = self.repository.stream_context(self.stream_id)
        payload: dict[str, Any] = {
            "version": VERSION,
            "workspace": context["workspace"].to_dict(),
            "incident": context["incident"].to_dict(),
            "stream": context["stream"].to_dict(),
            "stream_id": self.stream_id,
            "exported_at": datetime.now(timezone.utc).isoformat(),
            "redacted": bool(redact),
            "counts": self.repository.table_counts(stream_id=self.stream_id),
            "events": [event.to_dict() for event in self.repository.list_events(stream_id=self.stream_id)],
            "states": [state.to_dict() for state in self.repository.list_states(stream_id=self.stream_id)],
            "hypotheses": [hypothesis.to_dict() for hypothesis in self.repository.list_hypotheses(stream_id=self.stream_id)],
            "hypothesis_versions": [version.to_dict() for version in self.repository.list_hypothesis_versions(stream_id=self.stream_id)],
            "rollbacks": [rollback.to_dict() for rollback in self.repository.list_rollbacks(stream_id=self.stream_id)],
            "actions": [action.to_dict() for action in self.repository.list_actions(stream_id=self.stream_id)],
            "action_outcomes": [outcome.to_dict() for outcome in self.repository.list_action_outcomes(stream_id=self.stream_id)],
            "observation_plans": [plan.to_dict() for plan in self.repository.list_observation_plans(stream_id=self.stream_id)],
        }
        if include_audit:
            payload["audit_log"] = self.repository.audit_entries(limit=audit_limit, stream_id=self.stream_id)
        if redact:
            payload = PIIRedactor().redact_payload(payload)
        return payload

    def export_incident_bundle(
        self,
        incident_id: str,
        *,
        redact: bool = True,
        include_audit: bool = True,
        audit_limit: int = 1000,
    ) -> dict[str, Any]:
        from .incident_workspace import IncidentWorkspaceRuntime
        incident = self.repository.get_incident(incident_id)
        if incident is None:
            raise ValueError(f"incident not found: {incident_id}")
        workspace = self.repository.get_workspace(incident.workspace_id)
        streams = self.repository.list_incident_streams(incident_id=incident.incident_id)
        payload: dict[str, Any] = {
            "version": VERSION,
            "export_scope": "incident",
            "exported_at": datetime.now(timezone.utc).isoformat(),
            "redacted": bool(redact),
            "workspace": workspace.to_dict() if workspace else None,
            "incident": incident.to_dict(),
            "domain_binding": IncidentWorkspaceRuntime(self.repository).domain_binding_status(incident.incident_id),
            "runtime_snapshot": IncidentWorkspaceRuntime(self.repository).snapshot(incident.incident_id).to_dict(),
            "streams": [],
        }
        for stream in streams:
            manager = GovernanceManager(self.repository, stream_id=stream.stream_id)
            payload["streams"].append(manager.export_bundle(
                redact=False,
                include_audit=include_audit,
                audit_limit=audit_limit,
            ))
        if redact:
            payload = PIIRedactor().redact_payload(payload)
        return payload

    def retention_preview(self, *, older_than_days: int = 90, cutoff: str | datetime | None = None) -> RetentionPreview:
        if cutoff is None:
            cutoff_dt = datetime.now(timezone.utc) - timedelta(days=int(older_than_days))
        else:
            cutoff_dt = parse_dt(cutoff, "cutoff")
        counts = self.repository.count_before(cutoff_dt, stream_id=self.stream_id)
        return RetentionPreview(
            cutoff=cutoff_dt.isoformat(),
            older_than_days=int(older_than_days),
            events_before_cutoff=counts.get("events", 0),
            states_before_cutoff=counts.get("states", 0),
            hypothesis_versions_before_cutoff=counts.get("hypothesis_versions", 0),
            rollbacks_before_cutoff=counts.get("rollbacks", 0),
            action_outcomes_before_cutoff=counts.get("action_outcomes", 0),
            observation_plans_before_cutoff=counts.get("observation_plans", 0),
            audit_entries_before_cutoff=counts.get("audit_log", 0),
            note="Preview only. Deletion should be run only after legal/security approval and, for events, after downstream state rebuild planning.",
        )

    def delete_event_payload(self, event_id: str, *, reason: str = "privacy_deletion_request") -> dict[str, Any]:
        impact = self.derived_impact_for_event(event_id)
        deleted = self.repository.delete_event(event_id, reason=reason, stream_id=self.stream_id)
        return {
            "version": VERSION,
            "stream_id": self.stream_id,
            "event_id": event_id,
            "deleted": bool(deleted),
            "reason": reason,
            "derived_impact": impact,
            "rebuild_required": bool(deleted and impact.get("total_impacted", 0) > 0),
            "note": "Event payload deleted from the ledger. Derived states/hypotheses/rollbacks/actions/outcomes/observation plans are not silently rewritten; use this impact report to plan a controlled rebuild or mark reports incomplete.",
        }

    def derived_impact_for_event(self, event_id: str) -> dict[str, Any]:
        states = []
        for state in self.repository.list_states(stream_id=self.stream_id):
            refs = set(state.used_events + state.known_events + state.processed_event_ids)
            if event_id in refs:
                states.append(state.state_id)
        hypothesis_versions = []
        for version in self.repository.list_hypothesis_versions(stream_id=self.stream_id):
            payload = version.payload or {}
            refs = set(payload.get("supporting_events", []) + payload.get("contradicting_events", []))
            if event_id in refs:
                hypothesis_versions.append(version.version_id)
        rollbacks = []
        for rollback in self.repository.list_rollbacks(stream_id=self.stream_id):
            if rollback.trigger_event == event_id:
                rollbacks.append(rollback.rollback_id)
        actions = []
        for action in self.repository.list_actions(stream_id=self.stream_id):
            if event_id in set(action.evidence_event_ids):
                actions.append(action.action_id)
        action_outcomes = []
        for outcome in self.repository.list_action_outcomes(stream_id=self.stream_id):
            if event_id in set(outcome.outcome_event_ids):
                action_outcomes.append(outcome.outcome_id)
        impacted_action_ids = set(actions)
        impacted_outcome_ids = set(action_outcomes)
        observation_plans = [
            plan.plan_id
            for plan in self.repository.list_observation_plans(stream_id=self.stream_id)
            if plan.action_id in impacted_action_ids or (plan.outcome_id and plan.outcome_id in impacted_outcome_ids)
        ]
        total = (
            len(states)
            + len(hypothesis_versions)
            + len(rollbacks)
            + len(actions)
            + len(action_outcomes)
            + len(observation_plans)
        )
        return {
            "states": states,
            "hypothesis_versions": hypothesis_versions,
            "rollbacks": rollbacks,
            "actions": actions,
            "action_outcomes": action_outcomes,
            "observation_plans": observation_plans,
            "total_impacted": total,
            "policy": "mark_or_rebuild_before_external_reporting" if total else "no_derived_records_found",
        }

    def purge_audit_log(self, *, before: str | datetime) -> dict[str, Any]:
        cutoff_dt = parse_dt(before, "before")
        deleted = self.repository.purge_audit_entries_before(cutoff_dt)
        return {"version": VERSION, "deleted_audit_entries": deleted, "before": cutoff_dt.isoformat()}
