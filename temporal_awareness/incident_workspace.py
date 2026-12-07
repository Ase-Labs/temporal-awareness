"""Persistent workspace/incident hierarchy for the Temporal Awareness runtime.

v4.4 keeps temporal records stream-scoped while adding an explicit operational
container around them. A workspace owns incidents, an incident owns one or more
streams, and each incident retains the exact domain package payloads that were
active when it was created.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterable
from uuid import uuid4

from .domain_registry import DomainRegistry, get_domain_registry
from .models import (
    Incident,
    IncidentStream,
    Workspace,
    normalize_incident_id,
    normalize_stream_id,
    normalize_workspace_id,
)
from .storage import SQLiteRepository


def _generated_id(prefix: str, label: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", str(label).strip().lower()).strip("-")[:40]
    suffix = uuid4().hex[:10]
    return f"{prefix}-{slug or 'item'}-{suffix}"


@dataclass
class IncidentRuntimeSnapshot:
    workspace: Workspace
    incident: Incident
    streams: list[dict[str, Any]]
    aggregate: dict[str, Any]
    domain_binding: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "workspace": self.workspace.to_dict(),
            "incident": self.incident.to_dict(),
            "streams": self.streams,
            "aggregate": self.aggregate,
            "domain_binding": self.domain_binding,
        }


class IncidentWorkspaceRuntime:
    def __init__(self, repository: SQLiteRepository) -> None:
        self.repository = repository

    def create_workspace(
        self,
        *,
        name: str,
        owner: str,
        workspace_id: str | None = None,
        description: str = "",
        metadata: dict[str, Any] | None = None,
    ) -> Workspace:
        name = str(name or "").strip()
        owner = str(owner or "").strip()
        if not name:
            raise ValueError("workspace name must not be empty")
        if not owner:
            raise ValueError("workspace owner must not be empty")
        now = datetime.now(timezone.utc)
        workspace = Workspace(
            workspace_id=normalize_workspace_id(workspace_id or _generated_id("ws", name)),
            name=name,
            owner=owner,
            description=str(description or "").strip(),
            created_at=now,
            updated_at=now,
            metadata=dict(metadata or {}),
        )
        return self.repository.save_workspace(workspace)

    def update_workspace(
        self,
        workspace_id: str,
        *,
        name: str | None = None,
        owner: str | None = None,
        status: str | None = None,
        description: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> Workspace:
        workspace = self.repository.get_workspace(workspace_id)
        if workspace is None:
            raise ValueError(f"workspace not found: {workspace_id}")
        if name is not None:
            name = str(name).strip()
            if not name:
                raise ValueError("workspace name must not be empty")
            workspace.name = name
        if owner is not None:
            owner = str(owner).strip()
            if not owner:
                raise ValueError("workspace owner must not be empty")
            workspace.owner = owner
        if status is not None:
            if status not in {"active", "archived"}:
                raise ValueError("workspace status must be active or archived")
            workspace.status = status
        if description is not None:
            workspace.description = str(description)
        if metadata is not None:
            workspace.metadata = dict(metadata)
        workspace.updated_at = datetime.now(timezone.utc)
        return self.repository.update_workspace(workspace)

    def create_incident(
        self,
        *,
        workspace_id: str,
        title: str,
        owner: str,
        incident_id: str | None = None,
        description: str = "",
        severity: str = "medium",
        package_ids: Iterable[str] | None = None,
        metadata: dict[str, Any] | None = None,
        registry: DomainRegistry | None = None,
    ) -> Incident:
        workspace_id = normalize_workspace_id(workspace_id)
        if self.repository.get_workspace(workspace_id) is None:
            raise ValueError(f"workspace not found: {workspace_id}")
        title = str(title or "").strip()
        owner = str(owner or "").strip()
        if not title:
            raise ValueError("incident title must not be empty")
        if not owner:
            raise ValueError("incident owner must not be empty")
        if severity not in {"low", "medium", "high", "critical"}:
            raise ValueError("incident severity must be low, medium, high, or critical")
        registry = registry or get_domain_registry()
        bindings = registry.snapshot(package_ids)
        if not bindings:
            raise ValueError("incident must bind at least one domain package")
        fingerprint = self.repository._domain_binding_fingerprint(bindings)
        now = datetime.now(timezone.utc)
        incident = Incident(
            incident_id=normalize_incident_id(incident_id or _generated_id("inc", title)),
            workspace_id=workspace_id,
            title=title,
            owner=owner,
            severity=severity,
            description=str(description or "").strip(),
            domain_binding_fingerprint=fingerprint,
            domain_bindings=bindings,
            created_at=now,
            updated_at=now,
            metadata=dict(metadata or {}),
        )
        return self.repository.save_incident(incident)

    def create_stream(
        self,
        *,
        incident_id: str,
        name: str,
        owner: str,
        stream_id: str | None = None,
        kind: str = "primary",
        source_provenance: list[dict[str, Any]] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> IncidentStream:
        incident_id = normalize_incident_id(incident_id)
        incident = self.repository.get_incident(incident_id)
        if incident is None:
            raise ValueError(f"incident not found: {incident_id}")
        name = str(name or "").strip()
        owner = str(owner or "").strip()
        if not name:
            raise ValueError("stream name must not be empty")
        if not owner:
            raise ValueError("stream owner must not be empty")
        kind = str(kind or "primary").strip().lower().replace(" ", "_")
        if not kind:
            raise ValueError("stream kind must not be empty")
        provenance = list(source_provenance or [])
        for item in provenance:
            if not isinstance(item, dict) or not item.get("type") or not item.get("name"):
                raise ValueError("each source_provenance item needs type and name")
        now = datetime.now(timezone.utc)
        stream = IncidentStream(
            stream_id=normalize_stream_id(stream_id or _generated_id("stream", name)),
            workspace_id=incident.workspace_id,
            incident_id=incident.incident_id,
            name=name,
            owner=owner,
            kind=kind,
            source_provenance=provenance,
            created_at=now,
            updated_at=now,
            metadata=dict(metadata or {}),
        )
        return self.repository.save_incident_stream(stream)

    def update_incident(
        self,
        incident_id: str,
        *,
        owner: str | None = None,
        status: str | None = None,
        severity: str | None = None,
        description: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> Incident:
        incident = self.repository.get_incident(incident_id)
        if incident is None:
            raise ValueError(f"incident not found: {incident_id}")
        if owner is not None:
            owner = str(owner).strip()
            if not owner:
                raise ValueError("incident owner must not be empty")
            incident.owner = owner
        if status is not None:
            if status not in {"open", "monitoring", "resolved", "closed", "archived"}:
                raise ValueError("invalid incident status")
            incident.status = status
            incident.resolved_at = datetime.now(timezone.utc) if status in {"resolved", "closed"} else None
        if severity is not None:
            if severity not in {"low", "medium", "high", "critical"}:
                raise ValueError("invalid incident severity")
            incident.severity = severity
        if description is not None:
            incident.description = str(description)
        if metadata is not None:
            incident.metadata = dict(metadata)
        incident.updated_at = datetime.now(timezone.utc)
        return self.repository.update_incident(incident)

    def update_stream(
        self,
        stream_id: str,
        *,
        owner: str | None = None,
        status: str | None = None,
        name: str | None = None,
        source_provenance: list[dict[str, Any]] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> IncidentStream:
        stream = self.repository.get_incident_stream(stream_id)
        if stream is None:
            raise ValueError(f"stream not found: {stream_id}")
        if owner is not None:
            owner = str(owner).strip()
            if not owner:
                raise ValueError("stream owner must not be empty")
            stream.owner = owner
        if status is not None:
            if status not in {"active", "closed", "archived"}:
                raise ValueError("invalid stream status")
            stream.status = status
        if name is not None:
            name = str(name).strip()
            if not name:
                raise ValueError("stream name must not be empty")
            stream.name = name
        if source_provenance is not None:
            for item in source_provenance:
                if not isinstance(item, dict) or not item.get("type") or not item.get("name"):
                    raise ValueError("each source_provenance item needs type and name")
            stream.source_provenance = list(source_provenance)
        if metadata is not None:
            stream.metadata = dict(metadata)
        stream.updated_at = datetime.now(timezone.utc)
        return self.repository.update_incident_stream(stream)

    def domain_binding_status(self, incident_id: str) -> dict[str, Any]:
        incident = self.repository.get_incident(incident_id)
        if incident is None:
            raise ValueError(f"incident not found: {incident_id}")
        current = get_domain_registry()
        current_by_id = {package.package_id: package for package in current.packages}
        packages: list[dict[str, Any]] = []
        drift = False
        for binding in incident.domain_bindings:
            active = current_by_id.get(binding.package_id)
            status = "matches"
            if active is None:
                status = "not_loaded_globally"
                drift = True
            elif active.version != binding.version or active.content_hash != binding.content_hash:
                status = "global_version_differs"
                drift = True
            packages.append({
                "package_id": binding.package_id,
                "pinned_version": binding.version,
                "pinned_hash": binding.content_hash,
                "global_version": active.version if active else None,
                "global_hash": active.content_hash if active else None,
                "status": status,
            })
        return {
            "incident_id": incident.incident_id,
            "binding_mode": "pinned_payload",
            "fingerprint": incident.domain_binding_fingerprint,
            "drift_detected": drift,
            "package_count": len(packages),
            "packages": packages,
        }

    def snapshot(self, incident_id: str) -> IncidentRuntimeSnapshot:
        incident = self.repository.get_incident(incident_id)
        if incident is None:
            raise ValueError(f"incident not found: {incident_id}")
        workspace = self.repository.get_workspace(incident.workspace_id)
        if workspace is None:
            raise ValueError(f"workspace not found for incident: {incident.workspace_id}")
        streams = self.repository.list_incident_streams(incident_id=incident.incident_id)
        stream_rows: list[dict[str, Any]] = []
        aggregate = {
            "stream_count": len(streams),
            "event_count": 0,
            "state_count": 0,
            "open_action_count": 0,
            "overdue_observation_count": 0,
            "latest_analysis_time": None,
            "critical_streams": [],
        }
        latest_times: list[datetime] = []
        for stream in streams:
            latest_state = self.repository.latest_state(stream_id=stream.stream_id)
            actions = self.repository.list_actions(stream_id=stream.stream_id)
            plans = self.repository.list_observation_plans(stream_id=stream.stream_id)
            events = self.repository.list_events(stream_id=stream.stream_id)
            states = self.repository.list_states(stream_id=stream.stream_id)
            open_actions = [item for item in actions if item.status not in {"completed", "dismissed", "superseded"}]
            overdue = [item for item in plans if item.status == "overdue"]
            if latest_state is not None:
                latest_times.append(latest_state.analysis_time)
                if latest_state.system_status in {"critical", "unstable"}:
                    aggregate["critical_streams"].append(stream.stream_id)
            aggregate["event_count"] += len(events)
            aggregate["state_count"] += len(states)
            aggregate["open_action_count"] += len(open_actions)
            aggregate["overdue_observation_count"] += len(overdue)
            stream_rows.append({
                **stream.to_dict(),
                "event_count": len(events),
                "state_count": len(states),
                "open_action_count": len(open_actions),
                "overdue_observation_count": len(overdue),
                "latest_state": latest_state.to_dict() if latest_state else None,
            })
        if latest_times:
            aggregate["latest_analysis_time"] = max(latest_times).isoformat()
        return IncidentRuntimeSnapshot(
            workspace=workspace,
            incident=incident,
            streams=stream_rows,
            aggregate=aggregate,
            domain_binding=self.domain_binding_status(incident.incident_id),
        )

    def incident_timeline(self, incident_id: str, *, all_states: bool = False) -> dict[str, Any]:
        incident = self.repository.get_incident(incident_id)
        if incident is None:
            raise ValueError(f"incident not found: {incident_id}")
        streams = self.repository.list_incident_streams(incident_id=incident.incident_id)
        lanes: list[dict[str, Any]] = []
        merged: list[dict[str, Any]] = []
        for stream in streams:
            states = self.repository.list_states(stream_id=stream.stream_id) if all_states else self.repository.list_latest_states_per_analysis_time(stream_id=stream.stream_id)
            events = self.repository.list_events(stream_id=stream.stream_id)
            lane = {
                "stream": stream.to_dict(),
                "events": [item.to_dict() for item in events],
                "states": [item.to_dict() for item in states],
                "actions": [item.to_dict() for item in self.repository.list_actions(stream_id=stream.stream_id)],
                "action_outcomes": [item.to_dict() for item in self.repository.list_action_outcomes(stream_id=stream.stream_id)],
                "observation_plans": [item.to_dict() for item in self.repository.list_observation_plans(stream_id=stream.stream_id)],
            }
            lanes.append(lane)
            merged.extend({"kind": "event", "time": item.capture_time.isoformat(), "stream_id": stream.stream_id, "id": item.event_id} for item in events)
            merged.extend({"kind": "state", "time": item.analysis_time.isoformat(), "stream_id": stream.stream_id, "id": item.state_id} for item in states)
        merged.sort(key=lambda item: (item["time"], item["stream_id"], item["kind"], item["id"]))
        return {
            "workspace_id": incident.workspace_id,
            "incident_id": incident.incident_id,
            "state_view": "all" if all_states else "latest_per_analysis_time",
            "lanes": lanes,
            "merged_index": merged,
        }
