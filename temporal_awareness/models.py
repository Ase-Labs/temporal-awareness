from __future__ import annotations

from dataclasses import dataclass, field, asdict
from datetime import datetime
from typing import Any, Literal


Status = Literal["stable", "observed", "degraded", "further_degraded", "unstable", "critical", "recovered"]
HypothesisStatus = Literal["active", "strengthened", "weakened", "contradicted", "discarded", "archived", "suspended"]
ActionStatus = Literal["proposed", "acknowledged", "in_progress", "blocked", "completed", "dismissed", "superseded"]
ActionPriority = Literal["low", "medium", "high", "critical"]
ActionOutcomeVerdict = Literal["succeeded", "failed", "partial", "inconclusive"]
ObservationPlanStatus = Literal["scheduled", "due", "overdue", "resolved", "cancelled"]
WorkspaceStatus = Literal["active", "archived"]
IncidentStatus = Literal["open", "monitoring", "resolved", "closed", "archived"]
IncidentSeverity = Literal["low", "medium", "high", "critical"]
IncidentStreamStatus = Literal["active", "closed", "archived"]
DEFAULT_WORKSPACE_ID = "workspace-default"
DEFAULT_INCIDENT_ID = "incident-default"
DEFAULT_STREAM_ID = "default"


def _normalize_runtime_id(value: str | None, default: str, field_name: str) -> str:
    normalized = str(value or default).strip()
    if not normalized:
        raise ValueError(f"{field_name} must not be empty")
    if len(normalized) > 128:
        raise ValueError(f"{field_name} must be at most 128 characters")
    return normalized


def normalize_workspace_id(value: str | None) -> str:
    return _normalize_runtime_id(value, DEFAULT_WORKSPACE_ID, "workspace_id")


def normalize_incident_id(value: str | None) -> str:
    return _normalize_runtime_id(value, DEFAULT_INCIDENT_ID, "incident_id")


def normalize_stream_id(value: str | None) -> str:
    """Return a non-empty runtime stream identifier.

    v4.0 isolates incidents/timelines from each other.  ``default`` remains a
    backwards-compatible stream for v3.x fixtures and single-stream CLI use.
    """
    return _normalize_runtime_id(value, DEFAULT_STREAM_ID, "stream_id")


def ensure_timezone_aware(value: datetime, field_name: str = "datetime") -> datetime:
    """Require timezone-aware datetimes for temporal consistency.

    v2.5.1 hardening: Temporal Awareness depends on strict separation of
    event_time, capture_time and analysis_time. Naive datetimes are rejected
    instead of silently being interpreted in a local timezone.
    """
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware (include an offset such as +02:00 or Z)")
    return value


def parse_dt(value: str | datetime, field_name: str = "datetime") -> datetime:
    if isinstance(value, datetime):
        return ensure_timezone_aware(value, field_name)
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be an ISO-8601 datetime string")
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    return ensure_timezone_aware(datetime.fromisoformat(value), field_name)


def clamp(value: float, low: float = 0.0, high: float = 1.0) -> float:
    return max(low, min(high, value))


@dataclass
class DomainPackageBinding:
    """Immutable domain package copy bound to one incident.

    The payload is retained so a later global package reload cannot silently
    change how an already-open incident interprets evidence.
    """

    package_id: str
    version: str
    content_hash: str
    payload: dict[str, Any]

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "DomainPackageBinding":
        if not isinstance(data, dict):
            raise ValueError("domain package binding must be an object")
        payload = data.get("payload")
        if not isinstance(payload, dict):
            raise ValueError("domain package binding payload must be an object")
        return cls(
            package_id=str(data.get("package_id") or "").strip(),
            version=str(data.get("version") or "").strip(),
            content_hash=str(data.get("content_hash") or "").strip(),
            payload=dict(payload),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class Workspace:
    workspace_id: str
    name: str
    owner: str
    status: WorkspaceStatus = "active"
    description: str = ""
    created_at: datetime | None = None
    updated_at: datetime | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Workspace":
        payload = dict(data)
        payload["workspace_id"] = normalize_workspace_id(payload.get("workspace_id"))
        for field_name in ("created_at", "updated_at"):
            if payload.get(field_name) is not None:
                payload[field_name] = parse_dt(payload[field_name], field_name)
        return cls(**payload)

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["created_at"] = self.created_at.isoformat() if self.created_at else None
        data["updated_at"] = self.updated_at.isoformat() if self.updated_at else None
        return data


@dataclass
class Incident:
    incident_id: str
    workspace_id: str
    title: str
    owner: str
    status: IncidentStatus = "open"
    severity: IncidentSeverity = "medium"
    description: str = ""
    domain_binding_fingerprint: str = ""
    domain_bindings: list[DomainPackageBinding] = field(default_factory=list)
    created_at: datetime | None = None
    updated_at: datetime | None = None
    resolved_at: datetime | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Incident":
        payload = dict(data)
        payload["incident_id"] = normalize_incident_id(payload.get("incident_id"))
        payload["workspace_id"] = normalize_workspace_id(payload.get("workspace_id"))
        payload["domain_bindings"] = [
            item if isinstance(item, DomainPackageBinding) else DomainPackageBinding.from_dict(item)
            for item in payload.get("domain_bindings", [])
        ]
        for field_name in ("created_at", "updated_at", "resolved_at"):
            if payload.get(field_name) is not None:
                payload[field_name] = parse_dt(payload[field_name], field_name)
        return cls(**payload)

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["domain_bindings"] = [binding.to_dict() for binding in self.domain_bindings]
        for field_name in ("created_at", "updated_at", "resolved_at"):
            value = getattr(self, field_name)
            data[field_name] = value.isoformat() if value else None
        return data


@dataclass
class IncidentStream:
    stream_id: str
    workspace_id: str
    incident_id: str
    name: str
    owner: str
    kind: str = "primary"
    status: IncidentStreamStatus = "active"
    source_provenance: list[dict[str, Any]] = field(default_factory=list)
    created_at: datetime | None = None
    updated_at: datetime | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "IncidentStream":
        payload = dict(data)
        payload["stream_id"] = normalize_stream_id(payload.get("stream_id"))
        payload["workspace_id"] = normalize_workspace_id(payload.get("workspace_id"))
        payload["incident_id"] = normalize_incident_id(payload.get("incident_id"))
        for field_name in ("created_at", "updated_at"):
            if payload.get(field_name) is not None:
                payload[field_name] = parse_dt(payload[field_name], field_name)
        return cls(**payload)

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["created_at"] = self.created_at.isoformat() if self.created_at else None
        data["updated_at"] = self.updated_at.isoformat() if self.updated_at else None
        return data


@dataclass
class Source:
    type: str
    name: str
    reliability: str = "medium"

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Source":
        if not isinstance(data, dict):
            raise ValueError("source must be an object")
        if not data.get("type") or not data.get("name"):
            raise ValueError("source.type and source.name are required")
        return cls(
            type=str(data["type"]),
            name=str(data["name"]),
            reliability=str(data.get("reliability", "medium")),
        )


@dataclass
class EventRelation:
    relation: str
    target: str

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "EventRelation":
        if not isinstance(data, dict):
            raise ValueError("event relation must be an object")
        if not data.get("relation") or not data.get("target"):
            raise ValueError("relation and target are required")
        return cls(relation=str(data["relation"]), target=str(data["target"]))


@dataclass
class EvidenceComponents:
    source_reliability: float
    extraction_confidence: float
    signal_strength: float
    temporal_validity: float
    corroboration_factor: float
    raw_evidence_strength: float

    def final(self) -> float:
        return clamp(
            self.source_reliability
            * self.extraction_confidence
            * self.signal_strength
            * self.temporal_validity
            * self.corroboration_factor
        )

    def to_dict(self) -> dict[str, float]:
        return asdict(self)


@dataclass
class TemporalEvent:
    event_id: str
    content: str
    event_time: datetime
    capture_time: datetime
    source: Source
    evidence_strength: float
    uncertainty: float
    stream_id: str = DEFAULT_STREAM_ID
    schema_version: str = "1.1"
    duration: str | None = None
    numeric_values: dict[str, float] = field(default_factory=dict)
    categorical_states: dict[str, str] = field(default_factory=dict)
    contradiction_status: str = "none"
    entities: list[str] = field(default_factory=list)
    previous_state_ref: str | None = None
    new_state_candidate: str | None = None
    causal_hypothesis: str | None = None
    validity_scope: str | None = None
    relations_to_previous_events: list[EventRelation] = field(default_factory=list)
    corrects_event_id: str | None = None
    # v2.1: extracted/canonical observation used by deterministic contradiction templates.
    observation_type: str | None = None
    # v2.4.3: one event can carry multiple canonical observations, e.g.
    # ["error_rate_increase", "traffic_constant"]. observation_type remains
    # the primary/backward-compatible observation.
    observation_types: list[str] = field(default_factory=list)
    extraction_confidence: float | None = None
    evidence_components: dict[str, float] = field(default_factory=dict)
    raw_evidence_strength: float | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "TemporalEvent":
        required = [
            "event_id",
            "content",
            "event_time",
            "capture_time",
            "source",
            "evidence_strength",
            "uncertainty",
            "relations_to_previous_events",
        ]
        missing = [key for key in required if key not in data]
        if missing:
            raise ValueError(f"missing required event fields: {missing}")

        evidence = float(data["evidence_strength"])
        uncertainty = float(data["uncertainty"])
        if not 0.0 <= evidence <= 1.0:
            raise ValueError("evidence_strength must be between 0.0 and 1.0")
        if not 0.0 <= uncertainty <= 1.0:
            raise ValueError("uncertainty must be between 0.0 and 1.0")

        extraction_confidence = data.get("extraction_confidence")
        if extraction_confidence is not None:
            extraction_confidence = float(extraction_confidence)
            if not 0.0 <= extraction_confidence <= 1.0:
                raise ValueError("extraction_confidence must be between 0.0 and 1.0")

        contradiction_status = str(data.get("contradiction_status", "none"))
        if contradiction_status not in {"none", "weak", "strong", "unresolved"}:
            raise ValueError("contradiction_status must be none, weak, strong, or unresolved")

        relations = [EventRelation.from_dict(r) for r in data.get("relations_to_previous_events", [])]
        return cls(
            stream_id=normalize_stream_id(data.get("stream_id")),
            schema_version=str(data.get("schema_version", "1.1")),
            event_id=str(data["event_id"]),
            content=str(data["content"]),
            event_time=parse_dt(data["event_time"], "event_time"),
            capture_time=parse_dt(data["capture_time"], "capture_time"),
            duration=data.get("duration"),
            source=Source.from_dict(data["source"]),
            numeric_values={k: float(v) for k, v in data.get("numeric_values", {}).items()},
            categorical_states={k: str(v) for k, v in data.get("categorical_states", {}).items()},
            uncertainty=uncertainty,
            evidence_strength=evidence,
            raw_evidence_strength=float(data.get("raw_evidence_strength", evidence)),
            contradiction_status=contradiction_status,
            entities=[str(x) for x in data.get("entities", [])],
            previous_state_ref=data.get("previous_state_ref"),
            new_state_candidate=data.get("new_state_candidate"),
            causal_hypothesis=data.get("causal_hypothesis"),
            validity_scope=data.get("validity_scope"),
            relations_to_previous_events=relations,
            corrects_event_id=data.get("corrects_event_id"),
            observation_type=data.get("observation_type"),
            observation_types=[str(x) for x in data.get("observation_types", [])],
            extraction_confidence=extraction_confidence,
            evidence_components={k: float(v) for k, v in data.get("evidence_components", {}).items()},
        )

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["event_time"] = self.event_time.isoformat()
        data["capture_time"] = self.capture_time.isoformat()
        data["source"] = asdict(self.source)
        data["relations_to_previous_events"] = [asdict(r) for r in self.relations_to_previous_events]
        return data

    def system_status_before(self) -> str | None:
        return self.categorical_states.get("system_status_before")

    def system_status_after(self) -> str | None:
        return self.categorical_states.get("system_status_after")

    def all_observation_types(self) -> list[str]:
        """Return primary + secondary observations with stable de-duplication."""
        observations: list[str] = []
        if self.observation_type:
            observations.append(self.observation_type)
        observations.extend(self.observation_types or [])
        return list(dict.fromkeys([str(o) for o in observations if o]))


@dataclass
class Hypothesis:
    hypothesis_id: str
    label: str
    description: str
    status: HypothesisStatus = "active"
    confidence: float = 0.50
    created_at_state: str | None = None
    last_updated_state: str | None = None
    supporting_events: list[str] = field(default_factory=list)
    contradicting_events: list[str] = field(default_factory=list)
    rollback_triggered: bool = False
    rollback_reason: str | None = None
    expected_observations: list[str] = field(default_factory=list)
    contradicting_observations: list[str] = field(default_factory=list)
    # v2.2: cumulative pressure makes rollback less dependent on one perfect event.
    support_pressure: float = 0.0
    contradiction_pressure: float = 0.0
    last_contradiction_reason: str | None = None
    rollback_decision: str | None = None
    stream_id: str = DEFAULT_STREAM_ID

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class HypothesisVersion:
    """Append-only snapshot of a hypothesis at a specific temporal state.

    v2.10.0: current hypotheses remain available for fast lookup in the
    hypotheses table, while this record preserves the audit trail of what a
    hypothesis looked like at each persisted state.
    """

    version_id: str
    hypothesis_id: str
    state_id: str
    label: str
    status: HypothesisStatus
    confidence: float
    valid_from: datetime
    payload: dict[str, Any]
    stream_id: str = DEFAULT_STREAM_ID

    @classmethod
    def from_hypothesis(cls, hypothesis: Hypothesis, state: "TemporalState") -> "HypothesisVersion":
        return cls(
            version_id=f"HV-{state.state_id}-{hypothesis.hypothesis_id}",
            hypothesis_id=hypothesis.hypothesis_id,
            state_id=state.state_id,
            label=hypothesis.label,
            status=hypothesis.status,
            confidence=hypothesis.confidence,
            valid_from=state.analysis_time,
            payload=hypothesis.to_dict(),
            stream_id=normalize_stream_id(state.stream_id),
        )

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "HypothesisVersion":
        payload = dict(data)
        payload["valid_from"] = parse_dt(payload["valid_from"], "valid_from")
        return cls(**payload)

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["valid_from"] = self.valid_from.isoformat()
        return data


@dataclass
class RollbackRecord:
    rollback_id: str
    discarded_hypothesis: str
    replacement_hypothesis: str | None
    trigger_event: str
    rollback_time: datetime
    reason: str
    affected_states: list[str]
    historical_record_preserved: bool = True
    # v2.7.0: human-readable labels make rollback metrics and incident reports
    # robust without parsing free-text reasons.
    discarded_hypothesis_label: str | None = None
    replacement_hypothesis_label: str | None = None
    stream_id: str = DEFAULT_STREAM_ID

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "RollbackRecord":
        return cls(
            rollback_id=str(data["rollback_id"]),
            discarded_hypothesis=str(data["discarded_hypothesis"]),
            replacement_hypothesis=data.get("replacement_hypothesis"),
            trigger_event=str(data["trigger_event"]),
            rollback_time=parse_dt(data["rollback_time"], "rollback_time"),
            reason=str(data.get("reason", "")),
            affected_states=[str(x) for x in data.get("affected_states", [])],
            historical_record_preserved=bool(data.get("historical_record_preserved", True)),
            discarded_hypothesis_label=data.get("discarded_hypothesis_label"),
            replacement_hypothesis_label=data.get("replacement_hypothesis_label"),
            stream_id=normalize_stream_id(data.get("stream_id")),
        )

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["rollback_time"] = self.rollback_time.isoformat()
        return data


@dataclass
class ActionItem:
    """An auditable operational action derived from one temporal state."""

    action_id: str
    stream_id: str
    state_id: str
    action_type: str
    title: str
    rationale: str
    priority: ActionPriority
    status: ActionStatus = "proposed"
    hypothesis_label: str | None = None
    evidence_event_ids: list[str] = field(default_factory=list)
    intended_effect: str = ""
    success_observations: list[str] = field(default_factory=list)
    failure_observations: list[str] = field(default_factory=list)
    observation_window_seconds: int | None = None
    outcome_ids: list[str] = field(default_factory=list)
    last_outcome_verdict: ActionOutcomeVerdict | None = None
    last_outcome_at: datetime | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None
    version: int = 1
    transition_history: list[dict[str, Any]] = field(default_factory=list)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ActionItem":
        payload = dict(data)
        payload["stream_id"] = normalize_stream_id(payload.get("stream_id"))
        if payload.get("created_at") is not None:
            payload["created_at"] = parse_dt(payload["created_at"], "created_at")
        if payload.get("updated_at") is not None:
            payload["updated_at"] = parse_dt(payload["updated_at"], "updated_at")
        if payload.get("last_outcome_at") is not None:
            payload["last_outcome_at"] = parse_dt(payload["last_outcome_at"], "last_outcome_at")
        payload["version"] = int(payload.get("version", 1))
        if payload.get("observation_window_seconds") is not None:
            payload["observation_window_seconds"] = int(payload["observation_window_seconds"])
        return cls(**payload)

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["created_at"] = self.created_at.isoformat() if self.created_at else None
        data["updated_at"] = self.updated_at.isoformat() if self.updated_at else None
        data["last_outcome_at"] = self.last_outcome_at.isoformat() if self.last_outcome_at else None
        return data


@dataclass
class ActionOutcome:
    """Immutable result record that closes one action feedback iteration."""

    outcome_id: str
    action_id: str
    stream_id: str
    source_state_id: str
    outcome_event_ids: list[str]
    verdict: ActionOutcomeVerdict
    rationale: str
    matched_success_observations: list[str] = field(default_factory=list)
    matched_failure_observations: list[str] = field(default_factory=list)
    observed_at: datetime | None = None
    recorded_at: datetime | None = None
    actor: str = "system"
    note: str = ""
    evaluation_mode: str = "automatic"
    action_version_before: int = 1
    action_version_after: int = 1
    resulting_state_id: str | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ActionOutcome":
        payload = dict(data)
        payload["stream_id"] = normalize_stream_id(payload.get("stream_id"))
        if payload.get("observed_at") is not None:
            payload["observed_at"] = parse_dt(payload["observed_at"], "observed_at")
        if payload.get("recorded_at") is not None:
            payload["recorded_at"] = parse_dt(payload["recorded_at"], "recorded_at")
        payload["action_version_before"] = int(payload.get("action_version_before", 1))
        payload["action_version_after"] = int(payload.get("action_version_after", 1))
        return cls(**payload)

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["observed_at"] = self.observed_at.isoformat() if self.observed_at else None
        data["recorded_at"] = self.recorded_at.isoformat() if self.recorded_at else None
        return data


@dataclass
class ObservationPlan:
    """Persistent timer window for collecting an action's real-world outcome."""

    plan_id: str
    action_id: str
    stream_id: str
    source_state_id: str
    action_version: int
    status: ObservationPlanStatus
    window_started_at: datetime
    due_at: datetime
    overdue_at: datetime
    intended_effect: str = ""
    success_observations: list[str] = field(default_factory=list)
    failure_observations: list[str] = field(default_factory=list)
    created_at: datetime | None = None
    updated_at: datetime | None = None
    last_checked_at: datetime | None = None
    check_count: int = 0
    outcome_id: str | None = None
    resolved_at: datetime | None = None
    followup_action_id: str | None = None
    note: str = ""

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ObservationPlan":
        payload = dict(data)
        payload["stream_id"] = normalize_stream_id(payload.get("stream_id"))
        for field_name in [
            "window_started_at", "due_at", "overdue_at", "created_at",
            "updated_at", "last_checked_at", "resolved_at",
        ]:
            if payload.get(field_name) is not None:
                payload[field_name] = parse_dt(payload[field_name], field_name)
        payload["action_version"] = int(payload.get("action_version", 1))
        payload["check_count"] = int(payload.get("check_count", 0))
        return cls(**payload)

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        for field_name in [
            "window_started_at", "due_at", "overdue_at", "created_at",
            "updated_at", "last_checked_at", "resolved_at",
        ]:
            value = getattr(self, field_name)
            data[field_name] = value.isoformat() if value else None
        return data


@dataclass
class TemporalState:
    state_id: str
    valid_from: datetime
    analysis_time: datetime
    stream_id: str = DEFAULT_STREAM_ID
    system_status: str = "stable"
    current_assumptions: list[str] = field(default_factory=list)
    active_hypotheses: list[str] = field(default_factory=list)
    # v2.7.0: expose hypothesis status groups separately so contradicted or
    # suspended paths are not communicated as currently active root causes.
    strengthened_hypotheses: list[str] = field(default_factory=list)
    weakened_hypotheses: list[str] = field(default_factory=list)
    contradicted_hypotheses: list[str] = field(default_factory=list)
    suspended_hypotheses: list[str] = field(default_factory=list)
    discarded_hypotheses: list[str] = field(default_factory=list)
    # v2.8.0: parallel human-readable labels make pilot metrics/reports robust
    # without resolving IDs externally. ID fields remain the source of identity.
    active_hypothesis_labels: list[str] = field(default_factory=list)
    strengthened_hypothesis_labels: list[str] = field(default_factory=list)
    weakened_hypothesis_labels: list[str] = field(default_factory=list)
    contradicted_hypothesis_labels: list[str] = field(default_factory=list)
    suspended_hypothesis_labels: list[str] = field(default_factory=list)
    discarded_hypothesis_labels: list[str] = field(default_factory=list)
    stable_patterns: list[dict[str, Any]] = field(default_factory=list)
    detected_trends: list[dict[str, Any]] = field(default_factory=list)
    detected_breaks: list[dict[str, Any]] = field(default_factory=list)
    open_uncertainties: list[str] = field(default_factory=list)
    active_risks: list[dict[str, Any]] = field(default_factory=list)
    discarded_paths: list[str] = field(default_factory=list)
    likely_next_states: list[dict[str, Any]] = field(default_factory=list)
    used_events: list[str] = field(default_factory=list)
    excluded_future_events: list[str] = field(default_factory=list)
    superseded_events: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    change_classification: str = "no_change"
    # v2.1 rebuild/run metadata.
    run_id: str = "RUN-001"
    # v2.5.1: global state identity and chain metadata.
    parent_state_id: str | None = None
    sequence_number: int = 1
    superseded: bool = False
    superseded_by: str | None = None
    supersedes: list[str] = field(default_factory=list)
    rebuild_reason: str | None = None
    known_events: list[str] = field(default_factory=list)
    # v2.4.1: event applications are idempotent inside one state run.
    processed_event_ids: list[str] = field(default_factory=list)
    # v4.4.1: action feedback iterations that contributed to this state chain.
    action_outcome_ids: list[str] = field(default_factory=list)
    triggering_action_ids: list[str] = field(default_factory=list)
    # v4.4.1: stable fingerprint for persisted checkpoint idempotency.
    analysis_fingerprint: str | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "TemporalState":
        payload = dict(data)
        payload["stream_id"] = normalize_stream_id(payload.get("stream_id"))
        payload["valid_from"] = parse_dt(payload["valid_from"], "valid_from")
        payload["analysis_time"] = parse_dt(payload["analysis_time"], "analysis_time")
        return cls(**payload)

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["valid_from"] = self.valid_from.isoformat()
        data["analysis_time"] = self.analysis_time.isoformat()
        return data


@dataclass
class Scenario:
    scenario_id: str
    label: str
    description: str
    probability_band: str
    assumptions: list[str]
    turning_points: list[dict[str, Any]] = field(default_factory=list)
    evidence: list[str] = field(default_factory=list)
    countermeasures: list[str] = field(default_factory=list)
    required_active_hypotheses: list[str] = field(default_factory=list)
    abort_conditions: list[dict[str, Any]] = field(default_factory=list)
    status: str = "candidate"
    plausibility_score: float = 0.0
    warnings: list[str] = field(default_factory=list)
    stream_id: str = DEFAULT_STREAM_ID

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class RebuildResult:
    rebuild_run_id: str
    reason: str
    trigger_event_id: str
    superseded_state_ids: list[str]
    rebuilt_states: list[TemporalState]
    hypotheses_by_state: dict[str, list[Hypothesis]] = field(default_factory=dict)
    rollbacks_by_state: dict[str, list[RollbackRecord]] = field(default_factory=dict)
    actions_by_state: dict[str, list[ActionItem]] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "rebuild_run_id": self.rebuild_run_id,
            "reason": self.reason,
            "trigger_event_id": self.trigger_event_id,
            "superseded_state_ids": self.superseded_state_ids,
            "rebuilt_states": [s.to_dict() for s in self.rebuilt_states],
            "hypotheses_by_state": {
                state_id: [hypothesis.to_dict() for hypothesis in hypotheses]
                for state_id, hypotheses in self.hypotheses_by_state.items()
            },
            "rollbacks_by_state": {
                state_id: [rollback.to_dict() for rollback in rollbacks]
                for state_id, rollbacks in self.rollbacks_by_state.items()
            },
            "actions_by_state": {
                state_id: [action.to_dict() for action in actions]
                for state_id, actions in self.actions_by_state.items()
            },
        }
