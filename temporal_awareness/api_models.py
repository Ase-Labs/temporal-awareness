from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from .models import DEFAULT_STREAM_ID, normalize_stream_id, parse_dt


class StrictBaseModel(BaseModel):
    """API model base with explicit fields and JSON-safe dumping."""

    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class SourceModel(StrictBaseModel):
    type: str = Field(min_length=1)
    name: str = Field(min_length=1)
    reliability: str = "medium"


class EventRelationModel(StrictBaseModel):
    relation: str = Field(min_length=1)
    target: str = Field(min_length=1)


class EventRequest(StrictBaseModel):
    schema_version: str = "1.1"
    stream_id: str = DEFAULT_STREAM_ID
    event_id: str = Field(min_length=1)
    content: str = Field(min_length=1)
    event_time: datetime
    capture_time: datetime
    duration: str | None = None
    source: SourceModel
    numeric_values: dict[str, float] = Field(default_factory=dict)
    categorical_states: dict[str, str] = Field(default_factory=dict)
    uncertainty: float = Field(ge=0.0, le=1.0)
    evidence_strength: float = Field(ge=0.0, le=1.0)
    contradiction_status: str = "none"
    entities: list[str] = Field(default_factory=list)
    previous_state_ref: str | None = None
    new_state_candidate: str | None = None
    causal_hypothesis: str | None = None
    validity_scope: str | None = None
    relations_to_previous_events: list[EventRelationModel] = Field(default_factory=list)
    corrects_event_id: str | None = None
    observation_type: str | None = None
    observation_types: list[str] = Field(default_factory=list)
    extraction_confidence: float | None = Field(default=None, ge=0.0, le=1.0)
    raw_evidence_strength: float | None = Field(default=None, ge=0.0, le=1.0)

    @field_validator("event_time", "capture_time")
    @classmethod
    def timezone_required(cls, value: datetime) -> datetime:
        return parse_dt(value)

    @field_validator("contradiction_status")
    @classmethod
    def valid_contradiction_status(cls, value: str) -> str:
        if value not in {"none", "weak", "strong", "unresolved"}:
            raise ValueError("contradiction_status must be none, weak, strong, or unresolved")
        return value

    @field_validator("stream_id")
    @classmethod
    def valid_stream_id(cls, value: str) -> str:
        return normalize_stream_id(value)

    def to_event_payload(self) -> dict[str, Any]:
        return self.model_dump(mode="json", exclude_none=True)


class CorrectionEventRequest(EventRequest):
    corrects_event_id: str = Field(min_length=1)


class StateUpdateRequest(StrictBaseModel):
    stream_id: str = DEFAULT_STREAM_ID
    analysis_time: datetime
    new_event_ids: list[str] | None = None

    @field_validator("analysis_time")
    @classmethod
    def timezone_required(cls, value: datetime) -> datetime:
        return parse_dt(value, "analysis_time")

    @field_validator("stream_id")
    @classmethod
    def valid_stream_id(cls, value: str) -> str:
        return normalize_stream_id(value)


class CheckpointRequest(StrictBaseModel):
    stream_id: str = DEFAULT_STREAM_ID
    analysis_time: datetime
    question: str | None = None
    persist: bool = False

    @field_validator("analysis_time")
    @classmethod
    def timezone_required(cls, value: datetime) -> datetime:
        return parse_dt(value, "analysis_time")

    @field_validator("stream_id")
    @classmethod
    def valid_stream_id(cls, value: str) -> str:
        return normalize_stream_id(value)


class RebuildRequest(StrictBaseModel):
    stream_id: str = DEFAULT_STREAM_ID
    event: EventRequest
    checkpoints: list[datetime] = Field(min_length=1)
    reason: str = "late_or_corrected_event"

    @field_validator("checkpoints")
    @classmethod
    def checkpoints_timezone_required(cls, values: list[datetime]) -> list[datetime]:
        return [parse_dt(v, "checkpoint") for v in values]

    @field_validator("stream_id")
    @classmethod
    def valid_stream_id(cls, value: str) -> str:
        return normalize_stream_id(value)


class LLMExtractRequest(StrictBaseModel):
    stream_id: str = DEFAULT_STREAM_ID
    text: str = Field(min_length=1)
    event_id: str | None = None
    model: str | None = None
    # Explicitly modeled only so the API can reject request-level overrides
    # without echoing user-controlled URLs. TA_LLM_BASE_URL remains server-side only.
    base_url: str | None = None

    @field_validator("stream_id")
    @classmethod
    def valid_stream_id(cls, value: str) -> str:
        return normalize_stream_id(value)


class ActionTransitionRequest(StrictBaseModel):
    stream_id: str = DEFAULT_STREAM_ID
    status: str
    expected_version: int = Field(ge=1)
    actor: str = Field(default="dashboard", min_length=1, max_length=128)
    note: str | None = Field(default=None, max_length=2000)

    @field_validator("stream_id")
    @classmethod
    def valid_stream_id(cls, value: str) -> str:
        return normalize_stream_id(value)

    @field_validator("status")
    @classmethod
    def valid_status(cls, value: str) -> str:
        allowed = {"acknowledged", "in_progress", "blocked", "completed", "dismissed"}
        if value not in allowed:
            raise ValueError(f"status must be one of: {', '.join(sorted(allowed))}")
        return value


class ActionOutcomeRequest(StrictBaseModel):
    stream_id: str = DEFAULT_STREAM_ID
    expected_version: int = Field(ge=1)
    actor: str = Field(default="dashboard", min_length=1, max_length=128)
    note: str | None = Field(default=None, max_length=2000)
    event: EventRequest
    declared_verdict: str | None = None
    analysis_time: datetime | None = None

    @field_validator("stream_id")
    @classmethod
    def valid_stream_id(cls, value: str) -> str:
        return normalize_stream_id(value)

    @field_validator("declared_verdict")
    @classmethod
    def valid_declared_verdict(cls, value: str | None) -> str | None:
        if value is None:
            return None
        allowed = {"succeeded", "failed", "partial", "inconclusive"}
        if value not in allowed:
            raise ValueError(f"declared_verdict must be one of: {', '.join(sorted(allowed))}")
        return value

    @field_validator("analysis_time")
    @classmethod
    def analysis_time_timezone_required(cls, value: datetime | None) -> datetime | None:
        return parse_dt(value, "analysis_time") if value is not None else None


class ObservationTickRequest(StrictBaseModel):
    stream_id: str = DEFAULT_STREAM_ID
    as_of: datetime | None = None
    create_followups: bool = True

    @field_validator("stream_id")
    @classmethod
    def valid_stream_id(cls, value: str) -> str:
        return normalize_stream_id(value)

    @field_validator("as_of")
    @classmethod
    def as_of_timezone_required(cls, value: datetime | None) -> datetime | None:
        return parse_dt(value, "as_of") if value is not None else None

class WorkspaceCreateRequest(StrictBaseModel):
    workspace_id: str | None = None
    name: str = Field(min_length=1, max_length=200)
    owner: str = Field(min_length=1, max_length=200)
    description: str = Field(default="", max_length=4000)
    metadata: dict[str, Any] = Field(default_factory=dict)


class WorkspaceUpdateRequest(StrictBaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=200)
    owner: str | None = Field(default=None, min_length=1, max_length=200)
    status: str | None = None
    description: str | None = Field(default=None, max_length=4000)
    metadata: dict[str, Any] | None = None

    @field_validator("status")
    @classmethod
    def valid_status(cls, value: str | None) -> str | None:
        if value is not None and value not in {"active", "archived"}:
            raise ValueError("workspace status must be active or archived")
        return value


class IncidentCreateRequest(StrictBaseModel):
    incident_id: str | None = None
    title: str = Field(min_length=1, max_length=300)
    owner: str = Field(min_length=1, max_length=200)
    description: str = Field(default="", max_length=8000)
    severity: str = "medium"
    package_ids: list[str] | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("severity")
    @classmethod
    def valid_severity(cls, value: str) -> str:
        if value not in {"low", "medium", "high", "critical"}:
            raise ValueError("severity must be low, medium, high, or critical")
        return value


class IncidentUpdateRequest(StrictBaseModel):
    owner: str | None = Field(default=None, min_length=1, max_length=200)
    status: str | None = None
    severity: str | None = None
    description: str | None = Field(default=None, max_length=8000)
    metadata: dict[str, Any] | None = None

    @field_validator("status")
    @classmethod
    def valid_status(cls, value: str | None) -> str | None:
        if value is not None and value not in {"open", "monitoring", "resolved", "closed", "archived"}:
            raise ValueError("invalid incident status")
        return value

    @field_validator("severity")
    @classmethod
    def valid_optional_severity(cls, value: str | None) -> str | None:
        if value is not None and value not in {"low", "medium", "high", "critical"}:
            raise ValueError("invalid incident severity")
        return value


class IncidentStreamCreateRequest(StrictBaseModel):
    stream_id: str | None = None
    name: str = Field(min_length=1, max_length=300)
    owner: str = Field(min_length=1, max_length=200)
    kind: str = Field(default="primary", min_length=1, max_length=128)
    source_provenance: list[dict[str, Any]] = Field(default_factory=list)
    metadata: dict[str, Any] = Field(default_factory=dict)


class IncidentStreamUpdateRequest(StrictBaseModel):
    owner: str | None = Field(default=None, min_length=1, max_length=200)
    status: str | None = None
    name: str | None = Field(default=None, min_length=1, max_length=300)
    source_provenance: list[dict[str, Any]] | None = None
    metadata: dict[str, Any] | None = None

    @field_validator("status")
    @classmethod
    def valid_stream_status(cls, value: str | None) -> str | None:
        if value is not None and value not in {"active", "closed", "archived"}:
            raise ValueError("invalid stream status")
        return value


class PIIRedactRequest(StrictBaseModel):
    text: str


class GovernanceEventDeleteRequest(StrictBaseModel):
    reason: str = "privacy_deletion_request"


class ExternalValidationRequest(StrictBaseModel):
    cases_dir: str = "tests/cases_extended"
    question: str | None = None
    redact: bool = True
