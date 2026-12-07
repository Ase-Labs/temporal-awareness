from __future__ import annotations

from datetime import datetime
from typing import Iterable

from .domain_registry import DomainRegistry, get_domain_registry
from .extraction.evidence_calibrator import EvidenceCalibrator
from .knowledge.hypothesis_templates import infer_observations_from_text, normalize_observation
from .models import DEFAULT_STREAM_ID, TemporalEvent, normalize_stream_id, parse_dt
from .storage import SQLiteRepository


class EventLedger:
    """Append-only event ledger with temporal checkpoint filtering.

    v2.1 adds evidence calibration before persistence. Raw LLM/heuristic evidence
    is preserved as raw_evidence_strength; final evidence_strength is transparent.
    """

    def __init__(
        self,
        repository: SQLiteRepository | None = None,
        calibrator: EvidenceCalibrator | None = None,
        stream_id: str = DEFAULT_STREAM_ID,
        registry: DomainRegistry | None = None,
    ) -> None:
        self.repository = repository or SQLiteRepository(":memory:")
        self.calibrator = calibrator or EvidenceCalibrator()
        self.stream_id = normalize_stream_id(stream_id)
        self.repository.ensure_stream_registered(self.stream_id)
        self.registry = registry or self.repository.domain_registry_for_stream(self.stream_id)

    def prepare_event(self, event: TemporalEvent | dict, calibrate: bool = True) -> TemporalEvent:
        """Normalize/calibrate an event without persisting it.

        This split lets v4.0 persist a correction plus its rebuilt states in one
        database transaction.
        """
        if isinstance(event, dict):
            event = TemporalEvent.from_dict(event)
        incoming_stream = normalize_stream_id(event.stream_id)
        if incoming_stream == DEFAULT_STREAM_ID and self.stream_id != DEFAULT_STREAM_ID:
            event.stream_id = self.stream_id
        elif incoming_stream != self.stream_id:
            raise ValueError(
                f"event stream_id {incoming_stream!r} does not match ledger stream {self.stream_id!r}"
            )
        # v2.4.3: normalize a multi-observation event while keeping the primary
        # observation_type for backward compatibility.
        normalized_observations = [normalize_observation(o, self.registry) for o in (event.observation_types or [])]
        normalized_observations = [o for o in normalized_observations if o]
        primary = normalize_observation(event.observation_type, self.registry)
        if primary:
            normalized_observations.insert(0, primary)
        if not normalized_observations:
            normalized_observations = infer_observations_from_text(event.content, set(event.numeric_values.keys()), self.registry)
        normalized_observations = list(dict.fromkeys(normalized_observations))
        event.observation_type = normalized_observations[0] if normalized_observations else None
        event.observation_types = normalized_observations
        if calibrate:
            event = self.calibrator.calibrate(event, history=self.all_events())
        return event

    def add_event(self, event: TemporalEvent | dict, calibrate: bool = True) -> TemporalEvent:
        event = self.prepare_event(event, calibrate=calibrate)
        self.repository.add_event(event)
        return event

    def add_events(self, events: Iterable[TemporalEvent | dict]) -> list[TemporalEvent]:
        return [self.add_event(event) for event in events]

    def all_events(self) -> list[TemporalEvent]:
        return self.repository.list_events(stream_id=self.stream_id)

    def get_allowed_events(self, analysis_time: str | datetime) -> list[TemporalEvent]:
        t = parse_dt(analysis_time)
        known = [event for event in self.all_events() if event.capture_time <= t]
        corrected_ids = {event.corrects_event_id for event in known if event.corrects_event_id}
        return sorted(
            [event for event in known if event.event_id not in corrected_ids],
            key=lambda event: (event.event_time, event.capture_time, event.event_id),
        )

    def get_excluded_future_events(self, analysis_time: str | datetime) -> list[TemporalEvent]:
        t = parse_dt(analysis_time)
        return sorted(
            [event for event in self.all_events() if event.capture_time > t],
            key=lambda event: (event.capture_time, event.event_time, event.event_id),
        )

    def get_superseded_events(self, analysis_time: str | datetime) -> list[TemporalEvent]:
        """Return known events replaced by a correction known at the checkpoint."""
        t = parse_dt(analysis_time)
        known = [event for event in self.all_events() if event.capture_time <= t]
        corrected_ids = {event.corrects_event_id for event in known if event.corrects_event_id}
        return sorted(
            [event for event in known if event.event_id in corrected_ids],
            key=lambda event: (event.event_time, event.capture_time, event.event_id),
        )

    def checkpoint(self, analysis_time: str | datetime) -> dict[str, list[str]]:
        return {
            "allowed_events": [event.event_id for event in self.get_allowed_events(analysis_time)],
            "excluded_future_events": [event.event_id for event in self.get_excluded_future_events(analysis_time)],
            "superseded_events": [event.event_id for event in self.get_superseded_events(analysis_time)],
        }

    @classmethod
    def from_json_case(cls, case: dict) -> "EventLedger":
        stream_id = normalize_stream_id(case.get("stream_id") or DEFAULT_STREAM_ID)
        ledger = cls(stream_id=stream_id)
        events = []
        for raw in case.get("events", []):
            payload = dict(raw)
            payload.setdefault("stream_id", stream_id)
            events.append(payload)
        ledger.add_events(events)
        return ledger
