from __future__ import annotations

from datetime import datetime
from typing import Iterable

from .ledger import EventLedger
from .models import TemporalEvent, parse_dt


class ConsistencyGuard:
    """Pre- and post-LLM temporal consistency checks."""

    def __init__(self, ledger: EventLedger) -> None:
        self.ledger = ledger

    def checkpoint_integrity(self, analysis_time: str | datetime, used_event_ids: Iterable[str] | None = None) -> dict:
        t = parse_dt(analysis_time)
        allowed = self.ledger.get_allowed_events(t)
        excluded = self.ledger.get_excluded_future_events(t)
        superseded = self.ledger.get_superseded_events(t)
        allowed_ids = {event.event_id for event in allowed}
        excluded_ids = {event.event_id for event in excluded}
        superseded_ids = {event.event_id for event in superseded}
        used = set(used_event_ids or allowed_ids)
        leakage = sorted(used & excluded_ids)
        unknown = sorted(used - allowed_ids - excluded_ids - superseded_ids)
        warnings = []
        if leakage:
            warnings.append(f"Future leak: used events not known at checkpoint: {leakage}")
        if unknown:
            warnings.append(f"Unknown used events: {unknown}")
        return {
            "analysis_time": t.isoformat(),
            "passed": not leakage and not unknown,
            "used_events": sorted(used),
            "allowed_events": sorted(allowed_ids),
            "excluded_future_events": sorted(excluded_ids),
            "superseded_events": sorted(superseded_ids),
            "leakage_warnings": warnings,
        }

    def assert_no_future_leak(self, analysis_time: str | datetime, events: Iterable[TemporalEvent]) -> None:
        t = parse_dt(analysis_time)
        leaked = [event.event_id for event in events if event.capture_time > t]
        if leaked:
            raise ValueError(f"future leak detected for analysis_time={t.isoformat()}: {leaked}")

    def validate_llm_output(self, analysis_time: str | datetime, output: str) -> dict:
        """Lightweight output guard.

        The deterministic engine should prefer structured LLM outputs later. For the MVP,
        this catches obvious references to future event IDs and overclaiming language.
        """
        t = parse_dt(analysis_time)
        excluded = self.ledger.get_excluded_future_events(t)
        mentioned_future = [event.event_id for event in excluded if event.event_id in output]
        overclaims = []
        lower = output.lower()
        if "bewiesen" in lower or "proven" in lower:
            overclaims.append("causality_overclaim_possible")
        return {
            "passed": not mentioned_future,
            "mentioned_future_events": mentioned_future,
            "overclaim_warnings": overclaims,
        }
