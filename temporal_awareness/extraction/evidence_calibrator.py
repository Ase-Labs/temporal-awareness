from __future__ import annotations

from collections import Counter

from temporal_awareness.models import EvidenceComponents, TemporalEvent, clamp


SOURCE_RELIABILITY = {
    "monitoring": 0.95,
    "log": 0.90,
    "metric": 0.90,
    "database": 0.85,
    "security_log": 0.88,
    "manual": 0.70,
    "support_ticket": 0.55,
    "chat": 0.50,
    "email": 0.55,
    "llm_extraction": 0.60,
}
RELIABILITY_LABELS = {"high": 1.00, "medium": 0.82, "low": 0.55, "unknown": 0.65}
UNSTRUCTURED_TYPES = {"support_ticket", "chat", "email", "manual", "llm_extraction"}


class EvidenceCalibrator:
    """Calibrates evidence instead of trusting a single LLM-generated float.

    v2.1 rule: the LLM may provide extraction_confidence and an observation_type,
    but the engine computes the final evidence_strength from transparent components.
    """

    def calibrate(self, event: TemporalEvent, history: list[TemporalEvent] | None = None) -> TemporalEvent:
        history = history or []
        raw = event.raw_evidence_strength if event.raw_evidence_strength is not None else event.evidence_strength
        source_reliability = self.source_reliability(event)
        extraction_confidence = self.extraction_confidence(event)
        signal_strength = self.signal_strength(event, raw)
        temporal_validity = 1.0 if event.capture_time >= event.event_time else 0.50
        corroboration_factor = self.corroboration_factor(event, history)
        components = EvidenceComponents(
            source_reliability=source_reliability,
            extraction_confidence=extraction_confidence,
            signal_strength=signal_strength,
            temporal_validity=temporal_validity,
            corroboration_factor=corroboration_factor,
            raw_evidence_strength=raw,
        )
        final = components.final()
        final = self.apply_weak_evidence_guard(event, raw, final, corroboration_factor)

        event.raw_evidence_strength = raw
        event.evidence_strength = final
        event.evidence_components = components.to_dict()

        # Unstructured evidence is intentionally treated as more uncertain unless corroborated.
        if event.source.type in UNSTRUCTURED_TYPES:
            floor = 0.35 if corroboration_factor < 1.0 else 0.25
            event.uncertainty = max(event.uncertainty, floor)
        if temporal_validity < 1.0:
            event.uncertainty = max(event.uncertainty, 0.50)
        return event

    def apply_weak_evidence_guard(self, event: TemporalEvent, raw: float, final: float, corroboration_factor: float) -> float:
        """Prevent weak/low-confidence signals from becoming rollback-grade evidence.

        v2.8.0 hardening: structured monitoring signals with raw evidence below
        the MVP medium threshold can otherwise be boosted by source reliability
        and numeric ratio into strong evidence. That caused false-alarm timelines
        to trigger hard rollbacks. Low raw evidence remains usable as an
        observation, but it cannot cross the strong-transition threshold unless
        corroboration is explicit.
        """
        if raw < 0.35 and corroboration_factor < 1.0:
            event.uncertainty = max(event.uncertainty, 0.70)
            return min(final, 0.34)
        if raw <= 0.45 and corroboration_factor < 1.0:
            event.uncertainty = max(event.uncertainty, 0.60)
            return min(final, 0.45)
        return final

    def source_reliability(self, event: TemporalEvent) -> float:
        by_type = SOURCE_RELIABILITY.get(event.source.type, 0.65)
        by_label = RELIABILITY_LABELS.get(event.source.reliability, 0.65)
        return clamp((by_type + by_label) / 2)

    def extraction_confidence(self, event: TemporalEvent) -> float:
        if event.extraction_confidence is not None:
            return clamp(event.extraction_confidence)
        # Structured telemetry is not LLM-derived, so default high.
        if event.source.type in {"monitoring", "log", "metric", "database", "security_log"}:
            return 1.0
        return 0.72

    def signal_strength(self, event: TemporalEvent, raw: float) -> float:
        ratios = []
        values = event.numeric_values
        for key, value in values.items():
            if key.endswith("_previous"):
                current_key = key.replace("_previous", "_current")
                if current_key in values and value not in {0.0}:
                    ratios.append(abs(values[current_key] / value))
            if key.endswith("_previous_s"):
                current_key = key.replace("_previous_s", "_current_s")
                if current_key in values and value not in {0.0}:
                    ratios.append(abs(values[current_key] / value))
        if ratios:
            max_ratio = max(ratios)
            if max_ratio >= 8:
                return 1.0
            if max_ratio >= 4:
                return 0.95
            if max_ratio >= 2:
                return 0.88
            if max_ratio >= 1.25:
                return 0.78
            return max(0.50, raw * 0.75)
        # For text-only events, do not let a single raw score dominate.
        if event.source.type in UNSTRUCTURED_TYPES:
            return min(raw, 0.75)
        return max(raw, 0.80)

    def corroboration_factor(self, event: TemporalEvent, history: list[TemporalEvent]) -> float:
        if event.relations_to_previous_events:
            return 1.0
        observations = event.all_observation_types()
        if not observations:
            return 0.90
        counts = Counter(obs for e in history for obs in e.all_observation_types())
        if any(counts[obs] >= 2 for obs in observations):
            return 1.0
        if any(counts[obs] == 1 for obs in observations):
            return 0.92
        return 0.85 if event.source.type in UNSTRUCTURED_TYPES else 0.95


# Backward-compatible monkey patch point intentionally avoided; method lives on class above.
