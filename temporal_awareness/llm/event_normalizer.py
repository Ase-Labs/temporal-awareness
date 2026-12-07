from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from temporal_awareness.knowledge.hypothesis_templates import infer_observations_from_text, normalize_observation


NUMERIC_ALIASES = {
    "error_rate_initial": "error_rate_previous",
    "error_rate_start": "error_rate_previous",
    "error_rate_before": "error_rate_previous",
    "error_rate_final": "error_rate_current",
    "error_rate_end": "error_rate_current",
    "error_rate_after": "error_rate_current",
    "latency_initial": "latency_previous_s",
    "latency_start": "latency_previous_s",
    "latency_before": "latency_previous_s",
    "latency_final": "latency_current_s",
    "latency_end": "latency_current_s",
    "latency_after": "latency_current_s",
    "traffic_initial": "traffic_previous",
    "traffic_start": "traffic_previous",
    "traffic_before": "traffic_previous",
    "traffic_final": "traffic_current",
    "traffic_end": "traffic_current",
    "traffic_after": "traffic_current",
    "load_initial": "load_previous",
    "load_start": "load_previous",
    "load_before": "load_previous",
    "load_final": "load_current",
    "load_end": "load_current",
    "load_after": "load_current",
}

TRAFFIC_CONSTANT_VALUES = {"constant", "stable", "unchanged", "gleich", "konstant"}
IGNORED_OBSERVATIONS = {"primary_observation", "observation", "unknown", "none", "null", "traffic_state"}
OBSERVATION_ALIASES = {
    "error_rate_change": "error_rate_increase",
    "errors_increase": "error_rate_increase",
    "api_latency_rise": "latency_increase",
    "api_latency_increase": "latency_increase",
    "packet_loss_rise": "packet_loss_increase",
    "traffic_state_constant": "traffic_constant",
    "traffic_spike_absence": "traffic_constant",
    "traffic_no_spike": "traffic_constant",
    "no_traffic_spike": "traffic_constant",
    "constant_load": "traffic_constant",
}


def _candidate_float(candidate: dict[str, Any], keys: list[str], default: float, *, zero_is_missing: bool = False) -> float:
    for key in keys:
        if key not in candidate or candidate.get(key) is None:
            continue
        try:
            value = float(candidate.get(key))
        except (TypeError, ValueError):
            continue
        if zero_is_missing and value <= 0.05:
            continue
        return value
    return default


@dataclass
class EventNormalizer:
    """Converts flexible LLM extraction JSON into the strict TemporalEvent schema.

    v2.4.2 rule: candidate evidence from a local LLM is never trusted directly.
    It becomes raw_evidence_strength and is then calibrated by the ledger.

    v2.5.1 hotfix: if a local model copies placeholder values such as
    evidence_strength_candidate=0.0, uncertainty_candidate=0.0 or
    extraction_confidence=0.0 while still extracting a valid signal, these
    zeros are treated as missing and replaced with conservative defaults.
    """

    default_source_type: str = "llm_extraction"
    default_source_name: str = "local_llm"
    default_source_reliability: str = "medium"

    def normalize(self, candidate: dict[str, Any], *, event_id: str = "LLM-001") -> dict[str, Any]:
        if not isinstance(candidate, dict):
            raise ValueError("candidate extraction must be an object")
        source = candidate.get("source") if isinstance(candidate.get("source"), dict) else {}
        content = str(candidate.get("content") or candidate.get("text") or "").strip()
        if not content:
            raise ValueError("candidate extraction missing content")
        event_time = candidate.get("event_time")
        capture_time = candidate.get("capture_time")
        if not event_time or not capture_time:
            raise ValueError("candidate extraction requires event_time and capture_time")

        numeric_values = self.normalize_numeric(candidate.get("numeric_values", {}))
        categorical_states = {str(k): str(v) for k, v in candidate.get("categorical_states", {}).items()}
        observation_types = self.collect_observation_types(candidate, content, numeric_values, categorical_states)
        observation_type = self.choose_primary_observation(observation_types)

        # v2.5.1: local models sometimes copy schema placeholders (0.0) for
        # candidate confidence fields while still extracting clear timestamps,
        # numeric values and observations. Treat such zeros as missing and use
        # conservative defaults so valid extractions are not calibrated to 0.
        signal_present = bool(observation_types or numeric_values or categorical_states)
        raw_default = 0.75 if signal_present else 0.60
        raw_evidence = _candidate_float(
            candidate,
            ["evidence_strength_candidate", "raw_evidence_strength", "evidence_strength", "confidence"],
            raw_default,
            zero_is_missing=True,
        )
        uncertainty = _candidate_float(
            candidate,
            ["uncertainty_candidate", "uncertainty"],
            0.35,
            zero_is_missing=True,
        )
        extraction_confidence = _candidate_float(
            candidate,
            ["extraction_confidence", "confidence", "extraction_score"],
            0.85 if signal_present else min(0.95, max(0.50, raw_evidence)),
            zero_is_missing=True,
        )

        payload = {
            "schema_version": "1.1",
            "event_id": str(candidate.get("event_id") or event_id),
            "content": content,
            "event_time": str(event_time),
            "capture_time": str(capture_time),
            "source": {
                "type": str(source.get("type") or self.default_source_type),
                "name": str(source.get("name") or self.default_source_name),
                "reliability": str(source.get("reliability") or self.default_source_reliability),
            },
            "numeric_values": numeric_values,
            "categorical_states": categorical_states,
            "observation_type": observation_type,
            "observation_types": observation_types,
            "raw_evidence_strength": max(0.0, min(1.0, raw_evidence)),
            # required by TemporalEvent.from_dict; overwritten by calibration if added through EventLedger.
            "evidence_strength": max(0.0, min(1.0, raw_evidence)),
            "uncertainty": max(0.0, min(1.0, uncertainty)),
            "extraction_confidence": max(0.0, min(1.0, extraction_confidence)),
            "relations_to_previous_events": list(candidate.get("relations_to_previous_events", [])),
        }
        optional = ["duration", "entities", "causal_hypothesis", "validity_scope", "corrects_event_id"]
        for key in optional:
            if key in candidate:
                payload[key] = candidate[key]
        return payload

    def normalize_numeric(self, values: dict[str, Any]) -> dict[str, float]:
        result: dict[str, float] = {}
        if not isinstance(values, dict):
            return result
        for key, value in values.items():
            canonical = NUMERIC_ALIASES.get(str(key), str(key))
            try:
                result[canonical] = float(value)
            except (TypeError, ValueError):
                continue
        return result

    def collect_observation_types(
        self,
        candidate: dict[str, Any],
        content: str,
        numeric_values: dict[str, float],
        categorical_states: dict[str, str],
    ) -> list[str]:
        """Return all canonical observations found in one LLM extraction.

        v2.4.3 keeps both degradation and contradiction signals from the same
        unstructured text. Example: "error rate increases, traffic remains
        constant" becomes ["error_rate_increase", "traffic_constant"] instead
        of losing one side.
        """
        observations: list[str] = []

        def add(value: Any) -> None:
            obs = normalize_observation(str(value)) if value is not None else None
            if obs:
                obs = OBSERVATION_ALIASES.get(obs, obs)
            if obs and obs not in IGNORED_OBSERVATIONS and obs not in observations:
                observations.append(obs)

        explicit_many = candidate.get("observation_types")
        if isinstance(explicit_many, list):
            for obs in explicit_many:
                add(obs)
        add(candidate.get("observation_type"))

        # Categorical contradiction/support hints.
        traffic_state = str(categorical_states.get("traffic_state", "")).lower()
        load_state = str(categorical_states.get("load_state", "")).lower()
        if traffic_state in TRAFFIC_CONSTANT_VALUES or load_state in TRAFFIC_CONSTANT_VALUES:
            add("traffic_constant")

        # Numeric traffic/load constant pattern.
        for prev_key, cur_key in [("traffic_previous", "traffic_current"), ("load_previous", "load_current")]:
            if prev_key in numeric_values and cur_key in numeric_values and numeric_values[prev_key] != 0:
                ratio = numeric_values[cur_key] / numeric_values[prev_key]
                if 0.95 <= ratio <= 1.05:
                    add("traffic_constant")
                elif ratio > 1.05:
                    add("traffic_increase")

        # Numeric degradation patterns.
        if "error_rate_previous" in numeric_values and "error_rate_current" in numeric_values:
            if numeric_values["error_rate_current"] > numeric_values["error_rate_previous"]:
                add("error_rate_increase")
        if "latency_previous_s" in numeric_values and "latency_current_s" in numeric_values:
            if numeric_values["latency_current_s"] > numeric_values["latency_previous_s"]:
                add("latency_increase")
        if "packet_loss_previous" in numeric_values and "packet_loss_current" in numeric_values:
            if numeric_values["packet_loss_current"] > numeric_values["packet_loss_previous"]:
                add("packet_loss_increase")

        for obs in infer_observations_from_text(content, set(numeric_values.keys())):
            add(obs)
        return observations

    def choose_primary_observation(self, observation_types: list[str]) -> str | None:
        """Choose backward-compatible primary observation.

        Contradiction-relevant observations stay primary because older v2.4.2
        code and reports use observation_type to drive rollback demos.
        """
        for preferred in [
            "traffic_constant",
            "packet_loss_increase",
            "latency_increase_without_load_increase",
            "db_errors",
            "error_rate_increase",
            "latency_increase",
            "traffic_increase",
        ]:
            if preferred in observation_types:
                return preferred
        return observation_types[0] if observation_types else None
