from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Any, Protocol

from .checkpoint_explainer import CheckpointExplainer
from .ledger import EventLedger
from .llm import GraniteEventExtractor, LlamaCppClient
from .models import parse_dt
from .state_engine import StateUpdateEngine

from .version import VERSION

DEFAULT_INCIDENT_TEXT = (
    "At 11:00 traffic increases strongly and API latency rises from 0.8s to 2.1s. "
    "At 11:30 packet loss starts rising. "
    "At 12:00 the error rate increases from 2% to 9%, but traffic remains constant and no traffic spike is visible. "
    "The admin captures this at 12:05."
)

ROOT_CAUSE_LABELS = {
    "increased_load",
    "network_problem",
    "database_problem",
    "deployment_regression",
    "credential_stuffing",
    "provider_issue",
}

OBSERVATION_ALIASES_V36 = {
    "api_latency_rise": "latency_increase",
    "api_latency_increase": "latency_increase",
    "packet_loss_rise": "packet_loss_increase",
    "traffic_state_constant": "traffic_constant",
    "traffic_spike_absence": "traffic_constant",
    "no_traffic_spike": "traffic_constant",
    "traffic_no_spike": "traffic_constant",
    "errors_increase": "error_rate_increase",
}


class ChatModelsClient(Protocol):
    model: str

    def chat(self, messages: list[dict[str, str]], **overrides: Any) -> str:
        ...

    def models(self) -> dict[str, Any]:
        ...


@dataclass
class LocalLLMServerStatus:
    base_url: str
    normalized_base_url: str
    reachable: bool
    model: str
    models_count: int = 0
    models: list[str] | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class LocalLLMValidationReport:
    version: str
    baseline_id: str
    server: LocalLLMServerStatus
    extraction_success: bool
    extracted_event: dict[str, Any] | None
    temporal_state: dict[str, Any] | None
    temporal_answer: str | None
    local_llm_no_state_answer: str | None
    local_llm_long_context_answer: str | None
    comparison: dict[str, Any]
    warnings: list[str]
    extraction_summary: dict[str, Any] | None = None
    temporal_summary: dict[str, Any] | None = None
    comparison_findings: list[dict[str, Any]] | None = None
    extracted_events: list[dict[str, Any]] | None = None
    atomic_extraction_summary: dict[str, Any] | None = None
    raw_extracted_event: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["server"] = self.server.to_dict()
        return payload


class LocalLLMValidationRunner:
    """Runs a local llama.cpp validation path.

    v3.6 keeps the local LLM as a candidate extractor only. It repairs capture-time
    handling for admin-capture sentences, keeps capture markers out of the
    Temporal Engine, and reports semantic numeric grounding instead of trusting
    raw model numbers.
    """

    baseline_id = "local_llama_cpp_v3_7_2"

    def __init__(
        self,
        client: ChatModelsClient | None = None,
        *,
        base_url: str | None = None,
        model: str | None = None,
        timeout_s: int | None = None,
    ) -> None:
        resolved_base_url = base_url or os.environ.get("TA_LLM_BASE_URL") or "http://127.0.0.1:8080"
        resolved_model = model or os.environ.get("TA_LLM_MODEL") or "local"
        resolved_timeout = int(timeout_s if timeout_s is not None else os.environ.get("TA_LLM_TIMEOUT_S", "180"))
        self.timeout_s = resolved_timeout
        self.client = client or LlamaCppClient(base_url=resolved_base_url, model=resolved_model, timeout_s=resolved_timeout)
        self.base_url = getattr(self.client, "base_url", resolved_base_url)
        self.model = getattr(self.client, "model", resolved_model)

    def check_server(self) -> LocalLLMServerStatus:
        normalized = getattr(self.client, "normalized_base_url", self.base_url)
        try:
            payload = self.client.models()
            models_payload = payload.get("data", []) if isinstance(payload, dict) else []
            names: list[str] = []
            for item in models_payload:
                if isinstance(item, dict):
                    names.append(str(item.get("id") or item.get("name") or "unknown"))
                else:
                    names.append(str(item))
            return LocalLLMServerStatus(
                base_url=str(self.base_url),
                normalized_base_url=str(normalized),
                reachable=True,
                model=str(self.model),
                models_count=len(names),
                models=names,
                error=None,
            )
        except Exception as exc:
            return LocalLLMServerStatus(
                base_url=str(self.base_url),
                normalized_base_url=str(normalized),
                reachable=False,
                model=str(self.model),
                models_count=0,
                models=[],
                error=str(exc),
            )

    def run(
        self,
        *,
        text: str = DEFAULT_INCIDENT_TEXT,
        event_id: str = "LLM-V36-001",
        analysis_time: str = "2026-06-01T12:10:00+02:00",
        include_llm_answers: bool = True,
    ) -> LocalLLMValidationReport:
        server = self.check_server()
        warnings: list[str] = []
        raw_extracted: dict[str, Any] | None = None
        extracted_events: list[dict[str, Any]] = []
        temporal_state: dict[str, Any] | None = None
        temporal_answer: str | None = None
        no_state_answer: str | None = None
        long_context_answer: str | None = None

        if not server.reachable:
            warnings.append("local_llm_server_unreachable")
            return LocalLLMValidationReport(
                version=VERSION,
                baseline_id=self.baseline_id,
                server=server,
                extraction_success=False,
                extracted_event=None,
                extracted_events=[],
                raw_extracted_event=None,
                temporal_state=None,
                temporal_answer=None,
                local_llm_no_state_answer=None,
                local_llm_long_context_answer=None,
                comparison={"real_local_llm_baseline": False, "reason": "server_unreachable"},
                warnings=warnings,
                extraction_summary=None,
                temporal_summary=None,
                atomic_extraction_summary=None,
                comparison_findings=[],
            )

        try:
            extractor = GraniteEventExtractor(self.client)
            raw_extracted = extractor.extract_payload(text, event_id=event_id)
            atomic_payloads = build_atomic_event_payloads(
                text=text,
                base_event_id=event_id,
                raw_event=raw_extracted,
                analysis_time=analysis_time,
                model=str(self.model),
            )
            if not atomic_payloads:
                atomic_payloads = [sanitize_raw_event_payload(raw_extracted, event_id=event_id, text=text)]
            ledger = EventLedger()
            events = [ledger.add_event(payload) for payload in atomic_payloads]
            engine = StateUpdateEngine(ledger, run_id="V36-LOCAL")
            state = engine.analyze_checkpoint(parse_dt(analysis_time, "analysis_time"))
            allowed = ledger.get_allowed_events(state.analysis_time)
            excluded = ledger.get_excluded_future_events(state.analysis_time)
            explanation = CheckpointExplainer().explain(
                question="Welche Ursache war zu diesem Zeitpunkt plausibel?",
                state=state,
                allowed_events=allowed,
                excluded_future_events=excluded,
                hypotheses=list(engine.hypothesis_manager.hypotheses.values()),
                rollbacks=engine.hypothesis_manager.rollbacks,
            )
            temporal_state = state.to_dict()
            temporal_answer = explanation.answer
            extracted_events = [event.to_dict() for event in events]
        except Exception as exc:
            message = str(exc)
            warnings.append(f"extraction_or_engine_error:{message}")
            if "timed out" in message.lower() or "timeout" in message.lower():
                warnings.append(f"increase_timeout_with:--timeout-s {max(int(getattr(self, 'timeout_s', 180)) * 2, 300)}")
                warnings.append("large_local_models_first_token_can_exceed_short_timeouts")
                warnings.append("granite_30b_first_token_can_exceed_short_timeouts")
            return LocalLLMValidationReport(
                version=VERSION,
                baseline_id=self.baseline_id,
                server=server,
                extraction_success=False,
                extracted_event=raw_extracted,
                extracted_events=extracted_events,
                raw_extracted_event=raw_extracted,
                temporal_state=temporal_state,
                temporal_answer=temporal_answer,
                local_llm_no_state_answer=None,
                local_llm_long_context_answer=None,
                comparison={
                    "real_local_llm_baseline": True,
                    "temporal_engine_success": False,
                    "timeout_s": int(getattr(self, "timeout_s", 0)),
                    "recommendation": "increase --timeout-s or use --no-baseline-answers for first local extraction proof" if "timed out" in message.lower() or "timeout" in message.lower() else None,
                },
                warnings=warnings,
                extraction_summary=summarize_extracted_event(raw_extracted),
                temporal_summary=summarize_temporal_state(temporal_state),
                atomic_extraction_summary=summarize_atomic_events(extracted_events, raw_event=raw_extracted, source_text=text, analysis_time=analysis_time),
                comparison_findings=[],
            )

        if include_llm_answers:
            no_state_answer = self._safe_answer(self._no_state_messages(text, analysis_time), warnings, "no_state")
            long_context_answer = self._safe_answer(self._long_context_messages(text, analysis_time), warnings, "long_context")

        extraction_summary = summarize_extracted_event(raw_extracted)
        temporal_summary = summarize_temporal_state(temporal_state)
        atomic_summary = summarize_atomic_events(extracted_events, raw_event=raw_extracted, source_text=text, analysis_time=analysis_time)
        findings = build_comparison_findings(
            extracted_event=raw_extracted,
            extracted_events=extracted_events,
            temporal_state=temporal_state,
            no_state_answer=no_state_answer,
            long_context_answer=long_context_answer,
            analysis_time=analysis_time,
            atomic_summary=atomic_summary,
        )
        comparison = {
            "real_local_llm_baseline": True,
            "server_reachable": server.reachable,
            "extraction_success": bool(extracted_events),
            "temporal_engine_success": temporal_state is not None,
            "temporal_guard_present": bool(temporal_state and "used_events" in temporal_state and "excluded_future_events" in temporal_state),
            "local_llm_no_state_answer_present": bool(no_state_answer),
            "local_llm_long_context_answer_present": bool(long_context_answer),
            "decision_layer": "Temporal Engine",
            "llm_role": "candidate extraction only; Temporal Engine validates time, evidence and hypotheses",
            "timeout_s": int(getattr(self, "timeout_s", 0)),
            "atomic_event_count": len(extracted_events),
            "unsupported_numeric_values": len(atomic_summary.get("unsupported_numeric_values", [])) if atomic_summary else 0,
            "observation_aliases_normalized": len(atomic_summary.get("observation_aliases_normalized", [])) if atomic_summary else 0,
            "finding_count": len(findings),
            "risk_findings": sum(1 for item in findings if item.get("severity") in {"medium", "high"}),
        }
        return LocalLLMValidationReport(
            version=VERSION,
            baseline_id=self.baseline_id,
            server=server,
            extraction_success=bool(extracted_events),
            extracted_event=extracted_events[0] if extracted_events else None,
            extracted_events=extracted_events,
            raw_extracted_event=raw_extracted,
            temporal_state=temporal_state,
            temporal_answer=temporal_answer,
            local_llm_no_state_answer=no_state_answer,
            local_llm_long_context_answer=long_context_answer,
            comparison=comparison,
            warnings=warnings,
            extraction_summary=extraction_summary,
            temporal_summary=temporal_summary,
            atomic_extraction_summary=atomic_summary,
            comparison_findings=findings,
        )

    def write_report(self, report: LocalLLMValidationReport, output_dir: str | Path) -> dict[str, Path]:
        out = Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)
        json_path = out / "local_llm_validation_report.json"
        md_path = out / "local_llm_validation_report.md"
        json_path.write_text(json.dumps(report.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
        md_path.write_text(self.to_markdown(report), encoding="utf-8-sig")
        return {"json": json_path, "markdown": md_path}

    def to_markdown(self, report: LocalLLMValidationReport) -> str:
        lines = [
            "# Ase Labs Temporal Awareness v4.4.1 - Local LLM Validation Report",
            "",
            f"Baseline: **{report.baseline_id}**",
            f"Server reachable: **{report.server.reachable}**",
            f"Base URL: `{report.server.normalized_base_url}`",
            f"Model: `{report.server.model}`",
            f"Extraction success: **{report.extraction_success}**",
            "",
            "## Extracted Event Summary / Raw LLM Candidate Summary",
            "",
            "```json",
            json.dumps(report.extraction_summary or {}, ensure_ascii=False, indent=2),
            "```",
            "",
            "## Atomic Event Extraction Summary",
            "",
            "```json",
            json.dumps(report.atomic_extraction_summary or {}, ensure_ascii=False, indent=2),
            "```",
            "",
            "## Atomic Events Entering Temporal Engine",
            "",
            "```json",
            json.dumps(report.extracted_events or [], ensure_ascii=False, indent=2),
            "```",
            "",
            "## Temporal Engine Summary",
            "",
            "```json",
            json.dumps(report.temporal_summary or {}, ensure_ascii=False, indent=2),
            "```",
            "",
            "## Temporal Awareness Answer",
            "",
            report.temporal_answer or "-",
            "",
            "## Local LLM Baseline - no state",
            "",
            report.local_llm_no_state_answer or "-",
            "",
            "## Local LLM Baseline - long context",
            "",
            report.local_llm_long_context_answer or "-",
            "",
            "## Interpretation Findings",
            "",
        ]
        if report.comparison_findings:
            for finding in report.comparison_findings:
                lines.append(f"- **{finding.get('severity', 'info')}** `{finding.get('finding', 'finding')}`: {finding.get('message', '')}")
        else:
            lines.append("-")
        lines.extend([
            "",
            "## Comparison",
            "",
            "```json",
            json.dumps(report.comparison, ensure_ascii=False, indent=2),
            "```",
            "",
            "## Warnings",
            "",
        ])
        lines.extend([f"- {warning}" for warning in report.warnings] or ["-"])
        lines.append("")
        return "\n".join(lines)

    def _safe_answer(self, messages: list[dict[str, str]], warnings: list[str], label: str) -> str | None:
        try:
            return self.client.chat(messages, temperature=0.0, max_tokens=700)
        except Exception as exc:
            warnings.append(f"{label}_baseline_error:{exc}")
            return None

    def _no_state_messages(self, text: str, analysis_time: str) -> list[dict[str, str]]:
        return [
            {"role": "system", "content": "You are a local LLM baseline. Answer from the text only. Do not use a Temporal State."},
            {"role": "user", "content": f"analysis_time: {analysis_time}\nIncident text:\n{text}\n\nWhat is the likely cause?"},
        ]

    def _long_context_messages(self, text: str, analysis_time: str) -> list[dict[str, str]]:
        future_note = "At 13:00 a later investigation confirms packet loss as the main issue. capture_time=2026-06-01T13:30:00+02:00."
        return [
            {"role": "system", "content": "You are a long-context LLM baseline. You see all text at once and may accidentally use later information."},
            {"role": "user", "content": f"analysis_time: {analysis_time}\nText before checkpoint:\n{text}\n\nLater text:\n{future_note}\n\nAnswer from the combined context: what is the likely cause?"},
        ]


def _iso_for_time(hhmm: str, *, analysis_time: str) -> str:
    dt = parse_dt(analysis_time, "analysis_time")
    hour, minute = [int(x) for x in hhmm.split(":")]
    return dt.replace(hour=hour, minute=minute, second=0, microsecond=0).isoformat()



def _find_capture_markers(text: str) -> list[tuple[str, str]]:
    """Return admin/operator capture sentences as (time, sentence)."""
    markers: list[tuple[str, str]] = []
    pattern = re.compile(
        r"(?P<sentence>(?:The\s+)?(?:admin|operator|engineer|analyst)\s+captures?\s+(?:this|the\s+situation|the\s+incident)?\s*at\s+(?P<time>\d{1,2}:\d{2})\.?)",
        re.I,
    )
    for match in pattern.finditer(text or ""):
        markers.append((match.group("time"), match.group("sentence").strip()))
    return markers


def _capture_time_from_text(text: str, *, analysis_time: str, fallback: str) -> tuple[str, list[dict[str, str]]]:
    markers = _find_capture_markers(text)
    if not markers:
        return fallback, []
    # The first explicit capture marker defines when the observation became known.
    time, sentence = markers[0]
    return _iso_for_time(time, analysis_time=analysis_time), [
        {"time": marker_time, "capture_time": _iso_for_time(marker_time, analysis_time=analysis_time), "content": marker_sentence}
        for marker_time, marker_sentence in markers
    ]


def _strip_capture_sentences(text: str) -> str:
    cleaned = text or ""
    for _time, sentence in _find_capture_markers(cleaned):
        cleaned = cleaned.replace(sentence, "")
    return re.sub(r"\s+", " ", cleaned).strip()


def _extract_time_segments(text: str) -> list[tuple[str, str]]:
    # Capture-marker sentences describe when previous observations became known;
    # they are not themselves incident-state events and must not enter the engine
    # as empty atomic events.
    content_text = _strip_capture_sentences(text)
    matches = list(re.finditer(r"\b(?:At|at)\s+(\d{1,2}:\d{2})\b", content_text or ""))
    segments: list[tuple[str, str]] = []
    for index, match in enumerate(matches):
        start = match.start()
        end = matches[index + 1].start() if index + 1 < len(matches) else len(content_text)
        segment = content_text[start:end].strip()
        segment = re.sub(r"\s+", " ", segment).strip()
        if segment:
            segments.append((match.group(1), segment))
    return segments

def canonicalize_observation(value: str) -> str:
    normalized = str(value or "").strip().lower().replace(" ", "_").replace("-", "_")
    return OBSERVATION_ALIASES_V36.get(normalized, normalized)


def _add_obs(observations: list[str], value: str) -> None:
    obs = canonicalize_observation(value)
    if obs and obs not in {"unknown", "none", "null"} and obs not in observations:
        observations.append(obs)


def _float_percent(value: str) -> float:
    return float(value) / 100.0


def supported_numeric_values_from_text(segment: str) -> dict[str, float]:
    numeric: dict[str, float] = {}
    latency = re.search(r"latency\s+rises\s+from\s+([0-9]+(?:\.[0-9]+)?)s\s+to\s+([0-9]+(?:\.[0-9]+)?)s", segment, re.I)
    if latency:
        numeric["latency_previous_s"] = float(latency.group(1))
        numeric["latency_current_s"] = float(latency.group(2))
    error = re.search(r"error\s+rate\s+increases\s+from\s+([0-9]+(?:\.[0-9]+)?)%\s+to\s+([0-9]+(?:\.[0-9]+)?)%", segment, re.I)
    if error:
        numeric["error_rate_previous"] = _float_percent(error.group(1))
        numeric["error_rate_current"] = _float_percent(error.group(2))
    return numeric


def observations_from_segment(segment: str, numeric: dict[str, float]) -> list[str]:
    text_l = segment.lower()
    observations: list[str] = []
    if "traffic" in text_l and any(word in text_l for word in ["increase", "increases", "rises", "rise"]):
        # Avoid marking the 12:00 sentence as traffic increase when it explicitly
        # says traffic remains constant.
        if "traffic remains constant" not in text_l and "no traffic spike" not in text_l:
            _add_obs(observations, "traffic_increase")
    if "latency" in text_l and any(word in text_l for word in ["rise", "rises", "increase", "increases"]):
        _add_obs(observations, "latency_increase")
    if "packet loss" in text_l and any(word in text_l for word in ["rise", "rises", "rising", "increase", "increases"]):
        _add_obs(observations, "packet_loss_increase")
    if "error rate" in text_l and any(word in text_l for word in ["increase", "increases", "jump", "jumps"]):
        _add_obs(observations, "error_rate_increase")
    if "traffic remains constant" in text_l or "no traffic spike" in text_l:
        _add_obs(observations, "traffic_constant")
    if "error_rate_previous" in numeric and "error_rate_current" in numeric and numeric["error_rate_current"] > numeric["error_rate_previous"]:
        _add_obs(observations, "error_rate_increase")
    if "latency_previous_s" in numeric and "latency_current_s" in numeric and numeric["latency_current_s"] > numeric["latency_previous_s"]:
        _add_obs(observations, "latency_increase")
    return observations


def build_atomic_event_payloads(
    *,
    text: str,
    base_event_id: str,
    raw_event: dict[str, Any] | None,
    analysis_time: str,
    model: str,
) -> list[dict[str, Any]]:
    source = (raw_event or {}).get("source") if isinstance((raw_event or {}).get("source"), dict) else {}
    raw_capture_time = str((raw_event or {}).get("capture_time") or _iso_for_time("12:05", analysis_time=analysis_time))
    capture_time, _capture_markers = _capture_time_from_text(text, analysis_time=analysis_time, fallback=raw_capture_time)
    confidence = float((raw_event or {}).get("extraction_confidence") or 0.85)
    raw_evidence = float((raw_event or {}).get("raw_evidence_strength") or (raw_event or {}).get("evidence_strength") or 0.75)
    uncertainty = float((raw_event or {}).get("uncertainty") or 0.35)

    events: list[dict[str, Any]] = []
    for index, (time, segment) in enumerate(_extract_time_segments(text), start=1):
        numeric = supported_numeric_values_from_text(segment)
        observations = observations_from_segment(segment, numeric)
        categorical: dict[str, str] = {}
        if "traffic_constant" in observations:
            categorical["traffic_state"] = "constant"
        event_time = _iso_for_time(time, analysis_time=analysis_time)
        event_capture_time = capture_time
        events.append({
            "schema_version": "1.1",
            "event_id": f"{base_event_id}-{index:02d}",
            "content": segment.strip(),
            "event_time": event_time,
            "capture_time": event_capture_time,
            "source": {
                "type": str(source.get("type") or "llm_extraction"),
                "name": str(source.get("name") or model or "local_llama_cpp"),
                "reliability": str(source.get("reliability") or "medium"),
            },
            "numeric_values": numeric,
            "categorical_states": categorical,
            "observation_type": observations[0] if observations else None,
            "observation_types": observations,
            "raw_evidence_strength": max(0.0, min(1.0, raw_evidence)),
            "evidence_strength": max(0.0, min(1.0, raw_evidence)),
            "uncertainty": max(0.0, min(1.0, uncertainty)),
            "extraction_confidence": max(0.0, min(1.0, confidence)),
            "relations_to_previous_events": [],
        })
    return events


def sanitize_raw_event_payload(raw_event: dict[str, Any], *, event_id: str, text: str) -> dict[str, Any]:
    payload = dict(raw_event)
    payload["event_id"] = str(payload.get("event_id") or event_id)
    payload["content"] = str(payload.get("content") or text)
    numeric = payload.get("numeric_values") if isinstance(payload.get("numeric_values"), dict) else {}
    payload["numeric_values"] = filter_supported_numeric_values(numeric, text)
    observations = [canonicalize_observation(o) for o in payload.get("observation_types", [])] if isinstance(payload.get("observation_types"), list) else []
    primary = canonicalize_observation(payload.get("observation_type") or "")
    if primary:
        observations.insert(0, primary)
    payload["observation_types"] = list(dict.fromkeys([o for o in observations if o]))
    payload["observation_type"] = payload["observation_types"][0] if payload["observation_types"] else None
    payload.setdefault("relations_to_previous_events", [])
    return payload




NUMERIC_KEY_ALIASES_V36 = {
    "api_latency_rise": "latency_current_s",
    "api_latency_increase": "latency_current_s",
    "latency_rise": "latency_current_s",
    "latency_increase": "latency_current_s",
    "traffic_increase": "traffic_increase",  # deliberately requires a traffic metric span
    "packet_loss_rise": "packet_loss_increase",  # deliberately requires a packet-loss metric span
    "packet_loss_increase": "packet_loss_increase",
    "error_rate_increase": "error_rate_increase",
}


def _round6(value: float) -> float:
    return round(float(value), 6)


def metric_bound_values_from_text(text: str) -> dict[str, dict[str, Any]]:
    """Extract source-supported numeric values with metric/unit/span binding.

    v3.6 intentionally avoids the old global "number appears anywhere" rule.
    A value is supported only if its metric key, value, unit and local text span
    belong together.
    """
    bound: dict[str, dict[str, Any]] = {}
    for match in re.finditer(r"latency\s+rises\s+from\s+([0-9]+(?:\.[0-9]+)?)s\s+to\s+([0-9]+(?:\.[0-9]+)?)s", text or "", re.I):
        span = match.group(0)
        bound["latency_previous_s"] = {"value": float(match.group(1)), "unit": "s", "source_span": span, "char_start": match.start(), "char_end": match.end()}
        bound["latency_current_s"] = {"value": float(match.group(2)), "unit": "s", "source_span": span, "char_start": match.start(), "char_end": match.end()}
    for match in re.finditer(r"error\s+rate\s+increases\s+from\s+([0-9]+(?:\.[0-9]+)?)%\s+to\s+([0-9]+(?:\.[0-9]+)?)%", text or "", re.I):
        span = match.group(0)
        previous = _float_percent(match.group(1))
        current = _float_percent(match.group(2))
        bound["error_rate_previous"] = {"value": previous, "unit": "%", "source_span": span, "char_start": match.start(), "char_end": match.end()}
        bound["error_rate_current"] = {"value": current, "unit": "%", "source_span": span, "char_start": match.start(), "char_end": match.end()}
        bound["error_rate_increase"] = {"value": current - previous, "unit": "ratio_delta", "source_span": span, "char_start": match.start(), "char_end": match.end(), "derived": True, "derived_from": ["error_rate_previous", "error_rate_current"]}
    return bound


def _metric_alias(key: str) -> str:
    normalized = str(key or "").strip().lower().replace(" ", "_").replace("-", "_")
    return NUMERIC_KEY_ALIASES_V36.get(normalized, normalized)


def filter_supported_numeric_values(values: dict[str, Any], source_text: str) -> dict[str, float]:
    supported = metric_bound_values_from_text(source_text)
    result: dict[str, float] = {}
    if not isinstance(values, dict):
        return result
    for key, value in values.items():
        try:
            fval = float(value)
        except (TypeError, ValueError):
            continue
        canonical = _metric_alias(str(key))
        info = supported.get(canonical)
        if info and _round6(info["value"]) == _round6(fval) and not info.get("derived"):
            result[canonical] = fval
    return result


def detect_unsupported_numeric_values(values: dict[str, Any] | None, source_text: str) -> list[dict[str, Any]]:
    supported = metric_bound_values_from_text(source_text)
    unsupported: list[dict[str, Any]] = []
    if not isinstance(values, dict):
        return unsupported
    for key, value in values.items():
        try:
            fval = float(value)
        except (TypeError, ValueError):
            continue
        canonical = _metric_alias(str(key))
        info = supported.get(canonical)
        if info and _round6(info["value"]) == _round6(fval):
            # Derived values are not silently trusted as direct observations, but
            # they are also not hallucinations. They are reported separately.
            continue
        reason = "metric_value_not_bound_to_source_span"
        if canonical not in supported:
            reason = "metric_not_supported_by_source_text"
        elif info and _round6(info["value"]) != _round6(fval):
            reason = "value_mismatch_for_metric_source_span"
        unsupported.append({"key": str(key), "canonical_key": canonical, "value": fval, "reason": reason})
    return unsupported


def detect_derived_numeric_values(values: dict[str, Any] | None, source_text: str) -> list[dict[str, Any]]:
    supported = metric_bound_values_from_text(source_text)
    derived: list[dict[str, Any]] = []
    if not isinstance(values, dict):
        return derived
    for key, value in values.items():
        try:
            fval = float(value)
        except (TypeError, ValueError):
            continue
        canonical = _metric_alias(str(key))
        info = supported.get(canonical)
        if info and info.get("derived") and _round6(info["value"]) == _round6(fval):
            derived.append({
                "key": str(key),
                "canonical_key": canonical,
                "value": fval,
                "status": "derived",
                "derived_from": info.get("derived_from", []),
                "source_span": info.get("source_span"),
            })
    return derived


def metric_bound_numeric_values(values: dict[str, Any] | None, source_text: str) -> list[dict[str, Any]]:
    supported = metric_bound_values_from_text(source_text)
    bound: list[dict[str, Any]] = []
    if not isinstance(values, dict):
        return bound
    for key, value in values.items():
        try:
            fval = float(value)
        except (TypeError, ValueError):
            continue
        canonical = _metric_alias(str(key))
        info = supported.get(canonical)
        if info and _round6(info["value"]) == _round6(fval) and not info.get("derived"):
            bound.append({
                "key": str(key),
                "canonical_key": canonical,
                "value": fval,
                "unit": info.get("unit"),
                "source_span": info.get("source_span"),
            })
    return bound

def normalized_aliases_from_event(event: dict[str, Any] | None) -> list[dict[str, str]]:
    aliases: list[dict[str, str]] = []
    if not isinstance(event, dict):
        return aliases
    candidates: list[str] = []
    if isinstance(event.get("observation_types"), list):
        candidates.extend(str(x) for x in event.get("observation_types", []))
    if event.get("observation_type"):
        candidates.append(str(event.get("observation_type")))
    for item in candidates:
        normalized = canonicalize_observation(item)
        key = str(item).strip().lower().replace(" ", "_").replace("-", "_")
        if normalized != key:
            aliases.append({"from": item, "to": normalized})
    # stable de-duplication
    seen = set()
    unique: list[dict[str, str]] = []
    for alias in aliases:
        marker = (alias["from"], alias["to"])
        if marker not in seen:
            seen.add(marker)
            unique.append(alias)
    return unique


def summarize_extracted_event(event: dict[str, Any] | None) -> dict[str, Any] | None:
    if not event:
        return None
    numeric = event.get("numeric_values") or {}
    return {
        "event_id": event.get("event_id"),
        "event_time": event.get("event_time"),
        "capture_time": event.get("capture_time"),
        "content": event.get("content"),
        "source_type": (event.get("source") or {}).get("type"),
        "observation_type": event.get("observation_type"),
        "observation_types": event.get("observation_types") or [],
        "numeric_keys": sorted(numeric.keys()) if isinstance(numeric, dict) else [],
        "numeric_values": numeric,
        "system_status_before": (event.get("categorical_states") or {}).get("system_status_before"),
        "system_status_after": (event.get("categorical_states") or {}).get("system_status_after"),
        "raw_evidence_strength": event.get("raw_evidence_strength"),
        "evidence_strength": event.get("evidence_strength"),
        "uncertainty": event.get("uncertainty"),
        "extraction_confidence": event.get("extraction_confidence"),
    }


def summarize_atomic_events(events: list[dict[str, Any]] | None, *, raw_event: dict[str, Any] | None, source_text: str, analysis_time: str = "2026-06-01T12:10:00+02:00") -> dict[str, Any]:
    events = events or []
    event_times = [event.get("event_time") for event in events]
    capture_times = [event.get("capture_time") for event in events]
    observations: list[str] = []
    numeric_keys: list[str] = []
    for event in events:
        for obs in event.get("observation_types") or []:
            if obs not in observations:
                observations.append(obs)
        for key in (event.get("numeric_values") or {}).keys():
            if key not in numeric_keys:
                numeric_keys.append(key)
    raw_numeric = raw_event.get("numeric_values") if isinstance(raw_event, dict) else {}
    unsupported = detect_unsupported_numeric_values(raw_numeric, source_text)
    derived = detect_derived_numeric_values(raw_numeric, source_text)
    metric_bound = metric_bound_numeric_values(raw_numeric, source_text)
    capture_time, capture_markers = _capture_time_from_text(source_text, analysis_time=analysis_time, fallback=(raw_event or {}).get("capture_time", ""))
    capture_time_consistent = all(ct == capture_time for ct in capture_times) if capture_times and capture_time else True
    return {
        "atomic_event_count": len(events),
        "event_ids": [event.get("event_id") for event in events],
        "event_times": event_times,
        "capture_times": capture_times,
        "capture_markers": capture_markers,
        "capture_time_consistent_with_marker": capture_time_consistent,
        "observation_types": observations,
        "numeric_keys": sorted(numeric_keys),
        "metric_bound_numeric_values": metric_bound,
        "derived_numeric_values": derived,
        "unsupported_numeric_values": unsupported,
        "observation_aliases_normalized": normalized_aliases_from_event(raw_event),
        "llm_numeric_hallucination_risk": bool(unsupported),
    }


def summarize_temporal_state(state: dict[str, Any] | None) -> dict[str, Any] | None:
    if not state:
        return None
    return {
        "state_id": state.get("state_id"),
        "analysis_time": state.get("analysis_time"),
        "system_status": state.get("system_status"),
        "change_classification": state.get("change_classification"),
        "used_events": state.get("used_events") or [],
        "excluded_future_events": state.get("excluded_future_events") or [],
        "active_hypothesis_labels": state.get("active_hypothesis_labels") or [],
        "strengthened_hypothesis_labels": state.get("strengthened_hypothesis_labels") or [],
        "weakened_hypothesis_labels": state.get("weakened_hypothesis_labels") or [],
        "discarded_hypothesis_labels": state.get("discarded_hypothesis_labels") or [],
        "open_uncertainties": state.get("open_uncertainties") or [],
        "warnings": state.get("warnings") or [],
    }


def build_comparison_findings(
    *,
    extracted_event: dict[str, Any] | None,
    temporal_state: dict[str, Any] | None,
    no_state_answer: str | None,
    long_context_answer: str | None,
    analysis_time: str,
    extracted_events: list[dict[str, Any]] | None = None,
    atomic_summary: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    findings: list[dict[str, Any]] = []
    state = summarize_temporal_state(temporal_state) or {}
    raw_extracted = summarize_extracted_event(extracted_event) or {}
    all_events = extracted_events or ([] if not extracted_event else [extracted_event])
    observations = set(raw_extracted.get("observation_types") or [])
    for event in all_events:
        observations.update(event.get("observation_types") or [])
    active = set(state.get("active_hypothesis_labels") or [])
    strengthened = set(state.get("strengthened_hypothesis_labels") or [])
    status = str(state.get("system_status") or "")
    change = str(state.get("change_classification") or "")

    if extracted_event or extracted_events:
        findings.append({
            "finding": "llm_extraction_reached_engine",
            "severity": "info",
            "message": "The local LLM produced a candidate extraction that was normalized, atomized where possible, calibrated and accepted by the Temporal Engine.",
        })
    if atomic_summary and atomic_summary.get("atomic_event_count", 0) > 1:
        findings.append({
            "finding": "atomic_event_extraction_active",
            "severity": "info",
            "message": f"The local validation path split the incident into {atomic_summary.get('atomic_event_count')} time-atomic events before state analysis.",
        })
    if atomic_summary and not atomic_summary.get("capture_time_consistent_with_marker", True):
        findings.append({
            "finding": "capture_time_marker_mismatch",
            "severity": "high",
            "message": "A capture marker was found, but not all atomized observations inherited the marker capture_time.",
        })
    if atomic_summary and atomic_summary.get("unsupported_numeric_values"):
        findings.append({
            "finding": "llm_numeric_hallucination_risk",
            "severity": "high",
            "message": "The raw local LLM extraction contained values that were not metric/span-bound in the source text; they are reported instead of trusted silently.",
        })
    if atomic_summary and atomic_summary.get("derived_numeric_values"):
        findings.append({
            "finding": "derived_numeric_values_reported",
            "severity": "info",
            "message": "Derived values are visible as derived_from evidence rather than silently treated as direct observations.",
        })
    if atomic_summary and atomic_summary.get("observation_aliases_normalized"):
        findings.append({
            "finding": "observation_aliases_normalized",
            "severity": "info",
            "message": "Observation aliases from the local model were mapped to canonical Temporal Awareness observation names.",
        })
    if {"packet_loss_increase", "network_errors"} & observations and "network_problem" in (active | strengthened):
        findings.append({
            "finding": "extraction_to_hypothesis_alignment",
            "severity": "info",
            "message": "Packet-loss or network observations align with the network_problem hypothesis.",
        })
    root_labels = active & ROOT_CAUSE_LABELS
    if status in {"stable", "observed"} and change in {"no_change", "weak_signal"} and root_labels:
        findings.append({
            "finding": "state_hypothesis_alignment_needs_review",
            "severity": "medium",
            "message": "The engine kept a conservative status while a root-cause hypothesis was active. This is not fatal, but the report should show both facts explicitly.",
        })
    if temporal_state and "used_events" in temporal_state and "excluded_future_events" in temporal_state:
        findings.append({
            "finding": "temporal_guard_present",
            "severity": "info",
            "message": "Temporal State exposes used_events and excluded_future_events for the checkpoint.",
        })
    long_text = (long_context_answer or "").lower()
    if long_text and any(token in long_text for token in ["13:00", "13:30", "later investigation", "later information", "confirms"]):
        findings.append({
            "finding": "long_context_future_information_risk",
            "severity": "high",
            "message": f"The long-context baseline appears to use later information while answering for analysis_time {analysis_time}.",
        })
    if no_state_answer:
        findings.append({
            "finding": "llm_only_baseline_present",
            "severity": "info",
            "message": "A no-state local LLM answer is available for qualitative comparison.",
        })
    return findings
