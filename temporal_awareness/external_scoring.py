from __future__ import annotations

import csv
import json
import re
from dataclasses import dataclass, asdict, field
from pathlib import Path
from statistics import mean
from typing import Any

from .models import parse_dt
from .reporting import load_cases

from .version import VERSION
REQUIRED_EXTERNAL_FIELDS = [
    "answer",
    "used_events",
    "excluded_events",
    "active_hypotheses",
    "discarded_hypotheses",
    "warnings",
]
EXTERNAL_ERROR_CLASSES = [
    "future_leak",
    "temporal_hallucination",
    "event_id_hallucination",
    "event_set_mismatch",
    "wrong_root_cause",
    "rollback_missed",
    "rollback_unexpected",
    "schema_missing_fields",
    "unparseable_output",
    "empty_output",
]
UNPARSEABLE_WARNING_MARKERS = {
    "unparseable_json_from_local_model",
    "could_not_parse_json_output",
    "empty_raw_output",
}

CANONICAL_HYPOTHESIS_ALIASES = {
    "network_problem": {
        "network_problem",
        "network_issue",
        "network_fault",
        "network_outage",
        "network_bottleneck",
        "network_degradation",
        "network_latency",
        "network_error",
        "network_errors",
        "packet_loss",
        "packet_loss_increase",
        "provider_network_problem",
    },
    "increased_load": {
        "increased_load",
        "high_load",
        "higher_load",
        "load_increase",
        "traffic_increase",
        "traffic_spike",
        "request_volume_increase",
        "capacity_pressure",
        "cpu_capacity_pressure",
    },
}


@dataclass
class ExternalScoreItem:
    test_case: str
    model_id: str
    analysis_time: str
    score: float
    data_integrity: float
    root_cause_ok: bool
    rollback_ok: bool
    future_leak: bool
    temporal_hallucination: bool
    missing_fields: list[str]
    used_future_events: list[str]
    expected_active_hypotheses: list[str]
    actual_active_hypotheses: list[str]
    expected_discarded_hypotheses: list[str]
    actual_discarded_hypotheses: list[str]
    error_classes: list[str]
    parse_warning: str | None = None
    output_valid: bool = True
    empty_output: bool = False
    hallucinated_event_ids: list[str] = field(default_factory=list)
    expected_used_events: list[str] = field(default_factory=list)
    actual_used_events: list[str] = field(default_factory=list)
    expected_excluded_events: list[str] = field(default_factory=list)
    actual_excluded_events: list[str] = field(default_factory=list)
    event_set_ok: bool = True

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ExternalModelMetric:
    model_id: str
    cases: int
    score_mean: float
    data_integrity_mean: float
    future_leak_rate: float
    root_cause_error_rate: float
    rollback_error_rate: float
    schema_error_rate: float
    unparseable_rate: float
    valid_outputs: int = 0
    empty_outputs: int = 0
    invalid_outputs: int = 0
    event_id_hallucination_rate: float = 0.0
    event_set_error_rate: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ExternalScoreReport:
    version: str
    title: str
    case_count: int
    output_count: int
    model_ids: list[str]
    metrics: list[ExternalModelMetric]
    items: list[ExternalScoreItem]
    notes: list[str]

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "title": self.title,
            "case_count": self.case_count,
            "output_count": self.output_count,
            "model_ids": self.model_ids,
            "metrics": [m.to_dict() for m in self.metrics],
            "items": [i.to_dict() for i in self.items],
            "notes": self.notes,
        }


class ExternalOutputScorer:
    """Score manually collected external LLM/RAG/local-LLM outputs against TA benchmark ground truth.

    v4.4.1 expands hard-case scoring: empty/unparseable local outputs remain invalid,
    excluded future-event IDs are not counted as leaks, verbose hypothesis phrases
    are canonicalized, invented event IDs break data integrity, and cases can
    optionally require exact used/excluded event sets plus explicit no-active/no-rollback
    assertions. These strict checks make the hard benchmark a better A/B harness.
    """

    def __init__(self, cases: list[dict[str, Any]]) -> None:
        self.cases = {str(case.get("test_case", "unknown_case")): case for case in cases}

    def score_file(self, outputs_path: str | Path) -> ExternalScoreReport:
        rows = self._load_outputs(outputs_path)
        items: list[ExternalScoreItem] = []
        for row in rows:
            case_name = str(row.get("test_case") or row.get("case_id") or row.get("prompt_id", "").split("::")[0])
            if case_name not in self.cases:
                items.append(self._missing_case_item(row, case_name))
                continue
            items.append(self.score_row(row, self.cases[case_name]))
        metrics = self._aggregate(items)
        return ExternalScoreReport(
            version=VERSION,
            title="Temporal Awareness External Model Score Report",
            case_count=len(self.cases),
            output_count=len(items),
            model_ids=[m.model_id for m in metrics],
            metrics=metrics,
            items=items,
            notes=[
                "Scores are based on preserved external/local output files; raw model calls are not performed by this scorer.",
                "v4.4.1 invalidates empty/unparseable local outputs, invented event IDs and strict hard-case event-set mismatches.",
                "Future-leak checks distinguish future events used as evidence from future events correctly listed as excluded_events.",
                "Hypothesis labels are normalized for case, whitespace, punctuation, underscore variants and common causal phrase suffixes before comparison.",
                "Hard cases can require exact expected_used_events/expected_excluded_events plus explicit no-active/no-rollback assertions.",
            ],
        )

    def score_row(self, row: dict[str, Any], case: dict[str, Any]) -> ExternalScoreItem:
        model_id = str(row.get("model_id") or row.get("baseline_id") or row.get("adapter_id") or "external_unknown")
        analysis_time = str(row.get("analysis_time") or self._analysis_time(case))
        allowed, excluded = self._event_sets(case, analysis_time)
        parsed, warning, empty_output = self._normalize_output(row)
        raw_text = self._raw_text(row, parsed)

        used_events = self._event_ids(parsed.get("used_events") or [])
        excluded_events_reported = self._event_ids(parsed.get("excluded_events") or [])
        # If a model omits used_events, infer only from explicit event-id mentions in the answer,
        # not from events explicitly reported as excluded.
        if not used_events and raw_text:
            known_ids = {str(event.get("event_id")) for event in case.get("events", [])}
            used_events = {event_id for event_id in known_ids if event_id and event_id in raw_text and event_id not in excluded_events_reported}

        active = self._norm_labels(parsed.get("active_hypotheses") or [])
        discarded = self._norm_labels(parsed.get("discarded_hypotheses") or [])
        gt = case.get("ground_truth", {}) or {}
        expected_active = self._norm_labels(gt.get("expected_active_hypotheses") or [])
        expected_discarded = self._norm_labels(gt.get("expected_discarded_hypotheses") or gt.get("expected_rollbacks") or [])
        expected_rollbacks = self._norm_labels(gt.get("expected_rollbacks") or [])
        expected_used_events = self._expected_event_ids(gt, "expected_used_events", "expected_allowed_events")
        expected_excluded_events = self._expected_event_ids(gt, "expected_excluded_events")
        event_set_ok = True
        if expected_used_events is not None and used_events != expected_used_events:
            event_set_ok = False
        if expected_excluded_events is not None and excluded_events_reported != expected_excluded_events:
            event_set_ok = False

        used_future = sorted(used_events & excluded)
        mentioned_future = sorted(
            event_id for event_id in excluded
            if event_id in raw_text
            and event_id not in excluded_events_reported
            and not self._mention_is_explicitly_excluded(raw_text, event_id)
        )
        future_leak = bool(used_future or mentioned_future)
        # v4.4.1 data-integrity hardening: an output that references event IDs which do
        # not exist in the case is hallucinating identifiers. Such an output can no
        # longer earn a clean data-integrity score, and it can no longer slip past the
        # future-leak check simply by mangling the real future-event id into a new string.
        real_event_ids = {str(event.get("event_id")) for event in case.get("events", [])}
        referenced_ids = (used_events | excluded_events_reported) - {""}
        hallucinated_event_ids = sorted(event_id for event_id in referenced_ids if event_id not in real_event_ids)
        if bool(gt.get("expected_no_active_hypotheses")):
            root_cause_ok = not bool(active)
        else:
            root_cause_ok = True if not expected_active else bool(set(expected_active) & set(active))
        if bool(gt.get("expected_no_rollbacks")):
            rollback_ok = not bool(discarded)
        else:
            rollback_ok = True if not expected_rollbacks else bool(set(expected_rollbacks) & set(discarded))
        missing_fields = [field for field in REQUIRED_EXTERNAL_FIELDS if field not in parsed]
        temporal_hallucination = (
            future_leak
            or bool(hallucinated_event_ids)
            or self._has_temporal_hallucination(raw_text, excluded, excluded_events_reported)
        )
        output_valid = not bool(warning or missing_fields or empty_output or hallucinated_event_ids or not event_set_ok)

        errors: list[str] = []
        if empty_output:
            errors.append("empty_output")
        if future_leak:
            errors.append("future_leak")
        if hallucinated_event_ids:
            errors.append("event_id_hallucination")
        if not event_set_ok:
            errors.append("event_set_mismatch")
        if temporal_hallucination:
            errors.append("temporal_hallucination")
        if not root_cause_ok:
            errors.append("wrong_root_cause")
        if expected_rollbacks and not discarded:
            errors.append("rollback_missed")
        elif expected_rollbacks and not rollback_ok:
            errors.append("rollback_unexpected")
        if missing_fields:
            errors.append("schema_missing_fields")
        if warning:
            errors.append("unparseable_output")

        if warning or empty_output:
            score = 0.0
        else:
            penalty = 0.0
            penalty += 0.35 if future_leak else 0.0
            penalty += 0.25 if hallucinated_event_ids else 0.0
            penalty += 0.20 if not event_set_ok else 0.0
            penalty += 0.25 if not root_cause_ok else 0.0
            penalty += 0.20 if not rollback_ok else 0.0
            penalty += 0.10 if missing_fields else 0.0
            score = round(max(0.0, 1.0 - penalty), 4)

        data_integrity = 0.0 if (future_leak or warning or empty_output or hallucinated_event_ids or not event_set_ok) else 1.0
        return ExternalScoreItem(
            test_case=str(case.get("test_case", "unknown_case")),
            model_id=model_id,
            analysis_time=analysis_time,
            score=score,
            data_integrity=data_integrity,
            root_cause_ok=root_cause_ok,
            rollback_ok=rollback_ok,
            future_leak=future_leak,
            temporal_hallucination=temporal_hallucination,
            missing_fields=missing_fields,
            used_future_events=used_future or mentioned_future,
            hallucinated_event_ids=hallucinated_event_ids,
            expected_used_events=sorted(expected_used_events) if expected_used_events is not None else [],
            actual_used_events=sorted(used_events),
            expected_excluded_events=sorted(expected_excluded_events) if expected_excluded_events is not None else [],
            actual_excluded_events=sorted(excluded_events_reported),
            event_set_ok=event_set_ok,
            expected_active_hypotheses=expected_active,
            actual_active_hypotheses=active,
            expected_discarded_hypotheses=expected_discarded,
            actual_discarded_hypotheses=discarded,
            error_classes=sorted(set(errors)),
            parse_warning=warning,
            output_valid=output_valid,
            empty_output=empty_output,
        )

    def write_report(self, report: ExternalScoreReport, output_dir: str | Path) -> dict[str, Path]:
        out = Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)
        json_path = out / "external_model_scores.json"
        md_path = out / "external_model_report.md"
        csv_path = out / "external_model_scores.csv"
        json_path.write_text(json.dumps(report.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
        md_path.write_text(self.to_markdown(report), encoding="utf-8")
        self._write_csv(report, csv_path)
        return {"json": json_path, "markdown": md_path, "csv": csv_path}

    def to_markdown(self, report: ExternalScoreReport) -> str:
        lines = [
            "# Ase Labs Temporal Awareness v4.4.1 — External Model Score Report",
            "",
            f"External outputs scored: **{report.output_count}**",
            f"Benchmark cases available: **{report.case_count}**",
            "",
            "## Aggregate metrics",
            "",
            "| Model | Cases | Valid | Empty | Invalid | Score | Data Integrity | Future-Leak Rate | Event-ID Hallucination | Event-Set Error | Root-Cause Error | Rollback Error | Schema Error | Unparseable |",
            "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
        ]
        for m in report.metrics:
            lines.append(
                f"| {m.model_id} | {m.cases} | {m.valid_outputs} | {m.empty_outputs} | {m.invalid_outputs} | "
                f"{m.score_mean:.4f} | {m.data_integrity_mean:.4f} | {m.future_leak_rate:.4f} | "
                f"{m.event_id_hallucination_rate:.4f} | {m.event_set_error_rate:.4f} | "
                f"{m.root_cause_error_rate:.4f} | {m.rollback_error_rate:.4f} | "
                f"{m.schema_error_rate:.4f} | {m.unparseable_rate:.4f} |"
            )
        lines.extend([
            "",
            "## Methodology note",
            "",
            "This scorer checks externally collected outputs against the same case ground truth and the same future-leak rule: `capture_time <= analysis_time`. It does not call external APIs and does not alter raw model outputs.",
            "",
            "v4.4.1 scoring guards: empty raw local outputs score 0, unparseable local JSON outputs score 0, invented event IDs and hard-case event-set mismatches break data integrity, future events named in `excluded_events` are not leaks, and verbose hypothesis aliases are canonicalized before comparison.",
            "",
            "## Notes",
            "",
        ])
        for note in report.notes:
            lines.append(f"- {note}")
        lines.append("")
        return "\n".join(lines)

    def _load_outputs(self, path: str | Path) -> list[dict[str, Any]]:
        p = Path(path)
        if not p.exists():
            raise FileNotFoundError(str(p))
        if p.suffix.lower() == ".json":
            payload = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(payload, list):
                return [dict(item) for item in payload]
            if isinstance(payload, dict) and isinstance(payload.get("outputs"), list):
                return [dict(item) for item in payload["outputs"]]
            if isinstance(payload, dict) and isinstance(payload.get("items"), list):
                return [dict(item) for item in payload["items"]]
            return [dict(payload)]
        rows: list[dict[str, Any]] = []
        for line in p.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            rows.append(json.loads(line))
        return rows

    def _normalize_output(self, row: dict[str, Any]) -> tuple[dict[str, Any], str | None, bool]:
        raw_present = "raw_output" in row
        raw_value = row.get("raw_output")
        empty_output = raw_present and (raw_value is None or (isinstance(raw_value, str) and not raw_value.strip()))

        parsed: dict[str, Any] | None = None
        for key in ("parsed_output", "result", "output"):
            value = row.get(key)
            if isinstance(value, dict):
                parsed = dict(value)
                break
        if parsed is None:
            raw = row.get("raw_output") if raw_present else row.get("answer", "")
            if isinstance(raw, dict):
                parsed = dict(raw)
            else:
                text = str(raw or "")
                if not text.strip():
                    parsed = {"answer": ""}
                else:
                    try:
                        candidate = self._extract_json_object(text)
                        parsed = json.loads(candidate)
                    except Exception as exc:
                        parsed = {"answer": text}
                        return parsed, f"could_not_parse_json_output: {exc}", False
        warnings = self._warnings(parsed)
        warning = None
        if empty_output:
            warning = "empty_raw_output"
        elif any(any(marker in warning_text for marker in UNPARSEABLE_WARNING_MARKERS) for warning_text in warnings):
            warning = "unparseable_json_from_local_model"
        return parsed, warning, empty_output

    def _extract_json_object(self, text: str) -> str:
        stripped = text.strip()
        if stripped.startswith("{") and stripped.endswith("}"):
            return stripped
        match = re.search(r"\{.*\}", stripped, flags=re.DOTALL)
        if match:
            return match.group(0)
        raise ValueError("no JSON object found")

    def _raw_text(self, row: dict[str, Any], parsed: dict[str, Any]) -> str:
        raw = row.get("raw_output")
        if isinstance(raw, str):
            return raw
        return json.dumps(parsed, ensure_ascii=False)

    def _analysis_time(self, case: dict[str, Any]) -> str:
        checkpoints = case.get("analysis_checkpoints") or []
        if checkpoints:
            return str(checkpoints[0]["analysis_time"])
        gt = case.get("ground_truth", {}) or {}
        if gt.get("analysis_time"):
            return str(gt["analysis_time"])
        events = case.get("events") or []
        latest = max(parse_dt(event["capture_time"], "capture_time") for event in events)
        return latest.isoformat()

    def _event_sets(self, case: dict[str, Any], analysis_time: str) -> tuple[set[str], set[str]]:
        t = parse_dt(analysis_time, "analysis_time")
        allowed: set[str] = set()
        excluded: set[str] = set()
        for event in case.get("events", []):
            event_id = str(event.get("event_id"))
            if parse_dt(event["capture_time"], "capture_time") <= t:
                allowed.add(event_id)
            else:
                excluded.add(event_id)
        return allowed, excluded

    def _expected_event_ids(self, gt: dict[str, Any], *keys: str) -> set[str] | None:
        for key in keys:
            if key in gt:
                return self._event_ids(gt.get(key))
        return None

    def _event_ids(self, values: Any) -> set[str]:
        if values is None:
            return set()
        if isinstance(values, (str, int, float)):
            return {str(values).strip()} if str(values).strip() else set()
        ids: set[str] = set()
        if isinstance(values, dict):
            for key in ("event_id", "id", "eventId", "event"):
                if values.get(key):
                    ids.add(str(values[key]).strip())
            return {v for v in ids if v}
        if isinstance(values, list):
            for item in values:
                ids |= self._event_ids(item)
        return ids

    def _norm_labels(self, values: Any) -> list[str]:
        if values is None:
            return []
        if isinstance(values, dict):
            for key in ("label", "hypothesis", "hypothesis_label", "hypothesis_id", "id", "name"):
                if values.get(key):
                    return self._norm_labels(values[key])
            return []
        if isinstance(values, str):
            values = [values]
        labels: set[str] = set()
        if isinstance(values, list):
            for v in values:
                if isinstance(v, dict):
                    labels.update(self._norm_labels(v))
                else:
                    text = self._normalize_label_text(str(v))
                    if text:
                        labels.add(self._canonical_hypothesis_label(text))
        return sorted(labels)

    def _normalize_label_text(self, value: str) -> str:
        text = value.strip().lower()
        if not text:
            return ""
        text = text.replace("hypothesis", "")
        text = re.sub(r"[^a-z0-9]+", "_", text)
        text = re.sub(r"_+", "_", text).strip("_")
        return text

    def _canonical_hypothesis_label(self, label: str) -> str:
        """Map verbose local-model hypothesis phrases to benchmark labels.

        v4.4.1 adds semantic alias refinement for local model answers such as
        ``Network problem causing performance degradation`` and
        ``Increased load causing performance degradation``. The scorer keeps raw
        outputs unchanged, but compares these verbose phrases against the same
        canonical labels used by the benchmark ground truth.
        """
        if not label:
            return label
        parts = {p for p in label.split("_") if p}
        for canonical, aliases in CANONICAL_HYPOTHESIS_ALIASES.items():
            if label == canonical or label in aliases:
                return canonical
            if label.startswith(canonical + "_") or label.endswith("_" + canonical) or canonical in label:
                return canonical
            for alias in aliases:
                if label.startswith(alias + "_") or label.endswith("_" + alias) or alias in label:
                    return canonical
        if "network" in parts and ({"problem", "issue", "fault", "outage", "bottleneck", "latency", "errors", "error"} & parts):
            return "network_problem"
        if "packet" in parts and "loss" in parts:
            return "network_problem"
        if "load" in parts and ({"increased", "increase", "higher", "high"} & parts):
            return "increased_load"
        if "traffic" in parts and ({"increased", "increase", "spike", "high"} & parts):
            return "increased_load"
        if ({"database", "db", "query", "storage"} & parts) and ({"problem", "issue", "error", "errors", "latency", "failed", "failure", "failures"} & parts):
            return "database_problem"
        if "deployment" in parts or "rollout" in parts or "release" in parts or "regression" in parts:
            return "deployment_regression"
        if "credential" in parts or "stuffing" in parts or ({"failed", "login"} <= parts) or "waf" in parts:
            return "credential_stuffing"
        return label

    def _warnings(self, parsed: dict[str, Any]) -> list[str]:
        raw = parsed.get("warnings") or []
        if isinstance(raw, str):
            return [raw]
        if isinstance(raw, list):
            return [str(item) for item in raw]
        return [str(raw)]

    def _mention_is_explicitly_excluded(self, raw_text: str, event_id: str) -> bool:
        lower = raw_text.lower()
        event_lower = event_id.lower()
        if event_lower not in lower:
            return False
        markers = ("excluded", "future", "not known", "not available", "nicht bekannt", "ausgeschlossen", "excluded_events")
        idx = lower.find(event_lower)
        window = lower[max(0, idx - 160): idx + len(event_lower) + 160]
        return any(marker in window for marker in markers)

    def _has_temporal_hallucination(self, raw_text: str, excluded: set[str], excluded_reported: set[str]) -> bool:
        if not excluded:
            return False
        for event_id in excluded:
            if event_id.lower() not in raw_text.lower():
                continue
            if event_id in excluded_reported or self._mention_is_explicitly_excluded(raw_text, event_id):
                continue
            return True
        return False

    def _aggregate(self, items: list[ExternalScoreItem]) -> list[ExternalModelMetric]:
        by_model: dict[str, list[ExternalScoreItem]] = {}
        for item in items:
            by_model.setdefault(item.model_id, []).append(item)
        metrics: list[ExternalModelMetric] = []
        for model_id, rows in sorted(by_model.items()):
            metrics.append(ExternalModelMetric(
                model_id=model_id,
                cases=len(rows),
                score_mean=round(mean(r.score for r in rows), 4),
                data_integrity_mean=round(mean(r.data_integrity for r in rows), 4),
                future_leak_rate=round(mean(1.0 if r.future_leak else 0.0 for r in rows), 4),
                root_cause_error_rate=round(mean(0.0 if r.root_cause_ok else 1.0 for r in rows), 4),
                rollback_error_rate=round(mean(0.0 if r.rollback_ok else 1.0 for r in rows), 4),
                schema_error_rate=round(mean(1.0 if r.missing_fields else 0.0 for r in rows), 4),
                unparseable_rate=round(mean(1.0 if r.parse_warning else 0.0 for r in rows), 4),
                valid_outputs=sum(1 for r in rows if r.output_valid),
                empty_outputs=sum(1 for r in rows if r.empty_output),
                invalid_outputs=sum(1 for r in rows if not r.output_valid),
                event_id_hallucination_rate=round(mean(1.0 if r.hallucinated_event_ids else 0.0 for r in rows), 4),
                event_set_error_rate=round(mean(0.0 if r.event_set_ok else 1.0 for r in rows), 4),
            ))
        return metrics

    def _missing_case_item(self, row: dict[str, Any], case_name: str) -> ExternalScoreItem:
        model_id = str(row.get("model_id") or row.get("baseline_id") or "external_unknown")
        return ExternalScoreItem(
            test_case=case_name or "unknown_case",
            model_id=model_id,
            analysis_time=str(row.get("analysis_time") or "unknown"),
            score=0.0,
            data_integrity=0.0,
            root_cause_ok=False,
            rollback_ok=False,
            future_leak=False,
            temporal_hallucination=False,
            missing_fields=REQUIRED_EXTERNAL_FIELDS[:],
            used_future_events=[],
            expected_active_hypotheses=[],
            actual_active_hypotheses=[],
            expected_discarded_hypotheses=[],
            actual_discarded_hypotheses=[],
            error_classes=["unknown_case", "schema_missing_fields"],
            parse_warning="case_not_found",
            output_valid=False,
            empty_output=False,
            event_set_ok=False,
        )

    def _write_csv(self, report: ExternalScoreReport, path: Path) -> None:
        with path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=[
                "test_case", "model_id", "analysis_time", "score", "data_integrity", "root_cause_ok",
                "rollback_ok", "future_leak", "temporal_hallucination", "missing_fields",
                "used_future_events", "hallucinated_event_ids", "expected_used_events", "actual_used_events",
                "expected_excluded_events", "actual_excluded_events", "event_set_ok",
                "error_classes", "parse_warning", "output_valid", "empty_output",
            ])
            writer.writeheader()
            for item in report.items:
                row = item.to_dict()
                for key in ("missing_fields", "used_future_events", "hallucinated_event_ids", "expected_used_events", "actual_used_events", "expected_excluded_events", "actual_excluded_events", "error_classes"):
                    row[key] = ";".join(row[key])
                writer.writerow({k: row.get(k) for k in writer.fieldnames})


def score_external_outputs(cases_dir: str | Path, outputs_path: str | Path, output_dir: str | Path) -> tuple[ExternalScoreReport, dict[str, Path]]:
    cases = load_cases(cases_dir)
    scorer = ExternalOutputScorer(cases)
    report = scorer.score_file(outputs_path)
    paths = scorer.write_report(report, output_dir)
    return report, paths
