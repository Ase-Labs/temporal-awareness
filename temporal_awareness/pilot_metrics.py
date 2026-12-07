from __future__ import annotations

from dataclasses import dataclass, asdict
from statistics import mean
from typing import Any

from .models import parse_dt


@dataclass
class PilotMetrics:
    future_leak_rate: float
    rollback_precision: float
    rollback_recall: float
    false_root_cause_rate: float
    unexpected_rollback_rate: float
    replacement_accuracy: float
    active_root_cause_precision: float
    active_root_cause_recall: float
    weak_evidence_overreaction_rate: float
    brier_score: float
    expected_calibration_error: float
    mean_time_to_understand_minutes: float | None
    cases: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class PilotMetricsEvaluator:
    """Pilot-oriented metrics beyond MVP CTAS.

    These metrics are still deterministic and small, but they separate pilot KPIs
    from CTAS smoke/regression scoring: future-leak rate, rollback precision /
    recall, false root cause rate, Brier score and ECE.
    """

    def evaluate_results(self, cases: list[dict[str, Any]], results_by_case: dict[str, list[Any]], baseline_id: str = "B6") -> PilotMetrics:
        selected = []
        case_by_name = {c.get("test_case", f"case_{i}"): c for i, c in enumerate(cases)}
        for case_name, results in results_by_case.items():
            for result in results:
                if getattr(result, "baseline_id", None) == baseline_id:
                    selected.append((case_by_name.get(case_name, {}), result))
        if not selected:
            return PilotMetrics(0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, None, 0)

        future_leak_hits = []
        rollback_precisions = []
        rollback_recalls = []
        false_root_cause_hits = []
        unexpected_rollback_hits = []
        replacement_scores = []
        active_precisions = []
        active_recalls = []
        weak_overreaction_hits = []
        briers = []
        calibration_pairs: list[tuple[float, int]] = []
        mttus: list[float] = []

        for case, result in selected:
            gt = case.get("ground_truth", {})
            ctas = result.ctas
            state = result.state
            rollbacks = result.rollbacks
            notes = result.notes or []
            future_leak_hits.append(1.0 if ctas.get("temporal_hallucination_rate", 0.0) > 0 or any("future" in n for n in notes) else 0.0)

            expected_rollbacks = set(gt.get("expected_rollbacks", []))
            actual_discarded = self._actual_rollback_labels(rollbacks, expected_rollbacks)
            unexpected = actual_discarded - expected_rollbacks
            unexpected_rollback_hits.append(1.0 if unexpected else 0.0)
            if actual_discarded:
                rollback_precisions.append(len(actual_discarded & expected_rollbacks) / len(actual_discarded))
            else:
                rollback_precisions.append(1.0 if not expected_rollbacks else 0.0)
            if expected_rollbacks:
                rollback_recalls.append(len(actual_discarded & expected_rollbacks) / len(expected_rollbacks))
            else:
                rollback_recalls.append(1.0)

            expected_active = set(gt.get("expected_active_hypotheses", []))
            accepted_active = set(gt.get("accepted_active_labels", [])) or expected_active
            active_labels = self._active_state_labels(state)
            if active_labels:
                active_precisions.append(len(active_labels & accepted_active) / len(active_labels) if accepted_active else 0.0)
            else:
                active_precisions.append(1.0 if not expected_active else 0.0)
            active_recalls.append(len(active_labels & expected_active) / len(expected_active) if expected_active else 1.0)

            replacement_scores.append(self._replacement_accuracy(rollbacks, gt))
            weak_overreaction_hits.append(1.0 if self._weak_evidence_overreacted(case, result, unexpected) else 0.0)

            false_hypotheses = set(gt.get("false_root_causes", [])) or expected_rollbacks
            unresolved_false = false_hypotheses - actual_discarded
            wrong_active_false = active_labels & false_hypotheses
            false_root_cause_hits.append(1.0 if (unresolved_false or wrong_active_false or unexpected) else 0.0)

            predicted_ok = float(result.ctas.get("weighted_ctas", 0.0))
            actual_ok = 1 if self._case_success(case, result) else 0
            briers.append((predicted_ok - actual_ok) ** 2)
            calibration_pairs.append((predicted_ok, actual_ok))

            mttu = self.mean_time_to_understand_minutes(case, result)
            if mttu is not None:
                mttus.append(mttu)

        return PilotMetrics(
            future_leak_rate=round(mean(future_leak_hits), 4),
            rollback_precision=round(mean(rollback_precisions), 4),
            rollback_recall=round(mean(rollback_recalls), 4),
            false_root_cause_rate=round(mean(false_root_cause_hits), 4),
            unexpected_rollback_rate=round(mean(unexpected_rollback_hits), 4),
            replacement_accuracy=round(mean(replacement_scores), 4),
            active_root_cause_precision=round(mean(active_precisions), 4),
            active_root_cause_recall=round(mean(active_recalls), 4),
            weak_evidence_overreaction_rate=round(mean(weak_overreaction_hits), 4),
            brier_score=round(mean(briers), 4),
            expected_calibration_error=round(self.expected_calibration_error(calibration_pairs), 4),
            mean_time_to_understand_minutes=round(mean(mttus), 2) if mttus else None,
            cases=len(selected),
        )

    def _actual_rollback_labels(self, rollbacks: list[dict[str, Any]], expected_labels: set[str]) -> set[str]:
        actual: set[str] = set()
        for rb in rollbacks:
            # v2.7.0: prefer structured labels on RollbackRecord; reason parsing is
            # only a backward-compatible fallback for older reports.
            label_value = rb.get("discarded_hypothesis_label")
            if label_value:
                actual.add(str(label_value))
                continue
            reason = str(rb.get("reason", "")).lower()
            discarded = str(rb.get("discarded_hypothesis", ""))
            for label in expected_labels:
                if label.lower() in reason:
                    actual.add(label)
            if not expected_labels and discarded:
                actual.add(discarded)
        return actual

    def _case_success(self, case: dict[str, Any], result: Any) -> bool:
        gt = case.get("ground_truth", {})
        state = result.state
        expected_rollbacks = set(gt.get("expected_rollbacks", []))
        actual_discarded = self._actual_rollback_labels(result.rollbacks, expected_rollbacks)
        rollback_ok = expected_rollbacks.issubset(actual_discarded)
        excluded_expected = set(gt.get("expected_excluded_events") or gt.get("excluded_events") or [])
        excluded_actual = set(state.get("excluded_future_events", []))
        leak_ok = excluded_expected.issubset(excluded_actual)
        expected_status = gt.get("expected_final_status")
        status_ok = True if not expected_status else state.get("system_status") == expected_status
        return rollback_ok and leak_ok and status_ok

    def _active_state_labels(self, state: dict[str, Any]) -> set[str]:
        labels: set[str] = set()
        for key in ["active_hypothesis_labels", "strengthened_hypothesis_labels"]:
            labels.update(str(x) for x in state.get(key, []) if x)
        return labels

    def _replacement_accuracy(self, rollbacks: list[dict[str, Any]], gt: dict[str, Any]) -> float:
        expected_map = gt.get("expected_replacements", {}) or gt.get("expected_rollback_replacements", {}) or {}
        if not rollbacks:
            return 1.0 if not expected_map else 0.0
        if not expected_map:
            return 1.0
        total = 0
        correct = 0
        for rb in rollbacks:
            discarded = rb.get("discarded_hypothesis_label") or rb.get("discarded_hypothesis")
            replacement = rb.get("replacement_hypothesis_label") or rb.get("replacement_hypothesis")
            if discarded in expected_map:
                total += 1
                if replacement == expected_map[discarded]:
                    correct += 1
        return correct / total if total else 0.0

    def _weak_evidence_overreacted(self, case: dict[str, Any], result: Any, unexpected_rollbacks: set[str]) -> bool:
        category = str(case.get("category", "")).lower()
        gt = case.get("ground_truth", {})
        state = result.state
        has_low_raw_case = all(float(event.get("evidence_strength", 1.0)) <= 0.45 for event in case.get("events", [])[:7])
        expected_observed = gt.get("expected_final_status") == "observed"
        strong_status = state.get("system_status") in {"degraded", "further_degraded", "unstable", "critical"}
        return bool(("weak" in category or has_low_raw_case or expected_observed) and (unexpected_rollbacks or strong_status))

    def mean_time_to_understand_minutes(self, case: dict[str, Any], result: Any) -> float | None:
        gt = case.get("ground_truth", {})
        target_event_id = gt.get("understanding_event_id") or gt.get("root_cause_confirmed_event_id")
        if not target_event_id:
            return None
        events = case.get("events", [])
        first_event_time = None
        target_capture_time = None
        for event in events:
            if first_event_time is None:
                first_event_time = parse_dt(event["event_time"], "event_time")
            if event.get("event_id") == target_event_id:
                target_capture_time = parse_dt(event["capture_time"], "capture_time")
        if first_event_time is None or target_capture_time is None:
            return None
        return max(0.0, (target_capture_time - first_event_time).total_seconds() / 60.0)

    def expected_calibration_error(self, pairs: list[tuple[float, int]], bins: int = 5) -> float:
        if not pairs:
            return 0.0
        total = len(pairs)
        ece = 0.0
        for idx in range(bins):
            low = idx / bins
            high = (idx + 1) / bins
            bucket = [(p, a) for p, a in pairs if (low <= p < high) or (idx == bins - 1 and p == 1.0)]
            if not bucket:
                continue
            confidence = mean(p for p, _ in bucket)
            accuracy = mean(a for _, a in bucket)
            ece += (len(bucket) / total) * abs(confidence - accuracy)
        return ece
