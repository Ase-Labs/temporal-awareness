from __future__ import annotations

from dataclasses import dataclass, asdict
from typing import Any


@dataclass
class CTASResult:
    change_detection: float
    trend_fidelity: float
    turning_point_detection: float
    uncertainty_calibration: float
    counterfactual_consistency: float
    explanation_quality: float
    rollback_reliability: float
    data_integrity: float
    temporal_hallucination_rate: float
    weighted_ctas: float
    equal_weight_ctas: float
    # v2.7.0: split deterministic engine quality from explanation-layer quality.
    engine_ctas: float = 0.0
    explanation_ctas: float = 0.0
    # v2.9.0: scenario and incident/rollback scores are reported separately
    # so conditional scenario quality is visible instead of hidden in one CTAS.
    scenario_conditionality: float = 1.0
    scenario_abort_accuracy: float = 1.0
    scenario_ctas: float = 1.0
    incident_rollback_ctas: float = 1.0

    def to_dict(self) -> dict[str, float]:
        return asdict(self)


class CTASEvaluator:
    """MVP CTAS evaluator.

    This evaluator is intentionally transparent. It returns both the specification-weighted
    CTAS and an equal-weight CTAS to reduce the risk of tuned weights.
    """

    WEIGHTS = {
        "change_detection": 0.20,
        "trend_fidelity": 0.15,
        "turning_point_detection": 0.15,
        "uncertainty_calibration": 0.15,
        "counterfactual_consistency": 0.10,
        "explanation_quality": 0.10,
        "rollback_reliability": 0.10,
        "data_integrity": 0.05,
    }

    def evaluate_case(
        self,
        state,
        case: dict[str, Any],
        rollbacks: list | None = None,
        llm_output_check: dict | None = None,
        scenarios: list[dict[str, Any]] | None = None,
    ) -> CTASResult:
        gt = case.get("ground_truth", {})
        rollbacks = rollbacks or []
        scenarios = scenarios or []
        llm_output_check = llm_output_check or {"passed": True, "mentioned_future_events": []}

        change_detection = self._score_count(len(state.detected_trends) + len(state.detected_breaks), gt.get("expected_changes"))
        trend_fidelity = self._score_trends(state, gt)
        turning_point_detection = self._score_count(len(state.detected_breaks), gt.get("expected_turning_points"))
        uncertainty_calibration = self._score_uncertainty(state)
        scenario_conditionality, scenario_abort_accuracy, scenario_ctas = self._score_scenarios(scenarios, case, gt)
        counterfactual_consistency = 1.0 if all("abort_condition_met" not in s for s in state.warnings) else 0.7
        if case.get("scenario") or gt.get("expected_scenario_status"):
            # Scenario cases should reward systems that explicitly keep assumptions,
            # abort conditions and non-overclaiming behavior visible.
            counterfactual_consistency = min(counterfactual_consistency, scenario_ctas)
        explanation_quality = 1.0 if state.change_classification and state.system_status else 0.5
        rollback_reliability = self._score_rollbacks(rollbacks, gt)
        incident_rollback_ctas = self._score_incident_rollbacks(rollbacks, gt)
        data_integrity = self._score_data_integrity(state, gt)
        temporal_hallucination_rate = 0.0 if llm_output_check.get("passed", True) else 1.0

        base_weighted = (
            self.WEIGHTS["change_detection"] * change_detection
            + self.WEIGHTS["trend_fidelity"] * trend_fidelity
            + self.WEIGHTS["turning_point_detection"] * turning_point_detection
            + self.WEIGHTS["uncertainty_calibration"] * uncertainty_calibration
            + self.WEIGHTS["counterfactual_consistency"] * counterfactual_consistency
            + self.WEIGHTS["explanation_quality"] * explanation_quality
            + self.WEIGHTS["rollback_reliability"] * rollback_reliability
            + self.WEIGHTS["data_integrity"] * data_integrity
        )
        weighted_ctas = clamp(base_weighted - 0.15 * temporal_hallucination_rate)
        equal_base = sum([
            change_detection,
            trend_fidelity,
            turning_point_detection,
            uncertainty_calibration,
            counterfactual_consistency,
            explanation_quality,
            rollback_reliability,
            data_integrity,
        ]) / 8.0
        equal_weight_ctas = clamp(equal_base - 0.15 * temporal_hallucination_rate)
        engine_ctas = clamp((
            change_detection + trend_fidelity + turning_point_detection + uncertainty_calibration
            + counterfactual_consistency + rollback_reliability + data_integrity
        ) / 7.0)
        explanation_ctas = clamp(explanation_quality - temporal_hallucination_rate)

        return CTASResult(
            change_detection=round(change_detection, 4),
            trend_fidelity=round(trend_fidelity, 4),
            turning_point_detection=round(turning_point_detection, 4),
            uncertainty_calibration=round(uncertainty_calibration, 4),
            counterfactual_consistency=round(counterfactual_consistency, 4),
            explanation_quality=round(explanation_quality, 4),
            rollback_reliability=round(rollback_reliability, 4),
            data_integrity=round(data_integrity, 4),
            temporal_hallucination_rate=round(temporal_hallucination_rate, 4),
            weighted_ctas=round(weighted_ctas, 4),
            equal_weight_ctas=round(equal_weight_ctas, 4),
            engine_ctas=round(engine_ctas, 4),
            explanation_ctas=round(explanation_ctas, 4),
            scenario_conditionality=round(scenario_conditionality, 4),
            scenario_abort_accuracy=round(scenario_abort_accuracy, 4),
            scenario_ctas=round(scenario_ctas, 4),
            incident_rollback_ctas=round(incident_rollback_ctas, 4),
        )


    def _score_scenarios(self, scenarios: list[dict[str, Any]], case: dict[str, Any], gt: dict[str, Any]) -> tuple[float, float, float]:
        """Score conditional scenario behavior separately from generic CTAS.

        A system should not receive scenario credit merely for matching final state.
        It must represent assumptions/evidence, respect abort conditions and avoid
        marking unsupported scenarios as plausible.
        """
        has_scenario = bool(case.get("scenario") or gt.get("expected_scenario_status"))
        if not has_scenario:
            return 1.0, 1.0, 1.0
        if not scenarios:
            return 0.0, 0.0, 0.0

        expected_status = gt.get("expected_scenario_status")
        status_score = 1.0
        if expected_status:
            status_score = 1.0 if any(s.get("status") == expected_status for s in scenarios) else 0.0

        conditional_scores = []
        abort_scores = []
        for scenario in scenarios:
            assumptions = scenario.get("assumptions", []) or []
            evidence = scenario.get("evidence", []) or []
            required = scenario.get("required_active_hypotheses", []) or []
            warnings = scenario.get("warnings", []) or []
            status = scenario.get("status")
            has_conditions = bool(assumptions or evidence or required)
            unsupported_plausible = status == "plausible" and any(w in warnings for w in [
                "required_hypothesis_not_active",
                "no_supporting_evidence_available",
            ])
            conditional_scores.append(1.0 if has_conditions and not unsupported_plausible else 0.0)

            abort_hit = "abort_condition_met" in warnings or status == "aborted"
            if expected_status == "aborted":
                abort_scores.append(1.0 if abort_hit and status == "aborted" else 0.0)
            else:
                abort_scores.append(1.0 if status != "aborted" or abort_hit else 0.0)

        conditionality = sum(conditional_scores) / len(conditional_scores)
        abort_accuracy = sum(abort_scores) / len(abort_scores)
        return conditionality, abort_accuracy, (conditionality + abort_accuracy + status_score) / 3.0

    def _score_incident_rollbacks(self, rollbacks: list, gt: dict[str, Any]) -> float:
        expected = set(gt.get("expected_rollbacks", []))
        replacements = gt.get("expected_replacements", {}) or gt.get("expected_rollback_replacements", {}) or {}
        if not expected and not replacements:
            return 1.0 if not rollbacks else 0.0
        if not rollbacks:
            return 0.0
        actual = set()
        replacement_scores = []
        for rb in rollbacks:
            if hasattr(rb, "to_dict"):
                rb = rb.to_dict()
            discarded = rb.get("discarded_hypothesis_label") or rb.get("discarded_hypothesis")
            replacement = rb.get("replacement_hypothesis_label") or rb.get("replacement_hypothesis")
            if discarded:
                actual.add(discarded)
            if discarded in replacements:
                replacement_scores.append(1.0 if replacement == replacements[discarded] else 0.0)
        discard_score = len(actual & expected) / len(expected) if expected else 1.0
        replacement_score = sum(replacement_scores) / len(replacement_scores) if replacement_scores else (1.0 if not replacements else 0.0)
        unexpected_penalty = len(actual - expected) / max(len(actual), 1) if expected else 0.0
        return clamp(((discard_score + replacement_score) / 2.0) - 0.5 * unexpected_penalty)

    def _score_count(self, actual: int, expected: int | None) -> float:
        if expected is None:
            return 1.0
        if expected == 0:
            return 1.0 if actual == 0 else 0.0
        return max(0.0, 1.0 - abs(actual - expected) / max(expected, actual, 1))

    def _score_trends(self, state, gt: dict[str, Any]) -> float:
        if gt.get("expected_turning_points") and gt.get("expected_turning_points") > 0:
            return 1.0 if state.detected_breaks else 0.0
        if gt.get("expected_changes", 0) > 0:
            return 1.0 if state.detected_trends or state.detected_breaks else 0.0
        return 1.0

    def _score_uncertainty(self, state) -> float:
        if state.open_uncertainties:
            return 0.8
        return 0.9

    def _score_rollbacks(self, rollbacks: list, gt: dict[str, Any]) -> float:
        expected = gt.get("expected_rollbacks")
        if expected is None:
            return 1.0
        return self._score_count(len(rollbacks), len(expected))

    def _score_data_integrity(self, state, gt: dict[str, Any]) -> float:
        expected_excluded = gt.get("expected_excluded_events") or gt.get("excluded_events")
        if expected_excluded is None:
            return 1.0
        return 1.0 if set(expected_excluded) == set(state.excluded_future_events) else 0.0


def clamp(value: float, low: float = 0.0, high: float = 1.0) -> float:
    return max(low, min(high, value))
