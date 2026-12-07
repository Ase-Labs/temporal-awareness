from __future__ import annotations

from typing import Iterable

from .models import Scenario, TemporalEvent, TemporalState, clamp


class ScenarioEngine:
    """Controlled scenario evaluator.

    Scenarios are not predictions. They are conditional paths and become plausible only
    when their assumptions, required hypotheses, evidence, and abort conditions pass.
    """

    def __init__(self) -> None:
        self.scenarios: dict[str, Scenario] = {}

    def add_scenario(self, scenario: Scenario | dict) -> Scenario:
        if isinstance(scenario, dict):
            scenario = Scenario(**scenario)
        self.scenarios[scenario.scenario_id] = scenario
        return scenario

    def evaluate(self, state: TemporalState, allowed_events: Iterable[TemporalEvent]) -> list[Scenario]:
        allowed_events = list(allowed_events)
        allowed_ids = {event.event_id for event in allowed_events}
        numeric = merge_numeric(allowed_events)
        results = []
        for scenario in self.scenarios.values():
            warnings = []
            active_like = set(state.active_hypotheses) | set(getattr(state, "strengthened_hypotheses", [])) | set(state.current_assumptions)
            active_hyp_ok = all(h in active_like for h in scenario.required_active_hypotheses)
            evidence_available = [event_id for event_id in scenario.evidence if event_id in allowed_ids]
            evidence_ok = not scenario.evidence or len(evidence_available) > 0
            abort_hit = [cond for cond in scenario.abort_conditions if condition_matches(cond, numeric)]
            if not active_hyp_ok:
                warnings.append("required_hypothesis_not_active")
            if not evidence_ok:
                warnings.append("no_supporting_evidence_available")
            if abort_hit:
                warnings.append("abort_condition_met")

            score = 0.25
            if active_hyp_ok:
                score += 0.30
            if evidence_ok:
                score += 0.25
            if not abort_hit:
                score += 0.20
            scenario.plausibility_score = round(clamp(score), 3)
            scenario.warnings = warnings
            if abort_hit:
                scenario.status = "aborted"
            elif score >= 0.70:
                scenario.status = "plausible"
            elif score >= 0.45:
                scenario.status = "candidate"
            else:
                scenario.status = "inactive"
            results.append(scenario)
        return results


def merge_numeric(events: list[TemporalEvent]) -> dict[str, float]:
    merged = {}
    for event in events:
        merged.update(event.numeric_values)
    return merged


def condition_matches(condition: dict, numeric: dict[str, float]) -> bool:
    metric = condition.get("metric")
    op = condition.get("op")
    value = condition.get("value")
    if metric not in numeric or value is None:
        return False
    current = numeric[metric]
    if op == "<":
        return current < value
    if op == "<=":
        return current <= value
    if op == ">":
        return current > value
    if op == ">=":
        return current >= value
    if op == "==":
        return current == value
    return False
