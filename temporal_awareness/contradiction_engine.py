from __future__ import annotations

from dataclasses import dataclass, field

from .domain_registry import DomainRegistry, get_domain_registry
from .knowledge.hypothesis_templates import all_hypothesis_templates, normalize_observation, template_for
from .models import Hypothesis, TemporalEvent, clamp


@dataclass
class ContradictionDecision:
    """Deterministic contradiction decision for one event/hypothesis pair.

    v2.2 makes contradiction evidence explicit instead of hiding it in the
    HypothesisManager. The LLM may provide an observation_type, but this engine
    can also infer contradictions from numeric fields and relation semantics.
    """

    hypothesis_id: str
    event_id: str
    score: float = 0.0
    source: str = "none"
    reasons: list[str] = field(default_factory=list)

    @property
    def is_strong(self) -> bool:
        return self.score >= 0.70

    @property
    def is_actionable(self) -> bool:
        return self.score >= 0.50

    def to_dict(self) -> dict:
        return {
            "hypothesis_id": self.hypothesis_id,
            "event_id": self.event_id,
            "score": round(self.score, 4),
            "source": self.source,
            "reasons": list(self.reasons),
        }


class ContradictionEngine:
    """Template + numeric + relation based contradiction detector.

    The design goal is: a missed LLM relation must not prevent rollback when a
    canonical observation or numeric pattern already contradicts the hypothesis.
    """

    def __init__(self, registry: DomainRegistry | None = None) -> None:
        self.registry = registry or get_domain_registry()

    def event_observations(self, event: TemporalEvent) -> list[str]:
        observations: list[str] = []
        for obs in [event.observation_type, *(event.observation_types or [])]:
            normalized = normalize_observation(obs, self.registry)
            if normalized and normalized not in observations:
                observations.append(normalized)
        return observations

    def evaluate(self, hypothesis: Hypothesis, event: TemporalEvent) -> ContradictionDecision:
        decision = ContradictionDecision(hypothesis_id=hypothesis.hypothesis_id, event_id=event.event_id)
        observations = self.event_observations(event)
        label = hypothesis.label
        template = template_for(label, self.registry)

        # 1) Explicit template contradiction: any canonical observation directly contradicts claim.
        for observation in observations:
            if observation in set(hypothesis.contradicting_observations):
                self._raise(decision, event.evidence_strength, "template", f"observation:{observation}:contradicts:{label}")

        # 2) Relations can still express contradiction in already structured cases.
        for relation in event.relations_to_previous_events:
            rel = relation.relation.lower()
            target = relation.target.lower().replace(" ", "_")
            if any(k in rel for k in ["contradict", "widerlegt", "weakens", "schwächt", "schwaecht"]):
                if target in {hypothesis.hypothesis_id.lower(), hypothesis.label.lower()}:
                    self._raise(decision, max(0.70, event.evidence_strength), "relation", f"relation:{relation.relation}:target:{relation.target}")

        # 3) Alternative-support evidence can weaken this hypothesis when the
        # template declares the alternative as competing.
        if template and observations:
            for alt_label in template.alternatives:
                alt_template = all_hypothesis_templates(self.registry).get(alt_label)
                for observation in observations:
                    if alt_template and observation in alt_template.supports:
                        self._raise(
                            decision,
                            max(0.55, event.evidence_strength * 0.85),
                            "alternative_support",
                            f"observation:{observation}:supports_alternative:{alt_label}",
                        )

        # 4) Numeric contradiction patterns. These work even when the extractor
        # did not provide observation_type.
        numeric_score, numeric_reasons = self.numeric_contradiction_score(hypothesis, event)
        if numeric_score > 0:
            self._raise(decision, numeric_score, "numeric", *numeric_reasons)

        decision.score = clamp(decision.score)
        return decision

    def supported_labels(self, event: TemporalEvent) -> list[str]:
        observations = self.event_observations(event)
        labels = []
        for observation in observations:
            for label, template in all_hypothesis_templates(self.registry).items():
                if observation in template.supports:
                    labels.append(label)
        # numeric-only support hints
        keys = set(event.numeric_values)
        if "packet_loss_previous" in keys and "packet_loss_current" in keys:
            previous = event.numeric_values.get("packet_loss_previous", 0.0)
            current = event.numeric_values.get("packet_loss_current", 0.0)
            if current > max(previous * 1.25, previous + 0.005):
                labels.append("network_problem")
        elif "packet_loss_current" in keys and event.numeric_values.get("packet_loss_current", 0.0) > 0.02:
            labels.append("network_problem")
        if any(k.startswith("db_") or k.startswith("query_") for k in keys):
            labels.append("database_problem")
        return list(dict.fromkeys(labels))

    def numeric_contradiction_score(self, hypothesis: Hypothesis, event: TemporalEvent) -> tuple[float, list[str]]:
        values = event.numeric_values
        reasons: list[str] = []
        score = 0.0

        if hypothesis.label == "increased_load":
            # Traffic/request volume constant while degradation continues contradicts a load-root-cause.
            for prev_key, current_key in [
                ("traffic_previous", "traffic_current"),
                ("request_volume_previous", "request_volume_current"),
                ("load_previous", "load_current"),
            ]:
                if prev_key in values and current_key in values and values[prev_key] != 0:
                    ratio = values[current_key] / values[prev_key]
                    if 0.95 <= ratio <= 1.05:
                        score = max(score, max(0.65, event.evidence_strength * 0.95))
                        reasons.append(f"numeric:{prev_key}->{current_key}:constant")
            # Network packet loss increase is an alternative path against load explanation.
            if "packet_loss_previous" in values and "packet_loss_current" in values:
                if values["packet_loss_current"] > values["packet_loss_previous"]:
                    score = max(score, max(0.60, event.evidence_strength * 0.90))
                    reasons.append("numeric:packet_loss_increase:alternative_to_load")

        if hypothesis.label == "network_problem":
            if "packet_loss_previous" in values and "packet_loss_current" in values:
                if values["packet_loss_current"] <= max(0.02, values["packet_loss_previous"]):
                    score = max(score, max(0.55, event.evidence_strength * 0.75))
                    reasons.append("numeric:packet_loss_not_increasing")

        if hypothesis.label == "database_problem":
            db_error_keys = [k for k in values if k.startswith("db_") and k.endswith("_failed")]
            if db_error_keys and all(values[k] == 0 for k in db_error_keys):
                score = max(score, max(0.55, event.evidence_strength * 0.70))
                reasons.append("numeric:db_failures_absent")

        return clamp(score), reasons

    def _raise(self, decision: ContradictionDecision, score: float, source: str, *reasons: str) -> None:
        if score > decision.score:
            decision.score = score
            decision.source = source
        decision.reasons.extend([r for r in reasons if r])
