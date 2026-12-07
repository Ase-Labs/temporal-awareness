from __future__ import annotations

import hashlib

from .contradiction_engine import ContradictionDecision, ContradictionEngine
from .domain_registry import DomainRegistry, get_domain_registry
from .knowledge.hypothesis_templates import (
    all_hypothesis_templates,
    normalize_hypothesis_label,
    normalize_observation,
    template_for,
)
from .models import DEFAULT_STREAM_ID, Hypothesis, TemporalEvent, clamp, normalize_stream_id
from .rollback_engine import RollbackEngine


class HypothesisManager:
    """Tracks hypotheses with deterministic support/contradiction evidence.

    v2.2 moves the contradiction logic into ContradictionEngine and keeps
    cumulative contradiction pressure on each hypothesis. This reduces dependence
    on one perfect LLM extraction and allows suspended/candidate states.
    """

    def __init__(
        self,
        rollback_engine: RollbackEngine | None = None,
        contradiction_engine: ContradictionEngine | None = None,
        stream_id: str = DEFAULT_STREAM_ID,
        registry: DomainRegistry | None = None,
    ) -> None:
        self.stream_id = normalize_stream_id(stream_id)
        self.registry = registry or getattr(contradiction_engine, "registry", None) or get_domain_registry()
        self.hypotheses: dict[str, Hypothesis] = {}
        self.label_to_id: dict[str, str] = {}
        self.rollback_engine = rollback_engine or RollbackEngine()
        self.contradiction_engine = contradiction_engine or ContradictionEngine(self.registry)
        self.rollbacks = []
        self.contradiction_decisions: list[ContradictionDecision] = []
        self._counter = 0

    def get_or_create(self, label: str, description: str | None = None, initial_confidence: float = 0.50) -> Hypothesis:
        label = self.normalize_label(label)
        if label in self.label_to_id:
            return self.hypotheses[self.label_to_id[label]]
        self._counter += 1
        template = template_for(label, self.registry)
        if self.stream_id == DEFAULT_STREAM_ID:
            hypothesis_id = f"H-{self._counter:03d}"
        else:
            identity = hashlib.sha256(f"{self.stream_id}\0{label}".encode("utf-8")).hexdigest()[:16].upper()
            hypothesis_id = f"H-{identity}"
        hypothesis = Hypothesis(
            hypothesis_id=hypothesis_id,
            label=label,
            description=description or (template.description if template else label.replace("_", " ")),
            confidence=initial_confidence,
            expected_observations=list(template.supports) if template else [],
            contradicting_observations=list(template.contradicts) if template else [],
            stream_id=self.stream_id,
        )
        self.hypotheses[hypothesis.hypothesis_id] = hypothesis
        self.label_to_id[label] = hypothesis.hypothesis_id
        return hypothesis

    def normalize_label(self, label: str) -> str:
        return normalize_hypothesis_label(label, self.registry)

    def infer_label_from_event(self, event: TemporalEvent) -> str | None:
        if event.causal_hypothesis:
            return self.normalize_label(event.causal_hypothesis)
        labels = self.contradiction_engine.supported_labels(event)
        if labels:
            return labels[0]
        observation = normalize_observation(event.observation_type, self.registry)
        if observation:
            for label, template in all_hypothesis_templates(self.registry).items():
                if observation in template.supports:
                    return label
            # Contradicting observations must not be converted into support by text fallback.
            if any(observation in template.contradicts for template in all_hypothesis_templates(self.registry).values()):
                return None
        text = event.content.lower()
        if any(phrase in text for phrase in ["last bleibt", "traffic bleibt", "load remains", "constant traffic", "keine traffic-spitze"]):
            return None
        if "last steigt" in text or "traffic steigt" in text or "load increase" in text or "request volume increase" in text:
            return "increased_load"
        if "netzwerk" in text or "network" in text or "paket" in text or "packet" in text:
            return "network_problem"
        if "datenbank" in text or "database" in text or "db" in text:
            return "database_problem"
        if "credential stuffing" in text or "credential-stuffing" in text or "failed login" in text or "401" in text:
            return "credential_stuffing"
        return None

    def support(self, hypothesis: Hypothesis, event: TemporalEvent, state_id: str | None = None) -> None:
        if hypothesis.status in {"discarded", "archived"}:
            return
        # v2.4.1: a hypothesis/event contribution is unique. Re-applying the
        # same event must not inflate confidence or pressure.
        if event.event_id in hypothesis.supporting_events:
            return
        hypothesis.supporting_events.append(event.event_id)
        pressure_delta = event.evidence_strength * (1.0 - 0.5 * event.uncertainty)
        hypothesis.support_pressure = clamp(hypothesis.support_pressure + pressure_delta, 0, 10)
        raw_evidence = event.raw_evidence_strength if event.raw_evidence_strength is not None else event.evidence_strength
        weak_single_signal = raw_evidence <= 0.45 and len(hypothesis.supporting_events) <= 1
        # New evidence can rehabilitate a suspended hypothesis, but discarded paths remain historical.
        if hypothesis.status == "suspended" and pressure_delta >= 0.55 and not weak_single_signal:
            hypothesis.status = "active"
        delta = 0.20 * event.evidence_strength - 0.05 * event.uncertainty + 0.05
        hypothesis.confidence = clamp(hypothesis.confidence + delta)
        # v2.9.0: one weak/correlated signal may be remembered as a hypothesis,
        # but it must not be communicated as an active root cause. This improves
        # active-root-cause precision for false-alarm timelines.
        if weak_single_signal:
            hypothesis.status = "suspended"
        elif hypothesis.status != "suspended":
            hypothesis.status = "strengthened" if hypothesis.confidence >= 0.65 else "active"
        hypothesis.last_updated_state = state_id

    def contradict(self, hypothesis: Hypothesis, event: TemporalEvent, decision: ContradictionDecision | None = None, state_id: str | None = None) -> None:
        if hypothesis.status in {"discarded", "archived"}:
            return
        score = decision.score if decision else event.evidence_strength
        # v2.4.1: a contradiction contribution is unique per hypothesis/event.
        if event.event_id in hypothesis.contradicting_events:
            return
        hypothesis.contradicting_events.append(event.event_id)
        hypothesis.contradiction_pressure = clamp(hypothesis.contradiction_pressure + score, 0, 10)
        hypothesis.last_contradiction_reason = ";".join(decision.reasons) if decision else f"event:{event.event_id}"
        delta = 0.40 * score + 0.10 * event.uncertainty
        hypothesis.confidence = clamp(hypothesis.confidence - delta)
        if hypothesis.status != "suspended":
            hypothesis.status = "contradicted" if score >= 0.70 else "weakened"
        hypothesis.last_updated_state = state_id

    def apply_event(self, event: TemporalEvent, state_id: str | None = None) -> list:
        """Updates hypotheses and returns new rollback records if triggered."""
        created_rollbacks = []

        # 1) Deterministic support from observation templates and numeric hints.
        supported_labels = self.contradiction_engine.supported_labels(event)
        inferred_label = self.infer_label_from_event(event)
        if inferred_label and inferred_label not in supported_labels:
            supported_labels.append(inferred_label)
        for label in supported_labels:
            supported = self.get_or_create(label, initial_confidence=0.52)
            self.support(supported, event, state_id=state_id)

        # 2) Deterministic contradictions from claim templates, alternatives,
        # relation semantics, and numeric evidence.
        for hypothesis in list(self.hypotheses.values()):
            if hypothesis.status in {"discarded", "archived"}:
                continue
            decision = self.contradiction_engine.evaluate(hypothesis, event)
            if decision.score > 0:
                self.contradiction_decisions.append(decision)
            if decision.is_actionable:
                self.contradict(hypothesis, event, decision=decision, state_id=state_id)
                created_rollbacks.extend(self._maybe_rollback(hypothesis, event, state_id, decision))

        # 3) Relation support remains supported for explicit structured cases.
        for relation in event.relations_to_previous_events:
            target = self.resolve_target(relation.target)
            if not target:
                continue
            rel = relation.relation.lower()
            if any(key in rel for key in ["support", "strengthens", "stützt", "staerkt", "stärkt"]):
                self.support(target, event, state_id=state_id)
        return created_rollbacks

    def _maybe_rollback(self, target: Hypothesis, event: TemporalEvent, state_id: str | None, decision: ContradictionDecision) -> list:
        if target.status in {"discarded", "archived"} or target.rollback_triggered:
            return []
        raw_evidence = event.raw_evidence_strength if event.raw_evidence_strength is not None else event.evidence_strength
        if raw_evidence <= 0.45:
            target.rollback_decision = "weak_evidence_no_rollback"
            if target.status == "contradicted":
                target.status = "weakened"
            return []

        best_alt = self.best_alternative(exclude_id=target.hypothesis_id)
        should, rollback_decision = self.rollback_engine.should_rollback(
            target,
            best_alt,
            contradiction_score=decision.score,
        )
        target.rollback_decision = rollback_decision
        if not should:
            if rollback_decision == "hypothesis_suspended":
                target.status = "suspended"
            return []
        rollback = self.rollback_engine.execute(
            discarded=target,
            replacement=best_alt,
            trigger_event_id=event.event_id,
            rollback_time=event.capture_time,
            affected_states=[state_id] if state_id else [],
            reason=(
                f"{target.label} contradicted by {event.event_id}; "
                f"decision={rollback_decision}; score={decision.score:.3f}; "
                f"source={decision.source}; reasons={decision.reasons}"
            ),
            stream_id=self.stream_id,
        )
        self.rollbacks.append(rollback)
        return [rollback]

    def resolve_target(self, target: str) -> Hypothesis | None:
        target_norm = self.normalize_label(target)
        if target in self.hypotheses:
            return self.hypotheses[target]
        if target_norm in self.label_to_id:
            return self.hypotheses[self.label_to_id[target_norm]]
        return None

    def best_alternative(self, exclude_id: str | None = None) -> Hypothesis | None:
        candidates = [
            h for h in self.hypotheses.values()
            if h.hypothesis_id != exclude_id and h.status not in {"discarded", "archived", "suspended"}
        ]
        if not candidates:
            return None
        return max(candidates, key=lambda h: h.confidence)

    def by_status(self) -> dict[str, list[Hypothesis]]:
        groups: dict[str, list[Hypothesis]] = {
            "active": [],
            "strengthened": [],
            "weakened": [],
            "contradicted": [],
            "suspended": [],
            "discarded": [],
        }
        for hypothesis in self.hypotheses.values():
            groups.setdefault(hypothesis.status, []).append(hypothesis)
        return groups

    def active(self) -> list[Hypothesis]:
        # v2.7.0: only genuinely active/strengthened hypotheses are returned
        # here. Weakened, contradicted and suspended paths have dedicated state
        # groups so they do not appear as live root-cause assumptions.
        return [h for h in self.hypotheses.values() if h.status in {"active", "strengthened"}]

    def discarded(self) -> list[Hypothesis]:
        return [h for h in self.hypotheses.values() if h.status == "discarded"]
