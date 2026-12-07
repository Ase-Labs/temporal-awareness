from __future__ import annotations

import hashlib
from datetime import datetime

from .models import DEFAULT_STREAM_ID, Hypothesis, RollbackRecord, normalize_stream_id


class RollbackEngine:
    """Automatic rollback decision logic.

    v2.2 separates four states:
    - no_rollback: contradiction too weak
    - rollback_candidate: watch closely, but keep hypothesis active/weakened
    - hypothesis_suspended: strong contradiction without mature replacement
    - rollback_confirmed: discard old path and optionally activate replacement
    """

    def __init__(self) -> None:
        self._counter = 0

    def sync_counter_from_rollbacks(self, rollbacks: list[RollbackRecord]) -> None:
        """Continue sequential rollback IDs from persisted history.

        v2.8.0 fixes the API incremental-update bug where a freshly loaded
        HypothesisManager started its RollbackEngine counter at zero and could
        generate RB-001 again. Rollbacks are part of the temporal audit trail,
        so IDs must never collide across multiple /state/update calls.
        """
        max_seen = 0
        for rollback in rollbacks:
            suffix = str(rollback.rollback_id).rsplit("-", 1)[-1]
            if suffix.isdigit():
                max_seen = max(max_seen, int(suffix))
        self._counter = max(self._counter, max_seen)

    def set_counter_floor(self, value: int) -> None:
        self._counter = max(self._counter, int(value))

    def should_rollback(
        self,
        hypothesis: Hypothesis,
        best_alternative: Hypothesis | None,
        contradiction_score: float,
    ) -> tuple[bool, str]:
        alternative_confidence = best_alternative.confidence if best_alternative else 0.0
        pressure = getattr(hypothesis, "contradiction_pressure", 0.0)
        contradiction_count = len(hypothesis.contradicting_events)

        hard_rule = (
            hypothesis.confidence < 0.35
            and alternative_confidence >= 0.60
            and contradiction_score >= 0.70
        )
        cumulative_rule = (
            hypothesis.confidence < 0.45
            and alternative_confidence >= 0.52
            and pressure >= 1.15
            and contradiction_count >= 2
        )
        emergency_rule = (
            contradiction_score >= 0.90
            and hypothesis.confidence < 0.30
        )
        suspend_rule = (
            contradiction_score >= 0.70
            and hypothesis.confidence < 0.50
            and alternative_confidence < 0.52
        )
        candidate_rule = (
            (contradiction_score >= 0.55 or pressure >= 0.70)
            and hypothesis.confidence < 0.60
        )

        if hard_rule:
            return True, "rollback_confirmed"
        if cumulative_rule:
            return True, "rollback_confirmed_by_cumulative_contradiction"
        if emergency_rule:
            return True, "rollback_confirmed_by_extreme_contradiction"
        if suspend_rule:
            return False, "hypothesis_suspended"
        if candidate_rule:
            return False, "rollback_candidate"
        return False, "no_rollback"

    def execute(
        self,
        discarded: Hypothesis,
        replacement: Hypothesis | None,
        trigger_event_id: str,
        rollback_time: datetime,
        affected_states: list[str],
        reason: str,
        stream_id: str = DEFAULT_STREAM_ID,
    ) -> RollbackRecord:
        self._counter += 1
        stream_id = normalize_stream_id(stream_id)
        discarded.status = "discarded"
        discarded.rollback_triggered = True
        discarded.rollback_reason = reason
        if replacement and replacement.status != "discarded":
            replacement.status = "active"
        if stream_id == DEFAULT_STREAM_ID:
            rollback_id = f"RB-{self._counter:03d}"
        else:
            semantic = "\0".join([
                stream_id,
                discarded.label,
                replacement.label if replacement else "",
                trigger_event_id,
                rollback_time.isoformat(),
            ])
            rollback_id = f"RB-{hashlib.sha256(semantic.encode('utf-8')).hexdigest()[:16].upper()}"
        return RollbackRecord(
            rollback_id=rollback_id,
            discarded_hypothesis=discarded.hypothesis_id,
            replacement_hypothesis=replacement.hypothesis_id if replacement else None,
            trigger_event=trigger_event_id,
            rollback_time=rollback_time,
            reason=reason,
            affected_states=affected_states,
            historical_record_preserved=True,
            discarded_hypothesis_label=discarded.label,
            replacement_hypothesis_label=replacement.label if replacement else None,
            stream_id=stream_id,
        )
