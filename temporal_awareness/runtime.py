from __future__ import annotations

"""Runtime helpers for resuming an exact persisted temporal state.

The current-hypotheses table is a convenient projection, not historical truth.
Incremental processing therefore resumes from hypothesis versions attached to
the selected parent state and only loads rollback records visible to that state.
"""

from .hypothesis_manager import HypothesisManager
from .models import Hypothesis, TemporalState, normalize_stream_id
from .storage import SQLiteRepository


def hypotheses_for_state(repository: SQLiteRepository, state: TemporalState) -> list[Hypothesis]:
    versions = repository.list_hypothesis_versions(
        state_id=state.state_id,
        stream_id=state.stream_id,
    )
    if versions:
        return [Hypothesis(**version.payload) for version in versions]

    # Migration fallback for states created before hypothesis snapshots existed.
    # Only reconstruct labels recorded by the state itself. Reading the latest
    # projection here would leak later knowledge into a historical continuation.
    groups = [
        (state.active_hypotheses, state.active_hypothesis_labels, "active", 0.55),
        (state.strengthened_hypotheses, state.strengthened_hypothesis_labels, "strengthened", 0.70),
        (state.weakened_hypotheses, state.weakened_hypothesis_labels, "weakened", 0.40),
        (state.contradicted_hypotheses, state.contradicted_hypothesis_labels, "contradicted", 0.25),
        (state.suspended_hypotheses, state.suspended_hypothesis_labels, "suspended", 0.35),
        (state.discarded_hypotheses, state.discarded_hypothesis_labels, "discarded", 0.10),
    ]
    reconstructed: list[Hypothesis] = []
    for ids, labels, status, confidence in groups:
        for index, hypothesis_id in enumerate(ids):
            label = labels[index] if index < len(labels) else hypothesis_id
            reconstructed.append(Hypothesis(
                hypothesis_id=hypothesis_id,
                label=label,
                description=label.replace("_", " "),
                status=status,
                confidence=confidence,
                stream_id=state.stream_id,
            ))
    return reconstructed


def checkpoint_scoped_rollbacks(repository: SQLiteRepository, state: TemporalState, candidates=None):
    used = set(state.used_events or [])
    rows = list(candidates) if candidates is not None else repository.list_rollbacks(stream_id=state.stream_id)
    return [
        rollback
        for rollback in rows
        if rollback.stream_id == state.stream_id
        and rollback.trigger_event in used
        and rollback.rollback_time <= state.analysis_time
    ]


def hypothesis_manager_for_state(repository: SQLiteRepository, state: TemporalState) -> HypothesisManager:
    """Hydrate the exact parent-state interpretation without later semantics."""
    stream_id = normalize_stream_id(state.stream_id)
    manager = HypothesisManager(stream_id=stream_id, registry=repository.domain_registry_for_stream(stream_id))
    for hypothesis in hypotheses_for_state(repository, state):
        manager.hypotheses[hypothesis.hypothesis_id] = hypothesis
        manager.label_to_id[hypothesis.label] = hypothesis.hypothesis_id
        try:
            manager._counter = max(manager._counter, int(hypothesis.hypothesis_id.split("-")[-1]))
        except Exception:
            pass
    manager.rollbacks = checkpoint_scoped_rollbacks(repository, state)
    # Reserve IDs against the complete audit history without importing future
    # rollback meaning into the selected parent state.
    manager.rollback_engine.sync_counter_from_rollbacks(repository.list_rollbacks(stream_id=stream_id))
    return manager
