from __future__ import annotations

from datetime import datetime
from uuid import uuid4

from .action_engine import ActionEngine
from .hypothesis_manager import HypothesisManager
from .ledger import EventLedger
from .models import RebuildResult, TemporalEvent, TemporalState, parse_dt
from .state_engine import StateUpdateEngine


class RebuildManager:
    """Incremental rebuild manager for late/corrected events.

    It does not mutate history silently. Existing states that could be affected by
    a newly captured event are marked superseded. A new run_id is produced and the
    requested checkpoints are recomputed from the append-only ledger.
    """

    def __init__(self, ledger: EventLedger, states: list[TemporalState] | None = None, run_prefix: str = "RUN") -> None:
        self.ledger = ledger
        self.states = states or []
        self.run_prefix = run_prefix
        self._run_counter = self._infer_counter()

    def _infer_counter(self) -> int:
        max_seen = 1
        for state in self.states:
            try:
                max_seen = max(max_seen, int(state.run_id.split("-")[-1]))
            except Exception:
                pass
        return max_seen

    def next_run_id(self) -> str:
        # Rebuild IDs must remain collision-free across process restarts and
        # databases containing legacy/non-numeric run identifiers.
        return f"{self.run_prefix}-REBUILD-{uuid4().hex[:12]}"

    def add_event_and_rebuild(
        self,
        event: TemporalEvent | dict,
        checkpoints: list[str | datetime],
        reason: str = "late_event_inserted",
    ) -> RebuildResult:
        new_event = self.ledger.add_event(event)
        return self.rebuild_existing_event(new_event, checkpoints, reason=reason)

    def rebuild_existing_event(
        self,
        new_event: TemporalEvent,
        checkpoints: list[str | datetime],
        reason: str = "late_event_inserted",
    ) -> RebuildResult:
        """Rebuild after ``new_event`` is already visible in the ledger.

        v4.0 uses this inside one repository transaction so the correction,
        supersession metadata, rebuilt states, hypothesis snapshots and
        rollback records commit together.
        """
        if new_event.stream_id != self.ledger.stream_id:
            raise ValueError("rebuild event and ledger must belong to the same stream")
        run_id = self.next_run_id()
        affected = [
            s for s in self.states
            if s.stream_id == self.ledger.stream_id and s.analysis_time >= new_event.capture_time
        ]
        affected_ids = [s.state_id for s in affected]
        for state in affected:
            state.superseded = True
            state.superseded_by = run_id

        engine = StateUpdateEngine(
            self.ledger,
            HypothesisManager(stream_id=self.ledger.stream_id, registry=self.ledger.registry),
            run_id=run_id,
        )
        rebuilt_states = []
        hypotheses_by_state = {}
        rollbacks_by_state = {}
        actions_by_state = {}
        for checkpoint in sorted([parse_dt(c) for c in checkpoints]):
            state = engine.analyze_checkpoint(checkpoint)
            state.supersedes = affected_ids
            state.rebuild_reason = reason
            rebuilt_states.append(state)
            hypotheses_by_state[state.state_id] = list(engine.hypothesis_manager.hypotheses.values())
            rollbacks_by_state[state.state_id] = list(engine.hypothesis_manager.rollbacks)
            actions_by_state[state.state_id] = ActionEngine(self.ledger.registry).propose(
                state,
                hypotheses_by_state[state.state_id],
                rollbacks_by_state[state.state_id],
            )
        self.states.extend(rebuilt_states)
        return RebuildResult(
            rebuild_run_id=run_id,
            reason=reason,
            trigger_event_id=new_event.event_id,
            superseded_state_ids=affected_ids,
            rebuilt_states=rebuilt_states,
            hypotheses_by_state=hypotheses_by_state,
            rollbacks_by_state=rollbacks_by_state,
            actions_by_state=actions_by_state,
        )
