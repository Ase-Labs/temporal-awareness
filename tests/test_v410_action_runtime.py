from __future__ import annotations

import tempfile
import unittest
import json
import subprocess
import sys
from pathlib import Path

from temporal_awareness.action_engine import ActionEngine
from temporal_awareness.hypothesis_manager import HypothesisManager
from temporal_awareness.ledger import EventLedger
from temporal_awareness.state_engine import StateUpdateEngine
from temporal_awareness.storage import SQLiteRepository


def event_payload(event_id: str, hypothesis: str = "network_problem") -> dict:
    return {
        "event_id": event_id,
        "content": "Paketverluste und Netzwerkfehler steigen.",
        "event_time": "2026-08-01T10:00:00+00:00",
        "capture_time": "2026-08-01T10:01:00+00:00",
        "source": {"type": "monitoring", "name": "action-test", "reliability": "high"},
        "relations_to_previous_events": [],
        "evidence_strength": 0.9,
        "uncertainty": 0.1,
        "causal_hypothesis": hypothesis,
    }


class ActionRuntimeV410Tests(unittest.TestCase):
    def test_action_proposals_are_deterministic_and_grounded(self) -> None:
        repository = SQLiteRepository(":memory:")
        ledger = EventLedger(repository, stream_id="action-determinism")
        ledger.add_event(event_payload("E-ACTION-1"))
        engine = StateUpdateEngine(ledger, HypothesisManager(stream_id=ledger.stream_id))
        state = engine.analyze_checkpoint("2026-08-01T11:00:00+00:00")
        hypotheses = list(engine.hypothesis_manager.hypotheses.values())
        first = ActionEngine().propose(state, hypotheses, [])
        second = ActionEngine().propose(state, hypotheses, [])
        self.assertEqual([item.to_dict() for item in first], [item.to_dict() for item in second])
        self.assertEqual(1, len(first))
        self.assertEqual("isolate_network_path", first[0].action_type)
        self.assertEqual("network_problem", first[0].hypothesis_label)
        self.assertEqual(["E-ACTION-1"], first[0].evidence_event_ids)
        repository.close()

    def test_actions_persist_atomically_and_transitions_use_optimistic_locking(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "action-runtime.db"
            repository = SQLiteRepository(db_path)
            ledger = EventLedger(repository, stream_id="action-persistence")
            ledger.add_event(event_payload("E-ACTION-2"))
            engine = StateUpdateEngine(ledger, HypothesisManager(stream_id=ledger.stream_id))
            state = engine.analyze_checkpoint("2026-08-01T11:00:00+00:00")
            hypotheses = list(engine.hypothesis_manager.hypotheses.values())
            actions = ActionEngine().propose(state, hypotheses, [])
            repository.save_engine_run_atomic(state, hypotheses, [], actions)
            action_id = actions[0].action_id

            acknowledged = repository.transition_action(
                action_id,
                stream_id=ledger.stream_id,
                new_status="acknowledged",
                expected_version=1,
                actor="operator-a",
                note="Ownership übernommen",
            )
            self.assertEqual("acknowledged", acknowledged.status)
            self.assertEqual(2, acknowledged.version)
            with self.assertRaisesRegex(ValueError, "version conflict"):
                repository.transition_action(
                    action_id,
                    stream_id=ledger.stream_id,
                    new_status="dismissed",
                    expected_version=1,
                    actor="stale-client",
                )
            in_progress = repository.transition_action(
                action_id,
                stream_id=ledger.stream_id,
                new_status="in_progress",
                expected_version=2,
                actor="operator-a",
            )
            completed = repository.transition_action(
                action_id,
                stream_id=ledger.stream_id,
                new_status="completed",
                expected_version=in_progress.version,
                actor="operator-a",
            )
            self.assertEqual("completed", completed.status)
            self.assertEqual(4, completed.version)
            repository.close()

            reopened = SQLiteRepository(db_path)
            stored = reopened.get_action(action_id, stream_id="action-persistence")
            self.assertIsNotNone(stored)
            self.assertEqual("completed", stored.status)
            self.assertEqual(3, len(stored.transition_history))
            self.assertEqual(1, reopened.table_counts("action-persistence")["action_items"])
            reopened.close()

    def test_rebuild_supersedes_open_actions_but_preserves_completed_history(self) -> None:
        repository = SQLiteRepository(":memory:")
        ledger = EventLedger(repository, stream_id="action-rebuild")
        ledger.add_event(event_payload("E-ACTION-3"))
        engine = StateUpdateEngine(ledger, HypothesisManager(stream_id=ledger.stream_id))
        state = engine.analyze_checkpoint("2026-08-01T11:00:00+00:00")
        state.system_status = "unstable"
        hypotheses = list(engine.hypothesis_manager.hypotheses.values())
        actions = ActionEngine().propose(state, hypotheses, [])
        repository.save_engine_run_atomic(state, hypotheses, [], actions)

        completed_action = actions[0]
        acknowledged = repository.transition_action(
            completed_action.action_id,
            stream_id=ledger.stream_id,
            new_status="acknowledged",
            expected_version=1,
            actor="operator",
        )
        in_progress = repository.transition_action(
            completed_action.action_id,
            stream_id=ledger.stream_id,
            new_status="in_progress",
            expected_version=acknowledged.version,
            actor="operator",
        )
        repository.transition_action(
            completed_action.action_id,
            stream_id=ledger.stream_id,
            new_status="completed",
            expected_version=in_progress.version,
            actor="operator",
        )
        open_action = actions[1]
        with repository.atomic():
            changed = repository._supersede_actions_for_states_no_commit(
                [state.state_id],
                stream_id=ledger.stream_id,
                reason="late_evidence_rebuild",
            )
        self.assertEqual([open_action.action_id], [item.action_id for item in changed])
        superseded = repository.get_action(open_action.action_id, stream_id=ledger.stream_id)
        self.assertEqual("superseded", superseded.status)
        self.assertEqual("system:rebuild", superseded.transition_history[-1]["actor"])
        preserved = repository.get_action(completed_action.action_id, stream_id=ledger.stream_id)
        self.assertEqual("completed", preserved.status)
        self.assertIsNone(repository.get_action(open_action.action_id, stream_id="other-stream"))
        repository.close()

    def test_cli_can_list_and_transition_actions(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "cli-actions.db"
            repository = SQLiteRepository(db_path)
            ledger = EventLedger(repository, stream_id="action-cli")
            ledger.add_event(event_payload("E-ACTION-CLI"))
            engine = StateUpdateEngine(ledger, HypothesisManager(stream_id=ledger.stream_id))
            state = engine.analyze_checkpoint("2026-08-01T11:00:00+00:00")
            hypotheses = list(engine.hypothesis_manager.hypotheses.values())
            actions = ActionEngine().propose(state, hypotheses, [])
            repository.save_engine_run_atomic(state, hypotheses, [], actions)
            repository.close()

            listed = subprocess.run(
                [
                    sys.executable, "-m", "temporal_awareness.cli", "actions", "list",
                    "--db", str(db_path), "--stream-id", "action-cli",
                ],
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertEqual(0, listed.returncode, listed.stderr)
            self.assertEqual(1, json.loads(listed.stdout)["count"])

            transitioned = subprocess.run(
                [
                    sys.executable, "-m", "temporal_awareness.cli", "actions", "transition",
                    "--db", str(db_path), "--stream-id", "action-cli",
                    "--action-id", actions[0].action_id,
                    "--status", "acknowledged", "--expected-version", "1",
                    "--actor", "cli-test",
                ],
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertEqual(0, transitioned.returncode, transitioned.stderr)
            payload = json.loads(transitioned.stdout)
            self.assertEqual("acknowledged", payload["action"]["status"])


if __name__ == "__main__":
    unittest.main()
