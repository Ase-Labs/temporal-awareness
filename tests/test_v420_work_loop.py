from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from temporal_awareness.action_engine import ActionEngine
from temporal_awareness.governance import GovernanceManager
from temporal_awareness.hypothesis_manager import HypothesisManager
from temporal_awareness.ledger import EventLedger
from temporal_awareness.state_engine import StateUpdateEngine
from temporal_awareness.storage import SQLiteRepository
from temporal_awareness.work_loop import TemporalWorkLoop


def initial_event(event_id: str = "WL-001") -> dict:
    return {
        "event_id": event_id,
        "content": "Paketverluste und Netzwerkfehler steigen deutlich.",
        "event_time": "2026-08-02T10:00:00+00:00",
        "capture_time": "2026-08-02T10:01:00+00:00",
        "source": {"type": "monitoring", "name": "work-loop-test", "reliability": "high"},
        "relations_to_previous_events": [],
        "evidence_strength": 0.9,
        "uncertainty": 0.1,
        "observation_type": "packet_loss_increase",
        "causal_hypothesis": "network_problem",
        "categorical_states": {"system_status_before": "stable", "system_status_after": "unstable"},
    }


def recovery_event(event_id: str = "WL-OUT-001") -> dict:
    return {
        "event_id": event_id,
        "content": "Paketverlust ist behoben; Netzwerkmetriken sind normal und der Dienst ist wieder stabil.",
        "event_time": "2026-08-02T10:20:00+00:00",
        "capture_time": "2026-08-02T10:21:00+00:00",
        "source": {"type": "monitoring", "name": "work-loop-test", "reliability": "high"},
        "relations_to_previous_events": [],
        "evidence_strength": 0.95,
        "uncertainty": 0.05,
        "observation_types": ["packet_loss_normal", "network_metrics_normal"],
        "categorical_states": {"system_status_before": "unstable", "system_status_after": "recovered"},
    }


class TemporalWorkLoopV420Tests(unittest.TestCase):
    def _seed(self, repository: SQLiteRepository, stream_id: str = "work-loop"):
        ledger = EventLedger(repository, stream_id=stream_id)
        ledger.add_event(initial_event())
        engine = StateUpdateEngine(ledger, HypothesisManager(stream_id=stream_id))
        state = engine.analyze_checkpoint("2026-08-02T10:05:00+00:00")
        hypotheses = list(engine.hypothesis_manager.hypotheses.values())
        actions = ActionEngine().propose(state, hypotheses, [])
        repository.save_engine_run_atomic(state, hypotheses, [], actions)
        action = next(item for item in actions if item.action_type == "isolate_network_path")
        return state, action

    def test_outcome_closes_action_and_advances_exact_state_chain(self) -> None:
        repository = SQLiteRepository(":memory:")
        initial_state, action = self._seed(repository)
        self.assertTrue(action.intended_effect)
        self.assertIn("packet_loss_normal", action.success_observations)

        result = TemporalWorkLoop(repository, "work-loop").record_outcome(
            action.action_id,
            recovery_event(),
            expected_version=action.version,
            actor="operator-a",
        )

        self.assertEqual("succeeded", result.outcome.verdict)
        self.assertEqual("completed", result.action.status)
        self.assertEqual(initial_state.state_id, result.state.parent_state_id)
        self.assertIn("WL-OUT-001", result.state.used_events)
        self.assertIn(result.outcome.outcome_id, result.state.action_outcome_ids)
        self.assertIn(action.action_id, result.state.triggering_action_ids)
        self.assertEqual(result.state.state_id, result.outcome.resulting_state_id)
        self.assertEqual("recovered", result.state.system_status)
        self.assertNotIn("network_problem", result.state.active_hypothesis_labels)
        self.assertEqual(1, repository.table_counts("work-loop")["action_outcomes"])
        repository.close()

    def test_version_conflict_is_atomic_and_does_not_store_event(self) -> None:
        repository = SQLiteRepository(":memory:")
        _state, action = self._seed(repository, stream_id="work-loop-conflict")
        with self.assertRaisesRegex(ValueError, "version conflict"):
            TemporalWorkLoop(repository, "work-loop-conflict").record_outcome(
                action.action_id,
                recovery_event("WL-OUT-CONFLICT"),
                expected_version=99,
                actor="stale-client",
            )
        self.assertNotIn(
            "WL-OUT-CONFLICT",
            {event.event_id for event in repository.list_events(stream_id="work-loop-conflict")},
        )
        self.assertEqual(0, repository.table_counts("work-loop-conflict")["action_outcomes"])
        repository.close()

    def test_cli_records_outcome_and_persists_feedback(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "work-loop-cli.db"
            event_path = Path(temp_dir) / "outcome.json"
            repository = SQLiteRepository(db_path)
            _state, action = self._seed(repository, stream_id="work-loop-cli")
            repository.close()
            event_path.write_text(json.dumps(recovery_event("WL-OUT-CLI")), encoding="utf-8")

            proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "temporal_awareness.cli",
                    "actions",
                    "outcome",
                    "--db",
                    str(db_path),
                    "--stream-id",
                    "work-loop-cli",
                    "--action-id",
                    action.action_id,
                    "--event-file",
                    str(event_path),
                    "--expected-version",
                    str(action.version),
                    "--actor",
                    "cli-operator",
                ],
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertEqual(0, proc.returncode, proc.stderr + proc.stdout)
            payload = json.loads(proc.stdout)
            self.assertEqual("succeeded", payload["outcome"]["verdict"])
            self.assertEqual("completed", payload["action"]["status"])
            self.assertEqual("recovered", payload["state"]["system_status"])

            reopened = SQLiteRepository(db_path)
            self.assertEqual(1, len(reopened.list_action_outcomes(stream_id="work-loop-cli")))
            reopened.close()

    def test_governance_export_retention_and_impact_include_outcome(self) -> None:
        repository = SQLiteRepository(":memory:")
        _state, action = self._seed(repository, stream_id="work-loop-governance")
        result = TemporalWorkLoop(repository, "work-loop-governance").record_outcome(
            action.action_id,
            recovery_event("WL-OUT-GOV"),
            expected_version=action.version,
            actor="operator-governance",
        )
        governance = GovernanceManager(repository, stream_id="work-loop-governance")
        exported = governance.export_bundle(redact=False, include_audit=False)
        self.assertEqual(result.outcome.outcome_id, exported["action_outcomes"][0]["outcome_id"])

        impact = governance.derived_impact_for_event("WL-OUT-GOV")
        self.assertIn(result.outcome.outcome_id, impact["action_outcomes"])
        self.assertGreaterEqual(impact["total_impacted"], 2)

        preview = governance.retention_preview(cutoff="2026-08-04T00:00:00+00:00")
        self.assertEqual(1, preview.action_outcomes_before_cutoff)
        repository.close()

    def test_outcome_and_resulting_state_survive_restart(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "work-loop.db"
            repository = SQLiteRepository(path)
            _state, action = self._seed(repository, stream_id="work-loop-restart")
            result = TemporalWorkLoop(repository, "work-loop-restart").record_outcome(
                action.action_id,
                recovery_event("WL-OUT-RESTART"),
                expected_version=action.version,
                actor="operator-b",
            )
            repository.close()

            reopened = SQLiteRepository(path)
            stored_outcome = reopened.get_action_outcome(
                result.outcome.outcome_id,
                stream_id="work-loop-restart",
            )
            self.assertIsNotNone(stored_outcome)
            self.assertEqual(result.state.state_id, stored_outcome.resulting_state_id)
            stored_action = reopened.get_action(action.action_id, stream_id="work-loop-restart")
            self.assertEqual("completed", stored_action.status)
            self.assertEqual(result.outcome.outcome_id, stored_action.outcome_ids[-1])
            reopened.close()


if __name__ == "__main__":
    unittest.main()
