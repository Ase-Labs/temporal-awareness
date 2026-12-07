from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from temporal_awareness.hypothesis_manager import HypothesisManager
from temporal_awareness.ledger import EventLedger
from temporal_awareness.runtime import hypothesis_manager_for_state
from temporal_awareness.state_engine import StateUpdateEngine
from temporal_awareness.storage import SQLiteRepository


def event(
    event_id: str,
    event_time: str,
    capture_time: str,
    hypothesis: str,
    *,
    content: str = "runtime signal",
    corrects_event_id: str | None = None,
) -> dict:
    payload = {
        "event_id": event_id,
        "content": content,
        "event_time": event_time,
        "capture_time": capture_time,
        "source": {"type": "monitoring", "name": "v400-test", "reliability": "high"},
        "relations_to_previous_events": [],
        "evidence_strength": 0.88,
        "uncertainty": 0.10,
        "causal_hypothesis": hypothesis,
    }
    if corrects_event_id:
        payload["corrects_event_id"] = corrects_event_id
    return payload


class RuntimeFoundationV400Tests(unittest.TestCase):
    def test_streams_isolate_same_event_id_and_survive_reopen(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "runtime.db"
            repository = SQLiteRepository(db_path)
            payload = event(
                "E-001",
                "2026-01-01T10:00:00+00:00",
                "2026-01-01T10:01:00+00:00",
                "increased_load",
            )
            EventLedger(repository, stream_id="incident-a").add_event(payload)
            EventLedger(repository, stream_id="incident-b").add_event(payload)
            repository.close()

            reopened = SQLiteRepository(db_path)
            self.assertEqual(["E-001"], [item.event_id for item in reopened.list_events("incident-a")])
            self.assertEqual(["E-001"], [item.event_id for item in reopened.list_events("incident-b")])
            self.assertEqual(2, reopened.table_counts()["events"])
            reopened.close()

    def test_historical_parent_resume_never_imports_later_hypotheses(self) -> None:
        repository = SQLiteRepository(":memory:")
        ledger = EventLedger(repository, stream_id="incident-history")
        ledger.add_event(event(
            "E-LOAD-1",
            "2026-06-01T09:00:00+00:00",
            "2026-06-01T09:05:00+00:00",
            "increased_load",
            content="Traffic and latency increase",
        ))
        ledger.add_event(event(
            "E-LOAD-2",
            "2026-06-01T10:00:00+00:00",
            "2026-06-01T10:02:00+00:00",
            "increased_load",
            content="Error rate increases with load",
        ))
        early_engine = StateUpdateEngine(ledger, HypothesisManager(stream_id=ledger.stream_id))
        early_state = early_engine.analyze_checkpoint("2026-06-01T10:30:00+00:00")
        repository.save_engine_run_atomic(
            early_state,
            list(early_engine.hypothesis_manager.hypotheses.values()),
            list(early_engine.hypothesis_manager.rollbacks),
        )

        ledger.add_event(event(
            "E-NET-1",
            "2026-06-01T11:00:00+00:00",
            "2026-06-01T11:05:00+00:00",
            "network_problem",
            content="Traffic remains constant; network loss appears",
        ))
        ledger.add_event(event(
            "E-NET-2",
            "2026-06-01T12:00:00+00:00",
            "2026-06-01T12:05:00+00:00",
            "network_problem",
            content="Packet loss strongly contradicts increased load",
        ))
        late_engine = StateUpdateEngine(ledger, HypothesisManager(stream_id=ledger.stream_id))
        late_state = late_engine.analyze_checkpoint("2026-06-01T13:00:00+00:00")
        repository.save_engine_run_atomic(
            late_state,
            list(late_engine.hypothesis_manager.hypotheses.values()),
            list(late_engine.hypothesis_manager.rollbacks),
        )

        resumed = hypothesis_manager_for_state(repository, early_state)
        self.assertIn("increased_load", resumed.label_to_id)
        self.assertNotIn("network_problem", resumed.label_to_id)
        engine = StateUpdateEngine(ledger, resumed, run_id=early_state.run_id)
        engine.hypothesis_manager = resumed
        continued = engine.analyze_incremental(
            "2026-06-01T10:45:00+00:00",
            [],
            previous_state=early_state,
        )
        visible_labels = {
            *continued.active_hypothesis_labels,
            *continued.strengthened_hypothesis_labels,
            *continued.weakened_hypothesis_labels,
            *continued.contradicted_hypothesis_labels,
            *continued.suspended_hypothesis_labels,
            *continued.discarded_hypothesis_labels,
        }
        self.assertIn("increased_load", visible_labels)
        self.assertNotIn("network_problem", visible_labels)
        repository.close()

    def test_correction_supersedes_original_only_after_capture(self) -> None:
        repository = SQLiteRepository(":memory:")
        ledger = EventLedger(repository, stream_id="incident-correction")
        ledger.add_event(event(
            "E-ORIGINAL",
            "2026-02-01T10:00:00+00:00",
            "2026-02-01T10:01:00+00:00",
            "increased_load",
        ))
        ledger.add_event(event(
            "E-CORRECTION",
            "2026-02-01T10:00:00+00:00",
            "2026-02-01T12:00:00+00:00",
            "network_problem",
            corrects_event_id="E-ORIGINAL",
        ))
        self.assertEqual(
            ["E-ORIGINAL"],
            [item.event_id for item in ledger.get_allowed_events("2026-02-01T11:00:00+00:00")],
        )
        self.assertEqual(
            ["E-CORRECTION"],
            [item.event_id for item in ledger.get_allowed_events("2026-02-01T13:00:00+00:00")],
        )
        self.assertEqual(
            ["E-ORIGINAL"],
            [item.event_id for item in ledger.get_superseded_events("2026-02-01T13:00:00+00:00")],
        )
        repository.close()

    def test_repository_transaction_rolls_back_event_and_audit(self) -> None:
        repository = SQLiteRepository(":memory:")
        ledger = EventLedger(repository, stream_id="incident-atomic")
        prepared = ledger.prepare_event(event(
            "E-ATOMIC",
            "2026-03-01T10:00:00+00:00",
            "2026-03-01T10:01:00+00:00",
            "increased_load",
        ))
        with self.assertRaisesRegex(RuntimeError, "forced rebuild failure"):
            with repository.atomic():
                repository._insert_event_no_commit(prepared)
                raise RuntimeError("forced rebuild failure")
        self.assertEqual([], ledger.all_events())
        self.assertEqual([], repository.audit_entries(stream_id=ledger.stream_id))
        repository.close()


if __name__ == "__main__":
    unittest.main()
