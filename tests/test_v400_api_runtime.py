from __future__ import annotations

import tempfile
import unittest
from pathlib import Path


class RuntimeAPIV400Tests(unittest.TestCase):
    def test_checkpoint_history_rebuild_and_restart(self) -> None:
        try:
            from fastapi.testclient import TestClient
            from temporal_awareness.api import create_app
        except Exception as exc:  # pragma: no cover - optional API dependencies
            self.skipTest(f"FastAPI test dependencies not installed: {exc}")

        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = str(Path(temp_dir) / "runtime.db")
            with TestClient(create_app(db_path=db_path)) as client:
                health = client.get("/health").json()
                self.assertEqual("persistent_sqlite", health["storage"])
                self.assertEqual(200, client.post("/demo/rollback?stream_id=history").status_code)
                early = client.post("/analysis/checkpoint", json={
                    "stream_id": "history",
                    "analysis_time": "2026-06-01T11:30:00+02:00",
                    "persist": True,
                })
                self.assertEqual(200, early.status_code, early.text)
                late = client.post("/analysis/checkpoint", json={
                    "stream_id": "history",
                    "analysis_time": "2026-06-01T13:05:00+02:00",
                    "persist": True,
                })
                self.assertEqual(200, late.status_code, late.text)
                self.assertEqual(1, len(late.json()["rollbacks"]))

                resumed = client.post("/state/update", json={
                    "stream_id": "history",
                    "analysis_time": "2026-06-01T11:30:00+02:00",
                    "new_event_ids": [],
                })
                self.assertEqual(200, resumed.status_code, resumed.text)
                body = resumed.json()
                labels = set().union(*(
                    body.get(name, []) for name in (
                        "active_hypothesis_labels",
                        "strengthened_hypothesis_labels",
                        "weakened_hypothesis_labels",
                        "contradicted_hypothesis_labels",
                        "suspended_hypothesis_labels",
                        "discarded_hypothesis_labels",
                    )
                ))
                self.assertIn("increased_load", labels)
                self.assertNotIn("network_problem", labels)

                correction = {
                    "event_id": "UI-RB-CORR",
                    "content": "Corrected traffic finding",
                    "event_time": "2026-06-01T11:00:00+02:00",
                    "capture_time": "2026-06-01T13:30:00+02:00",
                    "source": {"type": "monitoring", "name": "api-test", "reliability": "high"},
                    "relations_to_previous_events": [],
                    "uncertainty": 0.1,
                    "evidence_strength": 0.9,
                    "causal_hypothesis": "network_problem",
                    "corrects_event_id": "UI-RB-002",
                }
                rebuilt = client.post("/state/rebuild", json={
                    "stream_id": "history",
                    "event": correction,
                    "checkpoints": ["2026-06-01T13:30:00+02:00"],
                    "reason": "corrected_measurement",
                })
                self.assertEqual(200, rebuilt.status_code, rebuilt.text)
                self.assertEqual(1, len(rebuilt.json()["rebuilt_states"]))

            with TestClient(create_app(db_path=db_path)) as client:
                timeline = client.get("/timeline?stream_id=history").json()
                self.assertEqual("history", timeline["stream_id"])
                self.assertEqual(5, len(timeline["events"]))


if __name__ == "__main__":
    unittest.main()
