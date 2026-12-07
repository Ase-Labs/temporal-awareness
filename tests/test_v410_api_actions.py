from __future__ import annotations

import unittest


class ActionAPIV410Tests(unittest.TestCase):
    def test_action_lifecycle_checkpoint_replay_and_rebuild(self) -> None:
        try:
            from fastapi.testclient import TestClient
            from temporal_awareness.api import create_app
        except Exception as exc:  # pragma: no cover - optional API dependencies
            self.skipTest(f"FastAPI test dependencies not installed: {exc}")

        with TestClient(create_app(db_path=":memory:")) as client:
            self.assertEqual(200, client.post("/demo/rollback?stream_id=action-api").status_code)
            request = {
                "stream_id": "action-api",
                "analysis_time": "2026-06-01T13:05:00+02:00",
                "persist": True,
            }
            checkpoint = client.post("/analysis/checkpoint", json=request)
            self.assertEqual(200, checkpoint.status_code, checkpoint.text)
            self.assertGreaterEqual(len(checkpoint.json()["actions"]), 2)
            action = checkpoint.json()["actions"][0]

            acknowledged = client.post(
                f"/actions/{action['action_id']}/transition",
                json={
                    "stream_id": "action-api",
                    "status": "acknowledged",
                    "expected_version": action["version"],
                    "actor": "api-test",
                },
            )
            self.assertEqual(200, acknowledged.status_code, acknowledged.text)
            self.assertEqual("acknowledged", acknowledged.json()["status"])

            stale = client.post(
                f"/actions/{action['action_id']}/transition",
                json={
                    "stream_id": "action-api",
                    "status": "dismissed",
                    "expected_version": action["version"],
                    "actor": "stale-client",
                },
            )
            self.assertEqual(409, stale.status_code)

            replay = client.post("/analysis/checkpoint", json=request)
            self.assertTrue(replay.json()["idempotent_replay"])
            replayed = {item["action_id"]: item for item in replay.json()["actions"]}
            self.assertEqual("acknowledged", replayed[action["action_id"]]["status"])

            correction = {
                "event_id": "UI-RB-CORR-ACTION",
                "content": "Korrigierte Messung für den früheren Lastbefund.",
                "event_time": "2026-06-01T11:00:00+02:00",
                "capture_time": "2026-06-01T12:30:00+02:00",
                "source": {"type": "monitoring", "name": "api-action-test", "reliability": "high"},
                "relations_to_previous_events": [],
                "uncertainty": 0.1,
                "evidence_strength": 0.9,
                "causal_hypothesis": "network_problem",
                "corrects_event_id": "UI-RB-002",
            }
            rebuilt = client.post("/state/rebuild", json={
                "stream_id": "action-api",
                "event": correction,
                "checkpoints": ["2026-06-01T13:30:00+02:00"],
                "reason": "corrected_measurement",
            })
            self.assertEqual(200, rebuilt.status_code, rebuilt.text)
            self.assertEqual(1, len(rebuilt.json()["actions_by_state"]))
            old = client.get(f"/actions/{action['action_id']}?stream_id=action-api")
            self.assertEqual("superseded", old.json()["status"])
            statuses = {item["status"] for item in client.get("/actions?stream_id=action-api").json()}
            self.assertIn("proposed", statuses)
            self.assertIn("superseded", statuses)


if __name__ == "__main__":
    unittest.main()
