from __future__ import annotations

import unittest


class TemporalWorkLoopAPIV420Tests(unittest.TestCase):
    def test_api_records_outcome_and_returns_new_state(self) -> None:
        try:
            from fastapi.testclient import TestClient
            from temporal_awareness.api import create_app
        except Exception as exc:  # pragma: no cover
            self.skipTest(f"FastAPI test dependencies not installed: {exc}")

        with TestClient(create_app(db_path=":memory:")) as client:
            stream_id = "work-loop-api"
            event = {
                "stream_id": stream_id,
                "event_id": "API-WL-001",
                "content": "Paketverluste und Netzwerkfehler steigen.",
                "event_time": "2026-08-03T10:00:00+00:00",
                "capture_time": "2026-08-03T10:01:00+00:00",
                "source": {"type": "monitoring", "name": "api-work-loop", "reliability": "high"},
                "relations_to_previous_events": [],
                "evidence_strength": 0.9,
                "uncertainty": 0.1,
                "observation_type": "packet_loss_increase",
                "causal_hypothesis": "network_problem",
                "categorical_states": {"system_status_before": "stable", "system_status_after": "unstable"},
            }
            self.assertEqual(200, client.post("/events", json=event).status_code)
            checkpoint = client.post("/analysis/checkpoint", json={
                "stream_id": stream_id,
                "analysis_time": "2026-08-03T10:05:00+00:00",
                "persist": True,
            })
            self.assertEqual(200, checkpoint.status_code, checkpoint.text)
            action = next(item for item in checkpoint.json()["actions"] if item["action_type"] == "isolate_network_path")

            outcome_event = {
                "event_id": "API-WL-OUT-001",
                "content": "Paketverlust behoben; Netzwerkmetriken normal; Dienst wieder stabil.",
                "event_time": "2026-08-03T10:20:00+00:00",
                "capture_time": "2026-08-03T10:21:00+00:00",
                "source": {"type": "monitoring", "name": "api-work-loop", "reliability": "high"},
                "relations_to_previous_events": [],
                "evidence_strength": 0.95,
                "uncertainty": 0.05,
                "observation_types": ["packet_loss_normal", "network_metrics_normal"],
                "categorical_states": {"system_status_before": "unstable", "system_status_after": "recovered"},
            }
            response = client.post(
                f"/actions/{action['action_id']}/outcome",
                json={
                    "stream_id": stream_id,
                    "expected_version": action["version"],
                    "actor": "api-operator",
                    "event": outcome_event,
                },
            )
            self.assertEqual(200, response.status_code, response.text)
            body = response.json()
            self.assertEqual("succeeded", body["outcome"]["verdict"])
            self.assertEqual("completed", body["action"]["status"])
            self.assertEqual("recovered", body["state"]["system_status"])
            self.assertEqual(body["state"]["state_id"], body["outcome"]["resulting_state_id"])

            outcomes = client.get(f"/action-outcomes?stream_id={stream_id}")
            self.assertEqual(200, outcomes.status_code)
            self.assertEqual(1, len(outcomes.json()))
            timeline = client.get(f"/timeline?stream_id={stream_id}").json()
            self.assertEqual(1, len(timeline["action_outcomes"]))

            stale = client.post(
                f"/actions/{action['action_id']}/outcome",
                json={
                    "stream_id": stream_id,
                    "expected_version": action["version"],
                    "actor": "stale-api-client",
                    "event": {**outcome_event, "event_id": "API-WL-OUT-STALE"},
                },
            )
            self.assertEqual(409, stale.status_code)


if __name__ == "__main__":
    unittest.main()
