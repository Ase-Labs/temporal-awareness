from __future__ import annotations

import os
from unittest.mock import patch

from fastapi.testclient import TestClient

from temporal_awareness.api import create_app


def _checkpoint(client: TestClient, *, diagnostics: bool = False):
    env = {"TA_INCLUDE_CHECKPOINT_DIAGNOSTICS": "1"} if diagnostics else {}
    with patch.dict(os.environ, env, clear=False):
        if not diagnostics:
            os.environ.pop("TA_INCLUDE_CHECKPOINT_DIAGNOSTICS", None)
        return client.post("/analysis/checkpoint", json={
            "stream_id": "runtime-focus",
            "analysis_time": "2026-06-01T11:30:00+02:00",
            "persist": False,
            "question": "Was war zu diesem Zeitpunkt bekannt?",
        })


def test_checkpoint_timeline_does_not_disclose_future_event_payloads():
    with TestClient(create_app(db_path=":memory:")) as client:
        assert client.post("/demo/rollback?stream_id=runtime-focus").status_code == 200
        response = _checkpoint(client)
        assert response.status_code == 200, response.text
        payload = response.json()
        assert payload["excluded_future_events"] == ["UI-RB-003", "UI-RB-004"]
        visible_ids = [event["event_id"] for event in payload["timeline"]["events"]]
        assert visible_ids == ["UI-RB-001", "UI-RB-002"]
        serialized = response.text
        assert "Last bleibt konstant" not in serialized
        assert "Paketverluste im Netzwerk steigen stark" not in serialized


def test_checkpoint_diagnostics_are_opt_in_not_primary_runtime_output():
    with TestClient(create_app(db_path=":memory:")) as client:
        assert client.post("/demo/rollback?stream_id=runtime-focus").status_code == 200
        normal = _checkpoint(client)
        assert normal.status_code == 200
        assert "ctas" not in normal.json()
        assert "diagnostics" not in normal.json()

        diagnostic = _checkpoint(client, diagnostics=True)
        assert diagnostic.status_code == 200
        assert "ctas" in diagnostic.json()["diagnostics"]
