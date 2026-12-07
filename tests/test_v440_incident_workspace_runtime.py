from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path

from temporal_awareness.api import create_app
from temporal_awareness.domain_registry import get_domain_registry
from temporal_awareness.governance import GovernanceManager
from temporal_awareness.incident_workspace import IncidentWorkspaceRuntime
from temporal_awareness.ledger import EventLedger
from temporal_awareness.state_engine import StateUpdateEngine
from temporal_awareness.storage import SQLiteRepository


def event_payload(event_id: str, stream_id: str, content: str, capture_time: str) -> dict:
    return {
        "stream_id": stream_id,
        "event_id": event_id,
        "content": content,
        "event_time": capture_time,
        "capture_time": capture_time,
        "source": {"type": "monitoring", "name": "v440-test", "reliability": "high"},
        "relations_to_previous_events": [],
        "evidence_strength": 0.92,
        "uncertainty": 0.08,
        "categorical_states": {"system_status_before": "stable", "system_status_after": "degraded"},
    }


class IncidentWorkspaceRuntimeV440Tests(unittest.TestCase):
    def tearDown(self) -> None:
        os.environ.pop("TA_DOMAIN_PACK_DIRS", None)
        os.environ.pop("TA_STRICT_STREAM_REGISTRY", None)
        get_domain_registry(force_reload=True)

    def test_legacy_streams_are_registered_under_default_hierarchy(self) -> None:
        repository = SQLiteRepository(":memory:")
        ledger = EventLedger(repository, stream_id="legacy-stream")
        ledger.add_event(event_payload("LEG-001", "legacy-stream", "Packet loss increased.", "2026-07-18T08:00:00+00:00"))
        context = repository.stream_context("legacy-stream")
        self.assertEqual("workspace-default", context["workspace"].workspace_id)
        self.assertEqual("incident-default", context["incident"].incident_id)
        self.assertTrue(context["stream"].metadata["implicit_registration"])
        repository.close()

    def test_workspace_incident_supports_multiple_streams_and_aggregate_runtime(self) -> None:
        repository = SQLiteRepository(":memory:")
        runtime = IncidentWorkspaceRuntime(repository)
        workspace = runtime.create_workspace(workspace_id="ws-ops", name="Operations", owner="ahmet")
        incident = runtime.create_incident(
            workspace_id=workspace.workspace_id,
            incident_id="inc-payment",
            title="Payment latency",
            owner="incident-commander",
            severity="high",
        )
        api_stream = runtime.create_stream(
            incident_id=incident.incident_id,
            stream_id="payment-api",
            name="Payment API",
            owner="api-team",
            source_provenance=[{"type": "monitoring", "name": "prometheus", "reliability": "high"}],
        )
        db_stream = runtime.create_stream(
            incident_id=incident.incident_id,
            stream_id="payment-db",
            name="Payment database",
            owner="db-team",
            source_provenance=[{"type": "database", "name": "postgres", "reliability": "high"}],
        )
        for stream, event_id, text in [
            (api_stream, "API-001", "Packet loss increased on the API path."),
            (db_stream, "DB-001", "Database query latency increased."),
        ]:
            ledger = EventLedger(repository, stream_id=stream.stream_id)
            ledger.add_event(event_payload(event_id, stream.stream_id, text, "2026-07-18T08:00:00+00:00"))
            engine = StateUpdateEngine(ledger)
            state = engine.analyze_checkpoint("2026-07-18T08:05:00+00:00")
            repository.save_engine_run_atomic(
                state,
                list(engine.hypothesis_manager.hypotheses.values()),
                list(engine.hypothesis_manager.rollbacks),
            )

        snapshot = runtime.snapshot(incident.incident_id)
        self.assertEqual(2, snapshot.aggregate["stream_count"])
        self.assertEqual(2, snapshot.aggregate["event_count"])
        self.assertEqual(2, snapshot.aggregate["state_count"])
        self.assertEqual({"payment-api", "payment-db"}, {item["stream_id"] for item in snapshot.streams})
        timeline = runtime.incident_timeline(incident.incident_id)
        self.assertEqual(2, len(timeline["lanes"]))
        self.assertEqual(4, len(timeline["merged_index"]))
        repository.close()

    def test_incident_uses_pinned_domain_payload_after_global_package_change(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            package_path = Path(temp_dir, "custom.json")
            v1 = {
                "schema_version": "1.0",
                "package_id": "custom_runtime",
                "version": "1.0.0",
                "description": "Pinned custom incident package",
                "hypotheses": [{
                    "label": "custom_failure",
                    "description": "Custom alpha failure.",
                    "supports": ["custom_alpha_signal"],
                    "contradicts": ["custom_normal"],
                    "alternatives": ["network_problem"],
                    "action": {
                        "action_type": "diagnose_custom",
                        "title": "Custom prüfen",
                        "guidance": "Custom signal prüfen.",
                        "priority": "high",
                        "intended_effect": "Custom cause is confirmed or excluded.",
                        "success_observations": ["custom_alpha_signal", "custom_normal"],
                        "failure_observations": ["measurement_failed"],
                        "observation_window_seconds": 600,
                    },
                }],
                "text_rules": [{"observation": "custom_alpha_signal", "contains_any": ["alpha incident signal"]}],
            }
            package_path.write_text(json.dumps(v1), encoding="utf-8")
            os.environ["TA_DOMAIN_PACK_DIRS"] = temp_dir
            get_domain_registry(force_reload=True)

            repository = SQLiteRepository(":memory:")
            runtime = IncidentWorkspaceRuntime(repository)
            workspace = runtime.create_workspace(workspace_id="ws-pin", name="Pinned", owner="owner")
            incident = runtime.create_incident(
                workspace_id=workspace.workspace_id,
                incident_id="inc-pin",
                title="Pinned semantics",
                owner="owner",
            )
            runtime.create_stream(incident_id=incident.incident_id, stream_id="pin-stream", name="Pin", owner="owner")

            v2 = dict(v1)
            v2["version"] = "2.0.0"
            v2["hypotheses"] = [dict(v1["hypotheses"][0])]
            v2["hypotheses"][0] = dict(v2["hypotheses"][0])
            v2["hypotheses"][0]["supports"] = ["custom_beta_signal"]
            v2["hypotheses"][0]["action"] = dict(v2["hypotheses"][0]["action"])
            v2["hypotheses"][0]["action"]["success_observations"] = ["custom_beta_signal", "custom_normal"]
            v2["text_rules"] = [{"observation": "custom_beta_signal", "contains_any": ["beta incident signal"]}]
            package_path.write_text(json.dumps(v2), encoding="utf-8")
            global_registry = get_domain_registry(force_reload=True)
            self.assertEqual(["custom_beta_signal"], global_registry.infer_observations("beta incident signal"))

            ledger = EventLedger(repository, stream_id="pin-stream")
            stored = ledger.add_event(event_payload(
                "PIN-001", "pin-stream", "alpha incident signal", "2026-07-18T08:00:00+00:00"
            ))
            self.assertIn("custom_alpha_signal", stored.observation_types)
            self.assertNotIn("custom_beta_signal", stored.observation_types)
            engine = StateUpdateEngine(ledger)
            engine.analyze_checkpoint("2026-07-18T08:05:00+00:00")
            self.assertIn("custom_failure", {item.label for item in engine.hypothesis_manager.hypotheses.values()})
            drift = runtime.domain_binding_status(incident.incident_id)
            self.assertTrue(drift["drift_detected"])
            self.assertEqual("1.0.0", next(item for item in drift["packages"] if item["package_id"] == "custom_runtime")["pinned_version"])
            repository.close()

    def test_governance_incident_export_contains_hierarchy_and_provenance(self) -> None:
        repository = SQLiteRepository(":memory:")
        runtime = IncidentWorkspaceRuntime(repository)
        workspace = runtime.create_workspace(workspace_id="ws-gov", name="Governance", owner="owner")
        incident = runtime.create_incident(workspace_id=workspace.workspace_id, incident_id="inc-gov", title="Audit", owner="owner")
        runtime.create_stream(
            incident_id=incident.incident_id,
            stream_id="gov-stream",
            name="Monitoring",
            owner="ops",
            source_provenance=[{"type": "monitoring", "name": "grafana", "uri": "internal://grafana"}],
        )
        bundle = GovernanceManager(repository).export_incident_bundle(incident.incident_id, redact=False)
        self.assertEqual("incident", bundle["export_scope"])
        self.assertEqual("ws-gov", bundle["workspace"]["workspace_id"])
        self.assertEqual("inc-gov", bundle["incident"]["incident_id"])
        self.assertEqual("grafana", bundle["streams"][0]["stream"]["source_provenance"][0]["name"])
        repository.close()


    def test_strict_stream_registry_rejects_unknown_stream(self) -> None:
        repository = SQLiteRepository(":memory:")
        os.environ["TA_STRICT_STREAM_REGISTRY"] = "1"
        with self.assertRaisesRegex(ValueError, "stream is not registered"):
            EventLedger(repository, stream_id="unknown-strict-stream")
        repository.close()

    def test_cli_creates_hierarchy_and_source_provenance(self) -> None:
        import contextlib
        import io
        from temporal_awareness.cli import main

        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = str(Path(temp_dir, "runtime.db"))
            commands = [
                ["workspaces", "create", "--db", db_path, "--workspace-id", "ws-cli", "--name", "CLI", "--owner", "ahmet"],
                ["incidents", "create", "--db", db_path, "--workspace-id", "ws-cli", "--incident-id", "inc-cli", "--title", "CLI incident", "--owner", "ahmet"],
                ["streams", "create", "--db", db_path, "--incident-id", "inc-cli", "--stream-id", "cli-stream", "--name", "Network", "--owner", "ops", "--kind", "network", "--source-type", "monitoring", "--source-name", "prometheus"],
                ["streams", "context", "--db", db_path, "--stream-id", "cli-stream"],
            ]
            outputs = []
            for args in commands:
                buffer = io.StringIO()
                with contextlib.redirect_stdout(buffer):
                    self.assertEqual(0, main(args))
                outputs.append(json.loads(buffer.getvalue()))
            context = outputs[-1]
            self.assertEqual("ws-cli", context["workspace"]["workspace_id"])
            self.assertEqual("inc-cli", context["incident"]["incident_id"])
            self.assertEqual("prometheus", context["stream"]["source_provenance"][0]["name"])

    def test_dashboard_exposes_workspace_incident_controls(self) -> None:
        html = Path("frontend/index.html").read_text(encoding="utf-8")
        self.assertIn("Ase Labs Temporal Awareness v4.4.1", html)
        self.assertIn("Incident Workspace Runtime", html)
        self.assertIn("createWorkspace()", html)
        self.assertIn("createIncident()", html)
        self.assertIn("createIncidentStream()", html)
        self.assertIn("loadIncidentRuntime()", html)
        self.assertIn("loadIncidentTimeline()", html)
        self.assertNotIn("v4.3.0", html)

    def test_api_exposes_workspace_incident_stream_and_aggregate_paths(self) -> None:
        from fastapi.testclient import TestClient

        app = create_app(":memory:")
        with TestClient(app) as client:
            workspace = client.post("/workspaces", json={"workspace_id": "ws-api", "name": "API", "owner": "ahmet"})
            self.assertEqual(200, workspace.status_code)
            workspace_update = client.patch("/workspaces/ws-api", json={"owner": "operations-lead", "status": "active"})
            self.assertEqual(200, workspace_update.status_code)
            self.assertEqual("operations-lead", workspace_update.json()["owner"])
            incident = client.post("/workspaces/ws-api/incidents", json={
                "incident_id": "inc-api", "title": "API incident", "owner": "ahmet", "severity": "critical"
            })
            self.assertEqual(200, incident.status_code)
            stream = client.post("/incidents/inc-api/streams", json={
                "stream_id": "api-stream", "name": "API stream", "owner": "api-team",
                "source_provenance": [{"type": "monitoring", "name": "prometheus"}],
            })
            self.assertEqual(200, stream.status_code)
            context = client.get("/streams/api-stream/context")
            self.assertEqual("inc-api", context.json()["incident"]["incident_id"])
            runtime = client.get("/incidents/inc-api/runtime")
            self.assertEqual(1, runtime.json()["aggregate"]["stream_count"])
            domains = client.get("/incidents/inc-api/domains")
            self.assertEqual("pinned_payload", domains.json()["binding_mode"])
            governance = client.get("/governance/incidents/inc-api/export?redact=false")
            self.assertEqual(200, governance.status_code)
            self.assertEqual("incident", governance.json()["export_scope"])
            health = client.get("/health").json()
            self.assertEqual("enabled", health["incident_workspace_runtime"])


if __name__ == "__main__":
    unittest.main()
