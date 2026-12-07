from __future__ import annotations

import json
import os
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path

from temporal_awareness.action_engine import ActionEngine
from temporal_awareness.api import create_app
from temporal_awareness.domain_registry import get_domain_registry
from temporal_awareness.hypothesis_manager import HypothesisManager
from temporal_awareness.governance import GovernanceManager
from temporal_awareness.ledger import EventLedger
from temporal_awareness.observation_controller import ObservationController, ObservationScheduler
from temporal_awareness.state_engine import StateUpdateEngine
from temporal_awareness.models import ActionItem
from temporal_awareness.storage import SQLiteRepository
from temporal_awareness.work_loop import ActionOutcomeEvaluator, TemporalWorkLoop


def event_payload(event_id: str, content: str, capture_time: str, *, observation_types=None, status="degraded") -> dict:
    return {
        "event_id": event_id,
        "content": content,
        "event_time": capture_time,
        "capture_time": capture_time,
        "source": {"type": "monitoring", "name": "v430-test", "reliability": "high"},
        "relations_to_previous_events": [],
        "evidence_strength": 0.92,
        "uncertainty": 0.08,
        "observation_types": observation_types or [],
        "categorical_states": {"system_status_before": "stable", "system_status_after": status},
    }


class DomainPackageV430Tests(unittest.TestCase):
    def tearDown(self) -> None:
        os.environ.pop("TA_DOMAIN_PACK_DIRS", None)
        get_domain_registry(force_reload=True)

    def test_bundled_cache_package_adds_hypothesis_and_action_without_python_case(self) -> None:
        registry = get_domain_registry(force_reload=True)
        self.assertIn("cache_saturation", registry.hypotheses)
        self.assertEqual("diagnose_cache_layer", registry.action_for("redis").action_type)

        repository = SQLiteRepository(":memory:")
        ledger = EventLedger(repository, stream_id="cache-incident")
        stored = ledger.add_event(event_payload(
            "CACHE-001",
            "Redis evictions spike and cache hit rate dropped after memory pressure.",
            "2026-07-10T10:00:00+00:00",
        ))
        self.assertIn("cache_evictions_increase", stored.observation_types)
        self.assertIn("cache_hit_rate_drop", stored.observation_types)

        engine = StateUpdateEngine(ledger, HypothesisManager(stream_id="cache-incident"))
        state = engine.analyze_checkpoint("2026-07-10T10:05:00+00:00")
        hypotheses = list(engine.hypothesis_manager.hypotheses.values())
        self.assertIn("cache_saturation", {item.label for item in hypotheses})
        actions = ActionEngine().propose(state, hypotheses, [])
        self.assertIn("diagnose_cache_layer", {item.action_type for item in actions})
        repository.close()

    def test_external_domain_package_is_loaded_and_validated(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            package = {
                "schema_version": "1.0",
                "package_id": "dns_extension",
                "version": "1.0.0",
                "description": "DNS extension test",
                "hypothesis_aliases": {"dns": "dns_failure"},
                "observation_aliases": {"nxdomain": "dns_nxdomain_spike"},
                "hypotheses": [{
                    "label": "dns_failure",
                    "description": "DNS resolution failures cause request errors.",
                    "supports": ["dns_nxdomain_spike", "dns_timeout_increase"],
                    "contradicts": ["dns_metrics_normal"],
                    "alternatives": ["network_problem"],
                    "action": {
                        "action_type": "diagnose_dns",
                        "title": "DNS-Auflösung prüfen",
                        "guidance": "Resolver, NXDOMAIN und Timeouts vergleichen.",
                        "priority": "high",
                        "intended_effect": "DNS wird bestätigt oder ausgeschlossen.",
                        "success_observations": ["dns_nxdomain_spike", "dns_timeout_increase", "dns_metrics_normal"],
                        "failure_observations": ["measurement_failed"],
                        "observation_window_seconds": 600
                    }
                }],
                "text_rules": [{"observation": "dns_nxdomain_spike", "contains_any": ["nxdomain spike"]}]
            }
            Path(temp_dir, "dns.json").write_text(json.dumps(package), encoding="utf-8")
            os.environ["TA_DOMAIN_PACK_DIRS"] = temp_dir
            registry = get_domain_registry(force_reload=True)
            self.assertEqual("dns_failure", registry.normalize_hypothesis_label("dns"))
            self.assertEqual(["dns_nxdomain_spike"], registry.infer_observations("NXDOMAIN spike observed"))
            self.assertEqual("diagnose_dns", registry.action_for("dns_failure").action_type)
            self.assertEqual(3, registry.describe()["package_count"])

    def test_invalid_external_package_fails_closed_on_unknown_alternative(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            invalid = {
                "schema_version": "1.0",
                "package_id": "invalid_extension",
                "version": "1.0.0",
                "hypotheses": [{
                    "label": "invalid_cause",
                    "description": "Invalid test cause.",
                    "supports": ["invalid_signal"],
                    "contradicts": [],
                    "alternatives": ["missing_hypothesis"]
                }]
            }
            Path(temp_dir, "invalid.json").write_text(json.dumps(invalid), encoding="utf-8")
            os.environ["TA_DOMAIN_PACK_DIRS"] = temp_dir
            with self.assertRaisesRegex(ValueError, "unknown alternatives"):
                get_domain_registry(force_reload=True)

    def test_diagnostic_action_needs_contract_matching_evidence(self) -> None:
        repository = SQLiteRepository(":memory:")
        ledger = EventLedger(repository, stream_id="diagnostic-contract")
        event = ledger.prepare_event(event_payload(
            "DIAG-OUT-001",
            "An unrelated system metric recovered.",
            "2026-07-10T10:00:00+00:00",
            observation_types=["network_metrics_normal"],
            status="recovered",
        ))
        action = ActionItem(
            action_id="ACT-DIAG-CONTRACT",
            stream_id="diagnostic-contract",
            state_id="STATE-DIAG-CONTRACT",
            action_type="diagnose_cache_layer",
            title="Cache prüfen",
            rationale="Cache-Hypothese prüfen.",
            priority="high",
            intended_effect="Cache bestätigen oder ausschließen.",
            success_observations=["cache_metrics_normal", "cache_evictions_increase"],
            failure_observations=["measurement_failed"],
            observation_window_seconds=600,
        )
        outcome = ActionOutcomeEvaluator().evaluate(action, [event], actor="tester")
        self.assertEqual("inconclusive", outcome.verdict)
        repository.close()


class ObservationControllerV430Tests(unittest.TestCase):
    def _seed_active_action(self, repository: SQLiteRepository, stream_id: str = "observation-runtime"):
        ledger = EventLedger(repository, stream_id=stream_id)
        ledger.add_event(event_payload(
            "OBS-EVT-001",
            "Packet loss increases on the provider path.",
            "2026-07-10T10:00:00+00:00",
            observation_types=["packet_loss_increase"],
            status="unstable",
        ))
        engine = StateUpdateEngine(ledger, HypothesisManager(stream_id=stream_id))
        state = engine.analyze_checkpoint("2026-07-10T10:05:00+00:00")
        hypotheses = list(engine.hypothesis_manager.hypotheses.values())
        actions = ActionEngine().propose(state, hypotheses, [])
        repository.save_engine_run_atomic(state, hypotheses, [], actions)
        action = next(item for item in actions if item.action_type == "isolate_network_path")
        acknowledged = repository.transition_action(
            action.action_id,
            stream_id=stream_id,
            new_status="acknowledged",
            expected_version=action.version,
            actor="tester",
        )
        active = repository.transition_action(
            action.action_id,
            stream_id=stream_id,
            new_status="in_progress",
            expected_version=acknowledged.version,
            actor="tester",
        )
        plan = repository.list_observation_plans(stream_id=stream_id, action_id=action.action_id)[0]
        return state, active, plan

    def test_transition_starts_timer_and_tick_creates_one_overdue_followup(self) -> None:
        repository = SQLiteRepository(":memory:")
        _state, active, plan = self._seed_active_action(repository)
        self.assertEqual("scheduled", plan.status)
        self.assertEqual(active.version, plan.action_version)

        due = ObservationController(repository, active.stream_id).tick(plan.due_at)
        self.assertEqual(1, due.due)
        self.assertEqual("due", repository.get_observation_plan(plan.plan_id, active.stream_id).status)

        overdue_time = plan.overdue_at + timedelta(seconds=1)
        overdue = ObservationController(repository, active.stream_id).tick(overdue_time)
        self.assertEqual(1, overdue.overdue)
        self.assertEqual(1, len(overdue.followup_action_ids))
        stored_plan = repository.get_observation_plan(plan.plan_id, active.stream_id)
        self.assertEqual("overdue", stored_plan.status)
        self.assertIsNotNone(stored_plan.followup_action_id)

        replay = ObservationController(repository, active.stream_id).tick(overdue_time + timedelta(seconds=60))
        self.assertEqual([], replay.followup_action_ids)
        followups = [
            item for item in repository.list_actions(stream_id=active.stream_id)
            if item.action_type == "collect_action_outcome"
        ]
        self.assertEqual(1, len(followups))
        repository.close()

    def test_recorded_outcome_resolves_open_plan_atomically(self) -> None:
        repository = SQLiteRepository(":memory:")
        _state, active, plan = self._seed_active_action(repository, stream_id="observation-outcome")
        outcome_time = plan.due_at + timedelta(seconds=10)
        result = TemporalWorkLoop(repository, active.stream_id).record_outcome(
            active.action_id,
            event_payload(
                "OBS-OUT-001",
                "Packet loss resolved and network metrics normal.",
                outcome_time.isoformat(),
                observation_types=["packet_loss_normal", "network_metrics_normal"],
                status="recovered",
            ),
            expected_version=active.version,
            actor="tester",
        )
        stored_plan = repository.get_observation_plan(plan.plan_id, active.stream_id)
        self.assertEqual("resolved", stored_plan.status)
        self.assertEqual(result.outcome.outcome_id, stored_plan.outcome_id)
        self.assertEqual(1, repository.table_counts(active.stream_id)["observation_plans"])
        impact = GovernanceManager(repository, stream_id=active.stream_id).derived_impact_for_event("OBS-OUT-001")
        self.assertIn(plan.plan_id, impact["observation_plans"])
        repository.close()

    def test_scheduler_scans_open_streams_and_retains_runtime_status(self) -> None:
        repository = SQLiteRepository(":memory:")
        _state, active, plan = self._seed_active_action(repository, stream_id="scheduled-runtime")
        scheduler = ObservationScheduler(repository, poll_seconds=5, create_followups=True)
        result = scheduler.run_once(plan.overdue_at + timedelta(seconds=1))
        self.assertEqual(1, result["stream_count"])
        self.assertEqual(1, result["checked_plans"])
        self.assertEqual(1, len(result["followup_action_ids"]))
        status = scheduler.snapshot()
        self.assertTrue(status["enabled"])
        self.assertEqual(1, status["cycle_count"])
        self.assertEqual([active.stream_id], status["last_streams"])
        repository.close()

    def test_api_exposes_domain_and_observation_controller(self) -> None:
        from fastapi.testclient import TestClient

        app = create_app(":memory:")
        with TestClient(app) as client:
            domains = client.get("/domains")
            self.assertEqual(200, domains.status_code)
            self.assertIn("cache_saturation", domains.json()["hypotheses"])
            health = client.get("/health").json()
            self.assertEqual("active", health["observation_scheduler"])
            status = client.get("/observation-controller/status")
            self.assertEqual(200, status.status_code)
            self.assertTrue(status.json()["enabled"])
            tick = client.post("/observation-controller/tick", json={
                "stream_id": "empty",
                "as_of": "2026-07-10T10:00:00+00:00",
            })
            self.assertEqual(200, tick.status_code)
            self.assertEqual(0, tick.json()["checked"])


if __name__ == "__main__":
    unittest.main()
