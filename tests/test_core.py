from __future__ import annotations

import json
import unittest
from pathlib import Path

from temporal_awareness import (
    EventLedger,
    StateUpdateEngine,
    ScenarioEngine,
    Scenario,
    CTASEvaluator,
)

CASES_DIR = Path(__file__).parent / "cases"


def load_case(name: str) -> dict:
    with open(CASES_DIR / name, "r", encoding="utf-8") as f:
        return json.load(f)


class TemporalAwarenessCoreTests(unittest.TestCase):
    def build_state(self, case: dict, analysis_time: str | None = None):
        ledger = EventLedger.from_json_case(case)
        if analysis_time is None:
            analysis_time = max(event["capture_time"] for event in case["events"])
        engine = StateUpdateEngine(ledger)
        state = engine.analyze_checkpoint(analysis_time)
        return ledger, engine, state

    def test_simple_drift(self):
        case = load_case("test_drift.json")
        _, engine, state = self.build_state(case)
        self.assertEqual(state.system_status, "further_degraded")
        self.assertEqual(len(state.detected_trends), 2)
        self.assertEqual(len(state.detected_breaks), 0)
        self.assertEqual(state.change_classification, "drift")

    def test_sudden_break(self):
        case = load_case("test_break.json")
        _, engine, state = self.build_state(case)
        self.assertEqual(state.system_status, "unstable")
        self.assertGreaterEqual(len(state.detected_breaks), 1)
        self.assertIn(state.change_classification, {"turning_point", "break"})

    def test_future_leak_checkpoint(self):
        case = load_case("test_future_leak.json")
        checkpoint = case["analysis_checkpoints"][0]
        ledger = EventLedger.from_json_case(case)
        engine = StateUpdateEngine(ledger)
        state = engine.analyze_checkpoint(checkpoint["analysis_time"])
        self.assertEqual(set(state.used_events), set(checkpoint["allowed_events"]))
        self.assertEqual(set(state.excluded_future_events), set(checkpoint["excluded_events"]))
        self.assertNotIn("EL-001", state.used_events)
        self.assertIn("EL-001", state.excluded_future_events)

    def test_automatic_rollback_no_manual_fallback(self):
        case = load_case("test_rollback.json")
        _, engine, state = self.build_state(case)
        rollbacks = engine.hypothesis_manager.rollbacks
        self.assertEqual(len(rollbacks), 1, "rollback must be triggered automatically")
        rollback = rollbacks[0]
        self.assertEqual(rollback.discarded_hypothesis, "H-001")
        discarded = engine.hypothesis_manager.discarded()
        self.assertEqual([h.label for h in discarded], ["increased_load"])
        active_labels = [h.label for h in engine.hypothesis_manager.active()]
        self.assertIn("network_problem", active_labels)

    def test_weak_evidence_no_critical_jump(self):
        case = load_case("test_weak_evidence.json")
        _, engine, state = self.build_state(case)
        self.assertNotEqual(state.system_status, "critical")
        self.assertEqual(state.system_status, "observed")
        self.assertIn("weak_signal", state.change_classification)
        self.assertTrue(any(w.startswith("weak_evidence_no_strong_jump") for w in state.warnings))

    def test_scenario_abort_condition(self):
        case = load_case("test_scenario_abort.json")
        ledger, engine, state = self.build_state(case)
        scenario_engine = ScenarioEngine()
        scenario_engine.add_scenario(Scenario(**case["scenario"]))
        results = scenario_engine.evaluate(state, ledger.get_allowed_events(max(e["capture_time"] for e in case["events"])))
        self.assertEqual(results[0].status, "aborted")
        self.assertIn("abort_condition_met", results[0].warnings)

    def test_ctas_outputs_weighted_and_equal_weight(self):
        case = load_case("test_future_leak.json")
        checkpoint = case["analysis_checkpoints"][0]
        ledger = EventLedger.from_json_case(case)
        engine = StateUpdateEngine(ledger)
        state = engine.analyze_checkpoint(checkpoint["analysis_time"])
        # Add expected_excluded_events in the format CTAS reads.
        case["ground_truth"]["expected_excluded_events"] = checkpoint["excluded_events"]
        result = CTASEvaluator().evaluate_case(state, case, rollbacks=engine.hypothesis_manager.rollbacks)
        self.assertGreaterEqual(result.data_integrity, 1.0)
        self.assertIn("weighted_ctas", result.to_dict())
        self.assertIn("equal_weight_ctas", result.to_dict())


if __name__ == "__main__":
    unittest.main()
