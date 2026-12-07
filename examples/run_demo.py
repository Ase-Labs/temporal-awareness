from __future__ import annotations

from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import json

# Allow running without installation from project root or examples/.
ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from temporal_awareness import VERSION, EventLedger, StateUpdateEngine, CTASEvaluator, ScenarioEngine, Scenario

CASES_DIR = ROOT / "demo_cases"
REPORT_DIR = ROOT / "data"
REPORT_DIR.mkdir(exist_ok=True)


def load_case(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def run_case(case_path: Path) -> dict:
    case = load_case(case_path)
    ledger = EventLedger.from_json_case(case)
    if case.get("analysis_checkpoints"):
        analysis_time = case["analysis_checkpoints"][0]["analysis_time"]
        if "ground_truth" in case:
            case["ground_truth"]["expected_excluded_events"] = case["analysis_checkpoints"][0].get("excluded_events", [])
    else:
        analysis_time = max(event["capture_time"] for event in case["events"])

    engine = StateUpdateEngine(ledger)
    state = engine.analyze_checkpoint(analysis_time)

    scenario_results = []
    if case.get("scenario"):
        scenario_engine = ScenarioEngine()
        scenario_engine.add_scenario(Scenario(**case["scenario"]))
        scenario_results = [s.to_dict() for s in scenario_engine.evaluate(state, ledger.get_allowed_events(analysis_time))]

    ctas = CTASEvaluator().evaluate_case(state, case, rollbacks=engine.hypothesis_manager.rollbacks)
    return {
        "test_case": case.get("test_case", case_path.stem),
        "analysis_time": analysis_time,
        "state": state.to_dict(),
        "hypotheses": [h.to_dict() for h in engine.hypothesis_manager.hypotheses.values()],
        "rollbacks": [r.to_dict() for r in engine.hypothesis_manager.rollbacks],
        "scenarios": scenario_results,
        "ctas": ctas.to_dict(),
    }


def main() -> None:
    results = [run_case(path) for path in sorted(CASES_DIR.glob("*.json"))]
    report_path = REPORT_DIR / "demo_report.json"
    report_path.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"Temporal Awareness Runtime v{VERSION} Demo")
    print("================================")
    for result in results:
        print(f"- {result['test_case']}: status={result['state']['system_status']}, change={result['state']['change_classification']}, weighted_ctas={result['ctas']['weighted_ctas']}, equal_ctas={result['ctas']['equal_weight_ctas']}")
        if result["rollbacks"]:
            for rb in result["rollbacks"]:
                print(f"  rollback: {rb['rollback_id']} discarded={rb['discarded_hypothesis']} replacement={rb['replacement_hypothesis']}")
        if result["scenarios"]:
            for s in result["scenarios"]:
                print(f"  scenario: {s['scenario_id']} status={s['status']} score={s['plausibility_score']}")
    print(f"\nReport written to: {report_path}")


if __name__ == "__main__":
    main()
