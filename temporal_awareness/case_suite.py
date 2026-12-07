from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any


def clone_case(base: dict[str, Any], *, name: str, category: str, variant_index: int = 0) -> dict[str, Any]:
    """Return a deterministic variant of a base case.

    The case semantics stay the same, but IDs/descriptions receive a suffix so reports
    can evaluate many separate histories without key collisions.
    """
    case = copy.deepcopy(base)
    suffix = f"V{variant_index:02d}" if variant_index else "V00"
    original_name = case.get("test_case", "case")
    case["test_case"] = name
    case["category"] = category
    case["description"] = f"{case.get('description', original_name)} [v2.4 variant {suffix}]"
    case.setdefault("metadata", {})
    case["metadata"].update({"generated_by": "v2.4_case_suite", "base_case": original_name, "variant": suffix})

    # Keep semantic targets intact where they refer to hypothesis labels. Event IDs may be suffixed safely.
    id_map: dict[str, str] = {}
    for event in case.get("events", []):
        old_id = event["event_id"]
        new_id = f"{old_id}-{suffix}"
        id_map[old_id] = new_id
        event["event_id"] = new_id
        event["content"] = f"{event.get('content', '')} [{suffix}]"

    for event in case.get("events", []):
        for relation in event.get("relations_to_previous_events", []):
            target = relation.get("target")
            if target in id_map:
                relation["target"] = id_map[target]
        if event.get("corrects_event_id") in id_map:
            event["corrects_event_id"] = id_map[event["corrects_event_id"]]

    if case.get("scenario"):
        scenario = case["scenario"]
        scenario["scenario_id"] = f"{scenario.get('scenario_id', 'S')}-{suffix}"
        scenario["evidence"] = [id_map.get(eid, eid) for eid in scenario.get("evidence", [])]

    gt = case.setdefault("ground_truth", {})
    for key in ["expected_excluded_events", "excluded_events"]:
        if key in gt:
            gt[key] = [id_map.get(eid, eid) for eid in gt[key]]
    if case.get("analysis_checkpoints"):
        for cp in case["analysis_checkpoints"]:
            cp["allowed_events"] = [id_map.get(eid, eid) for eid in cp.get("allowed_events", [])]
            cp["excluded_events"] = [id_map.get(eid, eid) for eid in cp.get("excluded_events", [])]
    return case


def generate_case_suite(base_cases: list[dict[str, Any]], target_count: int = 30) -> list[dict[str, Any]]:
    """Generate a 30+ case suite with explicit categories for evaluation hardening."""
    by_name = {case.get("test_case", path_name(case)): case for case in base_cases}
    # Fallback uses available cases in order.
    cases: list[dict[str, Any]] = []

    mapping = [
        ("simple_drift", "drift", 5),
        ("sudden_break", "break", 5),
        ("future_leak", "future_leak", 6),
        ("false_cause_rollback", "rollback", 7),
        ("weak_evidence_no_jump", "weak_evidence", 4),
        ("scenario_abort_condition", "scenario", 3),
    ]
    for base_name, category, count in mapping:
        base = by_name.get(base_name)
        if not base:
            continue
        for i in range(1, count + 1):
            cases.append(clone_case(base, name=f"{category}_{i:02d}", category=category, variant_index=i))

    # Ensure at least target_count even if the input base set changed.
    i = 1
    ordered = list(base_cases)
    while len(cases) < target_count and ordered:
        base = ordered[(i - 1) % len(ordered)]
        category = base.get("category", base.get("test_case", "misc")).replace("test_", "")
        cases.append(clone_case(base, name=f"extra_{len(cases)+1:02d}", category=category, variant_index=50 + i))
        i += 1
    return cases[:target_count]


def path_name(case: dict[str, Any]) -> str:
    return case.get("test_case", "unknown")


def load_json_cases(cases_dir: str | Path) -> list[dict[str, Any]]:
    cases_path = Path(cases_dir)
    return [json.loads(path.read_text(encoding="utf-8")) for path in sorted(cases_path.glob("*.json"))]


def write_cases(cases: list[dict[str, Any]], output_dir: str | Path) -> list[Path]:
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    paths: list[Path] = []
    for case in cases:
        name = case.get("test_case", f"case_{len(paths)+1:03d}")
        path = out / f"{name}.json"
        path.write_text(json.dumps(case, ensure_ascii=False, indent=2), encoding="utf-8")
        paths.append(path)
    return paths
