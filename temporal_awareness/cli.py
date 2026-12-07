from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

from .version import VERSION
from .product import DISPLAY_NAME, EDITION, PUBLISHER, product_manifest
from .action_engine import ActionEngine
from .ledger import EventLedger
from .state_engine import StateUpdateEngine
from .storage import SQLiteRepository
from .reporting import ReportGenerator, load_cases
from .timeline import TimelineGenerator
from .pilot_report import PilotReportGenerator, load_pilot_cases
from .checkpoint_explainer import CheckpointExplainer
from .validation import ValidationReportGenerator
from .external_validation import ExternalValidationHarness
from .governance import GovernanceManager
from .local_llm_validation import LocalLLMValidationRunner, DEFAULT_INCIDENT_TEXT
from .validation_split import BlindSplitBuilder
from .local_baseline_compare import LocalBaselineComparisonRunner
from .benchmark import BenchmarkEvidenceRunner, load_benchmark_cases
from .external_scoring import score_external_outputs
from .engine_external import run_engine_evidence
from .local_llamacpp_evidence import LocalLlamaCppEvidenceRunner, load_local_model_configs
from .security import stable_hash
from .models import DEFAULT_STREAM_ID, Hypothesis, normalize_stream_id, parse_dt
from .runtime import hypotheses_for_state
from .work_loop import TemporalWorkLoop
from .observation_controller import ObservationController
from .domain_registry import get_domain_registry
from .incident_workspace import IncidentWorkspaceRuntime


def _read_events(path: Path) -> list[dict[str, Any]]:
    text = path.read_text(encoding="utf-8").strip()
    if not text:
        return []
    if path.suffix.lower() == ".jsonl":
        return [json.loads(line) for line in text.splitlines() if line.strip()]
    payload = json.loads(text)
    if isinstance(payload, dict) and "events" in payload:
        payload = payload["events"]
    if not isinstance(payload, list):
        raise ValueError("input must be a JSON array, JSONL file, or object with an events array")
    return payload


def _ledger_from_db(db_path: str, stream_id: str = DEFAULT_STREAM_ID) -> tuple[SQLiteRepository, EventLedger]:
    repo = SQLiteRepository(db_path)
    return repo, EventLedger(repository=repo, stream_id=normalize_stream_id(stream_id))


def cmd_version(args: argparse.Namespace) -> int:
    print(VERSION)
    return 0



def cmd_about(args: argparse.Namespace) -> int:
    payload = product_manifest()
    if getattr(args, "json", False):
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        print(f"{payload['display_name']} v{payload['version']}")
        print(f"Edition: {payload['edition']}")
        print(f"Publisher: {payload['publisher']}")
        print(f"Category: {payload['category']}")
        print(f"License: {payload['license']}")
    return 0

def cmd_ingest(args: argparse.Namespace) -> int:
    repo, ledger = _ledger_from_db(args.db, args.stream_id)
    try:
        events = _read_events(Path(args.file))
        stored = []
        for event in events:
            stored.append(ledger.add_event(event).to_dict())
        result = {"version": VERSION, "db": args.db, "stream_id": ledger.stream_id, "stored_events": len(stored), "event_ids": [e["event_id"] for e in stored]}
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def _checkpoint_fingerprint(stream_id: str, analysis_time: str, question: str | None, allowed_event_ids: list[str]) -> str:
    return stable_hash({
        "kind": "analysis_checkpoint",
        "stream_id": normalize_stream_id(stream_id),
        "analysis_time": analysis_time,
        "allowed_event_ids": list(allowed_event_ids),
        "question": question or "",
        "engine_version": VERSION,
    })


def _hypotheses_for_state(repo: SQLiteRepository, state) -> list[Hypothesis]:
    return hypotheses_for_state(repo, state)


def _checkpoint_scoped_rollbacks(state, candidates):
    used = set(getattr(state, "used_events", []) or [])
    return [
        rollback for rollback in candidates
        if rollback.trigger_event in used and rollback.rollback_time <= state.analysis_time
    ]


def cmd_checkpoint(args: argparse.Namespace) -> int:
    repo, ledger = _ledger_from_db(args.db, args.stream_id)
    try:
        analysis_time = parse_dt(args.analysis_time, "analysis_time").isoformat()
        allowed = ledger.get_allowed_events(parse_dt(analysis_time, "analysis_time"))
        excluded = ledger.get_excluded_future_events(parse_dt(analysis_time, "analysis_time"))
        allowed_event_ids = [event.event_id for event in allowed]
        fingerprint = _checkpoint_fingerprint(ledger.stream_id, analysis_time, args.question, allowed_event_ids)
        existing = repo.get_state_by_analysis_fingerprint(fingerprint, stream_id=ledger.stream_id)
        idempotent_replay = existing is not None
        if existing is not None:
            state = existing
            hypotheses = _hypotheses_for_state(repo, state)
            rollbacks = _checkpoint_scoped_rollbacks(state, repo.list_rollbacks(stream_id=ledger.stream_id))
            actions = repo.list_actions(stream_id=ledger.stream_id, state_id=state.state_id)
        else:
            run_id = args.run_id or f"CLI-{fingerprint[:8]}"
            engine = StateUpdateEngine(ledger, run_id=run_id)
            state = engine.analyze_checkpoint(analysis_time)
            state.analysis_fingerprint = fingerprint
            hypotheses = list(engine.hypothesis_manager.hypotheses.values())
            rollbacks = _checkpoint_scoped_rollbacks(state, engine.hypothesis_manager.rollbacks)
            actions = ActionEngine(repo.domain_registry_for_stream(ledger.stream_id)).propose(state, hypotheses, rollbacks)
            repo.save_engine_run_atomic(
                state,
                hypotheses,
                list(engine.hypothesis_manager.rollbacks),
                actions,
            )
        explanation = CheckpointExplainer().explain(
            question=args.question,
            state=state,
            allowed_events=allowed,
            excluded_future_events=excluded,
            hypotheses=hypotheses,
            rollbacks=rollbacks,
        ).to_dict()
        output = {
            "version": VERSION,
            "stream_id": ledger.stream_id,
            "analysis_fingerprint": fingerprint,
            "idempotent_replay": idempotent_replay,
            "answer": explanation["answer"],
            "explanation": explanation,
            "state": state.to_dict(),
            "hypotheses": [h.to_dict() for h in hypotheses],
            "rollbacks": [rb.to_dict() for rb in rollbacks],
            "actions": [action.to_dict() for action in actions],
        }
        print(json.dumps(output, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_report(args: argparse.Namespace) -> int:
    cases = load_cases(args.cases)
    report = ReportGenerator().run_cases(cases)
    paths = ReportGenerator().write_report(report, args.out)
    print(json.dumps({"version": VERSION, "winner_weighted": report.winner_weighted, "case_count": report.case_count, "paths": {k: str(v) for k, v in paths.items()}}, ensure_ascii=False, indent=2))
    return 0


def cmd_timeline(args: argparse.Namespace) -> int:
    case = json.loads(Path(args.case).read_text(encoding="utf-8"))
    report = TimelineGenerator().build(case)
    paths = TimelineGenerator().write(report, args.out)
    print(json.dumps({"version": VERSION, "test_case": report.test_case, "steps": len(report.steps), "rollbacks": len(report.rollbacks), "paths": {k: str(v) for k, v in paths.items()}}, ensure_ascii=False, indent=2))
    return 0



def cmd_pilot_report(args: argparse.Namespace) -> int:
    cases = load_pilot_cases(args.cases)
    generator = PilotReportGenerator()
    report = generator.run_cases(cases)
    paths = generator.write_report(report, args.out)
    print(json.dumps({
        "version": VERSION,
        "case_count": report.case_count,
        "pilot_metrics": report.pilot_metrics,
        "winner_weighted": report.baseline_report.get("winner_weighted"),
        "paths": {k: str(v) for k, v in paths.items()},
    }, ensure_ascii=False, indent=2))
    return 0



def cmd_validate(args: argparse.Namespace) -> int:
    cases = load_cases(args.cases)
    generator = ValidationReportGenerator(baseline_id=args.baseline)
    report = generator.run_cases(cases, baseline_id=args.baseline)
    paths = generator.write_report(report, args.out)
    print(json.dumps({
        "version": VERSION,
        "baseline_id": report.baseline_id,
        "case_count": report.case_count,
        "passed_cases": report.passed_cases,
        "failed_cases": report.failed_cases,
        "failure_rate": report.failure_rate,
        "paths": {k: str(v) for k, v in paths.items()},
    }, ensure_ascii=False, indent=2))
    return 0


def cmd_external_pack(args: argparse.Namespace) -> int:
    cases = load_cases(args.cases)
    pack = ExternalValidationHarness(redact=not args.no_redact).run_cases(cases, question=args.question)
    paths = ExternalValidationHarness(redact=not args.no_redact).write_pack(pack, args.out)
    print(json.dumps({
        "version": VERSION,
        "adapter_id": pack.adapter_id,
        "case_count": pack.case_count,
        "paths": {k: str(v) for k, v in paths.items()},
    }, ensure_ascii=False, indent=2))
    return 0



def cmd_blind_split(args: argparse.Namespace) -> int:
    cases = load_cases(args.cases)
    builder = BlindSplitBuilder(seed=args.seed)
    paths = builder.write_split(
        cases,
        args.out,
        validation_fraction=args.validation_fraction,
        holdout_fraction=args.holdout_fraction,
    )
    print(json.dumps({"version": VERSION, "paths": {k: str(v) for k, v in paths.items()}}, ensure_ascii=False, indent=2))
    return 0

def cmd_governance_export(args: argparse.Namespace) -> int:
    repo, _ledger = _ledger_from_db(args.db, args.stream_id)
    try:
        bundle = GovernanceManager(repo, stream_id=args.stream_id).export_bundle(
            redact=not args.no_redact,
            include_audit=not args.no_audit,
            audit_limit=args.audit_limit,
        )
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(bundle, ensure_ascii=False, indent=2), encoding="utf-8")
        print(json.dumps({"version": VERSION, "path": str(out), "counts": bundle.get("counts", {})}, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_retention_preview(args: argparse.Namespace) -> int:
    repo, _ledger = _ledger_from_db(args.db, args.stream_id)
    try:
        preview = GovernanceManager(repo, stream_id=args.stream_id).retention_preview(
            older_than_days=args.older_than_days,
            cutoff=args.cutoff,
        )
        print(json.dumps(preview.to_dict(), ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_actions_list(args: argparse.Namespace) -> int:
    repo, _ledger = _ledger_from_db(args.db, args.stream_id)
    try:
        actions = repo.list_actions(
            stream_id=args.stream_id,
            status=args.status,
            state_id=args.state_id,
        )
        print(json.dumps({
            "version": VERSION,
            "stream_id": args.stream_id,
            "count": len(actions),
            "actions": [action.to_dict() for action in actions],
        }, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_action_transition(args: argparse.Namespace) -> int:
    repo, _ledger = _ledger_from_db(args.db, args.stream_id)
    try:
        action = repo.transition_action(
            args.action_id,
            stream_id=args.stream_id,
            new_status=args.status,
            expected_version=args.expected_version,
            actor=args.actor,
            note=args.note,
        )
        print(json.dumps({"version": VERSION, "action": action.to_dict()}, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_action_outcome(args: argparse.Namespace) -> int:
    repo, _ledger = _ledger_from_db(args.db, args.stream_id)
    try:
        event = json.loads(Path(args.event_file).read_text(encoding="utf-8"))
        if not isinstance(event, dict):
            raise ValueError("outcome event file must contain one JSON object")
        if "stream_id" not in event:
            event["stream_id"] = args.stream_id
        result = TemporalWorkLoop(repo, args.stream_id).record_outcome(
            args.action_id,
            event,
            expected_version=args.expected_version,
            actor=args.actor,
            note=args.note or "",
            declared_verdict=args.declared_verdict,
            analysis_time=args.analysis_time,
        )
        print(json.dumps({"version": VERSION, **result.to_dict()}, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_observations_list(args: argparse.Namespace) -> int:
    repo, _ledger = _ledger_from_db(args.db, args.stream_id)
    try:
        plans = repo.list_observation_plans(
            stream_id=args.stream_id,
            action_id=args.action_id,
            status=args.status,
        )
        print(json.dumps({
            "version": VERSION,
            "stream_id": args.stream_id,
            "count": len(plans),
            "observation_plans": [plan.to_dict() for plan in plans],
        }, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_observations_tick(args: argparse.Namespace) -> int:
    repo, _ledger = _ledger_from_db(args.db, args.stream_id)
    try:
        result = ObservationController(repo, args.stream_id).tick(
            args.as_of,
            create_followups=not args.no_followups,
        )
        print(json.dumps({"version": VERSION, **result.to_dict()}, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_workspaces_list(args: argparse.Namespace) -> int:
    repo = SQLiteRepository(args.db)
    try:
        print(json.dumps({
            "version": VERSION,
            "workspaces": [item.to_dict() for item in repo.list_workspaces(status=args.status)],
        }, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_workspace_create(args: argparse.Namespace) -> int:
    repo = SQLiteRepository(args.db)
    try:
        workspace = IncidentWorkspaceRuntime(repo).create_workspace(
            workspace_id=args.workspace_id,
            name=args.name,
            owner=args.owner,
            description=args.description or "",
        )
        print(json.dumps({"version": VERSION, "workspace": workspace.to_dict()}, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_workspace_update(args: argparse.Namespace) -> int:
    repo = SQLiteRepository(args.db)
    try:
        workspace = IncidentWorkspaceRuntime(repo).update_workspace(
            args.workspace_id,
            name=args.name,
            owner=args.owner,
            status=args.status,
            description=args.description,
        )
        print(json.dumps({"version": VERSION, "workspace": workspace.to_dict()}, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_incidents_list(args: argparse.Namespace) -> int:
    repo = SQLiteRepository(args.db)
    try:
        print(json.dumps({
            "version": VERSION,
            "incidents": [item.to_dict() for item in repo.list_incidents(workspace_id=args.workspace_id, status=args.status)],
        }, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_incident_create(args: argparse.Namespace) -> int:
    repo = SQLiteRepository(args.db)
    try:
        incident = IncidentWorkspaceRuntime(repo).create_incident(
            workspace_id=args.workspace_id,
            incident_id=args.incident_id,
            title=args.title,
            owner=args.owner,
            description=args.description or "",
            severity=args.severity,
            package_ids=args.package_id or None,
        )
        print(json.dumps({"version": VERSION, "incident": incident.to_dict()}, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_incident_show(args: argparse.Namespace) -> int:
    repo = SQLiteRepository(args.db)
    try:
        incident = repo.get_incident(args.incident_id)
        if incident is None:
            raise ValueError(f"incident not found: {args.incident_id}")
        payload = incident.to_dict()
        payload["streams"] = [item.to_dict() for item in repo.list_incident_streams(incident_id=incident.incident_id)]
        print(json.dumps({"version": VERSION, "incident": payload}, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_incident_update(args: argparse.Namespace) -> int:
    repo = SQLiteRepository(args.db)
    try:
        incident = IncidentWorkspaceRuntime(repo).update_incident(
            args.incident_id, owner=args.owner, status=args.status, severity=args.severity,
            description=args.description,
        )
        print(json.dumps({"version": VERSION, "incident": incident.to_dict()}, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_incident_runtime(args: argparse.Namespace) -> int:
    repo = SQLiteRepository(args.db)
    try:
        snapshot = IncidentWorkspaceRuntime(repo).snapshot(args.incident_id)
        print(json.dumps({"version": VERSION, **snapshot.to_dict()}, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_incident_timeline(args: argparse.Namespace) -> int:
    repo = SQLiteRepository(args.db)
    try:
        payload = IncidentWorkspaceRuntime(repo).incident_timeline(args.incident_id, all_states=args.all_states)
        print(json.dumps({"version": VERSION, **payload}, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_incident_domains(args: argparse.Namespace) -> int:
    repo = SQLiteRepository(args.db)
    try:
        payload = IncidentWorkspaceRuntime(repo).domain_binding_status(args.incident_id)
        print(json.dumps({"version": VERSION, **payload}, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_streams_list(args: argparse.Namespace) -> int:
    repo = SQLiteRepository(args.db)
    try:
        streams = repo.list_incident_streams(incident_id=args.incident_id, workspace_id=args.workspace_id, status=args.status)
        print(json.dumps({"version": VERSION, "streams": [item.to_dict() for item in streams]}, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_stream_create(args: argparse.Namespace) -> int:
    repo = SQLiteRepository(args.db)
    try:
        provenance = []
        if args.provenance_file:
            provenance = json.loads(Path(args.provenance_file).read_text(encoding="utf-8"))
            if not isinstance(provenance, list):
                raise ValueError("provenance file must contain a JSON array")
        if args.source_type or args.source_name:
            if not args.source_type or not args.source_name:
                raise ValueError("--source-type and --source-name must be supplied together")
            provenance.append({"type": args.source_type, "name": args.source_name})
        stream = IncidentWorkspaceRuntime(repo).create_stream(
            incident_id=args.incident_id, stream_id=args.stream_id, name=args.name,
            owner=args.owner, kind=args.kind, source_provenance=provenance,
        )
        print(json.dumps({"version": VERSION, "stream": stream.to_dict()}, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_stream_context(args: argparse.Namespace) -> int:
    repo = SQLiteRepository(args.db)
    try:
        context = repo.stream_context(args.stream_id)
        print(json.dumps({"version": VERSION, **{k: v.to_dict() for k, v in context.items()}}, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_stream_update(args: argparse.Namespace) -> int:
    repo = SQLiteRepository(args.db)
    try:
        stream = IncidentWorkspaceRuntime(repo).update_stream(
            args.stream_id, owner=args.owner, status=args.status, name=args.name,
        )
        print(json.dumps({"version": VERSION, "stream": stream.to_dict()}, ensure_ascii=False, indent=2))
        return 0
    finally:
        repo.close()


def cmd_domains_list(args: argparse.Namespace) -> int:
    print(json.dumps({"version": VERSION, **get_domain_registry().describe()}, ensure_ascii=False, indent=2))
    return 0


def cmd_domains_validate(args: argparse.Namespace) -> int:
    paths = tuple(args.path or [])
    previous = os.environ.get("TA_DOMAIN_PACK_DIRS")
    try:
        if paths:
            os.environ["TA_DOMAIN_PACK_DIRS"] = os.pathsep.join(paths)
        registry = get_domain_registry(force_reload=True)
        print(json.dumps({"version": VERSION, "valid": True, **registry.describe()}, ensure_ascii=False, indent=2))
        return 0
    finally:
        if previous is None:
            os.environ.pop("TA_DOMAIN_PACK_DIRS", None)
        else:
            os.environ["TA_DOMAIN_PACK_DIRS"] = previous
        get_domain_registry(force_reload=True)


def cmd_local_llm_validate(args: argparse.Namespace) -> int:
    text = args.text
    if args.text_file:
        text = Path(args.text_file).read_text(encoding="utf-8")
    base_url = args.base_url or os.environ.get("TA_LLM_BASE_URL") or "http://127.0.0.1:8080"
    model = args.model or os.environ.get("TA_LLM_MODEL") or "local"
    timeout_s = args.timeout_s if args.timeout_s is not None else int(os.environ.get("TA_LLM_TIMEOUT_S", "180"))
    runner = LocalLLMValidationRunner(base_url=base_url, model=model, timeout_s=timeout_s)
    report = runner.run(
        text=text or DEFAULT_INCIDENT_TEXT,
        event_id=args.event_id,
        analysis_time=args.analysis_time,
        include_llm_answers=not args.no_baseline_answers,
    )
    paths = runner.write_report(report, args.out)
    print(json.dumps({
        "version": VERSION,
        "baseline_id": report.baseline_id,
        "server_reachable": report.server.reachable,
        "extraction_success": report.extraction_success,
        "paths": {k: str(v) for k, v in paths.items()},
        "warnings": report.warnings,
    }, ensure_ascii=False, indent=2))
    return 0


def cmd_compare_local_baselines(args: argparse.Namespace) -> int:
    cases = load_cases(args.cases)
    categories = args.category or []
    max_cases = args.max_cases if args.max_cases and args.max_cases > 0 else None
    runner = LocalBaselineComparisonRunner(base_url=args.base_url, model=args.model, timeout_s=args.timeout_s)
    report = runner.run_cases(
        cases,
        max_cases=max_cases,
        categories=categories,
        include_rag=not args.no_rag,
    )
    paths = runner.write_report(report, args.out)
    print(json.dumps({
        "version": VERSION,
        "adapter_id": report.adapter_id,
        "model": report.model,
        "server_reachable": report.server.reachable,
        "real_local_llm_baseline": report.real_local_llm_baseline,
        "case_count": report.case_count,
        "aggregate": [item.to_dict() for item in report.aggregate],
        "paths": {k: str(v) for k, v in paths.items()},
        "warnings": report.warnings,
    }, ensure_ascii=False, indent=2))
    return 0



def cmd_benchmark_run(args: argparse.Namespace) -> int:
    cases = load_benchmark_cases(args.cases)
    runner = BenchmarkEvidenceRunner()
    pack = runner.run_cases(cases)
    paths = runner.write_pack(pack, args.out)
    print(json.dumps({
        "version": VERSION,
        "title": pack.title,
        "case_count": pack.case_count,
        "winner_weighted": pack.winner_weighted,
        "paths": {k: str(v) for k, v in paths.items()},
        "notes": pack.notes,
    }, ensure_ascii=False, indent=2))
    return 0


def cmd_benchmark_prepare_external(args: argparse.Namespace) -> int:
    cases = load_benchmark_cases(args.cases)
    runner = BenchmarkEvidenceRunner()
    pack = runner.run_cases(cases)
    paths = runner.write_pack(pack, args.out)
    print(json.dumps({
        "version": VERSION,
        "title": "External Baseline Readiness Pack",
        "case_count": pack.case_count,
        "paths": {
            "external_prompt_pack": str(paths["prompts_jsonl"]),
            "external_outputs_template": str(paths["external_outputs_template_jsonl"]),
            "methodology": str(paths["methodology_markdown"]),
            "external_report_template": str(paths["external_report_template_markdown"]),
        },
        "notes": [
            "Fill external_outputs_template.jsonl with unedited model outputs.",
            "Then run benchmark score-external to produce external_model_scores.* artifacts.",
        ],
    }, ensure_ascii=False, indent=2))
    return 0


def cmd_benchmark_score_external(args: argparse.Namespace) -> int:
    report, paths = score_external_outputs(args.cases, args.outputs, args.out)
    print(json.dumps({
        "version": VERSION,
        "title": report.title,
        "output_count": report.output_count,
        "model_ids": report.model_ids,
        "paths": {k: str(v) for k, v in paths.items()},
        "notes": report.notes,
    }, ensure_ascii=False, indent=2))
    return 0


def cmd_benchmark_engine_evidence(args: argparse.Namespace) -> int:
    summary = run_engine_evidence(args.cases, args.out, model_id=args.model_id)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0



def cmd_benchmark_run_local(args: argparse.Namespace) -> int:
    configs = load_local_model_configs(args.config)
    if args.model not in configs:
        raise ValueError(f"unknown local model {args.model!r}; available: {', '.join(sorted(configs))}")
    runner = LocalLlamaCppEvidenceRunner(configs[args.model])
    result = runner.run_cases(
        cases_dir=args.cases,
        out_dir=args.out,
        max_cases=args.max_cases if args.max_cases and args.max_cases > 0 else None,
        require_server=not args.allow_unreachable,
    )
    print(json.dumps({
        "version": VERSION,
        "title": "Local llama.cpp Evidence Pack",
        "model_id": result.model.model_id,
        "display_name": result.model.display_name,
        "prompt_count": result.prompt_count,
        "server_reachable": result.server.get("reachable"),
        "output_path": result.output_path,
        "score_paths": result.score_paths,
        "warnings": result.warnings,
    }, ensure_ascii=False, indent=2))
    return 0


def cmd_benchmark_score_local(args: argparse.Namespace) -> int:
    report, paths = score_external_outputs(args.cases, args.outputs, args.out)
    print(json.dumps({
        "version": VERSION,
        "title": "Local llama.cpp Model Score Report",
        "output_count": report.output_count,
        "model_ids": report.model_ids,
        "paths": {k: str(v) for k, v in paths.items()},
        "notes": [
            "Local outputs are scored with the same external scorer used for cloud/RAG outputs.",
            "Keep raw local model outputs unchanged for reproducibility."
        ],
    }, ensure_ascii=False, indent=2))
    return 0

def cmd_benchmark_report(args: argparse.Namespace) -> int:
    # Alias kept separate so documentation can use `benchmark report` when a
    # human-readable evidence pack is the primary expected artifact.
    return cmd_benchmark_run(args)

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="ta", description=f"{DISPLAY_NAME} v{VERSION} — {EDITION}")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("version", help="print package/API version")
    p.set_defaults(func=cmd_version)
    p = sub.add_parser("about", help="print Ase Labs product and edition metadata")
    p.add_argument("--json", action="store_true", help="emit machine-readable JSON")
    p.set_defaults(func=cmd_about)

    p = sub.add_parser("ingest", help="ingest JSON/JSONL events into SQLite")
    p.add_argument("--db", default="data/temporal_awareness.db", help="SQLite database path")
    p.add_argument("--stream-id", default=DEFAULT_STREAM_ID, help="isolated incident/workflow stream")
    p.add_argument("--file", required=True, help="JSON array, JSONL, or case JSON containing events")
    p.set_defaults(func=cmd_ingest)

    p = sub.add_parser("checkpoint", help="run checkpoint analysis against events in SQLite")
    p.add_argument("--db", default="data/temporal_awareness.db", help="SQLite database path")
    p.add_argument("--stream-id", default=DEFAULT_STREAM_ID, help="isolated incident/workflow stream")
    p.add_argument("--analysis-time", required=True, help="timezone-aware ISO-8601 analysis time")
    p.add_argument("--question", default=None, help="optional question for the checkpoint explanation layer")
    p.add_argument("--run-id", default=None, help="optional analysis run id; defaults to a stable CLI fingerprint id")
    p.set_defaults(func=cmd_checkpoint)

    p = sub.add_parser("report", help="generate baseline CTAS report from a case directory")
    p.add_argument("--cases", default="tests/cases_extended", help="directory containing case JSON files")
    p.add_argument("--out", default="data/reports", help="output directory")
    p.set_defaults(func=cmd_report)

    p = sub.add_parser("timeline", help="generate timeline report for a single case JSON")
    p.add_argument("--case", required=True, help="case JSON path")
    p.add_argument("--out", default="data/reports", help="output directory")
    p.set_defaults(func=cmd_timeline)

    p = sub.add_parser("pilot-report", help="generate pilot-readiness report from realistic incident cases")
    p.add_argument("--cases", default="pilot_cases/incidents", help="directory containing pilot incident case JSON files")
    p.add_argument("--out", default="data/reports", help="output directory")
    p.set_defaults(func=cmd_pilot_report)


    p = sub.add_parser("validate", help="generate case-level validation/failure analysis")
    p.add_argument("--cases", default="tests/cases_extended", help="directory containing case JSON files")
    p.add_argument("--baseline", default="B6", help="baseline id to validate, usually B6")
    p.add_argument("--out", default="data/reports", help="output directory")
    p.set_defaults(func=cmd_validate)

    p = sub.add_parser("external-pack", help="prepare an external LLM/RAG validation prompt pack")
    p.add_argument("--cases", default="tests/cases_extended", help="directory containing case JSON files")
    p.add_argument("--question", default=None, help="override question for all cases")
    p.add_argument("--out", default="data/reports", help="output directory")
    p.add_argument("--no-redact", action="store_true", help="do not redact case payloads in prompts")
    p.set_defaults(func=cmd_external_pack)

    p = sub.add_parser("blind-split", help="write deterministic train/validation/holdout split manifest")
    p.add_argument("--cases", default="tests/cases_extended", help="directory containing case JSON files")
    p.add_argument("--out", default="data/reports/blind_split", help="output directory")
    p.add_argument("--seed", default="ta-v3.6-blind-split", help="stable split seed")
    p.add_argument("--validation-fraction", type=float, default=0.20)
    p.add_argument("--holdout-fraction", type=float, default=0.20)
    p.set_defaults(func=cmd_blind_split)

    p = sub.add_parser("governance-export", help="export a redacted governance bundle from SQLite")
    p.add_argument("--db", default="data/temporal_awareness.db", help="SQLite database path")
    p.add_argument("--stream-id", default=DEFAULT_STREAM_ID, help="isolated incident/workflow stream")
    p.add_argument("--out", default="data/reports/governance_export.json", help="output JSON path")
    p.add_argument("--audit-limit", type=int, default=1000, help="maximum audit rows to include")
    p.add_argument("--no-redact", action="store_true", help="do not redact exported payload")
    p.add_argument("--no-audit", action="store_true", help="exclude audit rows")
    p.set_defaults(func=cmd_governance_export)

    p = sub.add_parser("retention-preview", help="preview records older than a cutoff")
    p.add_argument("--db", default="data/temporal_awareness.db", help="SQLite database path")
    p.add_argument("--stream-id", default=DEFAULT_STREAM_ID, help="isolated incident/workflow stream")
    p.add_argument("--older-than-days", type=int, default=90)
    p.add_argument("--cutoff", default=None, help="timezone-aware ISO cutoff override")
    p.set_defaults(func=cmd_retention_preview)

    p_workspaces = sub.add_parser("workspaces", help="manage persistent incident workspaces")
    workspaces_sub = p_workspaces.add_subparsers(dest="workspaces_command", required=True)
    p = workspaces_sub.add_parser("list", help="list workspaces")
    p.add_argument("--db", default="data/temporal_awareness.db")
    p.add_argument("--status", default=None, choices=["active", "archived"])
    p.set_defaults(func=cmd_workspaces_list)
    p = workspaces_sub.add_parser("create", help="create a workspace")
    p.add_argument("--db", default="data/temporal_awareness.db")
    p.add_argument("--workspace-id", default=None)
    p.add_argument("--name", required=True)
    p.add_argument("--owner", required=True)
    p.add_argument("--description", default="")
    p.set_defaults(func=cmd_workspace_create)
    p = workspaces_sub.add_parser("update", help="update workspace ownership or lifecycle")
    p.add_argument("--db", default="data/temporal_awareness.db")
    p.add_argument("--workspace-id", required=True)
    p.add_argument("--name", default=None)
    p.add_argument("--owner", default=None)
    p.add_argument("--status", default=None, choices=["active", "archived"])
    p.add_argument("--description", default=None)
    p.set_defaults(func=cmd_workspace_update)

    p_incidents = sub.add_parser("incidents", help="manage multi-stream incidents")
    incidents_sub = p_incidents.add_subparsers(dest="incidents_command", required=True)
    p = incidents_sub.add_parser("list", help="list incidents")
    p.add_argument("--db", default="data/temporal_awareness.db")
    p.add_argument("--workspace-id", default=None)
    p.add_argument("--status", default=None, choices=["open", "monitoring", "resolved", "closed", "archived"])
    p.set_defaults(func=cmd_incidents_list)
    p = incidents_sub.add_parser("create", help="create an incident and pin domain packages")
    p.add_argument("--db", default="data/temporal_awareness.db")
    p.add_argument("--workspace-id", required=True)
    p.add_argument("--incident-id", default=None)
    p.add_argument("--title", required=True)
    p.add_argument("--owner", required=True)
    p.add_argument("--description", default="")
    p.add_argument("--severity", default="medium", choices=["low", "medium", "high", "critical"])
    p.add_argument("--package-id", action="append", default=[], help="domain package id; repeatable, defaults to all loaded packages")
    p.set_defaults(func=cmd_incident_create)
    p = incidents_sub.add_parser("show", help="show incident metadata and streams")
    p.add_argument("--db", default="data/temporal_awareness.db")
    p.add_argument("--incident-id", required=True)
    p.set_defaults(func=cmd_incident_show)
    p = incidents_sub.add_parser("update", help="update incident ownership or lifecycle")
    p.add_argument("--db", default="data/temporal_awareness.db")
    p.add_argument("--incident-id", required=True)
    p.add_argument("--owner", default=None)
    p.add_argument("--status", default=None, choices=["open", "monitoring", "resolved", "closed", "archived"])
    p.add_argument("--severity", default=None, choices=["low", "medium", "high", "critical"])
    p.add_argument("--description", default=None)
    p.set_defaults(func=cmd_incident_update)
    p = incidents_sub.add_parser("runtime", help="show aggregate runtime state across all incident streams")
    p.add_argument("--db", default="data/temporal_awareness.db")
    p.add_argument("--incident-id", required=True)
    p.set_defaults(func=cmd_incident_runtime)
    p = incidents_sub.add_parser("timeline", help="show merged incident timeline and stream lanes")
    p.add_argument("--db", default="data/temporal_awareness.db")
    p.add_argument("--incident-id", required=True)
    p.add_argument("--all-states", action="store_true")
    p.set_defaults(func=cmd_incident_timeline)
    p = incidents_sub.add_parser("domains", help="show pinned package versions and global drift")
    p.add_argument("--db", default="data/temporal_awareness.db")
    p.add_argument("--incident-id", required=True)
    p.set_defaults(func=cmd_incident_domains)

    p_streams = sub.add_parser("streams", help="manage streams owned by incidents")
    streams_sub = p_streams.add_subparsers(dest="streams_command", required=True)
    p = streams_sub.add_parser("list", help="list registered incident streams")
    p.add_argument("--db", default="data/temporal_awareness.db")
    p.add_argument("--workspace-id", default=None)
    p.add_argument("--incident-id", default=None)
    p.add_argument("--status", default=None, choices=["active", "closed", "archived"])
    p.set_defaults(func=cmd_streams_list)
    p = streams_sub.add_parser("create", help="create a stream inside an incident")
    p.add_argument("--db", default="data/temporal_awareness.db")
    p.add_argument("--incident-id", required=True)
    p.add_argument("--stream-id", default=None)
    p.add_argument("--name", required=True)
    p.add_argument("--owner", required=True)
    p.add_argument("--kind", default="primary")
    p.add_argument("--provenance-file", default=None, help="JSON array of source provenance records")
    p.add_argument("--source-type", default=None, help="single provenance source type")
    p.add_argument("--source-name", default=None, help="single provenance source name")
    p.set_defaults(func=cmd_stream_create)
    p = streams_sub.add_parser("context", help="show workspace and incident context for a stream")
    p.add_argument("--db", default="data/temporal_awareness.db")
    p.add_argument("--stream-id", required=True)
    p.set_defaults(func=cmd_stream_context)
    p = streams_sub.add_parser("update", help="update stream ownership or lifecycle")
    p.add_argument("--db", default="data/temporal_awareness.db")
    p.add_argument("--stream-id", required=True)
    p.add_argument("--owner", default=None)
    p.add_argument("--status", default=None, choices=["active", "closed", "archived"])
    p.add_argument("--name", default=None)
    p.set_defaults(func=cmd_stream_update)

    p_actions = sub.add_parser("actions", help="list and transition persisted operational actions")
    actions_sub = p_actions.add_subparsers(dest="actions_command", required=True)

    p = actions_sub.add_parser("list", help="list actions in one runtime stream")
    p.add_argument("--db", default="data/temporal_awareness.db", help="SQLite database path")
    p.add_argument("--stream-id", default=DEFAULT_STREAM_ID, help="isolated incident/workflow stream")
    p.add_argument("--status", default=None, help="optional action status filter")
    p.add_argument("--state-id", default=None, help="optional source state filter")
    p.set_defaults(func=cmd_actions_list)

    p = actions_sub.add_parser("transition", help="apply an optimistic-locking action status transition")
    p.add_argument("--db", default="data/temporal_awareness.db", help="SQLite database path")
    p.add_argument("--stream-id", default=DEFAULT_STREAM_ID, help="isolated incident/workflow stream")
    p.add_argument("--action-id", required=True)
    p.add_argument("--status", required=True, choices=["acknowledged", "in_progress", "blocked", "completed", "dismissed"])
    p.add_argument("--expected-version", required=True, type=int)
    p.add_argument("--actor", default="cli", help="human or service applying the transition")
    p.add_argument("--note", default=None)
    p.set_defaults(func=cmd_action_transition)

    p = actions_sub.add_parser("outcome", help="record an outcome event and advance the temporal work loop")
    p.add_argument("--db", default="data/temporal_awareness.db", help="SQLite database path")
    p.add_argument("--stream-id", default=DEFAULT_STREAM_ID, help="isolated incident/workflow stream")
    p.add_argument("--action-id", required=True)
    p.add_argument("--event-file", required=True, help="JSON file containing one factual outcome event")
    p.add_argument("--expected-version", required=True, type=int)
    p.add_argument("--actor", default="cli", help="human or service recording the outcome")
    p.add_argument("--note", default=None)
    p.add_argument("--analysis-time", default=None, help="optional timezone-aware checkpoint time")
    p.add_argument(
        "--declared-verdict",
        default=None,
        choices=["succeeded", "failed", "partial", "inconclusive"],
        help="optional explicit verdict for outcomes that cannot be evaluated from observations alone",
    )
    p.set_defaults(func=cmd_action_outcome)


    p_observations = sub.add_parser("observations", help="inspect and advance time-aware observation windows")
    observations_sub = p_observations.add_subparsers(dest="observations_command", required=True)

    p = observations_sub.add_parser("list", help="list observation plans in one runtime stream")
    p.add_argument("--db", default="data/temporal_awareness.db", help="SQLite database path")
    p.add_argument("--stream-id", default=DEFAULT_STREAM_ID, help="isolated incident/workflow stream")
    p.add_argument("--action-id", default=None)
    p.add_argument("--status", default=None, choices=["scheduled", "due", "overdue", "resolved", "cancelled"])
    p.set_defaults(func=cmd_observations_list)

    p = observations_sub.add_parser("tick", help="advance observation timers and create overdue follow-up work")
    p.add_argument("--db", default="data/temporal_awareness.db", help="SQLite database path")
    p.add_argument("--stream-id", default=DEFAULT_STREAM_ID, help="isolated incident/workflow stream")
    p.add_argument("--as-of", default=None, help="timezone-aware controller time; defaults to now")
    p.add_argument("--no-followups", action="store_true", help="do not create overdue follow-up actions")
    p.set_defaults(func=cmd_observations_tick)

    p_domains = sub.add_parser("domains", help="inspect and validate declarative domain packages")
    domains_sub = p_domains.add_subparsers(dest="domains_command", required=True)

    p = domains_sub.add_parser("list", help="list loaded domain packages and hypothesis families")
    p.set_defaults(func=cmd_domains_list)

    p = domains_sub.add_parser("validate", help="validate bundled plus optional external domain package directories")
    p.add_argument("--path", action="append", default=[], help="additional package directory or JSON file; repeatable")
    p.set_defaults(func=cmd_domains_validate)



    p = sub.add_parser("compare-local-baselines", help="run v3.6 real local llama.cpp no-state/long-context/RAG-like baselines against Temporal Awareness")
    p.add_argument("--cases", default="tests/cases_extended", help="directory containing case JSON files")
    p.add_argument("--out", default="data/reports/local_baseline_compare", help="output directory")
    p.add_argument("--base-url", default=None, help="llama.cpp server base URL, with or without /v1; defaults to TA_LLM_BASE_URL")
    p.add_argument("--model", default=None, help="model name reported to the OpenAI-compatible endpoint; defaults to TA_LLM_MODEL")
    p.add_argument("--timeout-s", type=int, default=None, help="local llama.cpp request timeout in seconds; defaults to TA_LLM_TIMEOUT_S or 180")
    p.add_argument("--max-cases", type=int, default=6, help="maximum number of cases to run; use 0 for all cases")
    p.add_argument("--category", action="append", default=[], help="optional case category filter; repeatable, e.g. --category rollback")
    p.add_argument("--no-rag", action="store_true", help="skip the simple RAG-like local baseline")
    p.set_defaults(func=cmd_compare_local_baselines)

    p_bench = sub.add_parser("benchmark", help="run v3.8 benchmark and evidence-pack commands")
    bench_sub = p_bench.add_subparsers(dest="benchmark_command", required=True)

    p = bench_sub.add_parser("run", help="run deterministic B1-B6 benchmark and write evidence pack")
    p.add_argument("--cases", default="tests/cases_extended", help="directory containing benchmark case JSON files")
    p.add_argument("--out", default="data/reports/benchmark_evidence", help="output directory")
    p.set_defaults(func=cmd_benchmark_run)

    p = bench_sub.add_parser("report", help="alias for benchmark run; writes JSON, Markdown, CSV and prompt pack")
    p.add_argument("--cases", default="tests/cases_extended", help="directory containing benchmark case JSON files")
    p.add_argument("--out", default="data/reports/benchmark_evidence", help="output directory")
    p.set_defaults(func=cmd_benchmark_report)

    p = bench_sub.add_parser("prepare-external", help="write prompt, output-template and methodology artifacts for real external baselines")
    p.add_argument("--cases", default="tests/cases_extended", help="directory containing benchmark case JSON files")
    p.add_argument("--out", default="data/reports/benchmark_evidence", help="output directory")
    p.set_defaults(func=cmd_benchmark_prepare_external)

    p = bench_sub.add_parser("score-external", help="score manually collected external model outputs against benchmark ground truth")
    p.add_argument("--cases", default="tests/cases_extended", help="directory containing benchmark case JSON files")
    p.add_argument("--outputs", required=True, help="JSONL/JSON file containing external raw outputs")
    p.add_argument("--out", default="data/reports/external_scores", help="output directory")
    p.set_defaults(func=cmd_benchmark_score_external)

    p = bench_sub.add_parser("engine-evidence", help="run the Temporal Awareness engine over the cases and score it with the same scorer (A/B vs external models)")
    p.add_argument("--cases", default="tests/cases_extended", help="directory containing benchmark case JSON files")
    p.add_argument("--out", default="data/reports/engine_evidence", help="output directory")
    p.add_argument("--model-id", default="temporal_awareness_engine", help="model id label used in the engine score report")
    p.set_defaults(func=cmd_benchmark_engine_evidence)

    p = bench_sub.add_parser("run-local", help="run benchmark prompt pack against a local llama.cpp/OpenAI-compatible model")
    p.add_argument("--config", default="configs/local_models.json", help="local model registry JSON")
    p.add_argument("--model", default="qwen_122b_q4", help="model id from the local model registry")
    p.add_argument("--cases", default="tests/cases_extended", help="directory containing benchmark case JSON files")
    p.add_argument("--out", default="data/reports/local_llamacpp_evidence", help="output directory")
    p.add_argument("--max-cases", type=int, default=0, help="limit prompts for first smoke runs; 0 means all cases")
    p.add_argument("--allow-unreachable", action="store_true", help="do not fail early when the local server is unreachable")
    p.set_defaults(func=cmd_benchmark_run_local)

    p = bench_sub.add_parser("score-local", help="score collected local llama.cpp outputs against benchmark ground truth")
    p.add_argument("--cases", default="tests/cases_extended", help="directory containing benchmark case JSON files")
    p.add_argument("--outputs", required=True, help="JSONL/JSON file containing local model outputs")
    p.add_argument("--out", default="data/reports/local_llamacpp_scores", help="output directory")
    p.set_defaults(func=cmd_benchmark_score_local)

    p = sub.add_parser("local-llm-validate", help="run v3.6 local llama.cpp validation")
    p.add_argument("--base-url", default=None, help="llama.cpp server base URL, with or without /v1; defaults to TA_LLM_BASE_URL or http://127.0.0.1:8080")
    p.add_argument("--model", default=None, help="model name reported to the OpenAI-compatible endpoint; defaults to TA_LLM_MODEL or local")
    p.add_argument("--timeout-s", type=int, default=None, help="local llama.cpp request timeout in seconds; defaults to TA_LLM_TIMEOUT_S or 180")
    p.add_argument("--analysis-time", default="2026-06-01T12:10:00+02:00", help="timezone-aware checkpoint time")
    p.add_argument("--event-id", default="LLM-V36-001", help="base event id for extracted local LLM events")
    p.add_argument("--text", default=None, help="incident text to extract from")
    p.add_argument("--text-file", default=None, help="UTF-8 file containing incident text")
    p.add_argument("--out", default="data/reports", help="output directory")
    p.add_argument("--no-baseline-answers", action="store_true", help="skip no-state and long-context LLM answer calls")
    p.set_defaults(func=cmd_local_llm_validate)

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return int(args.func(args))
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
