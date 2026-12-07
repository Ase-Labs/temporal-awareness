from __future__ import annotations

from typing import Any
from contextlib import asynccontextmanager
import asyncio
import os
import secrets
from pathlib import Path

from .baselines import BaselineRunner
from .action_engine import ActionEngine
from .checkpoint_explainer import CheckpointExplainer
from .ledger import EventLedger
from .models import DEFAULT_STREAM_ID, Hypothesis, normalize_stream_id, parse_dt
from .incident_workspace import IncidentWorkspaceRuntime
from .runtime import (
    checkpoint_scoped_rollbacks as runtime_checkpoint_scoped_rollbacks,
    hypotheses_for_state as runtime_hypotheses_for_state,
    hypothesis_manager_for_state,
)
from .rebuild_manager import RebuildManager
from .state_engine import StateUpdateEngine
from .hypothesis_manager import HypothesisManager
from .storage import SQLiteRepository
from .work_loop import TemporalWorkLoop
from .llm import GraniteEventExtractor, LlamaCppClient, LlamaCppError
from .security import FixedWindowRateLimiter, PIIRedactor, stable_hash
from .pilot_report import PilotReportGenerator, load_pilot_cases
from .reporting import load_cases
from .validation import ValidationReportGenerator
from .governance import GovernanceManager
from .domain_registry import get_domain_registry
from .observation_controller import ObservationController, ObservationScheduler
from .external_validation import ExternalValidationHarness
from .validation_split import BlindSplitBuilder
from .api_models import (
    EventRequest, CorrectionEventRequest, StateUpdateRequest, CheckpointRequest,
    RebuildRequest, LLMExtractRequest, PIIRedactRequest,
    GovernanceEventDeleteRequest, ExternalValidationRequest, ActionTransitionRequest,
    ActionOutcomeRequest, ObservationTickRequest, WorkspaceCreateRequest, WorkspaceUpdateRequest,
    IncidentCreateRequest, IncidentUpdateRequest, IncidentStreamCreateRequest,
    IncidentStreamUpdateRequest,
)

from .version import VERSION
from .product import DISPLAY_NAME, EDITION, PRODUCT_CATEGORY, PUBLISHER, product_manifest


def demo_rollback_events() -> list[dict[str, Any]]:
    """Return the built-in UI rollback demo events.

    Kept server-side so the dashboard can import the sample idempotently
    without producing duplicate POST /events 400 log noise when the user
    clicks the demo button repeatedly.
    """
    return [
        {
            "event_id": "UI-RB-001",
            "content": "Antwortzeit steigt von 0.8s auf 2.1s; steigende Last möglich.",
            "event_time": "2026-06-01T09:00:00+02:00",
            "capture_time": "2026-06-01T09:05:00+02:00",
            "source": {"type": "monitoring", "name": "ui_demo", "reliability": "high"},
            "numeric_values": {"latency_previous_s": 0.8, "latency_current_s": 2.1},
            "categorical_states": {"system_status_before": "stable", "system_status_after": "degraded"},
            "evidence_strength": 0.72,
            "uncertainty": 0.24,
            "relations_to_previous_events": [],
            "causal_hypothesis": "increased_load",
        },
        {
            "event_id": "UI-RB-002",
            "content": "Fehlerrate steigt von 2% auf 9%; stützt zunächst erhöhte Last.",
            "event_time": "2026-06-01T11:00:00+02:00",
            "capture_time": "2026-06-01T11:02:00+02:00",
            "source": {"type": "monitoring", "name": "ui_demo", "reliability": "high"},
            "numeric_values": {"error_rate_previous": 0.02, "error_rate_current": 0.09},
            "categorical_states": {"system_status_before": "degraded", "system_status_after": "further_degraded"},
            "evidence_strength": 0.78,
            "uncertainty": 0.18,
            "relations_to_previous_events": [],
            "causal_hypothesis": "increased_load",
        },
        {
            "event_id": "UI-RB-003",
            "content": "Last bleibt konstant, keine Traffic-Spitze messbar; Netzwerkproblem wird plausibel.",
            "event_time": "2026-06-01T12:00:00+02:00",
            "capture_time": "2026-06-01T12:10:00+02:00",
            "source": {"type": "monitoring", "name": "ui_demo", "reliability": "high"},
            "numeric_values": {"traffic_previous": 100, "traffic_current": 100},
            "categorical_states": {"system_status_before": "further_degraded", "system_status_after": "further_degraded"},
            "evidence_strength": 0.82,
            "uncertainty": 0.14,
            "relations_to_previous_events": [],
            "causal_hypothesis": "network_problem",
        },
        {
            "event_id": "UI-RB-004",
            "content": "Paketverluste im Netzwerk steigen stark; widerlegt Lastpfad und stützt Netzwerkproblem.",
            "event_time": "2026-06-01T13:00:00+02:00",
            "capture_time": "2026-06-01T13:05:00+02:00",
            "source": {"type": "monitoring", "name": "ui_demo", "reliability": "high"},
            "numeric_values": {"packet_loss_previous": 0.01, "packet_loss_current": 0.18},
            "categorical_states": {"system_status_before": "further_degraded", "system_status_after": "unstable"},
            "evidence_strength": 0.9,
            "uncertainty": 0.08,
            "relations_to_previous_events": [],
            "causal_hypothesis": "network_problem",
        },
    ]


def create_app(db_path: str | None = None):
    """Create the optional FastAPI demo app.

    v2.7.0 state-integrity & API-correctness hardening:
    - /state/update and /analysis/checkpoint now have different semantics.
      /state/update can be restricted with new_event_ids; checkpoint analysis
      replays every event allowed at analysis_time.
    - generated states, hypotheses and rollbacks are persisted to SQLite, not
      only kept in app.state.last_states.
    - LLM base_url is server-configured only, not accepted from request payload.
    """
    try:
        from fastapi import FastAPI, HTTPException
        from fastapi.responses import HTMLResponse, RedirectResponse, Response
    except Exception as exc:  # pragma: no cover - depends on optional package
        raise RuntimeError("FastAPI API layer requires: pip install fastapi uvicorn") from exc

    # Runtime persistence is the default. Tests and disposable callers can
    # explicitly pass ':memory:' or set TA_DB_PATH accordingly.
    resolved_db_path = db_path if db_path is not None else os.environ.get(
        "TA_DB_PATH",
        "data/temporal_awareness.db",
    )
    repository = SQLiteRepository(resolved_db_path)
    workspace_runtime = IncidentWorkspaceRuntime(repository)
    scheduler = ObservationScheduler(
        repository,
        poll_seconds=float(os.environ.get("TA_OBSERVATION_POLL_SECONDS", "30")),
        create_followups=os.environ.get("TA_OBSERVATION_CREATE_FOLLOWUPS", "1") == "1",
    )

    @asynccontextmanager
    async def lifespan(app):  # pragma: no cover - framework lifecycle
        stop_event = asyncio.Event()
        scheduler_task = asyncio.create_task(scheduler.run(stop_event)) if scheduler.enabled else None
        try:
            yield
        finally:
            stop_event.set()
            if scheduler_task is not None:
                await scheduler_task
            repository.close()

    app = FastAPI(
        title=f"{DISPLAY_NAME} — {EDITION}",
        description=f"{PRODUCT_CATEGORY} by {PUBLISHER}",
        version=VERSION,
        lifespan=lifespan,
    )
    rate_limiter = FixedWindowRateLimiter(
        max_requests=int(os.environ.get("TA_RATE_LIMIT_REQUESTS", "120")),
        window_seconds=int(os.environ.get("TA_RATE_LIMIT_WINDOW_SECONDS", "60")),
    )

    @app.get("/")
    def root_redirect():
        return RedirectResponse(url="/dashboard", status_code=307)

    @app.get("/favicon.ico")
    def favicon():
        return Response(status_code=204)

    @app.middleware("http")
    async def optional_api_key_guard(request, call_next):  # pragma: no cover - exercised through API tests
        configured_key = os.environ.get("TA_API_KEY")
        production_mode = os.environ.get("TA_ENV", "local").lower() in {"prod", "production"}
        require_key = os.environ.get("TA_REQUIRE_API_KEY", "1" if production_mode else "0") == "1"
        public_paths = {"/", "/dashboard", "/favicon.ico", "/health", "/about"}
        if (configured_key or require_key) and request.url.path not in public_paths:
            if not configured_key:
                from fastapi.responses import JSONResponse
                return JSONResponse(status_code=503, content={"detail": "TA_API_KEY must be configured when API key auth is required"})
            supplied = request.headers.get("x-api-key") or ""
            if not secrets.compare_digest(supplied, configured_key):
                try:
                    from fastapi.responses import JSONResponse
                except Exception:
                    raise
                return JSONResponse(status_code=401, content={"detail": "invalid or missing API key"})
        if os.environ.get("TA_ENABLE_RBAC", "0") == "1" and request.url.path not in public_paths:
            role = request.headers.get("x-ta-role", "").lower()
            method = request.method.upper()
            path = request.url.path
            allowed = (
                role == "admin"
                or (role == "writer" and (method in {"GET", "POST"}) and not path.startswith("/audit-log"))
                or (role == "reader" and method == "GET" and not path.startswith("/audit-log"))
            )
            if not allowed:
                from fastapi.responses import JSONResponse
                return JSONResponse(status_code=403, content={"detail": "role not permitted for this endpoint"})
        if os.environ.get("TA_REQUIRE_TENANT", "0") == "1" and request.url.path not in public_paths:
            if not request.headers.get("x-ta-tenant-id"):
                from fastapi.responses import JSONResponse
                return JSONResponse(status_code=400, content={"detail": "x-ta-tenant-id header is required"})
        max_bytes = int(os.environ.get("TA_MAX_REQUEST_BYTES", "1048576"))
        content_length = request.headers.get("content-length")
        if content_length and int(content_length) > max_bytes:
            from fastapi.responses import JSONResponse
            return JSONResponse(status_code=413, content={"detail": "request body too large"})
        if os.environ.get("TA_ENABLE_RATE_LIMIT", "0") == "1":
            key = request.headers.get("x-api-key") or getattr(request.client, "host", "anonymous")
            if not rate_limiter.allow(key):
                from fastapi.responses import JSONResponse
                return JSONResponse(status_code=429, content={"detail": "rate limit exceeded"})
        response = await call_next(request)
        response.headers["x-ta-request-id"] = stable_hash({"path": str(request.url.path), "ts": request.headers.get("content-length", "0")})
        return response

    ledger = EventLedger(repository=repository, stream_id=DEFAULT_STREAM_ID)
    app.state.ledger = ledger
    app.state.repository = repository
    app.state.last_states = {}
    app.state.observation_scheduler = scheduler
    app.state.workspace_runtime = workspace_runtime

    def ledger_for(stream_id: str | None = None) -> EventLedger:
        return EventLedger(repository=repository, stream_id=normalize_stream_id(stream_id))

    def checkpoint_fingerprint(
        stream_id: str,
        analysis_time: str,
        question: str | None,
        allowed_event_ids: list[str],
    ) -> str:
        return stable_hash({
            "kind": "analysis_checkpoint",
            "stream_id": normalize_stream_id(stream_id),
            "analysis_time": analysis_time,
            "allowed_event_ids": list(allowed_event_ids),
            "question": question or "",
            "engine_version": VERSION,
        })

    def _replace_rollback_id_in_state(state, old_id: str, new_id: str) -> None:
        if old_id == new_id:
            return
        state.warnings = [str(item).replace(old_id, new_id) for item in state.warnings]
        for item in state.detected_breaks:
            if item.get("rollback_id") == old_id:
                item["rollback_id"] = new_id
            for key in ("warnings", "markers"):
                if isinstance(item.get(key), list):
                    item[key] = [str(value).replace(old_id, new_id) for value in item[key]]

    def canonicalize_semantic_rollbacks(state, rollbacks) -> None:
        for rollback in rollbacks:
            existing = repository.find_semantic_rollback(rollback)
            if existing is not None and existing.rollback_id != rollback.rollback_id:
                old_id = rollback.rollback_id
                rollback.rollback_id = existing.rollback_id
                _replace_rollback_id_in_state(state, old_id, existing.rollback_id)

    def hypotheses_for_state(state) -> list[Hypothesis]:
        return runtime_hypotheses_for_state(repository, state)

    def checkpoint_scoped_rollbacks(state, candidates=None):
        """Return only rollbacks that were valid inside this checkpoint view.

        v4.4.1 fixes idempotent replay for historical persisted checkpoints:
        a later global rollback must not re-enter an earlier checkpoint answer
        just because it exists in the database. A rollback is checkpoint-scoped
        only when its trigger event was part of this state's used events and
        its rollback_time is not after the checkpoint analysis_time.
        """
        return runtime_checkpoint_scoped_rollbacks(repository, state, candidates)

    def persist_engine_run(engine: StateUpdateEngine, state):
        hypotheses = list(engine.hypothesis_manager.hypotheses.values())
        rollbacks = list(engine.hypothesis_manager.rollbacks)
        canonicalize_semantic_rollbacks(state, rollbacks)
        actions = ActionEngine(repository.domain_registry_for_stream(state.stream_id)).propose(state, hypotheses, rollbacks)
        repository.save_engine_run_atomic(state, hypotheses, rollbacks, actions)
        app.state.last_states[state.state_id] = state
        return actions

    def load_hypothesis_manager_for_state(state) -> HypothesisManager:
        """Resume exactly the selected parent state, never the latest global row."""
        return hypothesis_manager_for_state(repository, state)

    def validate_event_ids_exist(stream_ledger: EventLedger, event_ids: list[str]) -> None:
        known = {event.event_id for event in stream_ledger.all_events()}
        missing = sorted(set(event_ids) - known)
        if missing:
            raise ValueError(f"unknown new_event_ids: {missing}")

    @app.get("/about")
    def about() -> dict[str, str]:
        """Return public, non-secret product and edition metadata."""
        return product_manifest()

    @app.get("/health")
    def health() -> dict[str, str]:
        return {
            "status": "ok",
            "product": DISPLAY_NAME,
            "publisher": PUBLISHER,
            "edition": EDITION,
            "version": VERSION,
            "storage": "memory" if repository.db_path == ":memory:" else "persistent_sqlite",
            "stream_isolation": "enabled",
            "incident_workspace_runtime": "enabled",
            "pinned_incident_domains": "enabled",
            "action_runtime": "enabled",
            "temporal_work_loop": "enabled",
            "observation_controller": "enabled",
            "observation_scheduler": "active" if scheduler.enabled else "disabled",
            "observation_poll_seconds": str(scheduler.poll_seconds),
            "domain_packages": str(get_domain_registry().describe()["package_count"]),
        }

    @app.get("/observation-controller/status")
    def observation_controller_status() -> dict[str, Any]:
        return {"version": VERSION, **scheduler.snapshot()}

    @app.post("/workspaces")
    def create_workspace(payload: WorkspaceCreateRequest) -> dict[str, Any]:
        try:
            return workspace_runtime.create_workspace(
                workspace_id=payload.workspace_id,
                name=payload.name,
                owner=payload.owner,
                description=payload.description,
                metadata=payload.metadata,
            ).to_dict()
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/workspaces")
    def list_workspaces(status: str | None = None) -> list[dict[str, Any]]:
        return [item.to_dict() for item in repository.list_workspaces(status=status)]

    @app.get("/workspaces/{workspace_id}")
    def get_workspace(workspace_id: str) -> dict[str, Any]:
        workspace = repository.get_workspace(workspace_id)
        if workspace is None:
            raise HTTPException(status_code=404, detail=f"workspace not found: {workspace_id}")
        result = workspace.to_dict()
        result["incidents"] = [item.to_dict() for item in repository.list_incidents(workspace_id=workspace.workspace_id)]
        return result

    @app.patch("/workspaces/{workspace_id}")
    def update_workspace(workspace_id: str, payload: WorkspaceUpdateRequest) -> dict[str, Any]:
        try:
            return workspace_runtime.update_workspace(
                workspace_id,
                name=payload.name,
                owner=payload.owner,
                status=payload.status,
                description=payload.description,
                metadata=payload.metadata,
            ).to_dict()
        except ValueError as exc:
            status_code = 404 if "not found" in str(exc) else 400
            raise HTTPException(status_code=status_code, detail=str(exc)) from exc

    @app.post("/workspaces/{workspace_id}/incidents")
    def create_incident(workspace_id: str, payload: IncidentCreateRequest) -> dict[str, Any]:
        try:
            return workspace_runtime.create_incident(
                workspace_id=workspace_id,
                incident_id=payload.incident_id,
                title=payload.title,
                owner=payload.owner,
                description=payload.description,
                severity=payload.severity,
                package_ids=payload.package_ids,
                metadata=payload.metadata,
            ).to_dict()
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/incidents")
    def list_incidents(workspace_id: str | None = None, status: str | None = None) -> list[dict[str, Any]]:
        return [item.to_dict() for item in repository.list_incidents(workspace_id=workspace_id, status=status)]

    @app.get("/incidents/{incident_id}")
    def get_incident(incident_id: str) -> dict[str, Any]:
        incident = repository.get_incident(incident_id)
        if incident is None:
            raise HTTPException(status_code=404, detail=f"incident not found: {incident_id}")
        result = incident.to_dict()
        result["streams"] = [item.to_dict() for item in repository.list_incident_streams(incident_id=incident.incident_id)]
        return result

    @app.patch("/incidents/{incident_id}")
    def update_incident(incident_id: str, payload: IncidentUpdateRequest) -> dict[str, Any]:
        try:
            return workspace_runtime.update_incident(
                incident_id,
                owner=payload.owner,
                status=payload.status,
                severity=payload.severity,
                description=payload.description,
                metadata=payload.metadata,
            ).to_dict()
        except ValueError as exc:
            status_code = 404 if "not found" in str(exc) else 400
            raise HTTPException(status_code=status_code, detail=str(exc)) from exc

    @app.post("/incidents/{incident_id}/streams")
    def create_incident_stream(incident_id: str, payload: IncidentStreamCreateRequest) -> dict[str, Any]:
        try:
            return workspace_runtime.create_stream(
                incident_id=incident_id,
                stream_id=payload.stream_id,
                name=payload.name,
                owner=payload.owner,
                kind=payload.kind,
                source_provenance=payload.source_provenance,
                metadata=payload.metadata,
            ).to_dict()
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/incident-streams")
    def list_incident_streams(incident_id: str | None = None, workspace_id: str | None = None, status: str | None = None) -> list[dict[str, Any]]:
        return [item.to_dict() for item in repository.list_incident_streams(incident_id=incident_id, workspace_id=workspace_id, status=status)]

    @app.get("/incident-streams/{stream_id}")
    def get_incident_stream(stream_id: str) -> dict[str, Any]:
        stream = repository.get_incident_stream(stream_id)
        if stream is None:
            raise HTTPException(status_code=404, detail=f"stream not found: {stream_id}")
        return stream.to_dict()

    @app.patch("/incident-streams/{stream_id}")
    def update_incident_stream(stream_id: str, payload: IncidentStreamUpdateRequest) -> dict[str, Any]:
        try:
            return workspace_runtime.update_stream(
                stream_id,
                owner=payload.owner,
                status=payload.status,
                name=payload.name,
                source_provenance=payload.source_provenance,
                metadata=payload.metadata,
            ).to_dict()
        except ValueError as exc:
            status_code = 404 if "not found" in str(exc) else 400
            raise HTTPException(status_code=status_code, detail=str(exc)) from exc

    @app.get("/streams/{stream_id}/context")
    def stream_context(stream_id: str) -> dict[str, Any]:
        try:
            context = repository.stream_context(stream_id)
            return {key: value.to_dict() for key, value in context.items()}
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/incidents/{incident_id}/runtime")
    def incident_runtime_snapshot(incident_id: str) -> dict[str, Any]:
        try:
            return {"version": VERSION, **workspace_runtime.snapshot(incident_id).to_dict()}
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/incidents/{incident_id}/timeline")
    def incident_runtime_timeline(incident_id: str, all_states: bool = False) -> dict[str, Any]:
        try:
            return {"version": VERSION, **workspace_runtime.incident_timeline(incident_id, all_states=all_states)}
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/incidents/{incident_id}/domains")
    def incident_domain_binding(incident_id: str) -> dict[str, Any]:
        try:
            return {"version": VERSION, **workspace_runtime.domain_binding_status(incident_id)}
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/domains")
    def list_domains() -> dict[str, Any]:
        return {"version": VERSION, **get_domain_registry().describe()}

    @app.post("/domains/reload")
    def reload_domains() -> dict[str, Any]:
        try:
            return {"version": VERSION, **get_domain_registry(force_reload=True).describe()}
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/events")
    def add_event(event: EventRequest) -> dict[str, Any]:
        try:
            stream_ledger = ledger_for(event.stream_id)
            stored = stream_ledger.add_event(event.to_event_payload())
            return stored.to_dict()
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc


    @app.get("/events")
    def list_events(stream_id: str = DEFAULT_STREAM_ID) -> list[dict[str, Any]]:
        return [event.to_dict() for event in ledger_for(stream_id).all_events()]

    @app.post("/demo/rollback")
    def import_demo_rollback(stream_id: str = DEFAULT_STREAM_ID) -> dict[str, Any]:
        """Idempotently import the built-in rollback demo events for the dashboard."""
        stream_id = normalize_stream_id(stream_id)
        stream_ledger = ledger_for(stream_id)
        known = {event.event_id for event in stream_ledger.all_events()}
        results: list[dict[str, Any]] = []
        stored_count = 0
        skipped_count = 0
        for payload in demo_rollback_events():
            payload = dict(payload)
            payload["stream_id"] = stream_id
            event_id = str(payload["event_id"])
            if event_id in known:
                skipped_count += 1
                results.append({"event_id": event_id, "status": "already_exists"})
                continue
            try:
                stored = stream_ledger.add_event(payload)
                known.add(stored.event_id)
                stored_count += 1
                results.append({"event_id": stored.event_id, "status": "stored"})
            except Exception as exc:
                raise HTTPException(status_code=400, detail=f"failed to import demo event {event_id}: {exc}") from exc
        return {
            "version": VERSION,
            "demo": "rollback",
            "stream_id": stream_id,
            "stored": stored_count,
            "already_exists": skipped_count,
            "events": results,
        }

    @app.get("/timeline")
    def runtime_timeline(all_states: bool = False, stream_id: str = DEFAULT_STREAM_ID) -> dict[str, Any]:
        stream_id = normalize_stream_id(stream_id)
        states = (
            repository.list_states(stream_id=stream_id)
            if all_states
            else repository.list_latest_states_per_analysis_time(stream_id=stream_id)
        )
        context = repository.stream_context(stream_id)
        return {
            "version": VERSION,
            "workspace_id": context["workspace"].workspace_id,
            "incident_id": context["incident"].incident_id,
            "stream_id": stream_id,
            "state_view": "all" if all_states else "latest_per_analysis_time",
            "events": [event.to_dict() for event in ledger_for(stream_id).all_events()],
            "states": [state.to_dict() for state in states],
            "hypotheses": [hypothesis.to_dict() for hypothesis in repository.list_hypotheses(stream_id=stream_id)],
            "hypothesis_versions": [version.to_dict() for version in repository.list_hypothesis_versions(stream_id=stream_id)],
            "rollbacks": [rollback.to_dict() for rollback in repository.list_rollbacks(stream_id=stream_id)],
            "actions": [action.to_dict() for action in repository.list_actions(stream_id=stream_id)],
            "action_outcomes": [outcome.to_dict() for outcome in repository.list_action_outcomes(stream_id=stream_id)],
            "observation_plans": [plan.to_dict() for plan in repository.list_observation_plans(stream_id=stream_id)],
        }

    @app.get("/dashboard", response_class=HTMLResponse)
    def dashboard():
        package_dashboard = Path(__file__).resolve().parent / "frontend" / "index.html"
        repository_dashboard = Path(__file__).resolve().parent.parent / "frontend" / "index.html"
        dashboard_path = package_dashboard if package_dashboard.exists() else repository_dashboard
        try:
            html = dashboard_path.read_text(encoding="utf-8")
        except Exception:
            html = f"""<!doctype html><html lang="de"><head><meta charset="utf-8"><title>{DISPLAY_NAME}</title></head><body><h1>{DISPLAY_NAME} v{VERSION}</h1><p>{EDITION}</p><p>Dashboard-Datei nicht gefunden. Bitte <code>frontend/index.html</code> prüfen.</p></body></html>"""
        return HTMLResponse(
            html,
            headers={
                "Cache-Control": "no-store, no-cache, must-revalidate, max-age=0",
                "Pragma": "no-cache",
                "Expires": "0",
            },
        )

    @app.post("/events/correction")
    def add_correction_event(event: CorrectionEventRequest) -> dict[str, Any]:
        try:
            stream_ledger = ledger_for(event.stream_id)
            if event.corrects_event_id not in {item.event_id for item in stream_ledger.all_events()}:
                raise ValueError(f"corrects_event_id does not exist in stream {event.stream_id!r}: {event.corrects_event_id}")
            stored = stream_ledger.add_event(event.to_event_payload())
            return {"stored_event": stored.to_dict(), "correction": True}
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/state/update")
    def update_state(payload: StateUpdateRequest) -> dict[str, Any]:
        stream_id = normalize_stream_id(payload.stream_id)
        stream_ledger = ledger_for(stream_id)
        analysis_time = payload.analysis_time.isoformat()
        try:
            parse_dt(analysis_time, "analysis_time")
            new_event_ids = payload.new_event_ids
            if new_event_ids is not None:
                if not isinstance(new_event_ids, list) or not all(isinstance(x, str) for x in new_event_ids):
                    raise ValueError("new_event_ids must be a list of event_id strings")
                validate_event_ids_exist(stream_ledger, new_event_ids)
                previous_state = repository.latest_state(analysis_time, stream_id=stream_id)
                manager = load_hypothesis_manager_for_state(previous_state) if previous_state else HypothesisManager(stream_id=stream_id, registry=repository.domain_registry_for_stream(stream_id))
                run_id = previous_state.run_id if previous_state else None
                engine = StateUpdateEngine(stream_ledger, hypothesis_manager=manager, run_id=run_id)
                engine.hypothesis_manager = manager
                state = engine.analyze_incremental(analysis_time, new_event_ids, previous_state=previous_state)
            else:
                manager = HypothesisManager(stream_id=stream_id, registry=repository.domain_registry_for_stream(stream_id))
                manager.rollback_engine.sync_counter_from_rollbacks(repository.list_rollbacks(stream_id=stream_id))
                engine = StateUpdateEngine(stream_ledger, hypothesis_manager=manager)
                state = engine.analyze_checkpoint(analysis_time)
            actions = persist_engine_run(engine, state)
            response = state.to_dict()
            response["actions"] = [action.to_dict() for action in actions]
            return response
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/analysis/checkpoint")
    def checkpoint(payload: CheckpointRequest) -> dict[str, Any]:
        stream_id = normalize_stream_id(payload.stream_id)
        stream_ledger = ledger_for(stream_id)
        analysis_time = payload.analysis_time.isoformat()
        persist = bool(payload.persist)
        try:
            allowed = stream_ledger.get_allowed_events(parse_dt(analysis_time, "analysis_time"))
            excluded = stream_ledger.get_excluded_future_events(parse_dt(analysis_time, "analysis_time"))
            allowed_event_ids = [event.event_id for event in allowed]
            fingerprint = checkpoint_fingerprint(stream_id, analysis_time, payload.question, allowed_event_ids)
            idempotent_replay = False
            if persist:
                existing_state = repository.get_state_by_analysis_fingerprint(fingerprint, stream_id=stream_id)
                if existing_state is not None:
                    state = existing_state
                    hypotheses = hypotheses_for_state(state)
                    rollbacks = checkpoint_scoped_rollbacks(state)
                    actions = repository.list_actions(stream_id=stream_id, state_id=state.state_id)
                    idempotent_replay = True
                else:
                    manager = HypothesisManager(stream_id=stream_id, registry=repository.domain_registry_for_stream(stream_id))
                    manager.rollback_engine.sync_counter_from_rollbacks(repository.list_rollbacks(stream_id=stream_id))
                    engine = StateUpdateEngine(stream_ledger, hypothesis_manager=manager)
                    state = engine.analyze_checkpoint(analysis_time)
                    state.analysis_fingerprint = fingerprint
                    actions = persist_engine_run(engine, state)
                    rollbacks = checkpoint_scoped_rollbacks(state, engine.hypothesis_manager.rollbacks)
                    hypotheses = list(engine.hypothesis_manager.hypotheses.values())
            else:
                engine = StateUpdateEngine(stream_ledger, hypothesis_manager=HypothesisManager(stream_id=stream_id, registry=repository.domain_registry_for_stream(stream_id)))
                state = engine.analyze_checkpoint(analysis_time)
                state.analysis_fingerprint = fingerprint
                rollbacks = checkpoint_scoped_rollbacks(state, engine.hypothesis_manager.rollbacks)
                hypotheses = list(engine.hypothesis_manager.hypotheses.values())
                actions = ActionEngine(repository.domain_registry_for_stream(state.stream_id)).propose(state, hypotheses, rollbacks)
            explanation = CheckpointExplainer().explain(
                question=payload.question,
                state=state,
                allowed_events=allowed,
                excluded_future_events=excluded,
                hypotheses=hypotheses,
                rollbacks=rollbacks,
            ).to_dict()
            checkpoint_timeline = {
                "version": VERSION,
                "stream_id": stream_id,
                "state_view": "checkpoint_scoped",
                "analysis_time": analysis_time,
                # A checkpoint view must never disclose future event payloads.
                # Future IDs remain visible only in excluded_future_events so the
                # temporal boundary is auditable without leaking their content.
                "events": [
                    event.to_dict()
                    for event in sorted(
                        [*allowed, *stream_ledger.get_superseded_events(parse_dt(analysis_time, "analysis_time"))],
                        key=lambda item: (item.event_time, item.capture_time, item.event_id),
                    )
                ],
                "states": [state.to_dict()],
                "hypotheses": [h.to_dict() for h in hypotheses],
                "hypothesis_versions": [],
                "rollbacks": [rb.to_dict() for rb in rollbacks],
                "actions": [action.to_dict() for action in actions],
                "used_events": explanation["used_events"],
                "excluded_future_events": explanation["excluded_future_events"],
                "superseded_events": list(state.superseded_events),
                "persisted": persist,
                "idempotent_replay": idempotent_replay,
            }
            response = {
                "analysis_time": analysis_time,
                "stream_id": stream_id,
                "question": payload.question,
                "persisted": persist,
                "idempotent_replay": idempotent_replay,
                "analysis_fingerprint": fingerprint,
                "view_mode": "checkpoint_scoped",
                "answer": explanation["answer"],
                "temporal_consistency": explanation["temporal_consistency"],
                "used_events": explanation["used_events"],
                "excluded_future_events": explanation["excluded_future_events"],
                "superseded_events": list(state.superseded_events),
                "explanation": explanation,
                "state": state.to_dict(),
                "hypotheses": [h.to_dict() for h in hypotheses],
                "rollbacks": [rb.to_dict() for rb in rollbacks],
                "actions": [action.to_dict() for action in actions],
                "timeline": checkpoint_timeline,
            }
            # Diagnostic scoring is deliberately outside the normal runtime path.
            # It can be enabled for controlled development sessions without making
            # every operational checkpoint a benchmark invocation.
            if os.environ.get("TA_INCLUDE_CHECKPOINT_DIAGNOSTICS", "0") == "1":
                from .ctas import CTASEvaluator
                response["diagnostics"] = {
                    "ctas": CTASEvaluator().evaluate_case(
                        state,
                        {"ground_truth": {}},
                        rollbacks=rollbacks,
                    ).to_dict()
                }
            return response
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/analysis/checkpoint/persist")
    def checkpoint_persist(payload: CheckpointRequest) -> dict[str, Any]:
        payload.persist = True
        return checkpoint(payload)

    @app.post("/state/rebuild")
    def rebuild(payload: RebuildRequest) -> dict[str, Any]:
        event = payload.event.to_event_payload()
        stream_id = normalize_stream_id(payload.stream_id)
        if "stream_id" in payload.event.model_fields_set and normalize_stream_id(event.get("stream_id")) != stream_id:
            raise HTTPException(status_code=400, detail="event.stream_id must match rebuild stream_id")
        event["stream_id"] = stream_id
        stream_ledger = ledger_for(stream_id)
        checkpoints = [checkpoint.isoformat() for checkpoint in payload.checkpoints]
        reason = payload.reason or "late_or_corrected_event"
        try:
            if event.get("corrects_event_id") and event["corrects_event_id"] not in {
                item.event_id for item in stream_ledger.all_events()
            }:
                raise ValueError(
                    f"corrects_event_id does not exist in stream {stream_id!r}: {event['corrects_event_id']}"
                )
            prepared_event = stream_ledger.prepare_event(event)
            prior_states = repository.list_states(stream_id=stream_id)
            with repository.atomic():
                repository._insert_event_no_commit(prepared_event)
                manager = RebuildManager(stream_ledger, prior_states)
                result = manager.rebuild_existing_event(prepared_event, checkpoints, reason=reason)
                affected = set(result.superseded_state_ids)
                for state in prior_states:
                    if state.state_id in affected:
                        repository._update_state_no_commit(state)
                repository._supersede_actions_for_states_no_commit(
                    list(affected),
                    stream_id=stream_id,
                    reason=f"state_rebuild:{result.rebuild_run_id}:{reason}",
                )
                for state in result.rebuilt_states:
                    repository._save_engine_run_no_commit(
                        state,
                        result.hypotheses_by_state.get(state.state_id, []),
                        result.rollbacks_by_state.get(state.state_id, []),
                        result.actions_by_state.get(state.state_id, []),
                    )
            for state in result.rebuilt_states:
                app.state.last_states[state.state_id] = state
            return result.to_dict()
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/llm/extract_event")
    def llm_extract_event(payload: LLMExtractRequest) -> dict[str, Any]:
        """Optional local-LLM extraction endpoint.

        Security hardening: base_url is not accepted from request payload. It must
        be configured server-side via TA_LLM_BASE_URL.
        """
        if payload.base_url:
            raise HTTPException(status_code=400, detail="request base_url override is not allowed; configure TA_LLM_BASE_URL server-side")
        text = payload.text
        stream_id = normalize_stream_id(payload.stream_id)
        stream_ledger = ledger_for(stream_id)
        base_url = os.environ.get("TA_LLM_BASE_URL", "http://127.0.0.1:8080/v1")
        model = payload.model or os.environ.get("TA_LLM_MODEL", "local")
        event_id = payload.event_id or f"LLM-{len(stream_ledger.all_events())+1:03d}"
        try:
            client = LlamaCppClient(base_url=base_url, model=model)
            extractor = GraniteEventExtractor(client)
            extracted = extractor.extract_payload(text, event_id=event_id)
            extracted["stream_id"] = stream_id
            stored = stream_ledger.add_event(extracted)
            return {"extracted": extracted, "stored_event": stored.to_dict()}
        except LlamaCppError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/states/{state_id}")
    def get_state(state_id: str, stream_id: str = DEFAULT_STREAM_ID) -> dict[str, Any]:
        stream_id = normalize_stream_id(stream_id)
        state = repository.get_state(state_id, stream_id=stream_id) or app.state.last_states.get(state_id)
        if state is not None and state.stream_id != stream_id:
            state = None
        if not state:
            raise HTTPException(status_code=404, detail=f"state not found: {state_id}")
        return state.to_dict()

    @app.get("/rollbacks")
    def list_rollbacks(stream_id: str = DEFAULT_STREAM_ID) -> list[dict[str, Any]]:
        return [rb.to_dict() for rb in repository.list_rollbacks(stream_id=stream_id)]

    @app.get("/actions")
    def list_actions(
        stream_id: str = DEFAULT_STREAM_ID,
        status: str | None = None,
        state_id: str | None = None,
    ) -> list[dict[str, Any]]:
        return [
            action.to_dict()
            for action in repository.list_actions(
                stream_id=stream_id,
                status=status,
                state_id=state_id,
            )
        ]

    @app.get("/actions/{action_id}")
    def get_action(action_id: str, stream_id: str = DEFAULT_STREAM_ID) -> dict[str, Any]:
        action = repository.get_action(action_id, stream_id=stream_id)
        if action is None:
            raise HTTPException(status_code=404, detail=f"action not found: {action_id}")
        return action.to_dict()

    @app.post("/actions/{action_id}/transition")
    def transition_action(action_id: str, payload: ActionTransitionRequest) -> dict[str, Any]:
        try:
            action = repository.transition_action(
                action_id,
                stream_id=payload.stream_id,
                new_status=payload.status,
                expected_version=payload.expected_version,
                actor=payload.actor,
                note=payload.note,
            )
            return action.to_dict()
        except ValueError as exc:
            message = str(exc)
            if "not found" in message:
                status_code = 404
            elif "version conflict" in message:
                status_code = 409
            else:
                status_code = 400
            raise HTTPException(status_code=status_code, detail=message) from exc

    @app.post("/actions/{action_id}/outcome")
    def record_action_outcome(action_id: str, payload: ActionOutcomeRequest) -> dict[str, Any]:
        try:
            event_payload = payload.event.to_event_payload()
            if "stream_id" not in payload.event.model_fields_set:
                event_payload["stream_id"] = payload.stream_id
            elif normalize_stream_id(event_payload.get("stream_id")) != normalize_stream_id(payload.stream_id):
                raise ValueError("event.stream_id must match outcome stream_id")
            result = TemporalWorkLoop(repository, payload.stream_id).record_outcome(
                action_id,
                event_payload,
                expected_version=payload.expected_version,
                actor=payload.actor,
                note=payload.note or "",
                declared_verdict=payload.declared_verdict,
                analysis_time=payload.analysis_time,
            )
            return result.to_dict()
        except ValueError as exc:
            message = str(exc)
            if "not found" in message:
                status_code = 404
            elif "version conflict" in message:
                status_code = 409
            else:
                status_code = 400
            raise HTTPException(status_code=status_code, detail=message) from exc

    @app.get("/action-outcomes")
    def list_action_outcomes(
        stream_id: str = DEFAULT_STREAM_ID,
        action_id: str | None = None,
        resulting_state_id: str | None = None,
    ) -> list[dict[str, Any]]:
        return [
            outcome.to_dict()
            for outcome in repository.list_action_outcomes(
                stream_id=stream_id,
                action_id=action_id,
                resulting_state_id=resulting_state_id,
            )
        ]

    @app.get("/observation-plans")
    def list_observation_plans(
        stream_id: str = DEFAULT_STREAM_ID,
        action_id: str | None = None,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        allowed = {None, "scheduled", "due", "overdue", "resolved", "cancelled"}
        if status not in allowed:
            raise HTTPException(status_code=400, detail="invalid observation plan status")
        return [
            plan.to_dict()
            for plan in repository.list_observation_plans(
                stream_id=stream_id,
                action_id=action_id,
                status=status,
            )
        ]

    @app.post("/observation-controller/tick")
    def tick_observation_controller(payload: ObservationTickRequest) -> dict[str, Any]:
        try:
            result = ObservationController(repository, payload.stream_id).tick(
                payload.as_of,
                create_followups=payload.create_followups,
            )
            return {"version": VERSION, **result.to_dict()}
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/hypotheses")
    def list_hypotheses(stream_id: str = DEFAULT_STREAM_ID) -> list[dict[str, Any]]:
        return [h.to_dict() for h in repository.list_hypotheses(stream_id=stream_id)]

    @app.get("/hypothesis-versions")
    def list_hypothesis_versions(
        hypothesis_id: str | None = None,
        state_id: str | None = None,
        stream_id: str = DEFAULT_STREAM_ID,
    ) -> list[dict[str, Any]]:
        return [v.to_dict() for v in repository.list_hypothesis_versions(
            hypothesis_id=hypothesis_id,
            state_id=state_id,
            stream_id=stream_id,
        )]

    @app.get("/audit-log")
    def audit_log(limit: int = 100, stream_id: str = DEFAULT_STREAM_ID) -> list[dict[str, Any]]:
        return repository.audit_entries(limit=limit, stream_id=stream_id)


    @app.get("/audit-log/export")
    def audit_log_export(limit: int = 1000, redact: bool = True, stream_id: str = DEFAULT_STREAM_ID) -> dict[str, Any]:
        entries = repository.audit_entries(limit=limit, stream_id=stream_id)
        if redact:
            entries = PIIRedactor().redact_payload(entries)
        return {"version": VERSION, "stream_id": stream_id, "entries": entries, "redacted": bool(redact)}

    @app.post("/pii/redact")
    def redact_pii(payload: PIIRedactRequest) -> dict[str, Any]:
        return PIIRedactor().redact_text(str(payload.text)).to_dict()

    @app.get("/pilot/report")
    def pilot_report() -> dict[str, Any]:
        cases_dir = os.environ.get("TA_PILOT_CASES_DIR", "pilot_cases/incidents")
        try:
            cases = load_pilot_cases(cases_dir)
            return PilotReportGenerator().run_cases(cases).to_dict()
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc



    @app.get("/validation/report")
    def validation_report(cases_dir: str = "tests/cases_extended", baseline_id: str = "B6") -> dict[str, Any]:
        try:
            cases = load_cases(cases_dir)
            return ValidationReportGenerator(baseline_id=baseline_id).run_cases(cases, baseline_id=baseline_id).to_dict()
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc



    @app.get("/validation/blind-split")
    def validation_blind_split(cases_dir: str = "tests/cases_extended", seed: str = "ta-v3.6-blind-split", validation_fraction: float = 0.20, holdout_fraction: float = 0.20) -> dict[str, Any]:
        try:
            cases = load_cases(cases_dir)
            _, _, _, manifest = BlindSplitBuilder(seed=seed).split(
                cases, validation_fraction=validation_fraction, holdout_fraction=holdout_fraction
            )
            return manifest.to_dict()
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/external-validation/pack")
    def external_validation_pack(payload: ExternalValidationRequest) -> dict[str, Any]:
        try:
            cases = load_cases(payload.cases_dir)
            return ExternalValidationHarness(redact=payload.redact).run_cases(cases, question=payload.question).to_dict()
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/governance/export")
    def governance_export(redact: bool = True, include_audit: bool = True, audit_limit: int = 1000, stream_id: str = DEFAULT_STREAM_ID) -> dict[str, Any]:
        try:
            return GovernanceManager(repository, stream_id=stream_id).export_bundle(redact=redact, include_audit=include_audit, audit_limit=audit_limit)
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/governance/incidents/{incident_id}/export")
    def governance_incident_export(incident_id: str, redact: bool = True, include_audit: bool = True, audit_limit: int = 1000) -> dict[str, Any]:
        try:
            return GovernanceManager(repository).export_incident_bundle(
                incident_id, redact=redact, include_audit=include_audit, audit_limit=audit_limit
            )
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/governance/retention/preview")
    def governance_retention_preview(older_than_days: int = 90, cutoff: str | None = None, stream_id: str = DEFAULT_STREAM_ID) -> dict[str, Any]:
        try:
            return GovernanceManager(repository, stream_id=stream_id).retention_preview(older_than_days=older_than_days, cutoff=cutoff).to_dict()
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc



    @app.get("/governance/events/{event_id}/impact")
    def governance_event_impact(event_id: str, stream_id: str = DEFAULT_STREAM_ID) -> dict[str, Any]:
        try:
            return {"version": VERSION, "stream_id": stream_id, "event_id": event_id, "derived_impact": GovernanceManager(repository, stream_id=stream_id).derived_impact_for_event(event_id)}
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/governance/events/{event_id}/delete")
    def governance_delete_event(event_id: str, payload: GovernanceEventDeleteRequest, stream_id: str = DEFAULT_STREAM_ID) -> dict[str, Any]:
        try:
            return GovernanceManager(repository, stream_id=stream_id).delete_event_payload(event_id, reason=payload.reason)
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/governance/audit-log/purge")
    def governance_purge_audit_log(before: str) -> dict[str, Any]:
        try:
            return GovernanceManager(repository).purge_audit_log(before=before)
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/ctas/report")
    def ctas_report(stream_id: str = DEFAULT_STREAM_ID) -> dict[str, Any]:
        events = [event.to_dict() for event in ledger_for(stream_id).all_events()]
        if not events:
            return {"events": 0, "message": "No events loaded."}
        case = {"test_case": "api_runtime_case", "events": events, "ground_truth": {}}
        return {result.baseline_id: result.to_dict() for result in BaselineRunner().run_all(case)}

    return app
