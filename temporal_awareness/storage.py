from __future__ import annotations

import json
import os
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .models import (
    ActionItem,
    ActionOutcome,
    DEFAULT_INCIDENT_ID,
    DEFAULT_STREAM_ID,
    DEFAULT_WORKSPACE_ID,
    DomainPackageBinding,
    Hypothesis,
    Incident,
    IncidentStream,
    HypothesisVersion,
    ObservationPlan,
    RollbackRecord,
    Scenario,
    TemporalEvent,
    TemporalState,
    Workspace,
    normalize_incident_id,
    normalize_stream_id,
    normalize_workspace_id,
    parse_dt,
)
from .security import PIIRedactor


class SQLiteRepository:
    """Small SQLite persistence layer for the MVP.

    v2.4.1 hardening:
    - the demo API can be exercised through FastAPI/TestClient worker threads;
    - the repository therefore uses ``check_same_thread=False`` and serializes
      operations with a re-entrant lock;
    - file-backed databases enable WAL mode for safer concurrent reads.

    This is still intentionally lightweight, but it removes the SQLite threading
    failure that could break a live API demo.
    """

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self.db_path = str(db_path)
        self._lock = threading.RLock()
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._domain_registry_cache: dict[str, Any] = {}
        self._configure_connection()
        self.initialize()

    def _configure_connection(self) -> None:
        with self._lock:
            if self.db_path != ":memory:":
                self.conn.execute("PRAGMA journal_mode=WAL;")
            self.conn.execute("PRAGMA foreign_keys=ON;")

    def initialize(self) -> None:
        with self._lock:
            cur = self.conn.cursor()
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS events (
                    event_id TEXT NOT NULL,
                    stream_id TEXT NOT NULL DEFAULT 'default',
                    event_time TEXT NOT NULL,
                    capture_time TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    PRIMARY KEY (stream_id, event_id)
                )
                """
            )
            try:
                cur.execute("ALTER TABLE events ADD COLUMN stream_id TEXT NOT NULL DEFAULT 'default'")
            except sqlite3.OperationalError:
                pass
            event_info = cur.execute("PRAGMA table_info(events)").fetchall()
            event_pk = {row["name"]: int(row["pk"] or 0) for row in event_info}
            if event_pk.get("event_id") == 1 and event_pk.get("stream_id", 0) == 0:
                # Upgrade a v3.x global event_id key to the v4.0 stream-scoped key.
                cur.execute("ALTER TABLE events RENAME TO events_v390_legacy")
                cur.execute(
                    """
                    CREATE TABLE events (
                        event_id TEXT NOT NULL,
                        stream_id TEXT NOT NULL DEFAULT 'default',
                        event_time TEXT NOT NULL,
                        capture_time TEXT NOT NULL,
                        payload TEXT NOT NULL,
                        PRIMARY KEY (stream_id, event_id)
                    )
                    """
                )
                cur.execute(
                    """
                    INSERT INTO events(event_id, stream_id, event_time, capture_time, payload)
                    SELECT event_id, COALESCE(stream_id, 'default'), event_time, capture_time, payload
                    FROM events_v390_legacy
                    """
                )
                cur.execute("DROP TABLE events_v390_legacy")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_events_stream ON events(stream_id)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_events_capture ON events(capture_time)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_events_event_time ON events(event_time)")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS states (
                    state_id TEXT PRIMARY KEY,
                    stream_id TEXT NOT NULL DEFAULT 'default',
                    analysis_time TEXT NOT NULL,
                    run_id TEXT,
                    sequence_number INTEGER,
                    parent_state_id TEXT,
                    analysis_fingerprint TEXT,
                    payload TEXT NOT NULL
                )
                """
            )
            for col, typ in [
                ("stream_id", "TEXT NOT NULL DEFAULT 'default'"),
                ("run_id", "TEXT"),
                ("sequence_number", "INTEGER"),
                ("parent_state_id", "TEXT"),
                ("analysis_fingerprint", "TEXT"),
            ]:
                try:
                    cur.execute(f"ALTER TABLE states ADD COLUMN {col} {typ}")
                except sqlite3.OperationalError:
                    pass
            cur.execute("CREATE INDEX IF NOT EXISTS idx_states_analysis_fingerprint ON states(analysis_fingerprint)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_states_stream_time ON states(stream_id, analysis_time)")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS hypotheses (
                    hypothesis_id TEXT PRIMARY KEY,
                    stream_id TEXT NOT NULL DEFAULT 'default',
                    label TEXT NOT NULL,
                    status TEXT NOT NULL,
                    confidence REAL NOT NULL,
                    payload TEXT NOT NULL
                )
                """
            )
            try:
                cur.execute("ALTER TABLE hypotheses ADD COLUMN stream_id TEXT NOT NULL DEFAULT 'default'")
            except sqlite3.OperationalError:
                pass
            cur.execute("CREATE INDEX IF NOT EXISTS idx_hypotheses_stream ON hypotheses(stream_id)")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS hypothesis_versions (
                    version_id TEXT PRIMARY KEY,
                    stream_id TEXT NOT NULL DEFAULT 'default',
                    hypothesis_id TEXT NOT NULL,
                    state_id TEXT NOT NULL,
                    label TEXT NOT NULL,
                    status TEXT NOT NULL,
                    confidence REAL NOT NULL,
                    valid_from TEXT NOT NULL,
                    payload TEXT NOT NULL
                )
                """
            )
            try:
                cur.execute("ALTER TABLE hypothesis_versions ADD COLUMN stream_id TEXT NOT NULL DEFAULT 'default'")
            except sqlite3.OperationalError:
                pass
            cur.execute("CREATE INDEX IF NOT EXISTS idx_hypothesis_versions_hypothesis ON hypothesis_versions(hypothesis_id)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_hypothesis_versions_state ON hypothesis_versions(state_id)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_hypothesis_versions_valid_from ON hypothesis_versions(valid_from)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_hypothesis_versions_stream ON hypothesis_versions(stream_id)")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS scenarios (
                    scenario_id TEXT PRIMARY KEY,
                    stream_id TEXT NOT NULL DEFAULT 'default',
                    label TEXT NOT NULL,
                    status TEXT NOT NULL,
                    payload TEXT NOT NULL
                )
                """
            )
            try:
                cur.execute("ALTER TABLE scenarios ADD COLUMN stream_id TEXT NOT NULL DEFAULT 'default'")
            except sqlite3.OperationalError:
                pass
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS rollbacks (
                    rollback_id TEXT PRIMARY KEY,
                    stream_id TEXT NOT NULL DEFAULT 'default',
                    discarded_hypothesis TEXT NOT NULL,
                    replacement_hypothesis TEXT,
                    trigger_event TEXT NOT NULL,
                    rollback_time TEXT NOT NULL,
                    payload TEXT NOT NULL
                )
                """
            )
            try:
                cur.execute("ALTER TABLE rollbacks ADD COLUMN stream_id TEXT NOT NULL DEFAULT 'default'")
            except sqlite3.OperationalError:
                pass
            cur.execute("CREATE INDEX IF NOT EXISTS idx_rollbacks_stream_time ON rollbacks(stream_id, rollback_time)")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS action_items (
                    action_id TEXT PRIMARY KEY,
                    stream_id TEXT NOT NULL DEFAULT 'default',
                    state_id TEXT NOT NULL,
                    action_type TEXT NOT NULL,
                    status TEXT NOT NULL,
                    priority TEXT NOT NULL,
                    version INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    payload TEXT NOT NULL
                )
                """
            )
            cur.execute("CREATE INDEX IF NOT EXISTS idx_actions_stream_status ON action_items(stream_id, status)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_actions_state ON action_items(state_id)")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS action_outcomes (
                    outcome_id TEXT PRIMARY KEY,
                    action_id TEXT NOT NULL,
                    stream_id TEXT NOT NULL DEFAULT 'default',
                    source_state_id TEXT NOT NULL,
                    verdict TEXT NOT NULL,
                    observed_at TEXT NOT NULL,
                    recorded_at TEXT NOT NULL,
                    resulting_state_id TEXT,
                    payload TEXT NOT NULL
                )
                """
            )
            cur.execute("CREATE INDEX IF NOT EXISTS idx_action_outcomes_action ON action_outcomes(action_id)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_action_outcomes_stream_time ON action_outcomes(stream_id, observed_at)")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS observation_plans (
                    plan_id TEXT PRIMARY KEY,
                    action_id TEXT NOT NULL,
                    stream_id TEXT NOT NULL DEFAULT 'default',
                    source_state_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    due_at TEXT NOT NULL,
                    overdue_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    payload TEXT NOT NULL
                )
                """
            )
            cur.execute("CREATE INDEX IF NOT EXISTS idx_observation_plans_action ON observation_plans(action_id)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_observation_plans_stream_status ON observation_plans(stream_id, status)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_observation_plans_due ON observation_plans(stream_id, due_at, overdue_at)")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS workspaces (
                    workspace_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    owner TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    payload TEXT NOT NULL
                )
                """
            )
            cur.execute("CREATE INDEX IF NOT EXISTS idx_workspaces_status ON workspaces(status)")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS incidents (
                    incident_id TEXT PRIMARY KEY,
                    workspace_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    owner TEXT NOT NULL,
                    domain_binding_fingerprint TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    payload TEXT NOT NULL
                )
                """
            )
            cur.execute("CREATE INDEX IF NOT EXISTS idx_incidents_workspace_status ON incidents(workspace_id, status)")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS incident_domain_bindings (
                    incident_id TEXT NOT NULL,
                    package_id TEXT NOT NULL,
                    version TEXT NOT NULL,
                    content_hash TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    PRIMARY KEY (incident_id, package_id)
                )
                """
            )
            cur.execute("CREATE INDEX IF NOT EXISTS idx_incident_domains_incident ON incident_domain_bindings(incident_id)")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS incident_streams (
                    stream_id TEXT PRIMARY KEY,
                    workspace_id TEXT NOT NULL,
                    incident_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    owner TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    payload TEXT NOT NULL
                )
                """
            )
            cur.execute("CREATE INDEX IF NOT EXISTS idx_incident_streams_incident ON incident_streams(incident_id, status)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_incident_streams_workspace ON incident_streams(workspace_id)")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS audit_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    stream_id TEXT NOT NULL DEFAULT 'default',
                    action TEXT NOT NULL,
                    object_id TEXT,
                    timestamp TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    payload TEXT
                )
                """
            )
            try:
                cur.execute("ALTER TABLE audit_log ADD COLUMN stream_id TEXT NOT NULL DEFAULT 'default'")
            except sqlite3.OperationalError:
                pass
            cur.execute("CREATE INDEX IF NOT EXISTS idx_audit_stream ON audit_log(stream_id)")
            self._initialize_workspace_runtime_no_commit(cur)
            self.conn.commit()

    @staticmethod
    def _domain_binding_fingerprint(bindings: list[DomainPackageBinding]) -> str:
        import hashlib
        canonical = json.dumps(
            [
                {
                    "package_id": item.package_id,
                    "version": item.version,
                    "content_hash": item.content_hash,
                }
                for item in sorted(bindings, key=lambda value: value.package_id)
            ],
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    def _initialize_workspace_runtime_no_commit(self, cur: sqlite3.Cursor) -> None:
        now = datetime.now(timezone.utc)
        workspace = Workspace(
            workspace_id=DEFAULT_WORKSPACE_ID,
            name="Default Workspace",
            owner="system:migration",
            description="Compatibility workspace for streams created before v4.4.",
            created_at=now,
            updated_at=now,
            metadata={"migration_default": True},
        )
        cur.execute(
            """INSERT OR IGNORE INTO workspaces(workspace_id, status, owner, created_at, updated_at, payload)
               VALUES (?, ?, ?, ?, ?, ?)""",
            (workspace.workspace_id, workspace.status, workspace.owner, now.isoformat(), now.isoformat(), json.dumps(workspace.to_dict(), ensure_ascii=False)),
        )
        incident_row = cur.execute("SELECT incident_id FROM incidents WHERE incident_id = ?", (DEFAULT_INCIDENT_ID,)).fetchone()
        if incident_row is None:
            from .domain_registry import get_domain_registry
            bindings = get_domain_registry().snapshot()
            fingerprint = self._domain_binding_fingerprint(bindings)
            incident = Incident(
                incident_id=DEFAULT_INCIDENT_ID,
                workspace_id=DEFAULT_WORKSPACE_ID,
                title="Migrated default incident",
                owner="system:migration",
                description="Compatibility incident containing pre-v4.4 runtime streams.",
                domain_binding_fingerprint=fingerprint,
                domain_bindings=bindings,
                created_at=now,
                updated_at=now,
                metadata={"migration_default": True},
            )
            self._insert_incident_no_commit(incident, cursor=cur)
        stream_ids = {DEFAULT_STREAM_ID}
        for table in ("events", "states", "hypotheses", "hypothesis_versions", "scenarios", "rollbacks", "action_items", "action_outcomes", "observation_plans", "audit_log"):
            try:
                rows = cur.execute(f"SELECT DISTINCT stream_id FROM {table} WHERE stream_id IS NOT NULL").fetchall()
            except sqlite3.OperationalError:
                continue
            stream_ids.update(str(row[0]) for row in rows if row[0])
        for stream_id in sorted(stream_ids):
            if cur.execute("SELECT 1 FROM incident_streams WHERE stream_id = ?", (stream_id,)).fetchone():
                continue
            stream = IncidentStream(
                stream_id=stream_id,
                workspace_id=DEFAULT_WORKSPACE_ID,
                incident_id=DEFAULT_INCIDENT_ID,
                name="Default stream" if stream_id == DEFAULT_STREAM_ID else stream_id,
                owner="system:migration",
                source_provenance=[{"type": "migration", "name": "v4.3_stream_registry", "reliability": "system"}],
                created_at=now,
                updated_at=now,
                metadata={"migration_default": True},
            )
            self._insert_incident_stream_no_commit(stream, cursor=cur, audit=False)

    def _insert_workspace_no_commit(self, workspace: Workspace, *, cursor: sqlite3.Cursor | None = None) -> None:
        cur = cursor or self.conn
        payload = json.dumps(workspace.to_dict(), ensure_ascii=False)
        try:
            cur.execute(
                """INSERT INTO workspaces(workspace_id, status, owner, created_at, updated_at, payload)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (workspace.workspace_id, workspace.status, workspace.owner, workspace.created_at.isoformat(), workspace.updated_at.isoformat(), payload),
            )
        except sqlite3.IntegrityError as exc:
            raise ValueError(f"workspace_id already exists: {workspace.workspace_id}") from exc
        self._audit("create_workspace", workspace.workspace_id, workspace.to_dict(), stream_id=DEFAULT_STREAM_ID)

    def save_workspace(self, workspace: Workspace) -> Workspace:
        with self._lock:
            try:
                self.conn.execute("BEGIN")
                self._insert_workspace_no_commit(workspace)
                self.conn.commit()
                return workspace
            except Exception:
                self.conn.rollback()
                raise

    def update_workspace(self, workspace: Workspace) -> Workspace:
        with self._lock:
            payload = json.dumps(workspace.to_dict(), ensure_ascii=False)
            cur = self.conn.execute(
                """UPDATE workspaces SET status = ?, owner = ?, updated_at = ?, payload = ? WHERE workspace_id = ?""",
                (workspace.status, workspace.owner, workspace.updated_at.isoformat(), payload, workspace.workspace_id),
            )
            if cur.rowcount == 0:
                raise ValueError(f"workspace not found: {workspace.workspace_id}")
            self._audit("update_workspace", workspace.workspace_id, workspace.to_dict(), stream_id=DEFAULT_STREAM_ID)
            self.conn.commit()
        return workspace

    def get_workspace(self, workspace_id: str) -> Workspace | None:
        with self._lock:
            row = self.conn.execute("SELECT payload FROM workspaces WHERE workspace_id = ?", (normalize_workspace_id(workspace_id),)).fetchone()
        return Workspace.from_dict(json.loads(row["payload"])) if row else None

    def list_workspaces(self, status: str | None = None) -> list[Workspace]:
        with self._lock:
            if status is None:
                rows = self.conn.execute("SELECT payload FROM workspaces ORDER BY created_at, workspace_id").fetchall()
            else:
                rows = self.conn.execute("SELECT payload FROM workspaces WHERE status = ? ORDER BY created_at, workspace_id", (status,)).fetchall()
        return [Workspace.from_dict(json.loads(row["payload"])) for row in rows]

    def _insert_incident_no_commit(self, incident: Incident, *, cursor: sqlite3.Cursor | None = None) -> None:
        cur = cursor or self.conn
        if self.get_workspace(incident.workspace_id) is None and cursor is None:
            raise ValueError(f"workspace not found: {incident.workspace_id}")
        payload = json.dumps(incident.to_dict(), ensure_ascii=False)
        try:
            cur.execute(
                """INSERT INTO incidents(incident_id, workspace_id, status, severity, owner, domain_binding_fingerprint, created_at, updated_at, payload)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (incident.incident_id, incident.workspace_id, incident.status, incident.severity, incident.owner, incident.domain_binding_fingerprint, incident.created_at.isoformat(), incident.updated_at.isoformat(), payload),
            )
        except sqlite3.IntegrityError as exc:
            raise ValueError(f"incident_id already exists: {incident.incident_id}") from exc
        for binding in incident.domain_bindings:
            cur.execute(
                """INSERT INTO incident_domain_bindings(incident_id, package_id, version, content_hash, payload) VALUES (?, ?, ?, ?, ?)""",
                (incident.incident_id, binding.package_id, binding.version, binding.content_hash, json.dumps(binding.to_dict(), ensure_ascii=False)),
            )
        self._audit("create_incident", incident.incident_id, incident.to_dict(), stream_id=DEFAULT_STREAM_ID)

    def save_incident(self, incident: Incident) -> Incident:
        with self._lock:
            if self.get_workspace(incident.workspace_id) is None:
                raise ValueError(f"workspace not found: {incident.workspace_id}")
            try:
                self.conn.execute("BEGIN")
                self._insert_incident_no_commit(incident)
                self.conn.commit()
                return incident
            except Exception:
                self.conn.rollback()
                raise

    def update_incident(self, incident: Incident) -> Incident:
        with self._lock:
            existing = self.get_incident(incident.incident_id)
            if existing is None:
                raise ValueError(f"incident not found: {incident.incident_id}")
            if existing.workspace_id != incident.workspace_id:
                raise ValueError("incident workspace_id is immutable")
            if existing.domain_binding_fingerprint != incident.domain_binding_fingerprint:
                raise ValueError("incident domain binding is immutable; create a new incident for another package set")
            payload = json.dumps(incident.to_dict(), ensure_ascii=False)
            self.conn.execute(
                """UPDATE incidents SET status = ?, severity = ?, owner = ?, updated_at = ?, payload = ? WHERE incident_id = ?""",
                (incident.status, incident.severity, incident.owner, incident.updated_at.isoformat(), payload, incident.incident_id),
            )
            self._audit("update_incident", incident.incident_id, incident.to_dict(), stream_id=DEFAULT_STREAM_ID)
            self.conn.commit()
        return incident

    def get_incident(self, incident_id: str) -> Incident | None:
        incident_id = normalize_incident_id(incident_id)
        with self._lock:
            row = self.conn.execute("SELECT payload FROM incidents WHERE incident_id = ?", (incident_id,)).fetchone()
            if not row:
                return None
            binding_rows = self.conn.execute(
                "SELECT payload FROM incident_domain_bindings WHERE incident_id = ? ORDER BY package_id",
                (incident_id,),
            ).fetchall()
        payload = json.loads(row["payload"])
        payload["domain_bindings"] = [json.loads(item["payload"]) for item in binding_rows]
        return Incident.from_dict(payload)

    def list_incidents(self, workspace_id: str | None = None, status: str | None = None) -> list[Incident]:
        clauses: list[str] = []
        params: list[Any] = []
        if workspace_id is not None:
            clauses.append("workspace_id = ?")
            params.append(normalize_workspace_id(workspace_id))
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        query = "SELECT incident_id FROM incidents" + (" WHERE " + " AND ".join(clauses) if clauses else "") + " ORDER BY created_at, incident_id"
        with self._lock:
            rows = self.conn.execute(query, params).fetchall()
        return [item for row in rows if (item := self.get_incident(row["incident_id"])) is not None]

    def _insert_incident_stream_no_commit(self, stream: IncidentStream, *, cursor: sqlite3.Cursor | None = None, audit: bool = True) -> None:
        cur = cursor or self.conn
        payload = json.dumps(stream.to_dict(), ensure_ascii=False)
        try:
            cur.execute(
                """INSERT INTO incident_streams(stream_id, workspace_id, incident_id, status, owner, kind, created_at, updated_at, payload)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (stream.stream_id, stream.workspace_id, stream.incident_id, stream.status, stream.owner, stream.kind, stream.created_at.isoformat(), stream.updated_at.isoformat(), payload),
            )
        except sqlite3.IntegrityError as exc:
            raise ValueError(f"stream_id already exists: {stream.stream_id}") from exc
        if audit:
            self._audit("create_incident_stream", stream.stream_id, stream.to_dict(), stream_id=stream.stream_id)

    def save_incident_stream(self, stream: IncidentStream) -> IncidentStream:
        with self._lock:
            incident = self.get_incident(stream.incident_id)
            if incident is None:
                raise ValueError(f"incident not found: {stream.incident_id}")
            if incident.workspace_id != stream.workspace_id:
                raise ValueError("stream workspace_id must match its incident workspace_id")
            try:
                self.conn.execute("BEGIN")
                self._insert_incident_stream_no_commit(stream)
                self.conn.commit()
                return stream
            except Exception:
                self.conn.rollback()
                raise

    def update_incident_stream(self, stream: IncidentStream) -> IncidentStream:
        with self._lock:
            existing = self.get_incident_stream(stream.stream_id)
            if existing is None:
                raise ValueError(f"stream not found: {stream.stream_id}")
            if existing.incident_id != stream.incident_id or existing.workspace_id != stream.workspace_id:
                raise ValueError("stream workspace and incident bindings are immutable")
            payload = json.dumps(stream.to_dict(), ensure_ascii=False)
            self.conn.execute(
                """UPDATE incident_streams SET status = ?, owner = ?, kind = ?, updated_at = ?, payload = ? WHERE stream_id = ?""",
                (stream.status, stream.owner, stream.kind, stream.updated_at.isoformat(), payload, stream.stream_id),
            )
            self._audit("update_incident_stream", stream.stream_id, stream.to_dict(), stream_id=stream.stream_id)
            self.conn.commit()
        return stream

    def get_incident_stream(self, stream_id: str) -> IncidentStream | None:
        with self._lock:
            row = self.conn.execute("SELECT payload FROM incident_streams WHERE stream_id = ?", (normalize_stream_id(stream_id),)).fetchone()
        return IncidentStream.from_dict(json.loads(row["payload"])) if row else None

    def list_incident_streams(self, incident_id: str | None = None, workspace_id: str | None = None, status: str | None = None) -> list[IncidentStream]:
        clauses: list[str] = []
        params: list[Any] = []
        if incident_id is not None:
            clauses.append("incident_id = ?")
            params.append(normalize_incident_id(incident_id))
        if workspace_id is not None:
            clauses.append("workspace_id = ?")
            params.append(normalize_workspace_id(workspace_id))
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        query = "SELECT payload FROM incident_streams" + (" WHERE " + " AND ".join(clauses) if clauses else "") + " ORDER BY created_at, stream_id"
        with self._lock:
            rows = self.conn.execute(query, params).fetchall()
        return [IncidentStream.from_dict(json.loads(row["payload"])) for row in rows]

    def ensure_stream_registered(self, stream_id: str) -> IncidentStream:
        stream_id = normalize_stream_id(stream_id)
        existing = self.get_incident_stream(stream_id)
        if existing is not None:
            return existing
        if os.environ.get("TA_STRICT_STREAM_REGISTRY", "0") == "1":
            raise ValueError(f"stream is not registered to an incident: {stream_id}")
        now = datetime.now(timezone.utc)
        stream = IncidentStream(
            stream_id=stream_id,
            workspace_id=DEFAULT_WORKSPACE_ID,
            incident_id=DEFAULT_INCIDENT_ID,
            name=stream_id,
            owner="system:compatibility",
            source_provenance=[{"type": "compatibility", "name": "implicit_stream_registration", "reliability": "system"}],
            created_at=now,
            updated_at=now,
            metadata={"implicit_registration": True},
        )
        with self._lock:
            try:
                self.conn.execute("BEGIN")
                self._insert_incident_stream_no_commit(stream, audit=False)
                self.conn.commit()
            except Exception:
                self.conn.rollback()
                raise
        return stream

    def stream_context(self, stream_id: str) -> dict[str, Any]:
        stream = self.ensure_stream_registered(stream_id)
        incident = self.get_incident(stream.incident_id)
        workspace = self.get_workspace(stream.workspace_id)
        if incident is None or workspace is None:
            raise ValueError(f"incomplete workspace hierarchy for stream: {stream.stream_id}")
        return {"workspace": workspace, "incident": incident, "stream": stream}

    def domain_registry_for_stream(self, stream_id: str):
        from .domain_registry import DomainRegistry, get_domain_registry
        context = self.stream_context(stream_id)
        incident = context["incident"]
        fingerprint = incident.domain_binding_fingerprint
        if not incident.domain_bindings:
            return get_domain_registry()
        cached = self._domain_registry_cache.get(fingerprint)
        if cached is None:
            cached = DomainRegistry.from_bindings(incident.domain_bindings)
            self._domain_registry_cache[fingerprint] = cached
        return cached

    def _insert_event_no_commit(self, event: TemporalEvent) -> None:
        event_payload = event.to_dict()
        # v2.8.0: optional event-ledger redaction before persistence.
        # Default keeps raw events for deterministic local MVP behavior. Enable
        # TA_REDACT_EVENTS_BEFORE_PERSISTENCE=1 for privacy-sensitive pilots.
        if os.environ.get("TA_REDACT_EVENTS_BEFORE_PERSISTENCE", "0") == "1":
            event_payload = PIIRedactor().redact_payload(event_payload)
        payload = json.dumps(event_payload, ensure_ascii=False)
        try:
            self.conn.execute(
                "INSERT INTO events(event_id, stream_id, event_time, capture_time, payload) VALUES (?, ?, ?, ?, ?)",
                (event.event_id, event.stream_id, event.event_time.isoformat(), event.capture_time.isoformat(), payload),
            )
        except sqlite3.IntegrityError as exc:
            raise ValueError(f"event_id already exists in stream {event.stream_id!r}: {event.event_id}") from exc
        self._audit("add_event", event.event_id, event_payload, stream_id=event.stream_id)

    def add_event(self, event: TemporalEvent) -> None:
        with self._lock:
            self._insert_event_no_commit(event)
            self.conn.commit()

    def list_events(self, stream_id: str | None = None) -> list[TemporalEvent]:
        with self._lock:
            if stream_id is None:
                rows = self.conn.execute("SELECT payload FROM events ORDER BY stream_id, event_time, capture_time, event_id").fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT payload FROM events WHERE stream_id = ? ORDER BY event_time, capture_time, event_id",
                    (normalize_stream_id(stream_id),),
                ).fetchall()
        return [TemporalEvent.from_dict(json.loads(row["payload"])) for row in rows]

    def _insert_state_no_commit(self, state: TemporalState) -> None:
        payload = json.dumps(state.to_dict(), ensure_ascii=False)
        try:
            self.conn.execute(
                """
                INSERT INTO states(state_id, stream_id, analysis_time, run_id, sequence_number, parent_state_id, analysis_fingerprint, payload)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    state.state_id,
                    state.stream_id,
                    state.analysis_time.isoformat(),
                    state.run_id,
                    int(getattr(state, "sequence_number", 0) or 0),
                    state.parent_state_id,
                    getattr(state, "analysis_fingerprint", None),
                    payload,
                ),
            )
        except sqlite3.IntegrityError as exc:
            raise ValueError(f"state_id already exists; refusing to overwrite history: {state.state_id}") from exc
        self._audit("save_state", state.state_id, state.to_dict(), stream_id=state.stream_id)

    def save_state(self, state: TemporalState) -> None:
        """Append a new state. Existing state_ids are never replaced.

        v2.5.1: Temporal Awareness history is append-only. A duplicate
        state_id indicates a broken run_id/sequence contract and raises an
        error instead of silently overwriting history.
        """
        with self._lock:
            self._insert_state_no_commit(state)
            self.conn.commit()

    def _update_state_no_commit(self, state: TemporalState) -> None:
        payload = json.dumps(state.to_dict(), ensure_ascii=False)
        cur = self.conn.execute(
            """
            UPDATE states
            SET stream_id = ?, analysis_time = ?, run_id = ?, sequence_number = ?, parent_state_id = ?, analysis_fingerprint = ?, payload = ?
            WHERE state_id = ?
            """,
            (
                state.stream_id,
                state.analysis_time.isoformat(),
                state.run_id,
                int(getattr(state, "sequence_number", 0) or 0),
                state.parent_state_id,
                getattr(state, "analysis_fingerprint", None),
                payload,
                state.state_id,
            ),
        )
        if cur.rowcount == 0:
            raise ValueError(f"state_id does not exist for update: {state.state_id}")
        self._audit("update_state", state.state_id, state.to_dict(), stream_id=state.stream_id)

    def update_state(self, state: TemporalState) -> None:
        """Explicitly update metadata for an existing state, e.g. superseded flags."""
        with self._lock:
            self._update_state_no_commit(state)
            self.conn.commit()

    def _upsert_hypothesis_no_commit(self, hypothesis: Hypothesis) -> None:
        payload = json.dumps(hypothesis.to_dict(), ensure_ascii=False)
        self.conn.execute(
            """
            INSERT OR REPLACE INTO hypotheses(hypothesis_id, stream_id, label, status, confidence, payload)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (hypothesis.hypothesis_id, hypothesis.stream_id, hypothesis.label, hypothesis.status, hypothesis.confidence, payload),
        )
        self._audit("save_hypothesis", hypothesis.hypothesis_id, hypothesis.to_dict(), stream_id=hypothesis.stream_id)

    def save_hypothesis(self, hypothesis: Hypothesis) -> None:
        with self._lock:
            self._upsert_hypothesis_no_commit(hypothesis)
            self.conn.commit()

    def _insert_hypothesis_version_no_commit(self, version: HypothesisVersion) -> None:
        payload = json.dumps(version.to_dict(), ensure_ascii=False)
        try:
            self.conn.execute(
                """
                INSERT INTO hypothesis_versions(version_id, stream_id, hypothesis_id, state_id, label, status, confidence, valid_from, payload)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    version.version_id,
                    version.stream_id,
                    version.hypothesis_id,
                    version.state_id,
                    version.label,
                    version.status,
                    float(version.confidence),
                    version.valid_from.isoformat(),
                    payload,
                ),
            )
        except sqlite3.IntegrityError as exc:
            row = self.conn.execute("SELECT payload FROM hypothesis_versions WHERE version_id = ?", (version.version_id,)).fetchone()
            if row and row["payload"] == payload:
                return
            raise ValueError(f"hypothesis version already exists; refusing to overwrite history: {version.version_id}") from exc
        self._audit("save_hypothesis_version", version.version_id, version.to_dict(), stream_id=version.stream_id)

    def save_hypothesis_version(self, version: HypothesisVersion) -> None:
        """Append an immutable hypothesis snapshot for auditability.

        v2.10.0: the current hypotheses table may still be upserted for fast
        lookup, but every persisted state can now retain its own hypothesis
        snapshot without replacing prior history.
        """
        with self._lock:
            self._insert_hypothesis_version_no_commit(version)
            self.conn.commit()

    def save_hypothesis_snapshot(self, hypothesis: Hypothesis, state: TemporalState) -> None:
        self.save_hypothesis_version(HypothesisVersion.from_hypothesis(hypothesis, state))

    def list_hypothesis_versions(
        self,
        hypothesis_id: str | None = None,
        state_id: str | None = None,
        stream_id: str | None = None,
    ) -> list[HypothesisVersion]:
        query = "SELECT payload FROM hypothesis_versions"
        params: list[Any] = []
        clauses: list[str] = []
        if hypothesis_id:
            clauses.append("hypothesis_id = ?")
            params.append(hypothesis_id)
        if state_id:
            clauses.append("state_id = ?")
            params.append(state_id)
        if stream_id is not None:
            clauses.append("stream_id = ?")
            params.append(normalize_stream_id(stream_id))
        if clauses:
            query += " WHERE " + " AND ".join(clauses)
        query += " ORDER BY valid_from, state_id, hypothesis_id"
        with self._lock:
            rows = self.conn.execute(query, params).fetchall()
        return [HypothesisVersion.from_dict(json.loads(row["payload"])) for row in rows]


    def save_scenario(self, scenario: Scenario) -> None:
        payload = json.dumps(scenario.to_dict(), ensure_ascii=False)
        with self._lock:
            self.conn.execute(
                "INSERT OR REPLACE INTO scenarios(scenario_id, stream_id, label, status, payload) VALUES (?, ?, ?, ?, ?)",
                (scenario.scenario_id, scenario.stream_id, scenario.label, scenario.status, payload),
            )
            self._audit("save_scenario", scenario.scenario_id, scenario.to_dict(), stream_id=scenario.stream_id)
            self.conn.commit()

    @staticmethod
    def _rollback_semantic_tuple(rollback: RollbackRecord) -> tuple[str, str, str | None, str, str]:
        return (
            rollback.stream_id,
            rollback.discarded_hypothesis,
            rollback.replacement_hypothesis,
            rollback.trigger_event,
            rollback.rollback_time.isoformat(),
        )

    def find_semantic_rollback(self, rollback: RollbackRecord) -> RollbackRecord | None:
        target = self._rollback_semantic_tuple(rollback)
        with self._lock:
            rows = self.conn.execute(
                "SELECT payload FROM rollbacks WHERE stream_id = ? ORDER BY rollback_time, rollback_id",
                (rollback.stream_id,),
            ).fetchall()
        for row in rows:
            existing = RollbackRecord.from_dict(json.loads(row["payload"]))
            if self._rollback_semantic_tuple(existing) == target:
                return existing
        return None

    def _insert_rollback_no_commit(self, rollback: RollbackRecord) -> RollbackRecord:
        """Insert rollback or return an existing semantic duplicate.

        v4.4.1: rollback persistence is semantically idempotent. The same
        discarded/replacement/trigger/time rollback may be referenced by
        multiple checkpoint views, but the audit trail stores only one rollback
        record. A same-ID collision with different semantics remains an error.
        """
        semantic_existing = self.find_semantic_rollback(rollback)
        if semantic_existing is not None:
            return semantic_existing
        payload = json.dumps(rollback.to_dict(), ensure_ascii=False)
        try:
            self.conn.execute(
                """
                INSERT INTO rollbacks(rollback_id, stream_id, discarded_hypothesis, replacement_hypothesis, trigger_event, rollback_time, payload)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    rollback.rollback_id,
                    rollback.stream_id,
                    rollback.discarded_hypothesis,
                    rollback.replacement_hypothesis,
                    rollback.trigger_event,
                    rollback.rollback_time.isoformat(),
                    payload,
                ),
            )
        except sqlite3.IntegrityError as exc:
            row = self.conn.execute("SELECT payload FROM rollbacks WHERE rollback_id = ?", (rollback.rollback_id,)).fetchone()
            if row and row["payload"] == payload:
                return RollbackRecord.from_dict(json.loads(row["payload"]))
            raise ValueError(f"rollback_id already exists; refusing to overwrite history: {rollback.rollback_id}") from exc
        self._audit("save_rollback", rollback.rollback_id, rollback.to_dict(), stream_id=rollback.stream_id)
        return rollback

    def save_rollback(self, rollback: RollbackRecord) -> None:
        """Append a rollback record without overwriting history.

        v2.8.0: rollbacks are an audit trail. A colliding rollback_id must not
        replace an older rollback. Re-saving the exact same rollback is treated
        as idempotent so API runs that reload historical rollbacks can persist
        only the new records without failing on already-saved records.
        """
        with self._lock:
            self._insert_rollback_no_commit(rollback)
            self.conn.commit()

    def _insert_action_no_commit(self, action: ActionItem) -> ActionItem:
        payload = json.dumps(action.to_dict(), ensure_ascii=False)
        try:
            self.conn.execute(
                """
                INSERT INTO action_items(
                    action_id, stream_id, state_id, action_type, status, priority,
                    version, created_at, updated_at, payload
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    action.action_id,
                    action.stream_id,
                    action.state_id,
                    action.action_type,
                    action.status,
                    action.priority,
                    int(action.version),
                    action.created_at.isoformat() if action.created_at else "",
                    action.updated_at.isoformat() if action.updated_at else "",
                    payload,
                ),
            )
        except sqlite3.IntegrityError as exc:
            row = self.conn.execute(
                "SELECT payload FROM action_items WHERE action_id = ?",
                (action.action_id,),
            ).fetchone()
            if row and row["payload"] == payload:
                return ActionItem.from_dict(json.loads(row["payload"]))
            raise ValueError(f"action_id already exists; refusing to overwrite action history: {action.action_id}") from exc
        self._audit("save_action", action.action_id, action.to_dict(), stream_id=action.stream_id)
        return action

    def save_action(self, action: ActionItem) -> ActionItem:
        with self._lock:
            stored = self._insert_action_no_commit(action)
            self.conn.commit()
            return stored

    def _update_action_no_commit(self, action: ActionItem, *, expected_version: int) -> ActionItem:
        payload = json.dumps(action.to_dict(), ensure_ascii=False)
        updated = self.conn.execute(
            """
            UPDATE action_items
            SET status = ?, priority = ?, version = ?, updated_at = ?, payload = ?
            WHERE action_id = ? AND stream_id = ? AND version = ?
            """,
            (
                action.status,
                action.priority,
                int(action.version),
                action.updated_at.isoformat() if action.updated_at else "",
                payload,
                action.action_id,
                action.stream_id,
                int(expected_version),
            ),
        )
        if updated.rowcount != 1:
            raise ValueError("action version conflict during update")
        self._audit("update_action", action.action_id, action.to_dict(), stream_id=action.stream_id)
        return action

    def _insert_action_outcome_no_commit(self, outcome: ActionOutcome) -> ActionOutcome:
        payload = json.dumps(outcome.to_dict(), ensure_ascii=False)
        try:
            self.conn.execute(
                """
                INSERT INTO action_outcomes(
                    outcome_id, action_id, stream_id, source_state_id, verdict,
                    observed_at, recorded_at, resulting_state_id, payload
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    outcome.outcome_id,
                    outcome.action_id,
                    outcome.stream_id,
                    outcome.source_state_id,
                    outcome.verdict,
                    outcome.observed_at.isoformat() if outcome.observed_at else "",
                    outcome.recorded_at.isoformat() if outcome.recorded_at else "",
                    outcome.resulting_state_id,
                    payload,
                ),
            )
        except sqlite3.IntegrityError as exc:
            row = self.conn.execute(
                "SELECT payload FROM action_outcomes WHERE outcome_id = ?",
                (outcome.outcome_id,),
            ).fetchone()
            if row and row["payload"] == payload:
                return ActionOutcome.from_dict(json.loads(row["payload"]))
            raise ValueError(
                f"outcome_id already exists; refusing to overwrite outcome history: {outcome.outcome_id}"
            ) from exc
        self._audit("save_action_outcome", outcome.outcome_id, outcome.to_dict(), stream_id=outcome.stream_id)
        return outcome

    def save_action_outcome(self, outcome: ActionOutcome) -> ActionOutcome:
        with self._lock:
            stored = self._insert_action_outcome_no_commit(outcome)
            self.conn.commit()
            return stored

    def list_action_outcomes(
        self,
        *,
        stream_id: str | None = None,
        action_id: str | None = None,
        resulting_state_id: str | None = None,
    ) -> list[ActionOutcome]:
        query = "SELECT payload FROM action_outcomes"
        clauses: list[str] = []
        params: list[Any] = []
        if stream_id is not None:
            clauses.append("stream_id = ?")
            params.append(normalize_stream_id(stream_id))
        if action_id is not None:
            clauses.append("action_id = ?")
            params.append(action_id)
        if resulting_state_id is not None:
            clauses.append("resulting_state_id = ?")
            params.append(resulting_state_id)
        if clauses:
            query += " WHERE " + " AND ".join(clauses)
        query += " ORDER BY observed_at, recorded_at, outcome_id"
        with self._lock:
            rows = self.conn.execute(query, params).fetchall()
        return [ActionOutcome.from_dict(json.loads(row["payload"])) for row in rows]

    def get_action_outcome(self, outcome_id: str, stream_id: str = DEFAULT_STREAM_ID) -> ActionOutcome | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT payload FROM action_outcomes WHERE outcome_id = ? AND stream_id = ?",
                (outcome_id, normalize_stream_id(stream_id)),
            ).fetchone()
        return ActionOutcome.from_dict(json.loads(row["payload"])) if row else None

    def _insert_observation_plan_no_commit(self, plan: ObservationPlan) -> ObservationPlan:
        payload = json.dumps(plan.to_dict(), ensure_ascii=False)
        try:
            self.conn.execute(
                """
                INSERT INTO observation_plans(
                    plan_id, action_id, stream_id, source_state_id, status,
                    due_at, overdue_at, updated_at, payload
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    plan.plan_id, plan.action_id, plan.stream_id, plan.source_state_id, plan.status,
                    plan.due_at.isoformat(), plan.overdue_at.isoformat(),
                    plan.updated_at.isoformat() if plan.updated_at else "", payload,
                ),
            )
        except sqlite3.IntegrityError as exc:
            row = self.conn.execute(
                "SELECT payload FROM observation_plans WHERE plan_id = ?",
                (plan.plan_id,),
            ).fetchone()
            if row and row["payload"] == payload:
                return ObservationPlan.from_dict(json.loads(row["payload"]))
            raise ValueError(f"plan_id already exists; refusing to overwrite observation history: {plan.plan_id}") from exc
        self._audit("save_observation_plan", plan.plan_id, plan.to_dict(), stream_id=plan.stream_id)
        return plan

    def save_observation_plan(self, plan: ObservationPlan) -> ObservationPlan:
        with self._lock:
            stored = self._insert_observation_plan_no_commit(plan)
            self.conn.commit()
            return stored

    def _update_observation_plan_no_commit(self, plan: ObservationPlan) -> ObservationPlan:
        payload = json.dumps(plan.to_dict(), ensure_ascii=False)
        updated = self.conn.execute(
            """
            UPDATE observation_plans
            SET status = ?, due_at = ?, overdue_at = ?, updated_at = ?, payload = ?
            WHERE plan_id = ? AND stream_id = ?
            """,
            (
                plan.status, plan.due_at.isoformat(), plan.overdue_at.isoformat(),
                plan.updated_at.isoformat() if plan.updated_at else "", payload,
                plan.plan_id, plan.stream_id,
            ),
        )
        if updated.rowcount != 1:
            raise ValueError(f"observation plan not found: {plan.plan_id}")
        self._audit("update_observation_plan", plan.plan_id, plan.to_dict(), stream_id=plan.stream_id)
        return plan

    def list_observation_plans(
        self,
        *,
        stream_id: str | None = None,
        action_id: str | None = None,
        status: str | None = None,
    ) -> list[ObservationPlan]:
        query = "SELECT payload FROM observation_plans"
        clauses: list[str] = []
        params: list[Any] = []
        if stream_id is not None:
            clauses.append("stream_id = ?")
            params.append(normalize_stream_id(stream_id))
        if action_id is not None:
            clauses.append("action_id = ?")
            params.append(action_id)
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        if clauses:
            query += " WHERE " + " AND ".join(clauses)
        query += " ORDER BY due_at, overdue_at, plan_id"
        with self._lock:
            rows = self.conn.execute(query, params).fetchall()
        return [ObservationPlan.from_dict(json.loads(row["payload"])) for row in rows]

    def get_observation_plan(self, plan_id: str, stream_id: str = DEFAULT_STREAM_ID) -> ObservationPlan | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT payload FROM observation_plans WHERE plan_id = ? AND stream_id = ?",
                (plan_id, normalize_stream_id(stream_id)),
            ).fetchone()
        return ObservationPlan.from_dict(json.loads(row["payload"])) if row else None

    def list_observation_stream_ids(self, *, open_only: bool = True) -> list[str]:
        """Return streams that currently contain observation plans.

        The runtime scheduler uses this lightweight query instead of loading
        every event or state. Final plans are ignored by default.
        """
        query = "SELECT DISTINCT stream_id FROM observation_plans"
        params: list[Any] = []
        if open_only:
            query += " WHERE status NOT IN (?, ?)"
            params.extend(["resolved", "cancelled"])
        query += " ORDER BY stream_id"
        with self._lock:
            rows = self.conn.execute(query, params).fetchall()
        return [normalize_stream_id(row["stream_id"]) for row in rows]

    def _resolve_observation_plans_for_action_no_commit(
        self,
        action_id: str,
        *,
        stream_id: str,
        outcome_id: str | None,
        resolved_at: datetime,
        status: str = "resolved",
        note: str = "",
    ) -> list[ObservationPlan]:
        plans = self.list_observation_plans(stream_id=stream_id, action_id=action_id)
        changed: list[ObservationPlan] = []
        for plan in plans:
            if plan.status in {"resolved", "cancelled"}:
                continue
            plan.status = status
            plan.outcome_id = outcome_id
            plan.resolved_at = resolved_at
            plan.updated_at = resolved_at
            plan.note = note
            self._update_observation_plan_no_commit(plan)
            changed.append(plan)
        return changed

    def list_actions(
        self,
        stream_id: str | None = None,
        status: str | None = None,
        state_id: str | None = None,
    ) -> list[ActionItem]:
        query = "SELECT payload FROM action_items"
        clauses: list[str] = []
        params: list[Any] = []
        if stream_id is not None:
            clauses.append("stream_id = ?")
            params.append(normalize_stream_id(stream_id))
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        if state_id is not None:
            clauses.append("state_id = ?")
            params.append(state_id)
        if clauses:
            query += " WHERE " + " AND ".join(clauses)
        query += (
            " ORDER BY CASE priority "
            "WHEN 'critical' THEN 4 WHEN 'high' THEN 3 WHEN 'medium' THEN 2 ELSE 1 END DESC, "
            "updated_at DESC, action_id"
        )
        with self._lock:
            rows = self.conn.execute(query, params).fetchall()
        return [ActionItem.from_dict(json.loads(row["payload"])) for row in rows]

    def get_action(self, action_id: str, stream_id: str = DEFAULT_STREAM_ID) -> ActionItem | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT payload FROM action_items WHERE action_id = ? AND stream_id = ?",
                (action_id, normalize_stream_id(stream_id)),
            ).fetchone()
        return ActionItem.from_dict(json.loads(row["payload"])) if row else None

    def transition_action(
        self,
        action_id: str,
        *,
        stream_id: str,
        new_status: str,
        expected_version: int,
        actor: str,
        note: str | None = None,
    ) -> ActionItem:
        transitions = {
            "proposed": {"acknowledged", "dismissed"},
            "acknowledged": {"in_progress", "dismissed"},
            "in_progress": {"completed", "blocked", "dismissed"},
            "blocked": {"in_progress", "dismissed"},
            "completed": set(),
            "dismissed": set(),
            "superseded": set(),
        }
        stream_id = normalize_stream_id(stream_id)
        actor = str(actor or "unknown").strip()
        if not actor:
            raise ValueError("actor must not be empty")
        if new_status not in transitions:
            raise ValueError(f"unknown action status: {new_status}")
        with self._lock:
            try:
                self.conn.execute("BEGIN")
                row = self.conn.execute(
                    "SELECT payload FROM action_items WHERE action_id = ? AND stream_id = ?",
                    (action_id, stream_id),
                ).fetchone()
                if not row:
                    raise ValueError(f"action not found in stream {stream_id!r}: {action_id}")
                action = ActionItem.from_dict(json.loads(row["payload"]))
                if action.version != int(expected_version):
                    raise ValueError(
                        f"action version conflict: expected {expected_version}, current {action.version}"
                    )
                if new_status not in transitions[action.status]:
                    raise ValueError(f"invalid action transition: {action.status} -> {new_status}")
                changed_at = datetime.now(timezone.utc)
                action.transition_history.append({
                    "from": action.status,
                    "to": new_status,
                    "actor": actor,
                    "note": note or "",
                    "changed_at": changed_at.isoformat(),
                })
                action.status = new_status
                action.updated_at = changed_at
                action.version += 1
                payload = json.dumps(action.to_dict(), ensure_ascii=False)
                updated = self.conn.execute(
                    """
                    UPDATE action_items
                    SET status = ?, version = ?, updated_at = ?, payload = ?
                    WHERE action_id = ? AND stream_id = ? AND version = ?
                    """,
                    (
                        action.status,
                        action.version,
                        changed_at.isoformat(),
                        payload,
                        action.action_id,
                        stream_id,
                        int(expected_version),
                    ),
                )
                if updated.rowcount != 1:
                    raise ValueError("action version conflict during update")
                if new_status == "in_progress" and action.observation_window_seconds:
                    from .observation_controller import ObservationController
                    plan = ObservationController.build_plan(action, start_at=changed_at)
                    if plan is not None:
                        self._insert_observation_plan_no_commit(plan)
                elif new_status in {"completed", "dismissed"}:
                    self._resolve_observation_plans_for_action_no_commit(
                        action.action_id,
                        stream_id=stream_id,
                        outcome_id=None,
                        resolved_at=changed_at,
                        status="cancelled",
                        note=f"Action manually transitioned to {new_status} without a recorded outcome.",
                    )
                self._audit("transition_action", action.action_id, action.to_dict(), stream_id=stream_id)
                self.conn.commit()
                return action
            except Exception:
                self.conn.rollback()
                raise

    def _supersede_actions_for_states_no_commit(
        self,
        state_ids: list[str],
        *,
        stream_id: str,
        reason: str,
    ) -> list[ActionItem]:
        if not state_ids:
            return []
        stream_id = normalize_stream_id(stream_id)
        placeholders = ",".join("?" for _ in state_ids)
        rows = self.conn.execute(
            f"SELECT payload FROM action_items WHERE stream_id = ? AND state_id IN ({placeholders})",
            [stream_id, *state_ids],
        ).fetchall()
        changed: list[ActionItem] = []
        now = datetime.now(timezone.utc)
        for row in rows:
            action = ActionItem.from_dict(json.loads(row["payload"]))
            if action.status in {"completed", "dismissed", "superseded"}:
                continue
            previous = action.status
            action.status = "superseded"
            action.version += 1
            action.updated_at = now
            action.transition_history.append({
                "from": previous,
                "to": "superseded",
                "actor": "system:rebuild",
                "note": reason,
                "changed_at": now.isoformat(),
            })
            payload = json.dumps(action.to_dict(), ensure_ascii=False)
            self.conn.execute(
                """
                UPDATE action_items
                SET status = ?, version = ?, updated_at = ?, payload = ?
                WHERE action_id = ? AND stream_id = ?
                """,
                (action.status, action.version, now.isoformat(), payload, action.action_id, stream_id),
            )
            self._audit("supersede_action", action.action_id, action.to_dict(), stream_id=stream_id)
            self._resolve_observation_plans_for_action_no_commit(
                action.action_id,
                stream_id=stream_id,
                outcome_id=None,
                resolved_at=now,
                status="cancelled",
                note=reason,
            )
            changed.append(action)
        return changed

    def save_engine_run_atomic(
        self,
        state: TemporalState,
        hypotheses: list[Hypothesis],
        rollbacks: list[RollbackRecord],
        actions: list[ActionItem] | None = None,
    ) -> TemporalState:
        """Persist a complete engine run as one SQLite transaction.

        The runtime preserves checkpoint atomicity: State, current hypotheses,
        hypothesis snapshots and rollback records are committed together or not
        at all. If rollback persistence fails, no partial state or hypothesis
        versions remain visible.
        """
        with self._lock:
            try:
                self.conn.execute("BEGIN")
                self._save_engine_run_no_commit(state, hypotheses, rollbacks, actions or [])
                self.conn.commit()
                return state
            except Exception:
                self.conn.rollback()
                raise

    def _save_engine_run_no_commit(
        self,
        state: TemporalState,
        hypotheses: list[Hypothesis],
        rollbacks: list[RollbackRecord],
        actions: list[ActionItem] | None = None,
    ) -> None:
        self._insert_state_no_commit(state)
        for hypothesis in hypotheses:
            self._upsert_hypothesis_no_commit(hypothesis)
            self._insert_hypothesis_version_no_commit(HypothesisVersion.from_hypothesis(hypothesis, state))
        for rollback in rollbacks:
            self._insert_rollback_no_commit(rollback)
        for action in actions or []:
            self._insert_action_no_commit(action)

    @contextmanager
    def atomic(self):
        """Expose one repository transaction for correction + rebuild planning."""
        with self._lock:
            try:
                self.conn.execute("BEGIN")
                yield self
                self.conn.commit()
            except Exception:
                self.conn.rollback()
                raise

    def get_state(self, state_id: str, stream_id: str | None = None) -> TemporalState | None:
        with self._lock:
            if stream_id is None:
                row = self.conn.execute("SELECT payload FROM states WHERE state_id = ?", (state_id,)).fetchone()
            else:
                row = self.conn.execute(
                    "SELECT payload FROM states WHERE state_id = ? AND stream_id = ?",
                    (state_id, normalize_stream_id(stream_id)),
                ).fetchone()
        return TemporalState.from_dict(json.loads(row["payload"])) if row else None

    def get_state_by_analysis_fingerprint(self, fingerprint: str | None, stream_id: str | None = None) -> TemporalState | None:
        if not fingerprint:
            return None
        with self._lock:
            if stream_id is None:
                row = self.conn.execute(
                    "SELECT payload FROM states WHERE analysis_fingerprint = ? ORDER BY analysis_time, run_id, sequence_number, state_id LIMIT 1",
                    (fingerprint,),
                ).fetchone()
            else:
                row = self.conn.execute(
                    "SELECT payload FROM states WHERE analysis_fingerprint = ? AND stream_id = ? ORDER BY analysis_time, run_id, sequence_number, state_id LIMIT 1",
                    (fingerprint, normalize_stream_id(stream_id)),
                ).fetchone()
        return TemporalState.from_dict(json.loads(row["payload"])) if row else None

    def list_states(self, stream_id: str | None = None) -> list[TemporalState]:
        with self._lock:
            if stream_id is None:
                rows = self.conn.execute("SELECT payload FROM states ORDER BY stream_id, analysis_time, run_id, sequence_number, state_id").fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT payload FROM states WHERE stream_id = ? ORDER BY analysis_time, run_id, sequence_number, state_id",
                    (normalize_stream_id(stream_id),),
                ).fetchall()
        return [TemporalState.from_dict(json.loads(row["payload"])) for row in rows]

    def list_latest_states_per_analysis_time(self, include_superseded: bool = False, stream_id: str | None = None) -> list[TemporalState]:
        states = self.list_states(stream_id=stream_id)
        if not include_superseded:
            states = [state for state in states if not state.superseded]
        latest: dict[str, TemporalState] = {}
        for state in states:
            key = state.analysis_time.isoformat()
            current = latest.get(key)
            if current is None or (
                int(getattr(state, "sequence_number", 0) or 0), state.run_id, state.state_id
            ) >= (
                int(getattr(current, "sequence_number", 0) or 0), current.run_id, current.state_id
            ):
                latest[key] = state
        return [latest[key] for key in sorted(latest)]

    def latest_state(
        self,
        analysis_time: str | None = None,
        include_superseded: bool = False,
        stream_id: str | None = None,
    ) -> TemporalState | None:
        """Return the latest valid state.

        v2.7.0 hardening:
        - superseded states are ignored by default so incremental updates never
          continue from a stale branch after rebuild/correction.
        - analysis_time filtering compares parsed datetimes, not ISO strings, so
          offsets like +00:00 and +02:00 are handled correctly.
        """
        states = self.list_states(stream_id=stream_id)
        if not include_superseded:
            states = [state for state in states if not state.superseded]
        if analysis_time is not None:
            cutoff = parse_dt(analysis_time, "analysis_time")
            states = [state for state in states if state.analysis_time <= cutoff]
        if not states:
            return None
        return max(states, key=lambda s: (s.analysis_time, int(getattr(s, "sequence_number", 0) or 0), s.state_id))

    def list_hypotheses(self, stream_id: str | None = None) -> list[Hypothesis]:
        with self._lock:
            if stream_id is None:
                rows = self.conn.execute("SELECT payload FROM hypotheses ORDER BY stream_id, hypothesis_id").fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT payload FROM hypotheses WHERE stream_id = ? ORDER BY hypothesis_id",
                    (normalize_stream_id(stream_id),),
                ).fetchall()
        return [Hypothesis(**json.loads(row["payload"])) for row in rows]

    def list_rollbacks(self, stream_id: str | None = None) -> list[RollbackRecord]:
        with self._lock:
            if stream_id is None:
                rows = self.conn.execute("SELECT payload FROM rollbacks ORDER BY stream_id, rollback_time, rollback_id").fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT payload FROM rollbacks WHERE stream_id = ? ORDER BY rollback_time, rollback_id",
                    (normalize_stream_id(stream_id),),
                ).fetchall()
        return [RollbackRecord.from_dict(json.loads(row["payload"])) for row in rows]


    def table_counts(self, stream_id: str | None = None) -> dict[str, int]:
        """Return lightweight table counts for governance/export reports."""
        tables = ["workspaces", "incidents", "incident_domain_bindings", "incident_streams", "events", "states", "hypotheses", "hypothesis_versions", "scenarios", "rollbacks", "action_items", "action_outcomes", "observation_plans", "audit_log"]
        counts: dict[str, int] = {}
        with self._lock:
            for table in tables:
                try:
                    if stream_id is None or table not in {
                        "events", "states", "hypotheses", "hypothesis_versions", "scenarios", "rollbacks", "action_items", "action_outcomes", "observation_plans", "audit_log"
                    }:
                        row = self.conn.execute(f"SELECT COUNT(*) AS n FROM {table}").fetchone()
                    else:
                        row = self.conn.execute(
                            f"SELECT COUNT(*) AS n FROM {table} WHERE stream_id = ?",
                            (normalize_stream_id(stream_id),),
                        ).fetchone()
                    counts[table] = int(row["n"])
                except sqlite3.OperationalError:
                    counts[table] = 0
        return counts

    def count_before(self, cutoff, stream_id: str | None = None) -> dict[str, int]:
        """Count records older than a cutoff for retention previews.

        The MVP stores ISO strings for temporal objects and SQLite timestamps
        for audit rows. Counts are advisory and intended for governance planning.
        """
        cutoff_dt = parse_dt(cutoff, "cutoff")
        iso = cutoff_dt.isoformat()
        sqlite_ts = cutoff_dt.astimezone().strftime("%Y-%m-%d %H:%M:%S")
        with self._lock:
            def count(table: str, time_column: str, param: str) -> int:
                if stream_id is None:
                    query = f"SELECT COUNT(*) AS n FROM {table} WHERE {time_column} < ?"
                    params = (param,)
                else:
                    query = f"SELECT COUNT(*) AS n FROM {table} WHERE {time_column} < ? AND stream_id = ?"
                    params = (param, normalize_stream_id(stream_id))
                return int(self.conn.execute(query, params).fetchone()["n"])
            return {
                "events": count("events", "capture_time", iso),
                "states": count("states", "analysis_time", iso),
                "hypothesis_versions": count("hypothesis_versions", "valid_from", iso),
                "rollbacks": count("rollbacks", "rollback_time", iso),
                "action_outcomes": count("action_outcomes", "observed_at", iso),
                "observation_plans": count("observation_plans", "due_at", iso),
                "audit_log": count("audit_log", "timestamp", sqlite_ts),
            }

    def delete_event(
        self,
        event_id: str,
        reason: str = "privacy_deletion_request",
        stream_id: str = DEFAULT_STREAM_ID,
    ) -> bool:
        """Delete an event payload from the ledger and audit the tombstone.

        This helper is intentionally narrow: derived states/rollbacks are not
        rewritten automatically. A production implementation should combine this
        with rebuild, retention policy and legal approval workflows.
        """
        stream_id = normalize_stream_id(stream_id)
        with self._lock:
            row = self.conn.execute(
                "SELECT event_id FROM events WHERE event_id = ? AND stream_id = ?",
                (event_id, stream_id),
            ).fetchone()
            if not row:
                return False
            self.conn.execute("DELETE FROM events WHERE event_id = ? AND stream_id = ?", (event_id, stream_id))
            self._audit(
                "delete_event_payload",
                event_id,
                {"event_id": event_id, "reason": reason, "deleted": True},
                stream_id=stream_id,
            )
            self.conn.commit()
            return True

    def purge_audit_entries_before(self, cutoff) -> int:
        cutoff_dt = parse_dt(cutoff, "cutoff")
        sqlite_ts = cutoff_dt.astimezone().strftime("%Y-%m-%d %H:%M:%S")
        with self._lock:
            cur = self.conn.execute("DELETE FROM audit_log WHERE timestamp < ?", (sqlite_ts,))
            deleted = int(cur.rowcount or 0)
            self._audit("purge_audit_log", None, {"before": cutoff_dt.isoformat(), "deleted_entries": deleted})
            self.conn.commit()
            return deleted

    def audit_entries(self, limit: int = 100, stream_id: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            if stream_id is None:
                rows = self.conn.execute(
                    "SELECT id, stream_id, action, object_id, timestamp, payload FROM audit_log ORDER BY id DESC LIMIT ?",
                    (int(limit),),
                ).fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT id, stream_id, action, object_id, timestamp, payload FROM audit_log WHERE stream_id = ? ORDER BY id DESC LIMIT ?",
                    (normalize_stream_id(stream_id), int(limit)),
                ).fetchall()
        return [
            {
                "id": row["id"],
                "stream_id": row["stream_id"],
                "action": row["action"],
                "object_id": row["object_id"],
                "timestamp": row["timestamp"],
                "payload": json.loads(row["payload"]) if row["payload"] else None,
            }
            for row in rows
        ]

    def _audit(
        self,
        action: str,
        object_id: str | None,
        payload: dict[str, Any],
        stream_id: str = DEFAULT_STREAM_ID,
    ) -> None:
        # v2.7.0: redact before persistence by default so audit logs do not keep
        # common PII/secrets in clear text. Set TA_REDACT_BEFORE_AUDIT=0 only for
        # controlled debugging with non-sensitive data.
        if os.environ.get("TA_REDACT_BEFORE_AUDIT", "1") != "0":
            payload = PIIRedactor().redact_payload(payload)
        self.conn.execute(
            "INSERT INTO audit_log(stream_id, action, object_id, payload) VALUES (?, ?, ?, ?)",
            (normalize_stream_id(stream_id), action, object_id, json.dumps(payload, ensure_ascii=False)),
        )

    def close(self) -> None:
        with getattr(self, "_lock", threading.RLock()):
            if getattr(self, "conn", None) is not None:
                self.conn.close()
                self.conn = None

    def __enter__(self) -> "SQLiteRepository":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass
