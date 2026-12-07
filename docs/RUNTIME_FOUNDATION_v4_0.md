# Runtime Foundation v4.0

## Runtime invariants

1. Every temporal object belongs to one normalized `stream_id`.
2. An event is visible only when `capture_time <= analysis_time`.
3. A captured correction supersedes its target from that point forward; it does not rewrite what was knowable earlier.
4. An incremental state resumes only the hypothesis snapshots attached to its exact parent state.
5. A later current-projection row may never be used as historical truth.
6. Rebuild writes are all-or-nothing.
7. Persisted state, hypothesis versions and rollback records form the audit trail; current hypothesis rows are only a projection.

## SQLite migration

Opening a v3.x database automatically adds `stream_id` columns with `default` for legacy data. The old global event primary key is migrated to `(stream_id, event_id)`. Existing v3.x objects therefore remain in the `default` stream.

Back up a production or pilot database before allowing any new application version to migrate it. Migration is forward-only in this package.

## Historical-state hydration

`temporal_awareness.runtime.hypothesis_manager_for_state()` loads hypothesis versions with the selected `state_id` and `stream_id`. Rollbacks are filtered by the state's used events and analysis time. Only the rollback ID counter observes later audit rows, preventing identifier collisions without importing later meaning.

For legacy states without hypothesis versions, the fallback reconstructs only IDs, labels and status groups recorded on that state. It deliberately does not read the latest hypothesis projection.

## Atomic correction/rebuild

The rebuild route performs these operations under one repository transaction:

1. validate and prepare the new event;
2. insert event and audit entry without committing;
3. mark affected states superseded;
4. recompute requested checkpoints from the stream ledger;
5. persist rebuilt states, hypothesis snapshots, rollbacks and audit entries;
6. commit once, or roll back everything on any failure.

## Deployment boundary

The dashboard and root page remain public static surfaces when API-key middleware is enabled. Data routes require `x-api-key`. RBAC can additionally require `x-ta-role`. `stream_id` must not be treated as an authorization boundary.

The default runtime database is `data/temporal_awareness.db`. Set `TA_DB_PATH=:memory:` only for disposable execution or tests.
