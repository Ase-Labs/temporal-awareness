# Incident Workspace Runtime v4.4

Copyright © 2026 Ahmet Ase. All rights reserved.

## Purpose

Version 4.4 turns stream isolation into an explicit operational hierarchy:

```text
Workspace
└── Incident with pinned domain package payloads
    ├── primary runtime stream
    ├── network stream
    ├── deployment stream
    └── operator or external-source stream
```

A stream is no longer only a free identifier. It belongs to one incident and one workspace, has an owner, a kind, a lifecycle state and declared source provenance. Existing v4.0-v4.3 databases are migrated under a compatible default workspace and incident.

## Runtime invariants

1. A stream belongs to exactly one incident and workspace.
2. An incident belongs to exactly one workspace.
3. Incident domain bindings are immutable after creation.
4. Each binding stores package ID, version, SHA-256 hash and the complete validated payload.
5. All inference, contradiction handling, action derivation, outcome evaluation and rebuilds use the incident-pinned registry.
6. Reloading global domain packages affects new incidents only; it cannot silently reinterpret an existing incident.
7. Multi-stream incident views aggregate operational status but preserve each stream's independent temporal state.
8. Source provenance is explicit metadata. It does not replace event-level source fields.

## Compatibility mode

For existing databases, v4.4 creates:

- `workspace-default`;
- `incident-default`;
- one `incident_streams` row for every previously existing `stream_id`.

Unknown streams may still be registered under the default incident for backward compatibility. Set `TA_STRICT_STREAM_REGISTRY=1` to require explicit stream creation before event ingestion.

## Domain binding

When an incident is created, selected package payloads are copied into `incident_domain_bindings`. The fingerprint is derived from the ordered package IDs, versions and hashes. The runtime reconstructs a dedicated `DomainRegistry` from this copy for every stream operation.

`GET /incidents/{incident_id}/domains` compares the pinned copy with the currently loaded global packages. A reported drift is informational; the historical incident remains on its pinned payload.

## Incident aggregation

`GET /incidents/{incident_id}/runtime` returns:

- workspace and incident metadata;
- all streams and owners;
- event and state counts per stream;
- open actions and overdue observation plans;
- latest state per stream;
- a cross-stream aggregate;
- the pinned-domain status.

`GET /incidents/{incident_id}/timeline` returns separate lanes per stream plus a merged chronological index. It does not collapse independent stream states into one synthetic state.

## Boundaries

- Workspace ownership is metadata, not a complete authorization system.
- Source provenance is declared, not cryptographically attested.
- Incident aggregation does not infer causality across streams automatically.
- SQLite remains intended for a local or single-writer runtime.
- Domain package signing and publisher trust remain future work.
