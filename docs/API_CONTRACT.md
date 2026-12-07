# Ase Labs Temporal Awareness v4.4.1 — API Contract

Version: `4.4.1`

## Workspace and incident endpoints

- `POST /workspaces`, `GET /workspaces`, `GET/PATCH /workspaces/{workspace_id}` manage persistent operational workspaces.
- `POST /workspaces/{workspace_id}/incidents`, `GET /incidents`, `GET/PATCH /incidents/{incident_id}` manage incidents and ownership/lifecycle metadata.
- `POST /incidents/{incident_id}/streams`, `GET /incident-streams`, `GET/PATCH /incident-streams/{stream_id}` manage independent temporal streams and declared source provenance.
- `GET /streams/{stream_id}/context` resolves the full workspace/incident/stream context.
- `GET /incidents/{incident_id}/runtime` returns cross-stream counts, latest states, open actions, overdue observations and pinned-domain status.
- `GET /incidents/{incident_id}/timeline` returns one lane bundle per stream plus a merged chronological index.
- `GET /incidents/{incident_id}/domains` compares immutable incident bindings with currently loaded global packages.
- `GET /governance/incidents/{incident_id}/export` exports the complete incident bundle.

Incident creation stores full validated package payloads, versions and hashes. Runtime inference for a stream reconstructs the registry from this pinned copy. `POST /domains/reload` therefore cannot alter an existing incident's semantics.

## Runtime status and domain knowledge

- `GET /about` returns public Ase Labs product, edition, licence and version metadata.
- `GET /health` reports API version, storage mode, stream isolation, work loop, observation controller, automatic scheduler and loaded package count.
- `GET /domains` returns loaded package metadata, hypothesis labels and action-contract counts.
- `POST /domains/reload` reloads the bundled packages and paths configured through `TA_DOMAIN_PACK_DIRS`. Invalid package sets fail with HTTP 400 and do not become the new registry.
- `GET /observation-controller/status` returns scheduler configuration and the last cycle result.

Domain packages are JSON configuration, not executable plugins. See `docs/DOMAIN_PACKAGES_v4_3.md`.

## Event and state endpoints

- `POST /events` appends one event to its stream ledger.
- `GET /events?stream_id=...` lists one stream.
- `POST /events/correction` appends a correction without overwriting its target.
- `POST /analysis/checkpoint` analyzes all events capturable at the requested time; persistence is opt-in with `persist`.
- `POST /analysis/checkpoint/persist` is the explicit persistent checkpoint alias.
- `POST /state/update` continues the latest non-superseded parent at or before the requested time.
- `POST /state/rebuild` atomically appends late/corrected evidence and rebuilds requested checkpoints.
- `GET /timeline?stream_id=...` returns stream-scoped events, states, hypotheses, rollbacks, actions, outcomes and observation plans.
- `GET /states/{state_id}?stream_id=...`, `GET /hypotheses`, `GET /hypothesis-versions`, `GET /rollbacks` and `GET /audit-log` expose stream-scoped runtime records.

## Action and observation endpoints

- `GET /actions?stream_id=...&status=...&state_id=...` lists operational actions.
- `GET /actions/{action_id}?stream_id=...` reads an action and its transition history.
- `POST /actions/{action_id}/transition` applies a validated transition with optimistic locking.
- `POST /actions/{action_id}/outcome` records a factual outcome event, evaluates the action contract and atomically advances the temporal state.
- `GET /action-outcomes?stream_id=...&action_id=...&resulting_state_id=...` lists immutable outcomes.
- `GET /observation-plans?stream_id=...&action_id=...&status=...` lists persistent effect windows.
- `POST /observation-controller/tick` advances one stream at an explicit or current instant. The automatic scheduler uses the same controller internally.

Entering `in_progress` starts an observation plan in the action-transition transaction. A plan becomes due after `observation_window_seconds` and overdue after its deterministic grace period. If no outcome exists, the controller creates at most one `collect_action_outcome` action.

## Governance endpoints

- `GET /governance/export?stream_id=...`
- `GET /governance/retention/preview?stream_id=...`
- `GET /governance/events/{event_id}/impact?stream_id=...`
- `POST /governance/events/{event_id}/delete?stream_id=...`
- `POST /governance/audit-log/purge`

Exports and impact analysis include actions, outcomes and observation plans.

## Temporal rules

For `analysis_time = T`, an event may be used only when `capture_time <= T`. If a visible correction references `corrects_event_id`, the original is returned under `superseded_events` and omitted from the allowed analysis set. Before the correction is captured, the original remains valid historical knowledge.

Incremental updates load hypothesis versions attached to the exact parent state. The current hypothesis table is never used as historical truth.

Action transitions require `expected_version`. A stale version returns HTTP 409. Invalid lifecycle edges return HTTP 400. Open actions belonging to a state superseded by rebuild become `superseded` in the same transaction; terminal history remains intact and open observation plans are cancelled.

Outcome recording also requires `expected_version`. The outcome event, action transition, immutable `ActionOutcome`, observation-plan resolution, resulting state, hypothesis snapshot, rollback records and follow-up actions commit in one transaction. The event is automatically linked with `outcome_of_action`.

Automatic verdicts are `succeeded`, `failed`, `partial` or `inconclusive`. An optional `declared_verdict` is stored with `evaluation_mode = actor_declared`; it is never represented as an automatic inference. Explicit outcome `analysis_time` must be at least the event capture time and must not precede the latest state. Late results require controlled rebuild.

## Scheduler configuration

- `TA_OBSERVATION_POLL_SECONDS` defaults to `30`; `0` disables background cycles.
- `TA_OBSERVATION_CREATE_FOLLOWUPS` defaults to `1`; `0` retains timer progression without creating follow-up actions.

The scheduler runs once per API process. A multi-worker or clustered deployment must elect one scheduler or move this responsibility to a durable external job service.

## Isolation and security

`stream_id` defaults to `default` for migration compatibility. Existing stream-only databases are registered under `workspace-default` and `incident-default`. Set `TA_STRICT_STREAM_REGISTRY=1` to reject unregistered streams. The hierarchy separates runtime data but is not an authorization mechanism. External deployments must bind streams to authenticated identities.

Optional middleware supports `x-api-key`, `x-ta-role` and `x-ta-tenant-id`. The dashboard, `/about` and `/health` are public product/status surfaces and can send an API key to protected data routes. See `docs/openapi.json` for generated request/response details.

## Outcome request example

```json
{
  "stream_id": "incident-2026-001",
  "expected_version": 3,
  "actor": "operator-a",
  "note": "Observed after network path change.",
  "event": {
    "event_id": "INC-OUT-001",
    "content": "Packet loss is normal and service is stable.",
    "event_time": "2026-06-01T13:20:00+02:00",
    "capture_time": "2026-06-01T13:21:00+02:00",
    "source": {"type": "monitoring", "name": "apm", "reliability": "high"},
    "relations_to_previous_events": [],
    "evidence_strength": 0.95,
    "uncertainty": 0.05,
    "observation_types": ["packet_loss_normal", "network_metrics_normal"],
    "categorical_states": {"system_status_after": "recovered"}
  }
}
```

The response contains `action`, `outcome`, `state`, `hypotheses`, `rollbacks` and `proposed_actions`.
