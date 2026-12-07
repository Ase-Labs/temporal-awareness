# Temporal Work Loop v4.2

## Purpose

Version 4.2 turns the persistent action lane into a first closed temporal feedback loop. An action is no longer only a recommendation with a status. It states what effect is intended, which observations indicate success or failure, and which factual outcome event was later captured.

The runtime remains evidence-led. It does not invent that an external step happened and it does not execute remediation commands. A human, service or future connector records the observed result as a normal temporal event.

## Runtime chain

```text
TemporalState S0
  └─ Action A1
       ├─ intended_effect
       ├─ success_observations
       ├─ failure_observations
       └─ observation_window_seconds

Outcome Event E1
  └─ relation: outcome_of_action → A1

Atomic feedback commit
  ├─ persist E1
  ├─ evaluate A1 against E1
  ├─ append immutable ActionOutcome O1
  ├─ transition A1 with optimistic locking
  ├─ continue exact parent state S0 → S1
  ├─ revise hypothesis snapshot
  ├─ persist rollbacks when contradictions require them
  └─ derive next actions from S1
```

`S1.triggering_action_ids` contains `A1`. `S1.action_outcome_ids` contains `O1`. `O1.resulting_state_id` points back to `S1`.

## Action effect contract

Every `ActionItem` can carry:

- `intended_effect`: the operational change or knowledge gain sought by the action;
- `success_observations`: canonical observations that support a successful result;
- `failure_observations`: canonical observations that support a failed result;
- `observation_window_seconds`: expected observation period, currently recorded but not scheduled;
- `outcome_ids`: immutable result records linked to the action;
- `last_outcome_verdict` and `last_outcome_at`.

The deterministic action engine supplies contracts for the built-in action families. For unknown hypotheses, it derives verification observations from the hypothesis snapshot where possible instead of requiring a new hard-coded root-cause family.

## Outcome evaluation

Automatic verdicts are explainable and ordered:

1. Matching success and failure observations together produce `partial`.
2. Matching a failure observation produces `failed`.
3. Matching a success observation produces `succeeded`.
4. A factual recovered/stable post-status produces `succeeded`.
5. Continued degradation can fail non-diagnostic actions.
6. A strong canonical observation can complete a diagnostic action because its intended result was knowledge acquisition.
7. Otherwise the result is `inconclusive`.

Lifecycle mapping:

| Outcome verdict | Action status |
| --- | --- |
| `succeeded` | `completed` |
| `failed` | `blocked` |
| `partial` | `in_progress` |
| `inconclusive` | `in_progress` |

An actor may provide `declared_verdict` for results that cannot be inferred from canonical observations. Such outcomes are explicitly stored with `evaluation_mode = actor_declared`.

## Atomicity and concurrency

`TemporalWorkLoop.record_outcome` runs inside one repository transaction. It validates the action and `expected_version` before inserting the event. A version conflict, invalid final status or persistence failure rolls back the entire feedback iteration.

This prevents states such as:

- outcome event exists but action still has its old version;
- action is completed but no resulting temporal state exists;
- hypothesis revision exists without its triggering outcome record.

## Temporal behavior

The default analysis time is the later of:

- the outcome event's `capture_time`; and
- the latest persisted state analysis time.

An explicitly supplied analysis time must not precede the event capture time. If it precedes the newest runtime state, the incremental route rejects it and requires controlled rebuild. This avoids attaching late knowledge to an incorrect parent state.

## Persistence

The new SQLite table `action_outcomes` stores immutable JSON payloads and indexed links by action, stream and observation time. Actions, outcomes and temporal states survive process restart.

The timeline and governance export include outcomes. Event deletion impact analysis reports outcome records whose `outcome_event_ids` reference the affected event.

## API

### Record an outcome

`POST /actions/{action_id}/outcome`

```json
{
  "stream_id": "incident-2026-001",
  "expected_version": 1,
  "actor": "operator-a",
  "note": "Network path was changed by the operations team.",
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

Response fields:

- updated `action`;
- immutable `outcome`;
- resulting `state`;
- exact resulting `hypotheses` and `rollbacks`;
- `proposed_actions` derived from the new state.

### Query outcomes

`GET /action-outcomes?stream_id=...&action_id=...&resulting_state_id=...`

## Dashboard

The Action Lane shows the intended effect and observation contract. Open actions expose **Ergebnis aufnehmen**. The recorder accepts a factual event and optional declared verdict. The Outcome Lane displays verdict, action link, event IDs, matched observations and resulting state.

## Deliberate limits

- No automatic external execution.
- No scheduler yet for observation windows or overdue outcomes.
- One factual event per API outcome request; the internal evaluator supports iterables for future multi-event aggregation.
- The built-in normalization vocabulary is still domain-oriented and will move toward declarative domain packs.
- Rebuild preserves immutable historical outcomes. If their resulting states become superseded, the audit record remains and the controlled rebuild produces the revised state chain.
