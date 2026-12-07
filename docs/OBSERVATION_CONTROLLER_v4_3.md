# Observation Controller v4.3

## Purpose

An action is not complete merely because its status changed to `in_progress`. Temporal Awareness must remember when an effect should become observable and react when no result arrives.

## Lifecycle

```text
action enters in_progress
→ scheduled
→ due
→ overdue
→ resolved or cancelled
```

- `scheduled`: observation window is still open.
- `due`: the configured window ended; an outcome should be collected.
- `overdue`: the grace period also ended without an outcome.
- `resolved`: a factual `ActionOutcome` was recorded.
- `cancelled`: the action disappeared, was superseded, dismissed or manually completed without an outcome record.

The grace period is deterministic: 25% of the observation window, bounded between 300 and 3600 seconds.

## Persistence and identity

A plan stores the exact action ID, action version, source state, intended effect, success/failure observations, start time, due time and overdue time. Its deterministic ID includes stream, action, action version and start time.

Entering `in_progress` creates the plan in the same transaction as the action transition. Recording an outcome resolves every open plan for that action in the same work-loop transaction. `partial` and `inconclusive` outcomes create a new plan for the new action version.

## Automatic scheduler

The FastAPI lifespan starts `ObservationScheduler` by default. Every cycle:

1. queries only streams with open plans;
2. advances each plan at the current timezone-aware instant;
3. creates at most one `collect_action_outcome` follow-up per overdue plan;
4. stores cycle diagnostics without stopping permanently after an error.

Configuration:

- `TA_OBSERVATION_POLL_SECONDS=30` — default interval;
- `TA_OBSERVATION_POLL_SECONDS=0` — disable automatic cycles;
- `TA_OBSERVATION_CREATE_FOLLOWUPS=0` — status-only mode.

Status is available at `GET /observation-controller/status`. A controlled one-off tick is available through API and CLI.

## Exactly-once follow-up behavior

The observation plan stores `followup_action_id`. The scheduler creates a deterministic follow-up only when this field is empty, then persists both records in one transaction. Repeated ticks leave the existing follow-up unchanged.

## Safety boundary

The controller is a temporal coordinator, not an executor. It never invokes shell commands, infrastructure APIs or remediation tools. Its active behavior is limited to state progression and auditable work creation.
