# Action Runtime v4.1

## Purpose

The action layer turns temporal interpretation into a controlled work queue. It proposes what an operator should inspect or coordinate; it does not execute infrastructure changes, send messages or call external systems.

## Grounding

Every `ActionItem` references:

- its `stream_id` and source `state_id`;
- an optional active hypothesis label;
- the event IDs that support the recommendation;
- a deterministic rationale, priority and action type.

Action IDs are stable for the same stream, state and recommendation. A persisted checkpoint stores state, hypothesis snapshots, rollbacks and actions in one SQLite transaction.

## Lifecycle

Allowed operator transitions are:

- `proposed → acknowledged | dismissed`
- `acknowledged → in_progress | dismissed`
- `in_progress → completed | blocked | dismissed`
- `blocked → in_progress | dismissed`

`completed`, `dismissed` and `superseded` are terminal. Each transition requires the current `expected_version`, increments the version and appends actor, note and UTC timestamp to `transition_history`.

## Rebuild behavior

When late or corrected evidence supersedes a temporal state, all non-terminal actions from that state become `superseded` inside the same rebuild transaction. Completed or dismissed actions remain unchanged as historical records. Rebuilt states receive newly grounded action proposals.

## Migration

Opening an existing v4.0 database creates the `action_items` table and indexes without rewriting existing temporal objects. Existing states do not receive retroactive actions; re-running a checkpoint under v4.1 creates a new version-scoped fingerprint and persists its action set.

## Safety boundary

Action proposals remain human-controlled. `stream_id` is still not an authorization boundary. External action execution requires a separate policy, approval, identity and connector layer.
