# Timeline UI v3.7

The v3.7 UI is a local, dependency-free browser dashboard for explaining Temporal Awareness runs.

## Lanes

| Lane | Meaning |
|---|---|
| Event-Lane | When events happened (`event_time`) |
| Capture-Lane | When the system was allowed to know them (`capture_time`) |
| State-Lane | Persisted Temporal States after checkpoint analysis |
| Hypothesis-Lane | Current hypothesis records |
| Rollback-Lane | Hypothesis rollback/replacement events |
| Future-Leak-Exclusion | Events excluded from a checkpoint because their `capture_time` is after `analysis_time` |

## Why this matters

The UI shows the strongest product idea directly: a later event can have an old `event_time`, but it must not affect an earlier analysis if its `capture_time` is later.

## Usage

Start the API and open `/dashboard`. Use the built-in rollback demo or ingest events through the API.

## Non-goals

- Not a production dashboard.
- Not multi-user.
- Not a SaaS UI.
- No frontend build system.
