# Changelog

## 4.4.1 — Ase Labs productisation

- established Ase Labs as product and publisher brand;
- added central edition metadata, `/about` and `ta about`;
- aligned API, CLI, dashboard, launcher and package metadata;
- corrected Commercial Pilot/Public Demo licensing crossover;
- added legally safe brand-versus-contracting-party wording;
- added Ase Labs product identity, trademark, strategy and release documents;
- added productisation regression tests.

## v4.4.0 — Incident Workspace Runtime

- Added persistent workspaces, incidents and incident streams with ownership, lifecycle, stream kind and source provenance.
- Added automatic migration of existing stream-only databases into a compatible default workspace and incident.
- Added immutable incident domain bindings containing validated package payloads, versions and SHA-256 hashes.
- Routed normalization, contradiction handling, hypotheses, actions, outcomes, state updates and rebuilds through the incident-pinned registry.
- Added multi-stream incident runtime aggregation and merged chronological incident timelines without collapsing independent stream states.
- Added workspace/incident/stream API, CLI and dashboard controls.
- Added incident-scoped governance export and hierarchy context in stream exports.
- Added strict explicit stream registration through `TA_STRICT_STREAM_REGISTRY=1`.
- Added workspace, incident, stream and domain-binding schemas plus v4.4 migration/runtime regressions.

## v4.3.0 — Domain & Observation Runtime

- Migrated operational hypothesis templates, aliases, observation rules and action contracts from the Python core into validated JSON domain packages.
- Added `DomainRegistry` with bundled and external package loading through `TA_DOMAIN_PACK_DIRS`.
- Added package inspection/reload API and package list/validate CLI commands.
- Added the independent `cache_layer` package to prove a sixth cause family can be introduced without Python changes.
- Added persistent `ObservationPlan` records and `scheduled`, `due`, `overdue`, `resolved` and `cancelled` lifecycle states.
- Starting an action now atomically starts its observation window; recording an outcome atomically resolves it.
- Added `ObservationController` with deterministic grace periods and exactly-once overdue follow-up creation.
- Added an in-process `ObservationScheduler` that scans all streams with open plans at a configurable interval.
- Added observation-plan API, scheduler status/tick API, CLI controls and a dashboard Observation Lane.
- Extended timeline, governance export, retention preview and event-impact analysis with observation plans.
- Added schemas, architecture notes and runtime regressions for dynamic packages, automatic scheduling and v4.0-v4.2 compatibility.

## v4.1.0 — Action Runtime

- Deterministic, evidence-linked operational actions for temporal states and rollbacks.
- Persistent action lifecycle with priority, version and transition history.
- Optimistic-locking API and CLI transitions.
- Automatic supersession of open actions during atomic state rebuilds.
- Action Lane and interactive action controls in the dashboard.
- Stream-scoped governance export and impact tracking for actions.

## v4.0.0 — Runtime Foundation

- Default file-backed SQLite persistence for API/dashboard startup.
- Stream isolation across ledger, states, hypotheses, versions, rollbacks, audit, governance, API and CLI.
- Exact parent-state hydration prevents historical future-knowledge leakage.
- Temporal correction supersession and explicit `superseded_events`.
- One-transaction event + supersession + rebuild persistence.
- Runtime dashboard with stream selection, event ingestion and optional API key.
- New runtime integrity tests and honest separation of historical evidence material.

## v3.9.0 — Evidence Brief & Partner Demo Pack

- Freezes the v3.8.10 strict hard-case scorer and A/B evidence as the first partner-demo evidence baseline.
- Adds partner-ready documentation:
  - `docs/EVIDENCE_BRIEF_v3_9.md`
  - `docs/DEMO_SCRIPT_v3_9.md`
  - `docs/CLAIM_MATRIX_v3_9.md`
  - `docs/PARTNER_DEMO_PACK_v3_9.md`
  - `docs/LOCAL_LLAMA_CPP_EVIDENCE_v3_9_0.md`
- Documents the hard-case A/B evidence for two local llama.cpp models:
  - Granite 4.1 30B: score 0.6750, root-cause error 0.8333, rollback error 0.5833.
  - Llama 3.3 Coder 70B: score 0.7542, root-cause error 0.5833, rollback error 0.3333.
  - Temporal-Awareness engine: score 1.0000, root-cause error 0.0000, rollback error 0.0000.
- Updates README scope language and safe-claim wording for partner conversations.
- Adds `tests/test_v390.py` to lock in partner-pack files, evidence numbers and safe-scope language.
- Updates release-check metadata for v3.9.0 and required partner-pack documents.


## v3.8.10 — Scorer Consistency & A/B Lock-In

- Fixed a contradiction between the two internal scorers on the hard cases: the
  B1-B6 benchmark's `_case_evidence` now counts `strengthened_hypothesis_labels`
  as part of the active root-cause picture (the external scorer already counted
  `active ∪ strengthened`). Engine root-cause error on the hard cases is now 0%
  under both scorers (was 58% under the benchmark). No standard case regresses
  because the change can only turn a root-cause result from wrong to right.
- Fixed the failing release-gate test by restoring the required scope phrase
  "separate external benchmark" in the README.
- Added `tests/test_v3810.py`: locks in the engine hard-case A/B result, asserts
  every hard case has real (non-empty) ground truth, and checks cross-scorer
  agreement on engine root-cause error.
- README now states the concrete A/B result (raw Granite 0.675 vs engine 1.0 on
  12 hard cases, same scorer) and keeps the honest scope language.
- Archived superseded root implementation reports (v3.8.4–v3.8.9) to `docs/archive/`.

## v3.8.9 — Hard Case Benchmark Expansion

- Added `tests/cases_hard/` with 12 stricter benchmark cases across future-leak, rollback, weak-evidence, no-rollback, drift, break, scenario and mixed-capture categories.
- Added strict hard-case ground truth fields: `expected_used_events`, `expected_excluded_events`, `expected_no_active_hypotheses` and `expected_no_rollbacks`.
- Hardened external/local scoring with `event_set_mismatch`, `event_set_ok`, expected/actual used-event and excluded-event fields, plus aggregate `event_set_error_rate` and `event_id_hallucination_rate`.
- Made explicit no-active and no-rollback expectations real scorer assertions instead of automatic passes on empty ground truth.
- Expanded hypothesis alias normalization for `database_problem`, `deployment_regression` and `credential_stuffing`.
- Updated prompt-pack scoring contracts to require exact event-ID fidelity and hard-case event-set fidelity when ground truth defines it.
- Added `tests/test_v389.py` regression coverage and v3.8.9 release documentation.

## v3.8.8 — Evidence-Integrity Hardening & Engine A/B

- Added an event-ID fidelity check to the external/local scorer: outputs that
  reference event IDs not present in the case are flagged `event_id_hallucination`,
  score `data_integrity = 0.0`, are marked `output_valid = False` and penalized.
- Closed the future-leak bypass where a model passed by mangling the real
  future-event ID into a new string; hallucinated IDs now set
  `temporal_hallucination`.
- Redefined `data_integrity` as a real integrity metric (no leak, no hallucinated
  IDs, parseable, non-empty) instead of a synonym for "no future leak".
- Added `temporal_awareness/engine_external.py` (`EngineExternalAdapter`,
  `run_engine_evidence`) and CLI `benchmark engine-evidence` to run the engine
  over the cases and grade it with the same scorer — a direct engine-vs-model A/B.
- Fixed an F402 loop-variable shadow (`field`) in the local evidence runner.
- Added `.ruff_cache/` to `.gitignore`, `.releaseignore`, the release-check
  forbidden set and the release-check test ignore.
- Archived superseded root implementation reports (v3.8.4–v3.8.7) to `docs/archive/`.
- Added v3.8.8 regression tests (`tests/test_v388.py`).

## v3.8.7 — Semantic Alias Scoring Refinement

- Refined external/local scorer normalization for verbose hypothesis labels.
- Maps `Network problem causing performance degradation` to `network_problem`.
- Maps `Increased load causing performance degradation` to `increased_load`.
- Keeps v3.8.6 guards for empty outputs, unparseable outputs and excluded future events.
- Added regression tests for semantic alias scoring.

## v3.8.7 — Local Evidence Scoring Guard & Normalization

- Hardened external/local scoring so empty `raw_output` values are invalid and score `0.0`.
- Counted `unparseable_json_from_local_model` as unparseable/invalid evidence.
- Fixed Future-Leak scoring so future events correctly listed in `excluded_events` are not treated as leaks.
- Added event-ID extraction from object-shaped `used_events` / `excluded_events` entries.
- Added hypothesis-label normalization for case, spaces, punctuation and underscores.
- Added output validity counters to local run summaries and local evidence reports.
- Updated local model registry: Granite 4.1 30B is primary; Llama 3.3 Coder 70B is secondary; Qwen remains optional/stress.
- Added Granite and Llama local PowerShell start scripts.
- Added v3.8.7 regression tests for local evidence scoring guard behavior.

## v3.8.4 — Dashboard Save Button Regression Fix

- Reworked the dashboard toolbar so **Checkpoint analysieren** and **Checkpoint speichern** are always visible in a stable primary action row.
- Preserved explicit button semantics: analyze uses `persist=false`, save uses `persist=true`.
- Buttons are disabled only while a checkpoint request is in flight and are re-enabled afterwards.
- Added regression tests for visible analyze/save controls and save-button availability.
- Kept v3.8.3 checkpoint replay scope protection intact.

## v3.8.4 — External Baseline Readiness, Benchmark & Hardening

### Reliability & code-quality hardening (this revision)

- Removed all unused imports and dead code across the package (ruff F401/F841 clean).
- Added explicit exception chaining (`raise ... from`) to every API and JSON error path (ruff B904 clean).
- Fixed a latent closure-over-loop-variable in `local_baseline_compare.aggregate` by binding `outcomes` explicitly (ruff B023 clean).
- Removed duplicate `{0, 0.0}` set literals in numeric-ratio guards (ruff B033 clean).
- Reworked `wins_weighted`: a case is credited only to a strict, unique top weighted-CTAS baseline; ties are shared and credited to nobody, so the per-case win count is no longer a tie-breaking artifact.
- Documented the benchmark honestly in the README: it is an ablation (B1-B5 are B6 with features removed), the 30 cases are 6 base scenarios x variants, and rankings should use mean metrics, not the win count.
- Corrected stale test counts in the README (144 passed / 1 skipped).
- Added `tests/test_invariants.py`: randomized property tests for the core temporal guarantee (no allowed event has `capture_time > analysis_time`; allowed/excluded partition every event) plus naive-datetime rejection.
- Moved superseded root implementation reports (v3.6.1–v3.8.1) into `docs/archive/` to declutter the package root.

### External baseline readiness & benchmark

- Added `temporal_awareness/external_scoring.py` and `benchmark prepare-external` / `benchmark score-external` CLI commands.
- Extended `external_prompt_pack.jsonl` with `prompt_id`, allowed/excluded event IDs, ground-truth summary and scoring contract.
- Added generated `external_outputs_template.jsonl`, `benchmark_methodology.md` and `external_model_report_template.md`.
- Added external-output scoring for future leaks, wrong root cause, missed/unexpected rollback, schema gaps and unparseable output.
- Added deterministic Benchmark Evidence Runner and `benchmark run` / `benchmark report` CLI commands.
- Added evidence-pack outputs (JSON, Markdown, CSV, prompt JSONL, summary JSON) and a benchmark error taxonomy.
- Added `benchmarks/` workspace and external prompt contract.

### Release hardening & reproducibility

- Pinned runtime and development dependencies; added optional `constraints.txt` snapshot.
- Added OpenAPI export script and generated `docs/openapi.json`.
- Extended release check with required-file, dependency-pin and version-consistency checks.
- Updated README scope language to avoid overstating external proof.

### Timeline UI persist-control cleanup

- Persistence is controlled only by explicit buttons: **Checkpoint analysieren** (`persist=false`) and **Checkpoint speichern** (`persist=true`).
- Added a visible checkpoint status line for persisted/non-persisted runs and idempotent replays.
- Added no-cache headers to `/dashboard` to avoid stale local browser UI after updates.
- Added v3.8.4 regression tests across the above areas.

## v3.7.3 — Timeline Persistence & Idempotency Hotfix

- Added atomic SQLite persistence for complete engine runs: State, hypotheses, hypothesis versions and rollbacks now commit together or roll back together.
- Added `analysis_fingerprint` to persisted checkpoint states so the same checkpoint returns the existing state instead of creating duplicates.
- Made rollback persistence semantically idempotent for identical discarded/replacement/trigger/time rollback records.
- Added default Timeline filtering to latest valid state per `analysis_time`; `?all_states=true` keeps the full audit view available.
- Changed Dashboard default to `persist=false` and added a separate **Checkpoint speichern** button.
- Fixed State-Lane rendering to use `system_status`.
- Added v3.7.3 regression tests for repeated checkpoint persistence, rollback conflict atomicity, semantic rollback reuse, UI defaults and timeline filtering.

## v3.7.2 — Timeline UI Demo Import Hotfix

- Added idempotent `POST /demo/rollback` endpoint for the dashboard demo import.
- Dashboard no longer creates repeated `POST /events` `400 Bad Request` log entries when the demo button is clicked repeatedly.
- Added `/` redirect to `/dashboard`.
- Added silent `/favicon.ico` response to reduce harmless browser log noise.
- Temporal core, validation, rollback, CTAS and local baseline comparison logic are unchanged.

## v3.7.1 - API Runner Hotfix

- Fixed `examples/run_api.py` so the documented `& $PY examples/run_api.py` command starts uvicorn instead of exiting immediately.
- Added release notes and implementation report for the UI start hotfix.
- No Temporal Awareness core logic changes.

## v3.7.0 - Timeline UI Release

- Added local browser Timeline UI in `frontend/index.html`.
- `/dashboard` now serves the same UI from the API instead of an inline JSON-only scaffold.
- Added visual lanes for Event-Time, Capture-Time, State, Hypotheses, Rollbacks and Future-Leak Exclusions.
- Added built-in rollback demo importer for quick local demonstration.
- Added persisted checkpoint button and visible used/excluded event output.
- Kept UI dependency-free: no Node, npm, bundler or external CDN.
- Added tests for static UI contents and `/dashboard` serving.
- Kept v3.6.1 baseline evaluation tightening unchanged.
- Kept v3.5.1 API base-url override hardening, capture-time repair, numeric grounding and 30/30 validation behavior intact.

## v3.6.1 - Baseline Evaluation Tightening Hotfix

- Tightened v3.6 local baseline evaluation after the first workstation comparison run.
- Split rollback metrics into expected cases, not-applicable cases and false positives.
- Added `rollback_status`, `rollback_expected`, `rollback_false_positive`, `rollback_expected_cases` and `rollback_false_positive_rate`.
- Split numeric evaluation into `no_numeric_claim`, `numeric_claim_grounded` and `numeric_claim_unsupported`.
- Added detected root-cause labels and answer snippets to JSON/CSV/Markdown reports.
- Renamed aggregate wording to diagnostic score to avoid public-benchmark overclaim.

## v3.5.1 - API Base-URL Override Hotfix

- `/llm/extract_event` rejects request-level `base_url` overrides with HTTP 400.
- The rejection does not echo user-controlled URLs.
- `TA_LLM_BASE_URL` remains a server-side-only configuration.
- No Temporal Awareness core logic changed.

## v3.5.0 - Capture-Time / Numeric Grounding / Turning-Point Repair

- Fixed capture-time inheritance from admin/operator capture markers.
- Removed empty capture-marker pseudo-events from local LLM atomization.
- Replaced global numeric presence checks with metric/span-bound numeric grounding.
- Added explicit derived numeric reporting.
- Added stricter unsupported numeric findings for metric mismatches.
- Recorded rollback-triggered hypothesis replacement as a detected turning point and hypothesis-shift trend.
- Internal validation improved to 30/30 passed on the extended case suite.

## v3.4.0 - Multi-Model Local LLM Extraction Hardening

- Neutralized local validation baseline id to `local_llama_cpp_v3_4`.
- Added raw-vs-atomic local LLM extraction reporting.
- Added unsupported numeric value reporting and alias normalization.
- Added local multi-model report fields for Granite, GLM and Llama-family comparison.
