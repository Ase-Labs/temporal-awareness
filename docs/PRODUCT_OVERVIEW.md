# Ase Labs Temporal Awareness v4.4.1 — Product Overview

## Product category

**Temporal Incident Intelligence**: a local-first system layer that preserves the difference between when an event happened, when it was captured and when it was analysed.

## The problem

Incident timelines and later summaries often flatten history. Information discovered late can appear as if it had been known earlier; discarded hypotheses disappear; corrections overwrite the path that led to a decision. This makes operational reviews less reliable and decisions harder to assess fairly.

## The product

Ase Labs Temporal Awareness maintains an append-oriented event ledger and reproducible historical checkpoints. It tracks evidence-linked hypotheses, contradictions, corrections, actions, observation windows and outcomes across persistent incident streams.

Core chain:

```text
Workspace
→ Incident with pinned domain semantics
→ independent provenance-aware streams
→ events and historical checkpoints
→ hypotheses, contradictions and rollbacks
→ actions and observation plans
→ factual outcomes and resulting states
```

## Differentiation

- separates `event_time`, `capture_time` and `analysis_time`;
- answers what was knowable at an exact historical checkpoint;
- preserves hypothesis changes instead of rewriting history;
- binds active incidents to immutable copies of their domain semantics;
- keeps runtime, network, deployment and operator evidence in separate streams;
- records action effects and observation windows without executing infrastructure changes;
- runs locally with SQLite and optional local llama.cpp-compatible models;
- exports governance and audit-oriented incident bundles.

## Current product stage

v4.4.1 is a **commercial-pilot-capable alpha**, not an enterprise production platform. It is suitable for controlled evaluation with anonymised or synthetic incident data on a single local or self-hosted instance.

Production gaps include enterprise identity, storage-level tenant isolation, high availability, horizontal write scaling, signed domain packages, production connectors, load validation and an independent security review.
