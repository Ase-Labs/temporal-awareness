# Temporal Awareness v3.9.0 Benchmark Workspace

This directory is the handoff workspace for benchmark, evidence and external-baseline-readiness work.

Recommended command:

```bash
python -m temporal_awareness.cli benchmark run --cases tests/cases_extended --out data/reports/benchmark_evidence
```

The command writes JSON, Markdown, CSV and JSONL artifacts. Generated reports belong under `data/reports/` and are intentionally not included in release ZIPs.

## Generated artifacts

- `benchmark_evidence_pack.json`
- `benchmark_evidence_report.md`
- `benchmark_evidence_cases.csv`
- `external_prompt_pack.jsonl`
- `external_outputs_template.jsonl`
- `benchmark_methodology.md`
- `external_model_report_template.md`
- `benchmark_summary.json`

## External validation flow

1. Run the deterministic v3.9.0 benchmark pack.
2. Send `external_prompt_pack.jsonl` prompts to real LLM/RAG/GraphRAG/AIOps systems.
3. Preserve raw outputs unchanged in `external_outputs_template.jsonl`.
4. Score outputs:

```bash
python -m temporal_awareness.cli benchmark score-external \
  --cases tests/cases_extended \
  --outputs data/reports/benchmark_evidence/external_outputs_template.jsonl \
  --out data/reports/external_scores
```

5. Only then make external-comparison claims, and cite the exact raw outputs and scorer report.
