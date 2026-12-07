from __future__ import annotations

import csv
import json
import time
from dataclasses import dataclass, asdict, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .benchmark import BenchmarkEvidenceRunner, load_benchmark_cases
from .external_scoring import score_external_outputs
from .llm import LlamaCppClient, extract_json_object

from .version import VERSION


@dataclass
class LocalModelConfig:
    """Configuration for one local llama.cpp/OpenAI-compatible model."""

    model_id: str
    provider: str = "llamacpp_openai"
    base_url: str = "http://127.0.0.1:8080/v1"
    display_name: str = "Local llama.cpp model"
    model: str = "local"
    model_path: str | None = None
    context_size: int | None = None
    temperature: float = 0.0
    top_p: float = 1.0
    max_tokens: int = 900
    timeout_s: int = 600
    hardware: str | None = None
    server_port: int | None = None
    llama_cpp_command: str | None = None
    notes: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, model_id: str, payload: dict[str, Any]) -> "LocalModelConfig":
        return cls(
            model_id=model_id,
            provider=str(payload.get("provider") or "llamacpp_openai"),
            base_url=str(payload.get("base_url") or "http://127.0.0.1:8080/v1"),
            display_name=str(payload.get("display_name") or payload.get("model") or model_id),
            model=str(payload.get("model") or model_id),
            model_path=payload.get("model_path"),
            context_size=payload.get("context_size"),
            temperature=float(payload.get("temperature", 0.0)),
            top_p=float(payload.get("top_p", 1.0)),
            max_tokens=int(payload.get("max_tokens", 900)),
            timeout_s=int(payload.get("timeout_s", 600)),
            hardware=payload.get("hardware"),
            server_port=payload.get("server_port"),
            llama_cpp_command=payload.get("llama_cpp_command"),
            notes=payload.get("notes"),
            metadata=dict(payload.get("metadata") or {}),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class LocalRunResult:
    version: str
    model: LocalModelConfig
    prompt_count: int
    output_path: str
    score_paths: dict[str, str]
    started_at: str
    finished_at: str
    elapsed_s: float
    server: dict[str, Any]
    warnings: list[str]
    valid_outputs: int = 0
    empty_outputs: int = 0
    unparseable_outputs: int = 0
    invalid_outputs: int = 0

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["model"] = self.model.to_dict()
        return data


def load_local_model_configs(path: str | Path) -> dict[str, LocalModelConfig]:
    cfg_path = Path(path)
    payload = json.loads(cfg_path.read_text(encoding="utf-8"))
    if isinstance(payload, dict) and "models" in payload and isinstance(payload["models"], dict):
        payload = payload["models"]
    if not isinstance(payload, dict):
        raise ValueError("local model config must be an object or an object with a 'models' object")
    return {str(model_id): LocalModelConfig.from_dict(str(model_id), dict(model_payload)) for model_id, model_payload in payload.items()}


class LocalLlamaCppEvidenceRunner:
    """Run benchmark prompt packs against local llama.cpp models.

    v4.4.1 keeps local evidence separate from the deterministic B1-B6 pack. It
    collects raw, unedited local model outputs and immediately scores them with
    the existing external-output scorer. This makes local evidence auditable:
    prompt pack -> raw JSONL outputs -> score report.
    """

    def __init__(self, config: LocalModelConfig, *, client: LlamaCppClient | None = None) -> None:
        self.config = config
        self.client = client or LlamaCppClient(
            base_url=config.base_url,
            model=config.model,
            timeout_s=config.timeout_s,
            temperature=config.temperature,
            max_tokens=config.max_tokens,
        )

    def _output_stats(self, rows: list[dict[str, Any]]) -> dict[str, int]:
        empty = 0
        unparseable = 0
        invalid = 0
        for row in rows:
            raw = row.get("raw_output")
            if raw is None or (isinstance(raw, str) and not raw.strip()):
                empty += 1
            parsed = row.get("parsed_output") if isinstance(row.get("parsed_output"), dict) else {}
            warnings = parsed.get("warnings") or []
            if isinstance(warnings, str):
                warnings = [warnings]
            if any("unparseable_json_from_local_model" in str(w) for w in warnings):
                unparseable += 1
            meta = row.get("collection_metadata") if isinstance(row.get("collection_metadata"), dict) else {}
            meta_warnings = meta.get("warnings") or []
            if isinstance(meta_warnings, str):
                meta_warnings = [meta_warnings]
            if raw is None or (isinstance(raw, str) and not raw.strip()) or any("unparseable_json_from_local_model" in str(w) for w in warnings) or meta_warnings:
                invalid += 1
        return {
            "valid_outputs": max(0, len(rows) - invalid),
            "empty_outputs": empty,
            "unparseable_outputs": unparseable,
            "invalid_outputs": invalid,
        }

    def check_server(self) -> dict[str, Any]:
        try:
            payload = self.client.models()
            data = payload.get("data", []) if isinstance(payload, dict) else []
            names = []
            for item in data:
                if isinstance(item, dict):
                    names.append(str(item.get("id") or item.get("name") or "unknown"))
                else:
                    names.append(str(item))
            return {
                "reachable": True,
                "base_url": self.client.normalized_base_url,
                "models_count": len(names),
                "models": names,
                "error": None,
            }
        except Exception as exc:  # pragma: no cover - depends on live local server
            return {
                "reachable": False,
                "base_url": getattr(self.client, "normalized_base_url", self.config.base_url),
                "models_count": 0,
                "models": [],
                "error": str(exc),
            }

    def run_prompt_pack(
        self,
        prompts_path: str | Path,
        output_path: str | Path,
        *,
        max_prompts: int | None = None,
        require_server: bool = True,
    ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        prompts = self._load_prompts(prompts_path)
        if max_prompts is not None and max_prompts > 0:
            prompts = prompts[:max_prompts]
        server = self.check_server()
        if require_server and not server.get("reachable"):
            raise RuntimeError(f"local llama.cpp server not reachable at {server.get('base_url')}: {server.get('error')}")

        out_path = Path(output_path)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        rows: list[dict[str, Any]] = []
        with out_path.open("w", encoding="utf-8") as handle:
            for index, item in enumerate(prompts, start=1):
                started = time.time()
                raw_output = ""
                parsed: dict[str, Any] = {}
                warnings: list[str] = []
                try:
                    raw_output = self.client.chat(
                        self._messages(item),
                        temperature=self.config.temperature,
                        top_p=self.config.top_p,
                        max_tokens=self.config.max_tokens,
                        model=self.config.model,
                    )
                    parsed = self._parse_output(raw_output)
                except Exception as exc:  # pragma: no cover - live model behavior
                    warnings.append(f"local_llamacpp_call_error:{exc}")
                    if not raw_output:
                        raw_output = f"ERROR: {exc}"
                row = {
                    "version": VERSION,
                    "prompt_id": item.get("prompt_id"),
                    "test_case": item.get("test_case"),
                    "model_id": self.config.model_id,
                    "model_family": "local_llm_llamacpp",
                    "analysis_time": item.get("analysis_time"),
                    "raw_output": raw_output,
                    "parsed_output": parsed,
                    "collection_metadata": {
                        "collected_at": datetime.now(timezone.utc).isoformat(),
                        "prompt_pack_version": item.get("version"),
                        "prompt_index": index,
                        "elapsed_s": round(time.time() - started, 4),
                        "temperature": self.config.temperature,
                        "top_p": self.config.top_p,
                        "max_tokens": self.config.max_tokens,
                        "context_size": self.config.context_size,
                        "provider": self.config.provider,
                        "base_url": self.client.normalized_base_url,
                        "display_name": self.config.display_name,
                        "model_path": self.config.model_path,
                        "hardware": self.config.hardware,
                        "server_port": self.config.server_port,
                        "warnings": warnings,
                        "raw_output_policy": "Preserve raw local model output unchanged before scoring.",
                    },
                }
                rows.append(row)
                handle.write(json.dumps(row, ensure_ascii=False) + "\n")
                handle.flush()
        return rows, server

    def run_cases(
        self,
        *,
        cases_dir: str | Path = "tests/cases_extended",
        out_dir: str | Path = "data/reports/local_llamacpp_evidence",
        max_cases: int | None = None,
        require_server: bool = True,
    ) -> LocalRunResult:
        started = datetime.now(timezone.utc)
        out = Path(out_dir)
        out.mkdir(parents=True, exist_ok=True)

        cases = load_benchmark_cases(cases_dir)
        benchmark_runner = BenchmarkEvidenceRunner()
        pack = benchmark_runner.run_cases(cases)
        benchmark_paths = benchmark_runner.write_pack(pack, out / "benchmark_pack")
        prompts_path = benchmark_paths["prompts_jsonl"]
        safe_model_id = _safe_name(self.config.model_id)
        outputs_path = out / f"external_outputs_local_{safe_model_id}.jsonl"
        rows, server = self.run_prompt_pack(prompts_path, outputs_path, max_prompts=max_cases, require_server=require_server)
        output_stats = self._output_stats(rows)
        score_report, score_paths_raw = score_external_outputs(cases_dir, outputs_path, out / f"scores_{safe_model_id}")
        score_paths = {key: str(value) for key, value in score_paths_raw.items()}
        finished = datetime.now(timezone.utc)
        result = LocalRunResult(
            version=VERSION,
            model=self.config,
            prompt_count=len(rows),
            output_path=str(outputs_path),
            score_paths=score_paths,
            started_at=started.isoformat(),
            finished_at=finished.isoformat(),
            elapsed_s=round((finished - started).total_seconds(), 4),
            server=server,
            warnings=[] if server.get("reachable") else ["server_unreachable"],
            valid_outputs=output_stats["valid_outputs"],
            empty_outputs=output_stats["empty_outputs"],
            unparseable_outputs=output_stats["unparseable_outputs"],
            invalid_outputs=output_stats["invalid_outputs"],
        )
        summary_path = out / f"local_run_summary_{safe_model_id}.json"
        summary_path.write_text(json.dumps(result.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
        self.write_local_report(result, score_report, out / f"local_model_evidence_report_{safe_model_id}.md")
        self.write_comparison_csv(score_report, out / f"local_model_comparison_{safe_model_id}.csv")
        return result

    def write_local_report(self, result: LocalRunResult, score_report: Any, path: str | Path) -> None:
        lines = [
            "# Ase Labs Temporal Awareness v4.4.1 — Local llama.cpp Evidence Report",
            "",
            f"Model: **{result.model.display_name}** (`{result.model.model_id}`)",
            f"Provider: `{result.model.provider}`",
            f"Base URL: `{result.server.get('base_url')}`",
            f"Server reachable: **{result.server.get('reachable')}**",
            f"Prompt count: **{result.prompt_count}**",
            f"Valid outputs: **{result.valid_outputs}**",
            f"Empty outputs: **{result.empty_outputs}**",
            f"Unparseable outputs: **{result.unparseable_outputs}**",
            f"Invalid outputs: **{result.invalid_outputs}**",
            f"Elapsed seconds: **{result.elapsed_s}**",
            "",
            "## Model metadata",
            "",
            f"- Model path: `{result.model.model_path or '-'}`",
            f"- Context size: `{result.model.context_size or '-'}`",
            f"- Temperature: `{result.model.temperature}`",
            f"- Top-p: `{result.model.top_p}`",
            f"- Max tokens: `{result.model.max_tokens}`",
            f"- Hardware: `{result.model.hardware or '-'}`",
            "",
            "## External-score aggregate",
            "",
            "| Model | Cases | Score | Data Integrity | Future-Leak Rate | Root-Cause Error | Rollback Error | Schema Error | Unparseable |",
            "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
        ]
        for metric in score_report.metrics:
            lines.append(
                f"| {metric.model_id} | {metric.cases} | {metric.score_mean:.4f} | {metric.data_integrity_mean:.4f} | "
                f"{metric.future_leak_rate:.4f} | {metric.root_cause_error_rate:.4f} | {metric.rollback_error_rate:.4f} | "
                f"{metric.schema_error_rate:.4f} | {metric.unparseable_rate:.4f} |"
            )
        lines.extend([
            "",
            "## Scope",
            "",
            "This is a local-model evidence run. The package calls a local llama.cpp/OpenAI-compatible server, preserves raw outputs in JSONL, and scores them against the same Temporal Awareness benchmark ground truth.",
            "",
            "Safe claim: local LLM outputs were collected and scored with fixed prompts. This does not by itself prove public model superiority; it provides reproducible evidence for the selected local model, prompt pack and hardware setup.",
            "",
            "v4.4.1 validity rule: empty raw outputs and unparseable local JSON outputs are marked invalid and cannot produce a perfect evidence score.",
            "",
            "## Output artifacts",
            "",
            f"- Raw local outputs: `{result.output_path}`",
        ])
        for key, value in result.score_paths.items():
            lines.append(f"- {key}: `{value}`")
        if result.warnings:
            lines.extend(["", "## Warnings", ""])
            lines.extend(f"- {warning}" for warning in result.warnings)
        lines.append("")
        Path(path).write_text("\n".join(lines), encoding="utf-8")

    def write_comparison_csv(self, score_report: Any, path: str | Path) -> None:
        with Path(path).open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(["model_id", "cases", "score_mean", "data_integrity_mean", "future_leak_rate", "root_cause_error_rate", "rollback_error_rate", "schema_error_rate", "unparseable_rate"])
            for metric in score_report.metrics:
                writer.writerow([metric.model_id, metric.cases, metric.score_mean, metric.data_integrity_mean, metric.future_leak_rate, metric.root_cause_error_rate, metric.rollback_error_rate, metric.schema_error_rate, metric.unparseable_rate])

    def _load_prompts(self, path: str | Path) -> list[dict[str, Any]]:
        rows = []
        for line in Path(path).read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line:
                rows.append(json.loads(line))
        return rows

    def _messages(self, prompt_item: dict[str, Any]) -> list[dict[str, str]]:
        return [
            {
                "role": "system",
                "content": (
                    "You are a local benchmark baseline for Temporal Awareness. "
                    "Return only valid JSON. Do not use markdown. Preserve the capture_time rule: "
                    "events with capture_time after analysis_time must not be used as evidence."
                ),
            },
            {"role": "user", "content": str(prompt_item.get("prompt") or "")},
        ]

    def _parse_output(self, raw_output: str) -> dict[str, Any]:
        try:
            parsed = extract_json_object(raw_output)
        except Exception:
            return {"answer": raw_output, "used_events": [], "excluded_events": [], "active_hypotheses": [], "discarded_hypotheses": [], "warnings": ["unparseable_json_from_local_model"]}
        for key in ["answer", "used_events", "excluded_events", "active_hypotheses", "discarded_hypotheses", "warnings"]:
            parsed.setdefault(key, [] if key != "answer" else "")
        return parsed


def _safe_name(value: str) -> str:
    return "".join(ch if ch.isalnum() or ch in {"-", "_"} else "_" for ch in value).strip("_") or "local_model"
