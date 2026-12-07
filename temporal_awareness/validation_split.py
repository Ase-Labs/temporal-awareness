from __future__ import annotations

import json
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Any

from .security import stable_hash

from .version import VERSION


@dataclass
class BlindSplitManifest:
    """Deterministic blind/validation split manifest for external-proof preparation.

    v3.6 does not pretend to create independent real-world proof. It creates an
    auditable, immutable split contract so development cases, validation cases
    and future holdout/blind cases cannot be silently mixed during evaluation.
    """

    version: str
    seed: str
    source_count: int
    train_count: int
    validation_count: int
    holdout_count: int
    source_fingerprint: str
    train_cases: list[str]
    validation_cases: list[str]
    holdout_cases: list[str]
    notes: list[str]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class BlindSplitBuilder:
    def __init__(self, *, seed: str = "ta-v3.6-blind-split") -> None:
        self.seed = seed

    def split(
        self,
        cases: list[dict[str, Any]],
        *,
        validation_fraction: float = 0.20,
        holdout_fraction: float = 0.20,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], BlindSplitManifest]:
        if not cases:
            raise ValueError("cannot split empty case list")
        if validation_fraction < 0 or holdout_fraction < 0 or validation_fraction + holdout_fraction >= 1:
            raise ValueError("validation_fraction + holdout_fraction must be >= 0 and < 1")

        ordered = sorted(cases, key=lambda c: stable_hash({"seed": self.seed, "case": c.get("test_case", "unknown")}))
        n = len(ordered)
        holdout_count = max(1, round(n * holdout_fraction)) if holdout_fraction > 0 and n >= 3 else 0
        validation_count = max(1, round(n * validation_fraction)) if validation_fraction > 0 and n >= 2 else 0
        if holdout_count + validation_count >= n:
            holdout_count = max(0, min(holdout_count, n - 2))
            validation_count = max(0, min(validation_count, n - holdout_count - 1))
        train_count = n - validation_count - holdout_count
        train = ordered[:train_count]
        validation = ordered[train_count:train_count + validation_count]
        holdout = ordered[train_count + validation_count:]
        case_names = [str(c.get("test_case", f"case_{i}")) for i, c in enumerate(cases)]
        manifest = BlindSplitManifest(
            version=VERSION,
            seed=self.seed,
            source_count=n,
            train_count=len(train),
            validation_count=len(validation),
            holdout_count=len(holdout),
            source_fingerprint=stable_hash(sorted(case_names)),
            train_cases=[str(c.get("test_case", "unknown_case")) for c in train],
            validation_cases=[str(c.get("test_case", "unknown_case")) for c in validation],
            holdout_cases=[str(c.get("test_case", "unknown_case")) for c in holdout],
            notes=[
                "Deterministic split for auditability; it is not a substitute for independently collected external data.",
                "Do not tune rules on holdout cases if they are used for v3.x proof claims.",
            ],
        )
        return train, validation, holdout, manifest

    def write_split(
        self,
        cases: list[dict[str, Any]],
        output_dir: str | Path,
        *,
        validation_fraction: float = 0.20,
        holdout_fraction: float = 0.20,
    ) -> dict[str, Path]:
        train, validation, holdout, manifest = self.split(
            cases,
            validation_fraction=validation_fraction,
            holdout_fraction=holdout_fraction,
        )
        out = Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)
        paths: dict[str, Path] = {}
        for group_name, group_cases in [("train", train), ("validation", validation), ("holdout", holdout)]:
            group_dir = out / group_name
            group_dir.mkdir(parents=True, exist_ok=True)
            for old in group_dir.glob("*.json"):
                old.unlink()
            for case in group_cases:
                name = str(case.get("test_case", "unknown_case"))
                (group_dir / f"{name}.json").write_text(json.dumps(case, ensure_ascii=False, indent=2), encoding="utf-8")
            paths[group_name] = group_dir
        manifest_path = out / "blind_split_manifest.json"
        markdown_path = out / "blind_split_manifest.md"
        manifest_path.write_text(json.dumps(manifest.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
        markdown_path.write_text(self.to_markdown(manifest), encoding="utf-8")
        paths["manifest_json"] = manifest_path
        paths["manifest_markdown"] = markdown_path
        return paths

    def to_markdown(self, manifest: BlindSplitManifest) -> str:
        lines = [
            "# Ase Labs Temporal Awareness v4.4.1 — Blind Split Manifest",
            "",
            f"Seed: `{manifest.seed}`",
            f"Source cases: **{manifest.source_count}**",
            f"Train: **{manifest.train_count}**",
            f"Validation: **{manifest.validation_count}**",
            f"Holdout: **{manifest.holdout_count}**",
            f"Source fingerprint: `{manifest.source_fingerprint}`",
            "",
            "## Train cases",
            "",
            *[f"- {name}" for name in manifest.train_cases],
            "",
            "## Validation cases",
            "",
            *[f"- {name}" for name in manifest.validation_cases],
            "",
            "## Holdout cases",
            "",
            *[f"- {name}" for name in manifest.holdout_cases],
            "",
            "## Notes",
            "",
            *[f"- {note}" for note in manifest.notes],
            "",
        ]
        return "\n".join(lines)
