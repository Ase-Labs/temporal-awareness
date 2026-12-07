from __future__ import annotations

"""Declarative domain packages for Temporal Awareness.

v4.3 removes operational hypothesis/action knowledge from the runtime core.
Packages are JSON documents loaded from the bundled ``domain_packs`` directory
and optional directories listed in ``TA_DOMAIN_PACK_DIRS`` (``os.pathsep``
separated).  New hypothesis families, aliases, observation text rules and
action contracts can therefore be added without editing Python code.
"""

import hashlib
import json
import os
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

from .models import DomainPackageBinding


@dataclass(frozen=True)
class HypothesisTemplate:
    label: str
    description: str
    supports: tuple[str, ...]
    contradicts: tuple[str, ...]
    alternatives: tuple[str, ...] = ()
    package_id: str = "unknown"


@dataclass(frozen=True)
class ActionSpec:
    action_type: str
    title: str
    guidance: str
    priority: str
    intended_effect: str
    success_observations: tuple[str, ...]
    failure_observations: tuple[str, ...] = ("measurement_failed", "evidence_unavailable")
    observation_window_seconds: int | None = 1800
    package_id: str = "unknown"


@dataclass(frozen=True)
class TextRule:
    observation: str
    contains_any: tuple[str, ...] = ()
    contains_all: tuple[str, ...] = ()
    excludes_any: tuple[str, ...] = ()
    numeric_keys_any: tuple[str, ...] = ()
    numeric_prefixes_any: tuple[str, ...] = ()

    def matches(self, text: str, numeric_keys: set[str]) -> bool:
        text_l = text.lower()
        if self.contains_any and not any(token.lower() in text_l for token in self.contains_any):
            return False
        if self.contains_all and not all(token.lower() in text_l for token in self.contains_all):
            return False
        if self.excludes_any and any(token.lower() in text_l for token in self.excludes_any):
            return False
        if self.numeric_keys_any and not any(key in numeric_keys for key in self.numeric_keys_any):
            return False
        if self.numeric_prefixes_any and not any(
            key.startswith(prefix) for key in numeric_keys for prefix in self.numeric_prefixes_any
        ):
            return False
        return bool(
            self.contains_any
            or self.contains_all
            or self.numeric_keys_any
            or self.numeric_prefixes_any
        )


@dataclass(frozen=True)
class DomainPackage:
    package_id: str
    version: str
    description: str
    source_path: str
    content_hash: str
    payload: dict[str, Any] = field(default_factory=dict, repr=False, compare=False)
    hypothesis_labels: tuple[str, ...] = ()
    observation_count: int = 0
    text_rule_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "package_id": self.package_id,
            "version": self.version,
            "description": self.description,
            "source_path": self.source_path,
            "content_hash": self.content_hash,
            "hypothesis_labels": list(self.hypothesis_labels),
            "observation_count": self.observation_count,
            "text_rule_count": self.text_rule_count,
        }


@dataclass
class DomainRegistry:
    hypotheses: dict[str, HypothesisTemplate] = field(default_factory=dict)
    action_specs: dict[str, ActionSpec] = field(default_factory=dict)
    hypothesis_aliases: dict[str, str] = field(default_factory=dict)
    observation_aliases: dict[str, str] = field(default_factory=dict)
    text_rules: list[TextRule] = field(default_factory=list)
    packages: list[DomainPackage] = field(default_factory=list)

    @staticmethod
    def _canonical(value: str | None) -> str | None:
        if not value:
            return None
        normalized = str(value).strip().lower().replace(" ", "_").replace("-", "_")
        return normalized or None

    def normalize_observation(self, value: str | None) -> str | None:
        canonical = self._canonical(value)
        if canonical is None:
            return None
        return self.observation_aliases.get(canonical, canonical)

    def normalize_hypothesis_label(self, value: str | None) -> str:
        canonical = self._canonical(value) or "unknown_hypothesis"
        return self.hypothesis_aliases.get(canonical, canonical)

    def template_for(self, label: str | None) -> HypothesisTemplate | None:
        if not label:
            return None
        return self.hypotheses.get(self.normalize_hypothesis_label(label))

    def action_for(self, label: str | None) -> ActionSpec | None:
        if not label:
            return None
        return self.action_specs.get(self.normalize_hypothesis_label(label))

    def infer_observations(self, text: str, numeric_keys: set[str] | None = None) -> list[str]:
        numeric_keys = numeric_keys or set()
        observations: list[str] = []
        for rule in self.text_rules:
            if rule.matches(text or "", numeric_keys):
                observation = self.normalize_observation(rule.observation)
                if observation and observation not in observations:
                    observations.append(observation)
        return observations

    def supported_labels(self, observations: Iterable[str]) -> list[str]:
        normalized = {self.normalize_observation(item) for item in observations}
        normalized.discard(None)
        labels: list[str] = []
        for label, template in self.hypotheses.items():
            if normalized.intersection(template.supports):
                labels.append(label)
        return labels

    def describe(self) -> dict[str, Any]:
        return {
            "schema_version": "1.0",
            "package_count": len(self.packages),
            "hypothesis_count": len(self.hypotheses),
            "action_contract_count": len(self.action_specs),
            "observation_alias_count": len(self.observation_aliases),
            "text_rule_count": len(self.text_rules),
            "packages": [package.to_dict() for package in self.packages],
            "hypotheses": sorted(self.hypotheses),
        }

    def snapshot(self, package_ids: Iterable[str] | None = None) -> list[DomainPackageBinding]:
        selected = None if package_ids is None else {self._canonical(item) for item in package_ids}
        bindings: list[DomainPackageBinding] = []
        for package in self.packages:
            if selected is not None and package.package_id not in selected:
                continue
            bindings.append(DomainPackageBinding(
                package_id=package.package_id,
                version=package.version,
                content_hash=package.content_hash,
                payload=json.loads(json.dumps(package.payload, ensure_ascii=False)),
            ))
        if selected is not None:
            found = {item.package_id for item in bindings}
            missing = sorted(item for item in selected if item and item not in found)
            if missing:
                raise ValueError(f"unknown domain package ids: {missing}")
        return bindings

    @classmethod
    def from_bindings(cls, bindings: Iterable[DomainPackageBinding | dict[str, Any]]) -> "DomainRegistry":
        registry = cls()
        items = [item if isinstance(item, DomainPackageBinding) else DomainPackageBinding.from_dict(item) for item in bindings]
        if not items:
            raise ValueError("incident domain binding must contain at least one package")
        for binding in items:
            canonical = json.dumps(binding.payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
            actual_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if binding.content_hash and actual_hash != binding.content_hash:
                raise ValueError(f"domain package binding hash mismatch for {binding.package_id!r}")
            if str(binding.payload.get("package_id") or "").strip().lower().replace("-", "_") != binding.package_id:
                raise ValueError(f"domain package binding id mismatch for {binding.package_id!r}")
            if str(binding.payload.get("version") or "").strip() != binding.version:
                raise ValueError(f"domain package binding version mismatch for {binding.package_id!r}")
            registry._load_payload(binding.payload, f"incident-binding:{binding.package_id}@{binding.version}")
        registry._validate_cross_references()
        return registry

    @classmethod
    def load(cls, directories: Iterable[str | Path] | None = None) -> "DomainRegistry":
        registry = cls()
        package_dir = Path(__file__).resolve().parent / "domain_packs"
        paths: list[Path] = [package_dir]
        paths.extend(Path(item) for item in (directories or []))

        files: list[Path] = []
        for path in paths:
            if path.is_file() and path.suffix.lower() == ".json":
                files.append(path)
            elif path.is_dir():
                files.extend(sorted(path.glob("*.json")))
        if not files:
            raise ValueError("no Temporal Awareness domain packages found")
        for file_path in files:
            registry._load_file(file_path)
        registry._validate_cross_references()
        return registry

    def _load_file(self, file_path: Path) -> None:
        try:
            payload = json.loads(file_path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise ValueError(f"invalid domain package JSON {file_path}: {exc}") from exc
        self._load_payload(payload, str(file_path))

    def _load_payload(self, payload: dict[str, Any], source_path: str) -> None:
        file_path = source_path
        if not isinstance(payload, dict):
            raise ValueError(f"domain package must be a JSON object: {file_path}")
        if str(payload.get("schema_version", "")) != "1.0":
            raise ValueError(f"unsupported domain package schema_version in {file_path}")
        package_id = self._required_identifier(payload.get("package_id"), "package_id", file_path)
        version = str(payload.get("version") or "").strip()
        if not version:
            raise ValueError(f"domain package version is required: {file_path}")
        if any(package.package_id == package_id for package in self.packages):
            raise ValueError(f"duplicate domain package_id {package_id!r}: {file_path}")

        hypothesis_aliases = self._mapping(payload.get("hypothesis_aliases", {}), "hypothesis_aliases", file_path)
        observation_aliases = self._mapping(payload.get("observation_aliases", {}), "observation_aliases", file_path)
        for alias, target in hypothesis_aliases.items():
            self._merge_alias(self.hypothesis_aliases, alias, target, "hypothesis", file_path)
        for alias, target in observation_aliases.items():
            self._merge_alias(self.observation_aliases, alias, target, "observation", file_path)

        labels: list[str] = []
        hypotheses = payload.get("hypotheses", [])
        if not isinstance(hypotheses, list):
            raise ValueError(f"hypotheses must be a list: {file_path}")
        for item in hypotheses:
            if not isinstance(item, dict):
                raise ValueError(f"hypothesis entry must be an object: {file_path}")
            label = self._required_identifier(item.get("label"), "hypothesis.label", file_path)
            if label in self.hypotheses:
                raise ValueError(f"duplicate hypothesis label {label!r}: {file_path}")
            description = str(item.get("description") or "").strip()
            if not description:
                raise ValueError(f"hypothesis.description is required for {label!r}: {file_path}")
            supports = self._string_tuple(item.get("supports", []), f"{label}.supports", file_path)
            contradicts = self._string_tuple(item.get("contradicts", []), f"{label}.contradicts", file_path)
            alternatives = self._string_tuple(item.get("alternatives", []), f"{label}.alternatives", file_path)
            if not supports:
                raise ValueError(f"hypothesis {label!r} needs at least one support observation")
            template = HypothesisTemplate(
                label=label,
                description=description,
                supports=tuple(self.normalize_observation(value) or value for value in supports),
                contradicts=tuple(self.normalize_observation(value) or value for value in contradicts),
                alternatives=tuple(self.normalize_hypothesis_label(value) for value in alternatives),
                package_id=package_id,
            )
            self.hypotheses[label] = template
            labels.append(label)

            action = item.get("action")
            if action is not None:
                if not isinstance(action, dict):
                    raise ValueError(f"action contract for {label!r} must be an object: {file_path}")
                self.action_specs[label] = self._parse_action(action, package_id, label, file_path)

        rules = payload.get("text_rules", [])
        if not isinstance(rules, list):
            raise ValueError(f"text_rules must be a list: {file_path}")
        for item in rules:
            if not isinstance(item, dict):
                raise ValueError(f"text rule must be an object: {file_path}")
            observation = self.normalize_observation(item.get("observation"))
            if not observation:
                raise ValueError(f"text rule observation is required: {file_path}")
            rule = TextRule(
                observation=observation,
                contains_any=self._string_tuple(item.get("contains_any", []), "contains_any", file_path, canonical=False),
                contains_all=self._string_tuple(item.get("contains_all", []), "contains_all", file_path, canonical=False),
                excludes_any=self._string_tuple(item.get("excludes_any", []), "excludes_any", file_path, canonical=False),
                numeric_keys_any=self._string_tuple(item.get("numeric_keys_any", []), "numeric_keys_any", file_path),
                numeric_prefixes_any=self._string_tuple(item.get("numeric_prefixes_any", []), "numeric_prefixes_any", file_path),
            )
            if not any((rule.contains_any, rule.contains_all, rule.numeric_keys_any, rule.numeric_prefixes_any)):
                raise ValueError(f"text rule for {observation!r} has no matching condition: {file_path}")
            self.text_rules.append(rule)

        canonical_payload = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        self.packages.append(DomainPackage(
            package_id=package_id,
            version=version,
            description=str(payload.get("description") or "").strip(),
            source_path=str(file_path),
            content_hash=hashlib.sha256(canonical_payload.encode("utf-8")).hexdigest(),
            payload=json.loads(json.dumps(payload, ensure_ascii=False)),
            hypothesis_labels=tuple(labels),
            observation_count=len({obs for label in labels for obs in (
                *self.hypotheses[label].supports,
                *self.hypotheses[label].contradicts,
            )}),
            text_rule_count=len(rules),
        ))

    def _parse_action(self, action: dict[str, Any], package_id: str, label: str, file_path: Path) -> ActionSpec:
        action_type = self._required_identifier(action.get("action_type"), f"{label}.action_type", file_path)
        title = str(action.get("title") or "").strip()
        guidance = str(action.get("guidance") or "").strip()
        intended_effect = str(action.get("intended_effect") or "").strip()
        priority = str(action.get("priority") or "medium").strip().lower()
        if priority not in {"low", "medium", "high", "critical"}:
            raise ValueError(f"invalid action priority for {label!r}: {priority}")
        if not title or not guidance or not intended_effect:
            raise ValueError(f"action title, guidance and intended_effect are required for {label!r}: {file_path}")
        window = action.get("observation_window_seconds", 1800)
        if window is not None:
            window = int(window)
            if window <= 0:
                raise ValueError(f"observation_window_seconds must be positive for {label!r}")
        success = self._string_tuple(action.get("success_observations", []), f"{label}.success_observations", file_path)
        if not success:
            raise ValueError(f"action success_observations are required for {label!r}: {file_path}")
        failure = self._string_tuple(
            action.get("failure_observations", ["measurement_failed", "evidence_unavailable"]),
            f"{label}.failure_observations",
            file_path,
        )
        return ActionSpec(
            action_type=action_type,
            title=title,
            guidance=guidance,
            priority=priority,
            intended_effect=intended_effect,
            success_observations=tuple(self.normalize_observation(value) or value for value in success),
            failure_observations=tuple(self.normalize_observation(value) or value for value in failure),
            observation_window_seconds=window,
            package_id=package_id,
        )

    def _validate_cross_references(self) -> None:
        for label, template in self.hypotheses.items():
            missing = [alternative for alternative in template.alternatives if alternative not in self.hypotheses]
            if missing:
                raise ValueError(f"hypothesis {label!r} references unknown alternatives: {missing}")
        for alias, target in self.hypothesis_aliases.items():
            if target not in self.hypotheses:
                raise ValueError(f"hypothesis alias {alias!r} targets unknown hypothesis {target!r}")

    @classmethod
    def _required_identifier(cls, value: Any, field_name: str, file_path: Path) -> str:
        canonical = cls._canonical(value)
        if not canonical:
            raise ValueError(f"{field_name} is required: {file_path}")
        if len(canonical) > 128:
            raise ValueError(f"{field_name} is too long: {file_path}")
        return canonical

    @classmethod
    def _mapping(cls, value: Any, field_name: str, file_path: Path) -> dict[str, str]:
        if not isinstance(value, dict):
            raise ValueError(f"{field_name} must be an object: {file_path}")
        result: dict[str, str] = {}
        for key, target in value.items():
            alias = cls._required_identifier(key, f"{field_name}.alias", file_path)
            normalized_target = cls._required_identifier(target, f"{field_name}.target", file_path)
            result[alias] = normalized_target
        return result

    @classmethod
    def _string_tuple(
        cls,
        value: Any,
        field_name: str,
        file_path: Path,
        *,
        canonical: bool = True,
    ) -> tuple[str, ...]:
        if not isinstance(value, list):
            raise ValueError(f"{field_name} must be a list: {file_path}")
        result: list[str] = []
        for item in value:
            text = str(item).strip()
            if not text:
                continue
            normalized = cls._canonical(text) if canonical else text.lower()
            if normalized and normalized not in result:
                result.append(normalized)
        return tuple(result)

    @staticmethod
    def _merge_alias(target_map: dict[str, str], alias: str, target: str, kind: str, file_path: Path) -> None:
        existing = target_map.get(alias)
        if existing is not None and existing != target:
            raise ValueError(
                f"conflicting {kind} alias {alias!r}: {existing!r} vs {target!r} in {file_path}"
            )
        target_map[alias] = target


_REGISTRY_LOCK = threading.RLock()
_REGISTRY: DomainRegistry | None = None
_REGISTRY_SIGNATURE: tuple[str, ...] | None = None


def configured_domain_paths() -> tuple[str, ...]:
    raw = os.environ.get("TA_DOMAIN_PACK_DIRS", "")
    return tuple(item for item in raw.split(os.pathsep) if item.strip())


def get_domain_registry(*, force_reload: bool = False) -> DomainRegistry:
    global _REGISTRY, _REGISTRY_SIGNATURE
    signature = configured_domain_paths()
    with _REGISTRY_LOCK:
        if force_reload or _REGISTRY is None or signature != _REGISTRY_SIGNATURE:
            _REGISTRY = DomainRegistry.load(signature)
            _REGISTRY_SIGNATURE = signature
        return _REGISTRY
