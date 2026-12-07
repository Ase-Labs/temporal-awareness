from __future__ import annotations

"""Compatibility facade over the v4.3 declarative domain registry."""

from ..domain_registry import DomainRegistry, HypothesisTemplate, get_domain_registry


# Backward-compatible mapping for older imports. Runtime code uses
# ``all_hypothesis_templates`` so TA_DOMAIN_PACK_DIRS reloads are respected.
HYPOTHESIS_TEMPLATES: dict[str, HypothesisTemplate] = get_domain_registry().hypotheses
OBSERVATION_ALIASES: dict[str, str] = get_domain_registry().observation_aliases


def all_hypothesis_templates(registry: DomainRegistry | None = None) -> dict[str, HypothesisTemplate]:
    return (registry or get_domain_registry()).hypotheses


def normalize_observation(value: str | None, registry: DomainRegistry | None = None) -> str | None:
    return (registry or get_domain_registry()).normalize_observation(value)


def normalize_hypothesis_label(value: str | None, registry: DomainRegistry | None = None) -> str:
    return (registry or get_domain_registry()).normalize_hypothesis_label(value)


def template_for(label: str | None, registry: DomainRegistry | None = None) -> HypothesisTemplate | None:
    return (registry or get_domain_registry()).template_for(label)


def infer_observations_from_text(text: str, numeric_keys: set[str] | None = None, registry: DomainRegistry | None = None) -> list[str]:
    """Infer canonical observations from declarative rules plus legacy fallbacks.

    Domain packages are evaluated first. The compact legacy fallback below is
    retained for backwards compatibility with historical German/English case
    wording that predates the package format.
    """
    numeric_keys = numeric_keys or set()
    registry = registry or get_domain_registry()
    observations = registry.infer_observations(text or "", numeric_keys)
    text_l = (text or "").lower()

    def add(value: str) -> None:
        value = normalize_observation(value, registry)
        if value and value not in observations:
            observations.append(value)

    if "last bleibt konstant" in text_l or ("traffic" in text_l and "constant" in text_l) or "keine traffic-spitze" in text_l:
        add("traffic_constant")
    if "paketverlust" in text_l or "packet loss" in text_l or "packet_loss" in numeric_keys:
        add("packet_loss_increase")
    if "datenbank" in text_l or "database" in text_l or any(k.startswith("db_") for k in numeric_keys):
        add("db_errors")
    if "deployment" in text_l or "ausgerollt" in text_l or "release" in text_l:
        add("deployment_recent")
    if "last steigt" in text_l or "traffic steigt" in text_l or "load increase" in text_l:
        add("traffic_increase")
    if ("antwortzeit" in text_l or "latency" in text_l) and ("last" in text_l and "ohne" in text_l):
        add("latency_increase_without_load_increase")
    elif "antwortzeit" in text_l or "latency" in text_l:
        add("latency_increase")
    if "fehlerrate" in text_l or "error" in text_l or any(k.startswith("error_rate_") for k in numeric_keys):
        add("error_rate_increase")
    if "credential stuffing" in text_l or "credential-stuffing" in text_l:
        add("credential_attack_confirmed")
        add("attack_indicators_present")
    if "failed login" in text_l or "401" in text_l:
        add("failed_login_spike")
    if "many ip" in text_l or "many ips" in text_l or "distributed" in text_l:
        add("distributed_ip_sources")
    if "waf challenge" in text_l or "waf" in text_l:
        add("waf_challenge_effective")
    if "ip reputation" in text_l:
        add("ip_reputation_match")
    if "rollback" in text_l and ("no measurable effect" in text_l or "no effect" in text_l or "wirkungslos" in text_l):
        add("rollback_no_effect")
        add("no_deployment_correlation")
    if ("network" in text_l or "netzwerk" in text_l) and any(word in text_l for word in ["normal", "unauffällig", "unauffaellig"]):
        add("network_metrics_normal")
    if ("packet loss" in text_l or "paketverlust" in text_l) and any(word in text_l for word in ["normal", "behoben", "resolved"]):
        add("packet_loss_normal")
    if "owner assigned" in text_l or "verantwortung übernommen" in text_l or "incident owner" in text_l:
        add("incident_owner_assigned")
    if "escalation confirmed" in text_l or "eskalation bestätigt" in text_l:
        add("escalation_confirmed")
    if "next update" in text_l or "nächstes update" in text_l:
        add("next_update_scheduled")
    if "evidence collected" in text_l or "evidenz erfasst" in text_l or "messung liegt vor" in text_l:
        add("evidence_collected")
    if "uncertainty reduced" in text_l or "unsicherheit reduziert" in text_l:
        add("uncertainty_reduced")
    if "measurement failed" in text_l or "messung fehlgeschlagen" in text_l:
        add("measurement_failed")
    if "evidence unavailable" in text_l or "keine evidenz verfügbar" in text_l or "keine messdaten" in text_l:
        add("evidence_unavailable")
    if "failed logins normalized" in text_l or "fehlanmeldungen normalisiert" in text_l:
        add("failed_logins_normalized")
    if "attack indicators absent" in text_l or "keine angriffsindikatoren" in text_l:
        add("attack_indicators_absent")
    return observations


def infer_observation_from_text(text: str, numeric_keys: set[str] | None = None, registry: DomainRegistry | None = None) -> str | None:
    observations = infer_observations_from_text(text, numeric_keys, registry)
    return observations[0] if observations else None
