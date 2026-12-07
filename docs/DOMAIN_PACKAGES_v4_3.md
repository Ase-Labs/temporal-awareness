# Declarative Domain Packages v4.3

## Purpose

Temporal Awareness no longer needs one Python branch per cause family. A domain package describes how raw/canonical observations support or contradict hypotheses and which operational action contract belongs to a hypothesis.

Packages are runtime knowledge, not executable plugins. They cannot import Python, run commands or bypass the temporal ledger.

## Loading

The registry always loads bundled JSON files from `temporal_awareness/domain_packs/`. Additional directories or individual JSON files are configured through `TA_DOMAIN_PACK_DIRS`.

All packages are loaded into one registry. Startup/reload fails closed on:

- invalid JSON or unsupported schema version;
- duplicate package IDs or hypothesis labels;
- conflicting aliases;
- unknown alternative hypotheses;
- invalid priorities or observation windows;
- incomplete action contracts;
- text rules without a matching condition.

## Package structure

```json
{
  "schema_version": "1.0",
  "package_id": "dns_operations",
  "version": "1.0.0",
  "description": "DNS incident knowledge",
  "hypothesis_aliases": {"dns": "dns_failure"},
  "observation_aliases": {"nxdomain": "dns_nxdomain_spike"},
  "hypotheses": [
    {
      "label": "dns_failure",
      "description": "DNS resolution failures cause request errors.",
      "supports": ["dns_nxdomain_spike", "dns_timeout_increase"],
      "contradicts": ["dns_metrics_normal"],
      "alternatives": ["network_problem"],
      "action": {
        "action_type": "diagnose_dns",
        "title": "DNS-Auflösung prüfen",
        "guidance": "Resolver, NXDOMAIN und Timeouts vergleichen.",
        "priority": "high",
        "intended_effect": "DNS wird bestätigt oder ausgeschlossen.",
        "success_observations": ["dns_nxdomain_spike", "dns_timeout_increase", "dns_metrics_normal"],
        "failure_observations": ["measurement_failed"],
        "observation_window_seconds": 600
      }
    }
  ],
  "text_rules": [
    {"observation": "dns_nxdomain_spike", "contains_any": ["nxdomain spike"]}
  ]
}
```

## Runtime behavior

1. Event normalization applies aliases and matching text/numeric rules.
2. The hypothesis manager queries the current registry for templates.
3. Supporting and contradicting observations update the hypothesis state.
4. The action engine obtains the package-defined effect contract.
5. Outcome evaluation resolves package action types dynamically, including after `/domains/reload`.

The package source path and package ID are exposed through `GET /domains` for traceability.

## Bundled packages

- `operations_core.json` contains the five operational cause families migrated from the former Python core.
- `cache_layer.json` adds `cache_saturation` and `diagnose_cache_layer` independently. It is a working extension example, not a Python special case.

## Trust boundary

Packages are reviewed configuration and can materially change interpretation. They should be version-controlled, validated before deployment and changed under the same operational governance as detection rules. v4.3 does not yet provide signatures, publisher identities or approval workflows.
