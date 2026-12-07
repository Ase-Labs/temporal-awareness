# Ase Labs Temporal Awareness v4.4.1 — Security & Governance Notes

The runtime includes pilot-level safeguards:

- optional API-key enforcement;
- optional role-header enforcement for controlled demonstrations;
- optional tenant-header requirement;
- request-size guard and fixed-window rate limiter;
- PII redaction helpers;
- audit and governance export;
- retention preview and controlled event-payload deletion helpers.

## Not production complete

Production use still requires real identity-provider integration, storage-level tenant isolation, encryption and key management, a governed raw-event vault, production secrets management, load/concurrency tests, backup/restore validation and an independent security review.

Workspace and stream ownership are operational metadata, not a complete authorization boundary. Source provenance is declared rather than cryptographically attested. The system does not execute external remediation automatically.
