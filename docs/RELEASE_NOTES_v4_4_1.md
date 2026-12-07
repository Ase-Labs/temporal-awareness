# Release Notes — v4.4.1

## Ase Labs productisation release

This patch release turns the existing runtime packages into a consistent Ase Labs product presentation without changing the temporal reasoning model.

### Added

- central product and edition metadata;
- public `/about` endpoint and `ta about` command;
- Ase Labs branding in API, CLI, dashboard, launchers and package metadata;
- explicit separation between product brand and legal rights holder;
- product identity, trademark and strategy documentation;
- regression tests for edition metadata and public product information.

### Corrected

- removed contradictory Public Demo/PolyForm language from the Commercial Pilot README;
- replaced the obsolete `MVP` package presentation on active product surfaces;
- aligned current version strings and release checks;
- clarified that the Commercial Pilot is proprietary and the Public Demo is source-available/noncommercial;
- replaced placeholder provider wording in customer material with legally safe Ase Labs brand/contracting-party fields.

### Unchanged product boundaries

- no autonomous external remediation;
- no production certification;
- SQLite remains a local/single-writer storage choice;
- ownership and provenance metadata are not a complete authorization or cryptographic trust system.
