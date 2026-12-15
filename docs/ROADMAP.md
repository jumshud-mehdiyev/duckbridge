# Roadmap

1. **Approve the public candidate.** Confirm ownership and licensing, review CI and historical Git identities, recheck PyPI availability, and decide whether to authorize a tag and release.
2. **Qualify deployment profiles.** Obtain a compatible signed scanner, evaluate enforceable FDW reader release, and rerun capacity and recovery drills on representative storage and data.
3. **Expand maintainability coverage.** Qualify another PostgreSQL major, profile migration and backup upgrades, and exercise the optional Airflow example end to end.
4. **Review new data-plane capabilities separately.** CDC, delete propagation and new serving topologies require their own source semantics, recovery model, and synthetic acceptance gates.

The [requirements](REQUIREMENTS.md) retain the original acceptance criteria. The [candidate notes](RELEASE_CANDIDATE.md) describe current support.
