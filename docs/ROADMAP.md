# Roadmap

- **Completed on main.** Verified source identity for change checkpoints, catalog v5 migration, durable pre-attempt evidence, guarded legacy recovery, reserved schedule keys, high-date DATE_BATCH bounds and subprocess coverage.
- **Next maintenance.** Keep dependency advisories and documentation current, rehearse upgrades, and strengthen regression evidence at failure boundaries.
- **Production qualification.** Qualify signed native extraction, a reader-retention policy that normal analysts cannot override, and representative capacity and recovery on target storage.
- **Potential extensions.** Qualify another PostgreSQL major or Airflow runtime only with a concrete deployment need. CDC and new storage or serving topologies need separate design and acceptance criteria.

The [release status](RELEASE_CANDIDATE.md) distinguishes available, experimental and unqualified capabilities. The [requirements](REQUIREMENTS.md) retain the original acceptance backlog.
