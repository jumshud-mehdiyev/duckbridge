# Independent operator acceptance test

Use an isolated PostgreSQL 15+ instance and a disposable Linux amd64 account. Have the DBA prepare TLS and a scoped read-only login with CONNECT, schema USAGE and SELECT on a synthetic table with a known row count. Keep credentials out of commands and screenshots.

1. Download and verify the archive, then run the four [installation commands](../README.md#install-on-linux-amd64). Record the archive digest and host OS, architecture and Python version.
2. Accept setup and select the synthetic table. Review the bounded resource settings and approve the first extraction. Confirm that password input is hidden and the reported result succeeds.
3. Run `"$HOME/.local/share/duckbridge/current/bin/duckbridge" status` using the default prefix and workspace. Verify the last successful row count against the fixture. Run `doctor` and `logs` with the same executable if anything fails.
4. Optionally select a nearby schedule time when prompted on a systemd user host. Review the units and identity, enable the timer and verify a second success. Disable it using the exact timer name printed by setup.
5. Uninstall in the disposable account using `bash uninstall.sh --yes`. Verify that the workspace and credentials are preserved. For upgrade and runtime rollback, use the [lifecycle instructions](INSTALL_ARCHIVE.md#upgrade-rollback-and-uninstall).

Report the first failing step, sanitized diagnostic, observed row count and whether the scheduled run succeeded. Keep credentials and DSNs out of the report.
