# Linux archive setup and recovery

DuckBridge's standard profile runs from one local workspace and a read-only PostgreSQL login. Prepare Linux amd64, glibc 2.28 or newer, Python 3.12 with `venv` and `ensurepip`, Bash, and the usual GNU file tools including `flock`. PostgreSQL 15 or newer must already be reachable. The installer checks the host before creating a Python environment. The compatibility checks are prerequisites. See the qualification report for the distributions actually exercised.

## Download and install

Download the application-only candidate from a successful [packaging workflow](https://github.com/jumshud-mehdiyev/duckbridge/actions/workflows/package-installation.yml) run or use a private offline archive prepared by a trusted operator. Obtain its SHA-256 over a trusted channel. Verify it **before extraction or script execution**.

```bash
sha256sum -c duckbridge-0.3.0-linux-amd64.tar.gz.sha256
tar -xzf duckbridge-0.3.0-linux-amd64.tar.gz
cd duckbridge-0.3.0-linux-amd64
bash install.sh --online

```

The connected installer downloads only the hash-pinned wheels directly from PyPI. Omit `--online` for a private offline bundle. In a terminal, accept the setup, first extraction and optional user timer prompts to finish without changing PATH. Use `--advanced-setup` to show the advanced wizard. If an approved source needs a non-default TLS policy, use `--setup-sslmode` explicitly. For unattended install, pass `--yes` and run the installed CLI at its absolute path.

For other prefixes use `bash install.sh --yes --prefix /absolute/dedicated/path` and add that prefix's `current/bin` to PATH. A prepared custom Python is selected with `--python /absolute/path/to/python3.12`. For system installation stage the checked archive tree under a root-owned directory such as `/var/lib/duckbridge-staging`. As an administrator, run `sudo bash /var/lib/duckbridge-staging/install.sh --system --online --create-service-account` for the application-only candidate. The explicit account flag provisions a `duckbridge` non-login account with a mode-0700 home under `/var/lib/duckbridge`. The default system prefix is `/opt/duckbridge`. Run setup and extraction as an existing dedicated non-root account with read-only PostgreSQL grants. An administrator can instead provision an existing dedicated non-root account separately. The archive installer never invokes the OS package manager, Git or a compiler. Wheels are installed into an isolated, versioned environment. It verifies the inner manifest and checks installed dependency consistency before switching `current`.

For a trusted operator building a **local-use** offline archive, install the project's pinned build extra on a connected build host and run `bash packaging/linux/build.sh --local-use /absolute/output` from the source checkout. The archive contains the built application, exact binary dependency wheels, extracted notices, checksums, SBOM and templates, including the synthetic Silver and Gold SQL. Public binary redistribution remains gated on review of the exact wheel set, including psycopg and its bundled libraries. CI retains measurements and logs and can upload an application-only install candidate. See the [binary review](BINARY_DISTRIBUTION.md) for restrictions.

## First extraction

```bash
"$HOME/.local/share/duckbridge/current/bin/duckbridge" setup --first-run
"$HOME/.local/share/duckbridge/current/bin/duckbridge" status
```

Basic setup prompts for a new local workspace, PostgreSQL endpoint, database, read-only login and a hidden password, then offers the readable source tables. It previews its choices and asks before creating files. The workspace contains a valid YAML configuration and initialized DuckDB file. Setup defaults to TLS `verify-full`. Set up trusted root certificates before connecting, or choose an explicitly authorized TLS policy with `--sslmode`. The synthetic loopback test uses a disposable fixture.

For unattended setup inject a DSN via a secret manager or a protected environment variable. Avoid pasting passwords into shell commands or their arguments.

```bash
duckbridge discover --dsn-env SOURCE_DSN --schema synthetic --dry-run
duckbridge setup --yes --dsn-env SOURCE_DSN --workspace "$HOME/analytics" --table synthetic orders
duckbridge --config "$HOME/analytics/duckbridge.yaml" run --progress
duckbridge --config "$HOME/analytics/duckbridge.yaml" status
```

The wizard stores local credentials in a mode-0600 file under its mode-0700 workspace. YAML refers only to an environment key. This file is plaintext at rest. Restrict account access, secure copies and use encrypted storage or inject credentials through the environment when required. `DUCKBRIDGE_SETUP_DSN` overrides the local file for runs. With `--environment-only --dsn-env NAME`, setup writes no credential file and runs use the injected environment key. Set `XDG_CONFIG_HOME` before basic setup if config should live elsewhere. Existing configuration and data are protected by requiring a new workspace directory.

Discovery uses read-only catalogs and statistics estimates. Full refresh defaults to bounded psycopg with no separate source count. Unsupported types block configuration unless the operator explicitly asks to omit unsupported columns. Prefer a source-owned supported projection when those columns are needed. Key and timestamp hints require a separately verified source identity and change-history contract before incremental setup.

## Operation and scheduling

`doctor` checks host resources, source connectivity with a config, and configured scanner digest. Native extraction needs separate signed-artifact qualification. `doctor --probe-fdw` only reports the extension on the explicitly configured FDW endpoint. A detected adapter still needs the serving acceptance checks. Advanced setup can explicitly request metadata migrations with `--advanced --metadata-init` and a migration-role DSN in `DUCKBRIDGE_METADATA_DSN`. Metadata activation and Gold registration remain separate existing CLI operations.

`validate`, `plan`, `status`, `logs` and `history` use the same local configuration. Status reads the latest attempt and last success. Progress uses stderr and structured results stay on stdout. Export templates with `duckbridge --config /path/to/duckbridge.yaml schedule --format systemd --at 02:00` or select `--format cron`. Add `--system-user NAME` for a systemd service under an existing non-root account. Install the generated units or cron entry only after reviewing their paths, account and local time. Install the optional logrotate template only if using file-based logging. Systemd otherwise records output in the journal. No schedule is enabled by setup or installation.

## Upgrade, rollback and uninstall

Pause schedules and back up matched closed workspace and metadata state before rerunning a **new verified archive** at the same prefix. The installer stages its environment and switches the launcher after dependency and startup checks. Run `bash install.sh --rollback --yes` with the same prefix and mode to switch to the previous runtime. For catalogs or data that changed, restore compatible matched snapshots using the normal recovery procedure. Reinstalling the identical bundle reuses the current environment. Failed staging does not replace the active environment.

`bash uninstall.sh --yes` with the matching mode and prefix removes active launcher links. Existing workspaces, credentials, schedules and inactive environments remain available for recovery or manual retirement. Disable any installed timers and crontabs before uninstalling. Restrict access to retained state.

On connection failure check host, TLS CA, credentials and read grants. Ask the database owner to provide scoped CONNECT, USAGE and SELECT access. For space or memory preflight failure choose a suitable local volume, a smaller source table or tighter reviewed resource settings. Configured DuckDB memory is distinct from process RSS. Production native and FDW gates remain in force.

## Advanced setup and troubleshooting

- Discover candidate columns with `discover --dsn-env SOURCE_DSN --dry-run`. For one table with a mapped primary key, `setup --advanced --watermark changed_at --source-identity UUID --start-at 2026-01-01T00:00:00+00:00` configures upserts. Get the UUID and approved initial boundary independently from the source owner. The timestamp must be non-null and advance on every insert or update. Deletes are ignored. The default one-day overlap covers only updates within that bound. Size `--lookback-days` for the observed commit lag and run cadence. The UUID is checked during setup and again before extraction. For a wider bootstrap use a DBA-approved start boundary. [Strategy and recovery contracts](STRATEGIES.md)
- An approved metadata operator can supply the catalog DSN and explicitly request `--advanced --metadata-init`. To also import and activate the generated configuration, use `--metadata-activate PIPELINE --environment-only --dsn-env SOURCE_DSN` with the approved catalog role, and inject the source secret into the worker separately. Standalone commands remain available.
- Supply `--advanced --native-artifact /path/to/scanner --native-sha256 DIGEST` to compare a trusted scanner checksum. This probe leaves extraction on psycopg. It neither loads native code nor verifies its signature or ABI. `--probe-fdw` reports the extension in the configured endpoint. Follow [FDW qualification and registration](SERVING.md) before activating a mapping.
- The optional user timer preview shows its units, current account and daily local time. Use `--activate-schedule` from a terminal on a host with a running systemd user manager. It requires local runtime credentials. An administrator must arrange user-manager availability after logout if needed. For a dedicated non-login account, review and install the system service and timer separately. For a timer that was enabled, use the exact name from the activation preview with `systemctl --user status NAME.timer` and `journalctl --user -u NAME.service`. The system journal provides bounded rotation under the host's journald policy. For file-based deployments see the archive's logrotate template. Pause recurring execution before upgrading or uninstalling.
