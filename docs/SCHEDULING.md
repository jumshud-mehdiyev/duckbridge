# Pipeline scheduling

DuckBridge runs one local workspace from PostgreSQL metadata. A one-shot worker reconciles interrupted attempts, selects one eligible request, runs the existing atomic publication, and exits. Cron or systemd can invoke it frequently. No API server or resident worker is required.

## Configure and preview

Use the isolated PostgreSQL fixture and [metadata setup](METADATA.md). The metadata DSN and source DSNs come from each process's secret environment. Import one or more named pipelines and activate their revisions.

```sh
duckbridge metadata init
duckbridge metadata import examples/synthetic/config.yaml --pipeline synthetic \
  --pipeline-options examples/scheduling/pipeline.yaml
duckbridge metadata plan --pipeline synthetic --revision "$revision"
duckbridge metadata activate --pipeline synthetic --revision "$revision"
duckbridge metadata history --pipeline synthetic
```

Set `revision` to the UUID returned by import. The plan lists dependency-validated steps and the revision's scheduling policy. Each pipeline retains one DuckDB publication group. Revisions with a serving target also require verified catalog effects after DuckDB publication. The worker reconciles a serving PARTIAL outcome without re-extracting. See [Gold serving](SERVING.md).

For an immediate manual execution, use `duckbridge metadata run --pipeline synthetic --request-key manual-001`. This explicitly bypasses schedule and dependency checks. Existing queued keys return their recorded state. To use the normal eligibility policy, submit a request and poll a worker:

```sh
duckbridge metadata submit --pipeline synthetic --request-key request-001 --correlation upstream-001
duckbridge metadata event --pipeline synthetic --dependency airflow_upstream \
  --event-id upstream-success-001 --correlation upstream-001 --outcome success
duckbridge-worker --pipeline synthetic
```

Requests are unique by pipeline and request key and retain their original revision and correlation key. Events are unique by pipeline, dependency and event ID. Identical retries return the same records. Conflicting correlation or outcome values for an existing ID are rejected. Every required dependency must have a success event for that exact correlation. A failure event does not satisfy a dependency. A later success with a new event ID can. Events and requests can arrive in either order.

## Windows, cron, and systemd

- Schedule options live on each revision. Missing window settings permit all hours. Explicit windows use IANA local time and half-open `[window_start, window_end)` boundaries. Overnight windows belong to the local date of their start. Timestamps in the catalog use UTC.
- Set `enqueue_daily: true` to generate one request per pipeline and local window-start date. Repeated polls and repeated DST time use the same key. The `schedule:` prefix is reserved for generated requests. Historical manual requests remain readable. A historical manual collision skips that generated slot and emits `daily_key_collision` to stderr. Other eligible work continues. There is no generated request for a window that never occurs, or a missed window without any poll. Existing queued requests can become eligible in a later open window when a dependency arrives. Daily dependency events use the window-start date (`YYYY-MM-DD`) as their correlation.
- Without daily enqueue, only existing submitted requests are selected. The worker can target one pipeline or all pipelines in the same workspace. It first reconciles unfinished work across that workspace, even when selecting one pipeline.
- Eligibility is checked when work is claimed. A run can finish after the window closes. Retry policy specifies total `max_attempts` (including the first), a minimum `retry_interval_s`, and explicit `retry_on` diagnostic codes. The default is one attempt. A retry requires durable evidence of failure with no publication. Unknown and partial outcomes block conflicting scheduled work until reconciled.

A cron example uses a restricted launcher that sources environment configuration and execs the installed worker. Keep the secret file private and send logs to a rotated destination.

```cron
*/5 * * * * /opt/duckbridge/bin/poll-synthetic
```

```sh
#!/bin/sh
set -a
. /etc/duckbridge/synthetic.env
set +a
exec /opt/duckbridge/venv/bin/duckbridge-worker --pipeline synthetic
```

For systemd, use an ordinary service account, the same local workspace, and a timer with a matching service name:

```ini
# duckbridge-synthetic.service
[Service]
Type=oneshot
User=duckbridge
EnvironmentFile=/etc/duckbridge/synthetic.env
ExecStart=/opt/duckbridge/venv/bin/duckbridge-worker --pipeline synthetic
SuccessExitStatus=4
```

```ini
# duckbridge-synthetic.timer
[Timer]
OnCalendar=*:0/5
Persistent=true

[Install]
WantedBy=timers.target
```

Exit 0 indicates successful work or an idle poll. Exit 4 means another writer owns the workspace. Exit 3 means failure, including metadata unavailability. Exit 5 means unfinished or unverified effects. Inspect `metadata history` for the affected run. Systemd keeps the default control-group termination. A killed attempt releases the PostgreSQL session claim and workspace lock. The next worker uses durable local evidence before making a retry decision. A missing or wrong workspace remains uncertain. Use `metadata reconcile --pipeline ... --request-key ...` for an explicit recovery check.

## Optional Airflow trigger

[The Airflow 3 DAG example](../examples/scheduling/airflow_dag.py) submits from a task downstream of all required upstream tasks with `all_success`. It records the success event then submits a request. Both operations are idempotent when Airflow retries, including a failure between the two CLI calls. Install the DuckBridge wheel on the submitting task's environment and supply its metadata DSN through secret configuration. The task only submits work. A local worker with the workspace and source DSNs performs the ETL. Airflow is outside the wheel dependencies.

## Operational logs and cleanup

Manual and worker execution emit JSON step events to stderr while their command result remains JSON on stdout. The worker also emits attempt and reconciliation events. PostgreSQL retains best-effort events with pipeline, run and dataset identities. History exposes the current step, prepared step count, durable final counts and durations, sanitized diagnostics and the 20 latest events per attempt. DATE_BATCH emits progress when each batch is staged. PREPARED and batch events describe provisional work. Only a confirmed DuckDB receipt and completed metadata finalization produce SUCCESS.

A worker poll deletes up to 1,000 expired operational event rows from terminal runs under the claim. Configure `log_retention_days` on each revision, defaulting to 30 days. This leaves requests, receipts, final audit, dependency events and unfinished-run logs intact. Use the same temporary directory setting for workers sharing a workspace. The worker removes workspace-scoped native scratch directories older than 24 hours if the local writer lock is available and their lease is unlocked. A native subprocess inherits its owner's lease. Previous untagged scratch directories and directories without a recognizable lease require manual review.

## Production adoption and rollback

Start by adopting idempotency keys and receipt-first reconciliation for a shadow pipeline. Verify failover before enabling retries. Retry only failures that have durable evidence of non-publication, require source-side timeouts and a shared workspace lock, and test commit acknowledgment loss with the metadata store offline. Validate DST windows and correlation keys with the upstream scheduler. Establish alerting for stale or uncertain records before moving schedules.

To roll back scheduling, disable timers and external submission, allow the current owner to finish or terminate it under normal operations, and reconcile unfinished attempts before changing execution mode. Keep metadata request IDs, receipts, and the DuckDB workspace and checkpoints together in backup and recovery procedures. For a binary/schema rollback, restore compatible metadata and DuckDB backups under maintenance control or keep the current schema and use the standalone YAML path after reconciliation. Retain the idempotency ledger when resuming a schedule to avoid duplicate publications.
