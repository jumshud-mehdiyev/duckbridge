# Publication and extraction performance qualification

## Implementation and preserved contracts

Full-refresh candidates live in their target schema inside the publication transaction. DuckBridge runs the same quality rules and installs the same NOT NULL constraints. It drops the old table and renames the validated candidate, so publication can reuse the candidate's table blocks. Incremental and static/mutable extraction retain their existing checkpointed merge path and temporary deltas. Publication, schema guards, metrics and receipts still commit together.

A local DuckDB 2.0.1 probe wrote an 80,000-row candidate, checkpointed it, and inspected its persistent block IDs. A CTAS copy used six different blocks. A rename preserved all six original blocks. This is a mechanism check independent of the physical PostgreSQL timings. DuckDB 2.0.1 rejected both SET SCHEMA and a qualified RENAME target when tested against a TEMP table, so the final schema is selected when the candidate is created. DuckDB rejected DETACH after a constraint error inside an aborted transaction. Rollback removed both the imported attachment and staged relations. The import code lets rollback unwind this state while preserving the original error. A separate local probe verified that rollback preserves the external-access seal and refuses an attempt to re-enable it.

ATTACH exact counting uses an explicit PostgreSQL COUNT query in the same verified read-only REPEATABLE READ transaction as extraction. The scanner subprocess, private scratch, extension pinning, single-connection exact snapshot, source timeouts and writer sealing remain part of the extraction path. Scratch still crosses the isolation boundary through a read-only attachment and one import into the writer. The source worker never writes the workspace.

## Reproduce the paired campaign

Start the pinned local source, scanner and optional read-only FDW fixture using the [physical benchmark setup](README.md). Allocate a fresh workspace on the same monitored filesystem as the disposable source. Build a clean Python 3.12 environment with the pinned wheel dependencies. The profiles use free standard Ubuntu 24.04 GitHub Actions runners.

```bash
git worktree add --detach "$baseline" f46e3db
python examples/benchmark/large_scale/benchmark.py --full-only \
  --scratch "$work" --extension "$scanner" --baseline-source "$baseline/src" \
  --fdw-mount /workspace_ro --postgres-container "$(docker compose ps -q postgres)" \
  --engines attach --threads 4 --memory 8192 --spill 22528 \
  --measured-envelope --omit-change-indexes --timeout 2400 \
  --millions 50 --repetitions 3 --query-repetitions 1 | tee paired-50m.jsonl
python examples/benchmark/large_scale/summarize.py paired-50m.jsonl
```

Set `baseline`, `work` and `scanner` to the baseline checkout, scratch root and pinned scanner paths. Run the same command at 10M and 30M. Run the capacity assessment by adding `--assess-only` before admitting a tier. The paired runner uses the same seeded heap, schemas, joins, exact grouping, quality checks and resource settings for both implementations. It alternates their order and opens a fresh target per trial. Cache state is uncontrolled. The source is immutable throughout paired mode. Each trial verifies its exact output against the PostgreSQL reference, plus native DuckDB and FDW when configured. Analytical execution and extra plan collection are outside ETL time.

The constrained PostgreSQL analytical session uses 32 MiB work memory and zero parallel workers per gather. The parallel-enabled session uses 64 MiB work memory per operator and up to three parallel workers per gather, in addition to the leader. PostgreSQL chooses workers by query. EXPLAIN ANALYZE records the workers it actually launches. Those settings belong to the analytical comparison and leave the read-only extraction settings intact. Compare the two resources and result digests alongside elapsed time.

File peaks are sampled. Separate peaks can occur at different times. Commit timing covers the return from the native pre-commit hook through the commit acknowledgement. Writer close is measured separately. Neither wall-clock phase attributes every underlying fsync or background checkpoint. A short WAL peak can occur between samples. Native preload includes the scanner, artifact setup and import. Subtracting scanner call time gives the combined wrapper and handoff cost, rather than a pure I/O timing.

## Qualification results

Baseline was merged PR #8 at `f46e3db`. The tested candidate was `ad405fe`. Each side completed three trials per tier, for 18 exact publications. Every trial at a given tier produced the same 7,704 Gold groups and matching FDW results.

| Physical facts | Baseline ETL min / median / max | Optimized ETL min / median / max | Median publication before → after | Peak sampled spill before → after |
| ---: | ---: | ---: | ---: | ---: |
| 10M | 41.02 / 43.75 / 43.92 s | 42.81 / 43.17 / 43.45 s | 13.83 → 3.97 s | 0 → 0 GiB |
| 30M | 168.75 / 168.83 / 214.87 s | 104.47 / 117.12 / 137.44 s | 70.29 → 6.54 s | 7.72 → 0 GiB |
| 50M | 406.01 / 410.04 / 504.03 s | 226.22 / 250.12 / 255.61 s | 152.46 → 12.38 s | 20.33 → 0 GiB |

| Physical facts | Median native scanner | Median preload including scanner | Median transformation | Median explicit quality-rule evaluation |
| ---: | ---: | ---: | ---: | ---: |
| 10M | 26.52 → 25.69 s | 27.66 → 31.40 s | 1.53 → 7.27 s | 0.19 → 0.19 s |
| 30M | 70.47 → 76.95 s | 77.40 → 90.82 s | 24.99 → 18.49 s | 0.51 → 0.52 s |
| 50M | 150.41 → 148.03 s | 162.73 → 183.22 s | 91.14 → 50.72 s | 2.67 → 1.20 s |

Preload includes scanner time. Promotion includes constraint installation. Phase medians are calculated independently and should not be summed to reconstruct the median end-to-end run.

| Physical facts | Peak process RSS | Peak sampled cgroup memory | Native scratch peak | Published DuckDB size | Sampled free-space low point |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10M | 6.53 → 4.00 GiB | 9.41 → 8.01 GiB | 0.95 → 0.95 GiB | 1.905 → 1.925 GiB | 97.18 → 96.22 GiB |
| 30M | 8.31 → 8.39 GiB | 14.58 → 12.29 GiB | 2.85 → 2.85 GiB | 5.706 → 5.764 GiB | 77.39 → 81.75 GiB |
| 50M | 8.46 → 8.47 GiB | 14.75 → 14.55 GiB | 4.75 → 4.75 GiB | 9.506 → 9.602 GiB | 56.02 → 70.50 GiB |

### Observations at 50M

The 50M median declined 39.0%, from 410.04 s to 250.12 s. The original PR #8 reference was 402.80 s. Throughput reached 199,903 facts/s at the candidate median. Removing the publication copy shifted some work into preload. The remaining scanner and handoff together accounted for a median 183.22 s. Transformation took 50.72 s, and adding the existing NOT NULL constraints accounted for about 12.15 s of publication. Median commit acknowledgement took 1.23 s before and 0.16 s after. Median writer close took 1.34 s before and 0.63 s after. Sampled WAL peaked around 5 MiB in both paths. Sampling cannot establish the exact WAL volume written.

The optimized trials removed sampled spill at 50M and preserved 14.49 GiB more free space at their sampled low point on the shared filesystem. The heap and indexes occupied 13.79 GiB, and fixture setup took 446.70 s separately. Peak process RSS remained near 8.47 GiB. Native worker RSS peaked at 8.16 GiB before and 8.41 GiB after. The published file grew slightly. The data support less spill and lower transient disk pressure under these conditions, with little change in peak process RSS at the largest scale.

The largest verified physical tier was **50M**. The 100M admission check allowed only about 51.65M under the configured spill budget. At 50M the candidate also sampled 14.55 GiB in its cgroup on a 15.61 GiB host. There are no 100M performance measurements.

### Observations at 10M

Publication median fell from 13.83 s to 3.97 s. Peak ETL process RSS fell from 6.53 GiB to 4.00 GiB, and sampled cgroup memory fell from 9.41 GiB to 8.01 GiB. Both paths sampled zero spill. The optimized path spent more time in preload (31.40 s instead of 27.66 s) and transformation (7.27 s instead of 1.53 s). The publication change shifts some materialization earlier. End-to-end ETL was nearly flat and the trial ranges overlapped. The published file went from 1.905 GiB to 1.925 GiB. The sampled filesystem low point was 97.18 GiB free for the baseline and 96.22 GiB for the candidate. This tier does not establish a disk savings.

The independent exact preaggregation rewrite took 1.21 s at 10M, versus 1.04 s for the original DuckDB joined query. Both yielded identical results. No SQL rewrite is part of the production pipeline in this PR.

### Observations at 30M

Median total ETL declined 30.6%. Median publication fell from 70.29 s to 6.54 s. Baseline sampled spill was 7.72 GiB and the candidate sampled zero spill. Peak sampled cgroup memory fell from 14.58 GiB to 12.29 GiB, while the ETL process RSS rose slightly from 8.31 GiB to 8.39 GiB. The sampled filesystem low point improved from 77.39 GiB free to 81.75 GiB free. The final file was larger, at 5.76 GiB instead of 5.71 GiB. Median native scanner time was 70.47 s before versus 76.95 s after, and combined scanner and handoff times were 77.40 s versus 90.82 s. This tier attributes the large measured gain to publication and spill rather than faster extraction.

The exact preaggregation rewrite took 3.04 s, against 3.82 s for the original on-demand DuckDB query. The 10M and 30M observations show different outcomes with an identical rewrite and uncontrolled caches. This is benchmark evidence for a workload-specific SQL experiment.

### PostgreSQL analytical comparison

| Rows | Query | PostgreSQL constrained | PostgreSQL parallel-enabled | Workers launched | DuckDB |
| ---: | --- | ---: | ---: | ---: | ---: |
| 10M | COUNT | 0.54 s | 0.28 s | 3 | 0.002 s |
| 10M | Filtered aggregate | 0.86 s | 0.38 s | 3 | 0.021 s |
| 10M | Grouped aggregate | 1.81 s | 0.82 s | 3 | 0.018 s |
| 10M | Exact COUNT DISTINCT | 13.02 s | 12.69 s | 0 | 0.339 s |
| 10M | Joined daily | 17.54 s | 13.24 s | 3 | 1.04 s |
| 30M | COUNT | 1.43 s | 0.73 s | 3 | 0.002 s |
| 30M | Filtered aggregate | 17.53 s | 17.36 s | 3 | 0.350 s |
| 30M | Grouped aggregate | 17.32 s | 7.04 s | 3 | 0.042 s |
| 30M | Exact COUNT DISTINCT | 36.84 s | 37.93 s | 0 | 1.03 s |
| 30M | Joined daily | 70.06 s | 39.15 s | 3 | 3.82 s |
| 50M | COUNT | 3.25 s | 1.35 s | 3 | 0.002 s |
| 50M | Filtered aggregate | 33.23 s | 28.06 s | 3 | 0.821 s |
| 50M | Grouped aggregate | 30.91 s | 30.72 s | 3 | 0.096 s |
| 50M | Exact COUNT DISTINCT | 109.36 s | 100.31 s | 0 | 2.97 s |
| 50M | Joined daily | 179.02 s | 131.45 s | 3 | 7.39 s |

This analytical profile measured one sample per engine and query at each tier. Worker counts come from the instrumented repeat. Every analytical result matched exactly. The higher PostgreSQL allowance changed both parallelism and per-operator memory. The comparison cannot isolate either effect or separate it from cache variability.

For extraction, each trial sampled at most one PostgreSQL client connection. At 50M, sampled median source container CPU moved from 81.50 s to 72.22 s. PostgreSQL database block reads were about 13.79 GiB per trial on both paths. CPU was nearly unchanged at 10M and 30M. The separately timed COUNT shows the size of a representative exact source aggregate. Its wall time cannot be subtracted from scanner timings because the extraction snapshot and buffer state differ.

At 50M, the two-level exact preaggregation took 7.23 s compared with 7.39 s for the original DuckDB query. This single observation is close to the original and does not establish a consistent improvement. The different outcomes at 10M, 30M and 50M were retained in JSONL with both physical plans. The production SQL keeps the existing exact distinct implementation. The main remaining ETL cost is native extraction and the private-artifact import, followed by the joined transformation. Constraint installation is the largest remaining component of the shortened publication phase.

[Raw JSONL and query plans](results/performance-qualification/) · [Paired benchmark CI](https://github.com/jumshud-mehdiyev/duckbridge/actions/runs/49814259089) · [Prior 50M campaign and spill failure](zero-budget.md)

## Regression verification

The tested implementation passed the complete synthetic suite across the regular verification and dedicated Gold jobs. There were 40 unit tests, 60 core integration tests, and seven FDW/PgBouncer tests. The seven serving tests skipped in the core job passed in their dedicated fixture. The pipeline also passed lint, formatting, type checks, dependency checks, wheel build, installed-wheel smoke tests and the clean synthetic quickstart. Direct view continuity and rollback of candidates and receipts have explicit promotion coverage. The existing suite covers interrupted execution, checkpoint consistency, verified-source extraction, schema contracts and external-access isolation. [Regression CI](https://github.com/jumshud-mehdiyev/duckbridge/actions/runs/49814259167)

## Reproduce the README charts

Run `python examples/benchmark/large_scale/plot-release.py` from the checkout with Matplotlib 3.10.8 installed in a separate visualization environment. The script loads the retained paired JSONL and writes both PNGs to `docs/images/`. Matplotlib is a chart-generation tool outside the DuckBridge package.
