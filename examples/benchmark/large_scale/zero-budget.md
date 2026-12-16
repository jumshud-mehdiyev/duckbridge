# Zero-budget physical scalability

GitHub's public repository used standard `ubuntu-24.04` runners with a 100-minute job deadline. The shared Codex environment admitted zero physical tiers with roughly 30 MiB free disk, an 8 GiB memory cgroup and a two-CPU quota. It was used for capacity and tooling checks. The synthetic PostgreSQL 15.20, DuckDB 2.0.1 and duckdb_fdw 2.0.2 profiles use pinned repository build and fixture scripts. The earlier 1M benchmark reported medians of 18.55 s for psycopg, 9.10 s for ATTACH and 8.88 s for postgres_query. Its native scratch peak was about 100 MiB. The retained 10M pilot supplied the physical storage observations used in the new admission envelope. [Previous 1M and 10M measurements](results/README.md)

## Reproduce

[Physical benchmark setup](README.md) provides the Python environment, disposable source, scanner and optional read-only FDW mount. Keep the runner and Docker data root on the same monitored volume. Verify both volumes separately on split-storage hosts. The standard-runner workflow declares the exact commands and retains each attempted profile as JSONL.

```bash
bench=examples/benchmark/large_scale/benchmark.py
scanner="$work/scanner/build/extension/postgres_scanner/postgres_scanner.duckdb_extension"
common=(--full-only --scratch "$work" --extension "$scanner"
        --fdw-mount /workspace_ro --postgres-container "$(docker compose ps -q postgres)")
python "$bench" "${common[@]}" --millions 10 --threads 2 --memory 4096 --spill 8192 --repetitions 3
python "$bench" "${common[@]}" --millions 20 --threads 4 --memory 8192 --spill 12288 \
    --engines attach --repetitions 1 --measured-envelope --omit-change-indexes --assess-only
python "$bench" "${common[@]}" --millions 20 --threads 4 --memory 8192 --spill 12288 \
    --engines attach --repetitions 1 --measured-envelope --omit-change-indexes --timeout 2400
```

Use a fresh source fixture between tiers. Increase the size only after an exact-parity pass and a new capacity check. The prior 10M layout retains all three event indexes. The optimized layout retains the event primary key and omits the two indexes used by change-window workloads. Both layouts use the same physical heap schema, row generator, data distribution, source projections, EXACT counts, quality rules, joins, exact distinct counts and transactional publication. The optimized layout is restricted to full refresh.

## Storage and runner controls

- The SDK cleanup allowlist includes Android, .NET and GHC on disposable GitHub-hosted Ubuntu 24 jobs. It skips direct mounts and symlinks, stops at filesystem boundaries, and records actual free-space change. The baseline keeps the preinstalled SDKs.
- The workflow retains the checksum-verified scanner and cleans only its own compiler directory. It inventories Docker images, volumes and build cache. There is no global Docker prune. The ladder drops its disposable source volume between tiers, and each trial uses a fresh DuckDB target. The framework retains bounded native scratch, DuckDB WAL and spill behavior.
- The initial full-refresh storage plan used 1,600 bytes per fact plus the configured spill limit, a 3 GiB WAL cushion, a 512 MiB fixture allowance and a 2 GiB free-space reserve. The prior 10M measured roughly 360 bytes per fact for the source heap and indexes, 205 for the published DuckDB file, and 103 for native scratch. The estimates for those categories retain headroom. PostgreSQL WAL remains logged and its limit is soft. The default envelope remains 2,200 bytes per fact. For the lean layout only, the measured source heap-plus-index rate was about 296 bytes per fact across the physical 10M, 20M, 30M and 50M fixtures. The refined lean envelope allows 400 bytes for that component and 1,500 bytes per fact in total, with all fixed allowances retained.
- A watchdog samples free space across seeding, index builds, ETL and analytical verification. Runtime ETL sampling also records individual file peaks, absolute minimum free space, PostgreSQL activity and cgroup memory. A peak is a sampled lower bound. Individual file categories can peak at different times. Whole-volume expansion uses the minimum observed free bytes across phases and includes the PostgreSQL fixture. Source disk pressure can vary with checkpoints and PostgreSQL analytical spill.

## Interpretation and larger hosts

Source COUNT query latency is an observed on-demand measurement. Engine extraction timing includes its own snapshot/count work and transport. Rule evaluation, transformation and publication timings are separate instrumented phases. Exact COUNT DISTINCT and the joined daily query are timed separately. Cache state is uncontrolled. Use the raw timings and settings to compare trials on the same workload, and treat observations at different budgets as separate configurations.

For untested tiers on dedicated hosts, start with at least 180 GB free NVMe and 32 GiB RAM for 75M, or 230 GB free and 48 GiB RAM for 100M. These are conservative planning choices. Validate PostgreSQL WAL and temporary space, workspace plus scratch peak, and elapsed verification time at the preceding tier. For 300M and 500M, the [larger-host planning estimates](README.md#capacity-and-scale-progression) provide an initial storage budget. There are no performance measurements for unexecuted tiers.

## 10M storage and resource comparison

| Measurement | Prior retained 10M profile | Zero-budget 10M tuning profile |
| --- | ---: | ---: |
| PostgreSQL heap and indexes | 3.35 GiB | 2.76 GiB |
| PostgreSQL event indexes alone | 0.80 GiB | 0.21 GiB |
| PostgreSQL WAL at post-seed observation | 1.00 GiB | 1.00–1.02 GiB |
| Published DuckDB | 1.90 GiB | 1.91 GiB |
| Native scratch peak sampled | 0.95 GiB | 0.95 GiB |

The lean layout reduced source storage by about 18% with the same physical fact heap. Removing Android and .NET freed 17.31 GiB on the tuning runner. GHC was absent there. The scanner checkout and compilation tree occupied about 397 MiB before its scoped deletion. Docker reported 2.54 GB of images and 1.58 GB of build cache before fixture startup. These are Docker inventory totals.

The four-thread tuning trials ran once per setting. At 2 GiB configured DuckDB memory, ATTACH took 65.33 s with 3.58 GiB of sampled spill, 2.24 GiB peak process RSS and 8.75 GiB sampled cgroup memory. At 8 GiB, ATTACH took 41.40 s with zero sampled spill, 6.53 GiB peak RSS and 9.62 GiB sampled cgroup memory. Native extraction took about 24.6 s under both settings. Transformation moved from 14.54 s to 1.52 s and publication from 24.34 s to 13.61 s. Cache and runner variance prevent a causal speedup claim from these two observations. Exact Gold and FDW parity passed in both trials.

## Repeated original 10M baseline

The comparable baseline kept two threads, 4 GiB configured DuckDB memory, 8 GiB spill, the physical workload and the original indexes. The original PR #7 values were single trial observations. This campaign repeated each engine three times.

| Engine | PR #7 elapsed | New elapsed min / median / max | Median source facts/s |
| --- | ---: | ---: | ---: |
| psycopg | 130.68 s | 133.77 / 134.60 / 135.97 s | 74,292 |
| ATTACH | 50.45 s | 50.00 / 50.21 / 52.21 s | 199,150 |
| postgres_query | 49.51 s | 49.78 / 50.30 / 50.68 s | 198,817 |

Nine full refreshes returned the same 7,704 exact Gold groups. Local FDW parity also passed. Each trial sampled one peak source client connection. Median PostgreSQL container CPU was 18.15 s for psycopg, 11.57 s for ATTACH and 11.39 s for postgres_query. Median extraction calls were 111.03 s with psycopg and about 24.7 s with either native method. Publication remained about 20.4 s, transformation about 2.9 s and explicit quality-rule evaluation about 0.5 s. The original unfiltered physical COUNT took about 0.49–0.50 s in separate PostgreSQL queries. The independent on-demand daily join and aggregation took about 17.5 s in PostgreSQL and 1.4 s in DuckDB under these configurations.

The whole-volume sampled peak expansion was 7.68 GiB. Compare that with 8.79 GiB at 2 GiB memory and 6.09 GiB at 8 GiB memory in the lean-layout tuning runs. Smaller PostgreSQL indexes can reduce source storage while a tighter DuckDB budget still raises total storage through spill.

## Large physical tiers

The four-thread ladder used 8 GiB configured DuckDB memory and a 12 GiB spill cap. Each completed trial verified exact source rows, on-demand SQL, published Gold and the local FDW read. The benchmark preserved the same daily multikey grouping and exact distinct aggregation.

| Physical facts | Verified ATTACH trials | ETL min / median / max | Source heap and indexes | Peak sampled DuckDB spill |
| ---: | ---: | ---: | ---: | ---: |
| 20M | 1 | 94.19 / 94.19 / 94.19 s | 5.52 GiB | 2.20 GiB |
| 30M | 3 | 155.08 / 155.22 / 163.83 s | 8.28 GiB | 7.77 GiB |

The 30M trials published the same 7,704 exact Gold groups. The largest observed sampled process RSS was 8.33 GiB. The largest sampled cgroup footprint was 14.32 GiB. The DuckDB file was about 5.71 GiB and native scratch peaked at 2.85 GiB. Whole-volume expansion reached 22.26 GiB. At this size the PostgreSQL exact distinct query took 38.16–38.73 s, and the equivalent DuckDB query took 0.88–1.18 s. The on-demand joined daily summary took 64.37–65.04 s in PostgreSQL and 3.20–3.51 s in DuckDB.

The initial 50M PostgreSQL heap and indexes occupied 13.79 GiB and seeded in 308.13 s. The first ATTACH ETL failed with `workspace_spill_exhausted` after 232.24 s. The file sampler observed essentially the entire 12 GiB cap, about 4.75 GiB of native scratch, and a minimum of 76.06 GiB free on the monitored filesystem. This identifies a configured spill limit rather than physical disk exhaustion. The retry retains the same workload, four threads and 8 GiB configured memory and raises the spill cap to 22 GiB after checking fresh-runner capacity. One fresh runner had 99.65 GiB free and the initial model admitted 48.42M facts at the higher cap. That attempt stopped before seeding. The refined lean estimate admits 51.64M at the same free space and retains the same disk reserve. Each retry publishes and verifies once per trial, including all five analytical queries and FDW. Three successful ETL trials would yield three samples per query.

### Verified maximum of 50M physical facts

The calibrated 22 GiB retry completed **three full ATTACH refreshes of 50,000,000 physical PostgreSQL facts**. Each trial matched exact PostgreSQL and DuckDB analytics, all 7,704 published Gold groups, and the read-only FDW result. The three trials used four threads, 8 GiB configured DuckDB memory and a fresh target per trial.

| Metric | Measured result |
| --- | ---: |
| Seed including source setup | 434.45 s |
| ETL minimum / median / maximum | 400.54 / 402.80 / 440.10 s |
| Median throughput | 124,133 facts/s |
| Median native extraction | 174.19 s |
| Median transform | 75.24 s |
| Median explicit quality-rule evaluation | 3.87 s |
| Median publication after the last prepared dataset | 131.98 s |
| Peak process RSS / sampled cgroup memory | 8.45 / 14.63 GiB |
| Peak sampled spill / native scratch | 19.17 / 4.75 GiB |
| Published DuckDB size | 9.51 GiB |
| Whole-volume sampled expansion / free space at low point | 42.14 / 57.51 GiB |

PostgreSQL physical COUNT took 3.61–5.38 s as a separate query. Exact COUNT DISTINCT took 115.71–131.57 s in PostgreSQL and 2.51–2.56 s in DuckDB. The on-demand joined daily query took 187.74–193.55 s in PostgreSQL and 8.33–8.47 s in DuckDB. The equivalent FDW reads over precomputed Gold took 70–214 ms. Raw JSONL includes the PostgreSQL I/O and connection counters.

Reproduce this retry with `--millions 50 --threads 4 --memory 8192 --spill 22528 --engines attach --repetitions 3 --query-repetitions 1 --full-only --measured-envelope --omit-change-indexes --timeout 2400` and the common fixture arguments above. Verify capacity in a fresh fixture first. Publication consumed substantial time even after native extraction, and the larger exact aggregation substantially increased spill.

The final assessments found 98.65 GiB free and admitted up to 50.93M under the same 22 GiB spill budget. Both 75M and 100M were excluded. A cross-check using the observed 42.14 GiB whole-volume expansion at 50M, a 35% planning margin, and the configured reserves still requires over 110 GiB for 75M. That is a capacity estimate. Sampled cgroup footprint at 50M also approached the runner's physical RAM. The dedicated-host figures above remain untested beyond 50M.

[Raw JSONL and Docker inventories](results/zero-budget/) · [Baseline, tuning and initial ladder workflow](https://github.com/jumshud-mehdiyev/duckbridge/actions/runs/49757145852) · [Pre-seed rejection](https://github.com/jumshud-mehdiyev/duckbridge/actions/runs/49765974380) · [50M retry workflow](https://github.com/jumshud-mehdiyev/duckbridge/actions/runs/49767123801)
