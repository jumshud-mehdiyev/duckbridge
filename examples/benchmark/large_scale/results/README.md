# Physical event benchmark evidence

The [benchmark procedure](../README.md) describes resource limits, SQL workloads and how to reproduce these measurements. The raw JSONL contains ETL stage timings, PostgreSQL database and container counters, native and child RSS, sampled cgroup memory, workspace sizes, query timings, and deterministic Gold digests. Each row in the ETL summary covers publication through writer close.

## Capacity decision

| Environment | CPU | Memory | Free disk at assessment | Largest listed scale admitted by storage estimate |
| --- | --- | --- | --- | --- |
| Shared Codex workspace | Three logical CPUs, cgroup quota of two | 9.73 GiB physical, 8 GiB cgroup limit | About 31 MiB | None |
| GitHub Actions benchmark runner | Four logical CPUs, no finite cgroup CPU quota reported | 15.61 GiB physical, no finite cgroup memory limit reported | 81.91 GiB at the 1M assessment | 10M |

The shared workspace ran validation and the capacity check only. Physical PostgreSQL 15.20, DuckDB 2.0.1 and the optional FDW 2.0.2/libduckdb 2.0.1 ran in isolated CI fixtures. The runner job has a 45-minute limit and each ETL child has a 900-second watchdog. The 50M, 100M, 300M, 500M and 1B profiles exceed the runner's planning envelope.

The original 1M qualification and first 10M attempt came from commit `4136959`. The higher-budget pilot came from commit `c1f279c`. [Original benchmark run](https://github.com/jumshud-mehdiyev/duckbridge/actions/runs/49744955230) · [Retry workflow and artifacts](https://github.com/jumshud-mehdiyev/duckbridge/actions/runs/49747694101)

## Methodology notes

The PostgreSQL source manifest records heap and index bytes, estimated table statistics, and server settings. Execution counts come from exact source SQL. The physical event heap, its indexes and relation overhead totaled 342.7 MiB at 1M and 3.35 GiB at 10M. The 1M build took 12.30 s. The first 10M build took 115.66 s separately from ETL. The source settings in the manifest reflect the fixture management session. On-demand PostgreSQL SQL uses read-only transactions, 32 MiB work memory per operation, and a single backend. The extraction PIDs and parallel workers are sampled separately. All ETL trials used uncontrolled caches. Repeated analytical queries reused their connection and there was no controlled cold-cache measurement.


## Qualified 1M profile

Three independent repetitions per engine published identical ordered Gold with **7,704 groups and 1,000,000 facts**, with raw sample parity for timestamps, canonical UUID projections, decimals, NULLs and payload. All values below use the original 1M qualification preserved in [physical-1m.jsonl](physical-1m.jsonl). The host used two DuckDB threads, configured 1 GiB memory and 1 GiB spill. Stage times measure instrumented calls and are not additive.

| Full refresh | ETL min / median / max | Median facts/s | Median extraction | Peak parent RSS | Peak sampled cgroup memory |
| --- | ---: | ---: | ---: | ---: | ---: |
| psycopg | 18.47 / 18.55 / 19.09 s | 53,906 | 14.85 s | 851.6 MiB | 2,586.8 MiB |
| ATTACH | 9.02 / 9.10 / 9.11 s | 109,893 | 5.29 s | 846.1 MiB | 2,577.7 MiB |
| postgres_query | 8.87 / 8.88 / 9.12 s | 112,590 | 5.18 s | 843.4 MiB | 2,569.0 MiB |

Each full refresh sampled a maximum of one source client connection. Median source-container CPU was 2.96 s for psycopg and 2.10 s for both native engines. The 199.5 MiB final database was identical in size across methods. Both native methods used up to 100 MiB of sampled private scratch. Sampled DuckDB spill was zero in all full refreshes. Peak parent RSS, native child peak RSS, and sampled in-engine memory are distinct counters in JSONL. Median explicit rule evaluation was 51–59 ms, transform calls took 257–272 ms, and publication after the last prepared dataset took 3.03–3.22 s.

| Change workload | Actual streamed facts | Final facts | End-to-end min / median / max |
| --- | ---: | ---: | ---: |
| Incremental 0.1% | 1,000 | 1,000,500 | 2.31 / 2.42 / 2.42 s |
| Incremental 1% | 10,000 | 1,005,000 | 2.52 / 2.61 / 2.63 s |
| Incremental 5% | 50,000 | 1,025,000 | 3.28 / 3.41 / 3.42 s |
| Static/mutable with 1% changes | 55,000 | 1,005,000 | 3.46 / 3.50 / 3.84 s |

Each change workload ran three times and verified its full published result against PostgreSQL. The 0.1% pre-commit fault preserved the Raw count, exact Gold digest, prior publication ID, receipt count and checkpoint. The next attempt published the expected 1,000,500 facts. Change-only extraction still rebuilds downstream Silver and Gold. The final DuckDB files reached 298–303 MiB across change cases.

| 1M on-demand analytical SQL | PostgreSQL median | DuckDB median |
| --- | ---: | ---: |
| COUNT | 61.93 ms | 0.98 ms |
| Filtered aggregate | 123.18 ms | 3.58 ms |
| Grouped aggregate | 253.57 ms | 4.88 ms |
| Exact COUNT DISTINCT | 1,650.42 ms | 45.80 ms |
| Joined daily summary | 2,125.24 ms | 162.01 ms |

Nine samples per engine/query produced exact equality. Direct reads of published Gold took a median of 15.42 ms across the nine full-refresh verifications. The FDW equivalent took a median of 25.88 ms across nine separately sampled executions and returned the same Gold rows. The FDW fixture verified foreign table catalog storage with no physical filenode.

## 10M pilot

The first 10M pilot seeded the physical heap successfully and passed the disk capacity check. At 1.5 GiB configured DuckDB memory and 2 GiB spill, the psycopg full-refresh attempt stopped with `workspace_spill_exhausted`. It produced no end-to-end timing or successful publication. The [failed pilot JSONL](physical-10m-spill-failure.jsonl) is retained. The follow-up used a fresh fixture with 4 GiB memory, an 8 GiB spill cap and the same two DuckDB threads.

The [bounded retry](physical-10m.jsonl) completed all three full-refresh engines once on 4 logical CPUs and 15.33 GiB physical RAM. It started with 85.12 GiB free disk and seeded in 78.38 s. It verified **10,000,000 physical facts** and the same 7,704 Gold groups across PostgreSQL, the three DuckBridge publications, and the local FDW read.

| Full refresh | ETL | Facts/s | Peak parent RSS | Peak sampled cgroup memory | Peak sampled spill |
| --- | ---: | ---: | ---: | ---: | ---: |
| psycopg | 130.68 s | 76,520 | 4,421 MiB | 8,327 MiB | 1,121 MiB |
| ATTACH | 50.45 s | 198,204 | 4,314 MiB | 8,184 MiB | 1,143 MiB |
| postgres_query | 49.51 s | 201,981 | 4,381 MiB | 8,135 MiB | 1,145 MiB |

The published DuckDB file was about 1.90 GiB. Native extraction sampled about 975 MiB of private scratch. Source WAL directory occupancy was 1.00 GiB. Each ETL run sampled at most one source client connection. A single PostgreSQL on-demand joined daily aggregation took 16.61 s and the equivalent DuckDB query took 1.48 s. The verified FDW read over the published Gold took 38.80 ms. The 10M retry used one trial per engine and a different memory envelope from 1M. Use it as a scale check without inferring repeatability or a scaling curve.

To repeat the higher-budget pilot, add `--millions 10 --repetitions 1 --threads 2 --memory 4096 --spill 8192 --full-only` to the benchmark command. The measured 10M heap and index footprint of about 3.35 GiB and the published DuckDB file of about 1.90 GiB are sizing inputs. The [larger-server proposals](../README.md#capacity-and-scale-progression) retain additional space for scratch, temporary files, WAL and staging. Recheck those margins before each scale increase.

## Failures and recovery

A first CI attempt stopped during seed binding because the literal modulo operators needed escaping for psycopg. The shell pipeline also masked the process exit. Both were corrected before the benchmark used for this report. A later preliminary attempt published matching 1M Gold results using each extraction engine, then failed the rollback setup because the harness reused an execution ID. The [partial output](initial-1m-attempt.jsonl) is retained apart from the completed workload. The harness now generates a unique ID for every execution attempt.
