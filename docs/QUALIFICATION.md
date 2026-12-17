# Feature-freeze qualification

The review covered configuration and SQL validation, Raw extractors, checkpoints, transformation stages, native and metadata transactions, execution claims and scheduling, scratch handling, connections, and Gold serving. See the [production adoption guide](../PRODUCTION_ADOPTION.md) for the adoption sequence and topology limits.

## Prioritized findings

| Priority | Verified finding | Resolution or residual risk |
| --- | --- | --- |
| High | Readers can retain a native lock after COMMIT by enabling the FDW's USERSET retention parameter. | Stock FDW remains unsuitable where reader session policy cannot be enforced. A role default is insufficient. |
| High | A configured extension artifact could be a FIFO, stalling the parent before the child timeout applied. | Require a regular file, cap the copy at 128 MiB, then verify the staged copy's digest. Regression covers a FIFO. |
| High | At 10M, the candidate exceeded the initial 384 MiB spill budget at 256 MiB RAM. | A higher memory setting fit this synthetic workload. Preserve resource limits and size for the actual data and host. |
| Medium | Standard psycopg extraction executed a native insertion per row. | Share typed bounded batch inserts with the checkpointed path. Measure unusually wide rows separately. |
| Medium | The worker buffered the full queue even when most requests were ineligible. | Use a 100-row server-side cursor and stop at the first eligible request. PostgreSQL still evaluates the ordered queue. |
| Medium | Custom SQL quality could return an oversized multirow result. Step metrics omitted quality execution. | Limit the outer result to two rows to detect invalid cardinality. Include rule duration in step metrics. Trusted SQL can still be expensive. |
| Medium | Disk and spill exhaustion could appear as generic or memory failures. | Classify known quota and DuckDB spill errors with sanitized codes. Physical full-volume recovery remains unqualified. |

The native worker stages a private file and imports it into the main workspace's temporary stage before transformations. This adds scratch and a copy, and publication writes another durable version. The boundary keeps credentials and extension privileges away from transformation SQL. No lower-copy variant was qualified. Controlled reruns must include an already populated destination before drawing conclusions about replacement or WAL amplification.

## Failure evidence

- A real 32 MiB memory and zero-spill workload failed on a high-cardinality exact distinct query and retained 12 prior Gold rows and the original receipt.
- A PostgreSQL login with a one-session limit rejected ETL while a fixture session occupied the slot. A separate loopback connection-refusal drill also retained 12 Gold rows, the incremental checkpoint and the receipt.
- Subprocess termination at Raw and Silver phase entry preserved previous tables and publication markers. Workspace initialization classified the interrupted attempt as abandoned. Existing tests cover active native extraction termination, pre-commit failure, checkpoint rollback, metadata loss, lost commit acknowledgement and reader retry exhaustion. A kill at every internal execution point was not tested.
- An injected PostgreSQL migration statement failure rolled back its DDL. A second drill killed the migrator while the database was executing a statement after CREATE TABLE. Once the abandoned PostgreSQL session closed, neither the table nor a migration ledger entry existed. Migrations 001–004 remained applied.
- Restoring a quiescent DuckDB file and a PostgreSQL dump preserved all 12 Gold rows, one nonempty incremental checkpoint, and native and control receipts. Repeating the original request returned the same run ID and created no publication. Physical ENOSPC and mismatched backup pairs remain unqualified.

## Security and deployment

The native extension build pins source commits and verifies the staged digest. The signed production profile remains blocked. The Cloud CONNECT proxy returned HTTP 403 for the pinned extension endpoint before reaching the upstream, so no signed binary was qualified. The local reviewed build remains explicit opt-in, with unsigned loading scoped to the helper. The helper runs under the invoking OS account, so scope its service environment and secrets accordingly.

The pinned FDW retention parameter is USERSET. An administrator default does not remove the analyst's ability to override it. The integration test explicitly revoked SET on the parameter from PUBLIC and the analyst could still enable retention. A reviewed superuser-only build with retention disabled remains experimental and needs the same direct/pooled cancellation and recovery tests. The trusted registrar, scoped grants, and read-only server and mount protect file integrity. See the [Gold serving guide](SERVING.md) for the separately qualified tuple.

## Scale benchmark

The later physical event workload has its own fixture, methodology and measurements. Its results should be compared within that workload. [Physical PostgreSQL event benchmark](../examples/benchmark/large_scale/README.md) · [Raw measurements and capacity assessment](../examples/benchmark/large_scale/results/README.md)

The shared Linux amd64 Cloud host exposed three logical CPUs and an 8 GiB memory cgroup. The workload runs two EXACT Raw extracts, a Silver projection and a Gold dimension join with 29 groups, grouped sums and exact distinct customer counts. All completed trials at each scale returned identical ordered Gold digests. The 1M facts used a 104.3 MiB PostgreSQL heap. The 10M facts used a deterministic server-side view and a physical dimension, so they do not measure 10M-row heap I/O.

Throughput is fact rows divided by elapsed time through native commit. RSS is the ETL parent high-water mark. DuckDB memory is sampled at step and batch boundaries. File sizes are sampled every 100 ms. PostgreSQL block read/hit and temporary bytes are database counter deltas. The instrumented profile records whole-container CPU time, including monitoring. Each trial uses a fresh destination and uncontrolled OS/PG caches. No controlled cold-cache or storage-throughput benchmark was run.

The 10M run with 256 MiB RAM and 384 MiB spill stopped with spill exhaustion. Successful 10M trials used 1536 MiB memory and 192 MiB spill. The final native file reached 126 MiB, implying roughly 630 MiB at 50M if that shape scales linearly. The fixture had at most about 0.65 GiB free around the runnable profile, with additional scratch and spill already measured. This earlier feature-freeze campaign stopped at 10M. A later campaign qualified 50M physical rows under a different workload and resource budget. [Paired physical results](../examples/benchmark/large_scale/performance-qualification.md)

The earlier pinned FDW profile at 1M and four readers measured lookup p95 of 93 ms and grouped-query p95 of 2.81 s, versus 65 ms for direct native grouping. FDW pushed filters and ungrouped aggregates and performed the grouped aggregation in PostgreSQL. The regression suite rechecks bounded writer exit, reader preservation, and release after transaction end or cancellation. This does not establish availability during simultaneous ETL and analytics. [Gold serving measurements](SERVING.md)

| Facts | Source | Engine / transform | Commit time, two trials (s) | Throughput range (facts/s) | Peak process RSS (MiB) |
| ---: | --- | --- | --- | --- | ---: |
| 1M | Heap | ATTACH / STANDARD | 2.83, 2.46 | 353k–407k | 297 |
| 1M | Heap | postgres_query / STANDARD | 2.54, 2.29 | 394k–436k | 299 |
| 1M | Heap | psycopg / STANDARD | 7.84, 7.89 | 127k–128k | 305 |
| 1M | Heap | ATTACH / DATE_BATCH projection | 2.65, 2.59 | 377k–387k | 312 |
| 10M | View | ATTACH / STANDARD | 19.91, 24.22 | 413k–502k | 1657 |
| 10M | View | postgres_query / STANDARD | 27.86, 20.47 | 359k–488k | 1657 |
| 10M | View | psycopg / STANDARD | 82.25, 82.96 | 121k–122k | 1665 |

At 1M the facts stage measured 1.33–1.82 s on the two native engines and 7.05–7.28 s with psycopg. The STANDARD Silver projection took 48–94 ms. DATE_BATCH projection took 166–218 ms and grew the native file from 16.3 to 23.3 MiB. It preserved the exact digest but showed no consistent end-to-end speedup or RSS reduction. Retain STANDARD for this shape.

At 10M the native facts stage took 13.05–17.31 s, the psycopg stage took 75.77–76.54 s, Silver took 0.71–3.75 s and Gold took 0.37–1.06 s. Final commit took 71–107 ms. Native scratch peaked at 60.9 MiB, sampled spill at 118.8 MiB, WAL at 0.50 MiB, and step-boundary DuckDB memory at 1536 MiB. The native worker peaked at 210 MiB RSS separately. At 1M there was no sampled spill. PostgreSQL database counter deltas were about 20.6k–34.0k blocks read at 1M and 0–223 at 10M with no reported PostgreSQL temporary bytes. These are PostgreSQL block statistics, not physical disk throughput.

The 1M instrumented profile recorded 4.5–5.5 PostgreSQL container CPU seconds on native extraction and 10.4–10.7 on psycopg. An additional instrumented 10M ATTACH trial finished in 20.58 s with 40.48 PostgreSQL container CPU seconds. Its repeated Gold lookup in the open native reader had 1.50 ms p95, including the first lookup. Read timings target the 29-row Gold output.

A separate, read-only query in the 10M instrumented fixture pre-aggregated facts by customer before joining the unique customer dimension. Exact result equality was verified. The grouped SELECT took 125 ms in its original form and 54 ms after pre-aggregation. The unique dimension and group/key relationship are prerequisites. This is a single warm-sequence measurement and the second query can reuse cached blocks. No runtime rewrite was deployed. Transfer this only after checking join cardinality, NULL and unmatched-key semantics, and exact result equivalence on the actual query.

Earlier source-activity samples included PostgreSQL parallel workers. A follow-up ATTACH run on the 1M heap distinguished one client connection from two parallel workers using PostgreSQL backend types. This separation is in the retained benchmark script.

Raw observations include per-step durations, digests, throughput, CPU, source activity, RSS and sampled storage. [Measurement data](../examples/benchmark/qualification-results.jsonl) · [Reproduction script](../examples/benchmark/qualification.py)
