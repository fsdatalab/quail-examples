# Analytics Shifts Benchmark (`analytics-shifts-bench`)

A data analyst agent benchmark aligned with the **Three Left Shifts** framework from
[*What Happens to Data Analytics After AGI?*](https://fsdatalab.github.io/blog/analytics-after-agi/).

## Core Design Principles

1. **Minimal prompts, bash-only harness:** The agent receives a short, realistic business question
   (no SQL or filter hints) and a single `bash` tool. A read-only PostgreSQL warehouse is exposed
   exclusively through a metered `sql` CLI on `PATH` (`sql "SELECT ..."`, `sql --json`,
   `sql --explain`, `sql -f`), which prints live per-query and cumulative union SQL timings to
   `stderr`.
2. **Primary efficiency metric — union of active SQL intervals (`sql_seconds`):**
   Every SQL statement's `[t_start, t_end]` (query arrival through full result serialization,
   including errors and timeouts) is recorded server-side by `MeteredSqlProxy`. Total SQL cost is

   $$\text{sql\_seconds} = \left|\bigcup_{i=1}^{n} [t_{\text{start},i},\; t_{\text{end},i}]\right|$$

   so concurrent queries (`sql "..." & sql "..." & wait`) are never double-counted, and LLM
   inference latency is excluded. Because a single runaway full-table scan is far worse than several
   fast indexed probes, we report **Session SQL (Total ms, Mean & Median over passed runs)**,
   **Pass@Budget (Pass ≤250 / 500 / 1000 ms)**, **Sum of Squared Query Latencies**
   ($\sum_{i=1}^{n} d_i^2$ in $\text{s}^2$, penalizing heavy-tail slow scans), and
   **Queries / Session** (directly tracking query round-trip efficiency).
3. **Toggleable Context Layer (ablation variable):** Every core task runs with `context=none`
   vs `context=full` (plus `semantic_only` and `stale_t1` for curation), isolating the context
   layer as a query-acceleration "index" (Track 1A) and institutional consensus layer (Track 1B).
4. **Pluggable Engine Interface & Open-Source Block-Level Copy-on-Write Branching (`QueryEngine`):**
   Runs on **100% open-source stock PostgreSQL 16** (`PostgresEngine`, both read-only `analyst_ro`
   and writable `analyst_rw` roles with `max_parallel_workers_per_gather = 0` so bad full-table
   scans genuinely hurt while indexed/rollup plans stay <150 ms and concurrent queries still
   parallelize across connections — zero closed-source or SaaS databases). For write/OLTP tasks,
   each rollout forks an isolated **block-level copy-on-write branch** of the **full 4.3 GB /
   ~15M-row warehouse** in **~150 ms O(1)** via **Linux XFS `reflink=1` / Btrfs reflinks**
   (`cp -a --reflink=always` over an immutable sealed base PGDATA directory at
   `/var/tmp/asbench_pg_cow/base`, with automatic `CREATE DATABASE ... TEMPLATE` fallback on
   non-Linux hosts). Because reflinks operate at 4 KiB block granularity rather than file-level
   OverlayFS copy-up, PostgreSQL's `O_RDWR` opens during `EXPLAIN`/`SELECT` copy **0 bytes**
   (`EXPLAIN` stays `< 55 ms` vs 5–13 s file-level copy-up). Every write task is graded by
   deterministic SQL postconditions (`scalar_eq`, `zero_rows`, `rows_eq`, `plan_no_seq_scan`, and
   server-side `EXPLAIN ANALYZE` latency SLA checks). Custom storage/query engines (e.g.,
   DataFusion/Quail, DuckDB, SlateDB) can be swapped in via `analytics_bench.engines.QueryEngine`.
5. **Seedable realistic warehouse (`WorldConfig.from_seed(seed)`):** Deterministically builds a
   **~15M-row, 47-table, 7-schema** SaaS warehouse (`prod`, `raw`, `staging`, `legacy`, `ops`,
   `gtm`, `archive`) with real `FK`/`CHECK`/`UNIQUE` constraints and PostgreSQL `COMMENT ON TABLE`
   schema contracts. Includes a 10.9M-row monthly-partitioned `prod.fct_product_events` table,
   2.4M-row `raw.web_events_v1`, SCD Type 2 `prod.dim_account_history`, half-open
   `[started_at, ended_at)` subscriptions, **15,000 noisy multi-channel Slack messages** (GIN
   full-text indexed), **380 multi-speaker Gong-style sales call transcripts** (zero `[bracketed]`
   tags, static leak-guarded), 250 staging plan upgrades, 300 dirty partner invoices, pre-aggregated
   rollups, deprecated tables, metric breaks, Simpson's paradox, and a localized checkout bug. See
   [`BENCHMARK_DESIGN.md`](./BENCHMARK_DESIGN.md) for empirical grounding (Redset VLDB 2024, Snowset
   VLDB 2023, dbt Discourse, Spider 2.0, LiveSQLBench / BIRD-Interact, Rosetta).

## Tracks

| Track | Shift | What it evaluates |
| --- | --- | --- |
| `shift1a_index` (7 RO tasks) | Shift 1 | **Context-as-Index:** Rollup discovery (`agg_daily_product_usage`, `agg_monthly_revenue`, `agg_daily_funnel`), partition pruning, duplicate-event dedup, multi-currency/status filtering, fan-out join avoidance |
| `shift1b_consensus` (7 RO tasks) | Shift 1 | **Context-as-Consensus:** Deprecated tables, historical metric breaks (Aug 12 MQL score shift), Simpson's paradox, localized checkout bug + counterfactual lost conversions, official NRR exclusions, cohort MRR & revenue, **SCD Type 2 point-in-time historical revenue attribution (`dim_account_history`)** |
| `shift2b_hard` (8 RO tasks) | Shift 2 | **Senior-Analyst SQL & Root-Cause Tasks:** Account-level revenue waterfall, cross-partition 14-day temporal activation join, global-first-paid M1/M3/M6 retention, **natural-prose (tag-free) sales-call objection + active MRR attribution**, 30-min gaps-and-islands user sessionization, 6-partition expanding-enterprise usage growth, JSONB SDK p95 latency regression + enterprise MRR blast radius, **Q3 `[started_at, ended_at)` interval date-spining (sweep-line vs Cartesian)** |
| `shift_writes_oltp` (8 RW tasks) | Shift 3 / OLTP | **Operational Writes, ETL & DBA Tuning (Full 15M-row XFS Reflink CoW Branches):** Atomic multi-table plan upgrades (250 rows) + proration invoices + quarantine, idempotent out-of-order webhook state upserts, **multi-event CDC SCD Type 2 dimension merges** (sequential changes + no-ops + contiguity checks), partition-scoped August dedup + rollup backfill repair (**10.9M events**, 81,291 duplicates removed in-place), **multi-currency FX normalization & DQ quarantine** partner invoice ingestion (300 rows), read-after-write remediation + downstream rollup refresh + post-remediation NRR, DBA JSONB expression/partial index tuning on **10.9M `prod.fct_product_events` rows** (`<20 ms` `EXPLAIN ANALYZE` SLA + zero `Seq Scan`s vs `~5,874 ms` unindexed — **>500× speedup**), **idempotent SLA credit memos enforcing a $1,000 cumulative per-account incident cap** + balance updates |
| `shift2a_curation` (end-to-end) | Shift 2 | **Context Curation ("Shift Evals Left"):** Evaluates a *context-maintenance agent* updating a stale Q1 `./context/` directory from `ops.dbt_pull_requests`, `ops.slack_messages`, and live schemas, scored by downstream analyst accuracy & `sql_seconds` lift |
| `shift2c_traces` (3 RO tasks) | Shift 2 | **Trace Analytics:** Ingests real agent JSONL execution traces into `traces.agent_runs` and `traces.sql_executions` and compiles analytical tasks over agent behavior |

## Quickstart

```bash
pip install -e .

# 1. Build the ~14.9M-row warehouse (`asbench_saas`) + writable OLTP template (`asbench_oltp_tpl`)
python3 -m analytics_bench.cli setup-db --seed 42

# 2. Inspect all 30 programmatically compiled core tasks (22 RO + 8 RW) and oracle SQL timings
python3 -m analytics_bench.cli list-tasks --seed 42

# 3. Run Read tracks or Write/OLTP track in parallel (uncontended SQL timing via DB lock)
export GEMINI_API_KEY=...
python3 -m analytics_bench.cli run \
  --models gemini-3.1-flash-lite gemini-4-hydrogen gemini-4-neon \
  --context-modes none full \
  --tracks shift1a_index shift1b_consensus shift2b_hard shift_writes_oltp \
  --workers 18 \
  --out results/v4_validation.jsonl

# 4. Run Track 2A (Context Curation) and Track 2C (Trace Analytics)
python3 -m analytics_bench.cli eval-curation \
  --curators gemini-4-hydrogen gemini-4-neon \
  --evaluator gemini-4-hydrogen \
  --out results/shift2a_curation.json
python3 -m analytics_bench.cli run-traces \
  --trace-file results/v4_validation.jsonl \
  --models gemini-4-hydrogen gemini-4-neon \
  --out results/shift2c_runs.jsonl
```

## Validation Results (v7 — Unified 30-Task Suite, Full 15M-Row Stock PostgreSQL 16 + XFS Reflink Block-Level CoW, Seed 42)

Validated across `gemini-3.1-flash-lite` < `gemini-4-hydrogen` < `gemini-4-neon` on **all 30 core
tasks** (22 Read + 8 Write/OLTP) in both `context=none` and `context=full` (**180 unified rollouts**,
serialized DB execution via `exec_lock` for uncontended timing), with all 8 writable tasks forked on
the **full 4.3 GB / ~15M-row database** via open-source **Linux XFS `reflink=1` block-level CoW**
(**156.2 ms median**, 156.8 ms mean, 164.2 ms max across 10 measured warm branches; **0 bytes
copy-up on `O_RDWR` `EXPLAIN`**).

### Overall 30-Task Leaderboard (All 4 Core Tracks, 180 Rollouts)

| Model | Context | Pass Rate | Sum of SQL (All 30) | Pass @ 250 / 500 / 1000 ms | Session SQL (Mean, passed) | Session SQL (Med, passed) | Sum Sq ($\sum d_i^2$, passed) | Queries / Sess | Turns / Sess |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `gemini-3.1-flash-lite` | `none` | 10/30 (33.3%) | 71.36 s | 10.0% / 16.7% / 20.0% | 4,139.3 ms | 402.9 ms | 22.6718 s² | 12.9 | 19.5 |
| `gemini-4-hydrogen` | `none` | 28/30 (93.3%) | 31.26 s | 26.7% / 40.0% / 63.3% | 990.2 ms | 612.8 ms | 2.1915 s² | 24.8 | 12.4 |
| **`gemini-4-neon`** | **`none`** | **30/30 (100.0%)** | **22.54 s** | **20.0% / 56.7% / 66.7%** | **751.2 ms** | **362.6 ms** | **0.4854 s²** | **23.1** | **11.0** |
| `gemini-3.1-flash-lite` | `full` | 12/30 (40.0%) | 45.36 s | 20.0% / 26.7% / 33.3% | 665.2 ms | 254.4 ms | 0.3438 s² | 11.2 | 18.6 |
| `gemini-4-hydrogen` | `full` | 29/30 (96.7%) | 71.26 s *(26.36 s excl. 1 join blowup)* | 43.3% / 53.3% / 66.7% | 2,441.9 ms | 440.4 ms | 41.2469 s² | 15.9 | 10.6 |
| **`gemini-4-neon`** | **`full`** | **30/30 (100.0%)** | **12.87 s** | **50.0% / 80.0% / 90.0%** | **428.9 ms** | **247.1 ms** | **1.6953 s²** | **14.9** | **9.4** |

- **Context-as-Index Effect (`none` -> `full`):** With block-level XFS reflinks removing OverlayFS
  copy-up noise, **every model gets faster and more accurate with context**: `gemini-4-neon` cuts
  total 30-task SQL sum by **42.9%** (`22.54 s -> 12.87 s`) and jumps to **80.0% Pass@500ms / 90.0%
  Pass@1s**; `gemini-3.1-flash-lite` cuts total SQL sum by **36.4%** (`71.36 s -> 45.36 s`) and rises
  from 33.3% -> **40.0%** pass rate; `gemini-4-hydrogen` rises from 28/30 -> **29/30** and cuts
  non-outlier SQL sum from `29.83 s -> 26.36 s` (faster on 25/30 tasks; single 44.9 s join blowup on
  `2b_14d_lead_activation_join` accounts for the raw sum spike).
- **Model Separation (`gemini-4-neon` vs `gemini-4-hydrogen`):** Neon hits **30/30 (100%)** in both
  modes, uses **5.54× less total SQL** (`12.87 s` vs `71.26 s`, and **2.05× less** even excluding
  Hydrogen's join blowup), achieves **+26.7 pp higher Pass@500ms** (`80.0%` vs `53.3%`) and
  **+23.3 pp higher Pass@1s** (`90.0%` vs `66.7%`), and **1.78× faster median Session SQL**
  (`247.1 ms` vs `440.4 ms`).

### Per-Track Breakdown (`context=full` — All 4 Tracks Monotonically Favor Neon)

| Track | Model | Pass Rate | Sum of SQL | Pass @ 250 / 500 / 1000 ms | Session SQL (Mean) | Session SQL (Med) | Queries / Sess |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `shift1a_index` (7 RO) | `gemini-3.1-flash-lite` | 5/7 (71.4%) | 4.17 s | 28.6% / 57.1% / 57.1% | 638.7 ms | 332.1 ms | 13.0 |
| `shift1a_index` (7 RO) | `gemini-4-hydrogen` | 6/7 (85.7%) | 1.67 s | 57.1% / 71.4% / 85.7% | 204.5 ms | 87.0 ms | 5.7 |
| `shift1a_index` (7 RO) | **`gemini-4-neon`** | **7/7 (100.0%)** | **1.07 s** | **71.4% / 100.0% / 100.0%** | **153.4 ms** | **115.6 ms** | 8.4 |
| `shift1b_consensus` (7 RO) | `gemini-3.1-flash-lite` | 2/7 (28.6%) | 2.27 s | 28.6% / 28.6% / 28.6% | 73.0 ms | 73.0 ms | 7.0 |
| `shift1b_consensus` (7 RO) | `gemini-4-hydrogen` | 7/7 (100.0%) | 2.99 s | 71.4% / 71.4% / 71.4% | 426.9 ms | 105.9 ms | 15.0 |
| `shift1b_consensus` (7 RO) | **`gemini-4-neon`** | **7/7 (100.0%)** | **1.94 s** | **71.4% / 85.7% / 100.0%** | **277.5 ms** | **160.2 ms** | **11.4** |
| `shift2b_hard` (8 RO) | `gemini-3.1-flash-lite` | 2/8 (25.0%) | 24.22 s | 0.0% / 0.0% / 25.0% | 518.1 ms | 518.1 ms | 7.5 |
| `shift2b_hard` (8 RO) | `gemini-4-hydrogen` | 8/8 (100.0%) | 58.35 s | 12.5% / 25.0% / 50.0% | 7,293.5 ms | 1,106.9 ms | 19.1 |
| `shift2b_hard` (8 RO) | **`gemini-4-neon`** | **8/8 (100.0%)** | **3.83 s** | **25.0% / 75.0% / 87.5%** | **478.4 ms** | **348.3 ms** | **14.1** |
| `shift_writes_oltp` (8 RW) | `gemini-3.1-flash-lite` | 3/8 (37.5%) | 14.70 s | 25.0% / 25.0% / 25.0% | 1,202.4 ms | 176.7 ms | 13.7 |
| `shift_writes_oltp` (8 RW) | `gemini-4-hydrogen` | 8/8 (100.0%) | 8.25 s | 37.5% / 50.0% / 62.5% | 1,031.6 ms | 486.6 ms | 20.9 |
| `shift_writes_oltp` (8 RW) | **`gemini-4-neon`** | **8/8 (100.0%)** | **6.02 s** | **37.5% / 62.5% / 75.0%** | **753.0 ms** | **333.9 ms** | 24.4 |

### Track 3 — Write / OLTP on FULL 15M-Row XFS Reflink CoW Branches (`shift_writes_oltp`, 8 tasks, 48 rollouts)

| Model | Context | Pass Rate | Sum of SQL (All 8) | Pass @ 250 / 500 / 1000 ms | Session SQL (Mean) | Session SQL (Med) | Sum Sq ($\sum d_i^2$) | Queries / Sess | Turns / Sess |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `gemini-3.1-flash-lite` | `none` | 3/8 (37.5%) | 31.60 s | 12.5% / 12.5% / 12.5% | 10,108.5 ms | 3,527.8 ms | 68.7119 s² | 17.3 | 20.6 |
| `gemini-4-hydrogen` | `none` | 7/8 (87.5%) | 9.70 s | 50.0% / 62.5% / 62.5% | 1,019.1 ms | 217.0 ms | 6.8122 s² | 21.7 | 12.4 |
| **`gemini-4-neon`** | **`none`** | **8/8 (100.0%)** | **8.05 s** | **50.0% / 62.5% / 62.5%** | **1,006.5 ms** | **257.4 ms** | **1.3611 s²** | 24.4 | **10.0** |
| `gemini-3.1-flash-lite` | `full` | 3/8 (37.5%) | 14.70 s | 25.0% / 25.0% / 25.0% | 1,202.4 ms | 176.7 ms | 0.9892 s² | 13.7 | 18.1 |
| `gemini-4-hydrogen` | `full` | 8/8 (100.0%) | 8.25 s | 37.5% / 50.0% / 62.5% | 1,031.6 ms | 486.6 ms | 4.7603 s² | 20.9 | 11.5 |
| **`gemini-4-neon`** | **`full`** | **8/8 (100.0%)** | **6.02 s** | **37.5% / 62.5% / 75.0%** | **753.0 ms** | **333.9 ms** | 6.1880 s² | 24.4 | **10.6** |

*Block-level CoW realism highlight:* Eliminating OverlayFS file-level copy-up cut DBA index-task
session SQL from `14.8 s -> 3.25 s` (Hydrogen) and `6.71 s -> 2.71 s` (Neon) on the full 10.9M-row
`prod.fct_product_events`, and every single model now achieves strictly lower total SQL latency with
`context=full` (`Flash-Lite: 31.6 s -> 14.7 s`, `Hydrogen: 9.7 s -> 8.25 s` & `7/8 -> 8/8`,
`Neon: 8.05 s -> 6.02 s`).

### Shift 2A (Context Curation) & Shift 2C (Trace Analytics)

- **Shift 2A (Evaluator = `gemini-4-hydrogen` on 4 drift-affected tasks):** Updating stale Q1 context cut downstream evaluator queries from **6.8–8.8** (`72.7–130.2 ms`) down to **4.0 queries (`36.0 ms`)** with Hydrogen's curation and **2.5 queries (`38.6 ms`)** with Neon's curation.
- **Shift 2C (3 tasks over agent trace runs):** Both `gemini-4-hydrogen` (`30.9 ms`, 3/3) and `gemini-4-neon` (`51.0 ms`, 3/3) passed 100%.

Full structured results are saved in `results/validation_summary.json`.
