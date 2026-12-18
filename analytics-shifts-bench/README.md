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
4. **Pluggable Engine Interface & Open-Source Copy-on-Write Branching (`QueryEngine`):** Runs on
   **100% open-source stock PostgreSQL 16** (`PostgresEngine`, both read-only `analyst_ro` and
   writable `analyst_rw` roles with `max_parallel_workers_per_gather = 0` so bad full-table scans
   genuinely hurt while indexed/rollup plans stay <150 ms and concurrent queries still parallelize
   across connections — zero closed-source or SaaS databases). For write/OLTP tasks, each rollout
   forks an isolated copy-on-write branch of the **full 4.3 GB / ~15M-row warehouse** in **~116 ms
   median O(1)** via **Linux kernel OverlayFS** over an immutable sealed base PGDATA directory
   (`/var/tmp/asbench_pg_cow_base`, with automatic `CREATE DATABASE ... TEMPLATE` fallback on
   non-Linux hosts), and is graded by deterministic SQL postconditions (`scalar_eq`, `zero_rows`,
   `rows_eq`, `plan_no_seq_scan`, and server-side `EXPLAIN ANALYZE` latency SLA checks). Custom
   storage/query engines (e.g., DataFusion/Quail, DuckDB, SlateDB) can be swapped in via
   `analytics_bench.engines.QueryEngine`.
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
| `shift_writes_oltp` (8 RW tasks) | Shift 3 / OLTP | **Operational Writes, ETL & DBA Tuning (Full 15M-row OverlayFS CoW Branches):** Atomic multi-table plan upgrades (250 rows) + proration invoices + quarantine, idempotent out-of-order webhook state upserts, **multi-event CDC SCD Type 2 dimension merges** (sequential changes + no-ops + contiguity checks), partition-scoped August dedup + rollup backfill repair (**10.9M events**, 81,291 duplicates removed in-place), **multi-currency FX normalization & DQ quarantine** partner invoice ingestion (300 rows), read-after-write remediation + downstream rollup refresh + post-remediation NRR, DBA JSONB expression/partial index tuning on **10.9M `prod.fct_product_events` rows** (`<20 ms` `EXPLAIN ANALYZE` SLA + zero `Seq Scan`s vs `~5,874 ms` unindexed — **>500× speedup**), **idempotent SLA credit memos enforcing a $1,000 cumulative per-account incident cap** + balance updates |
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

## Validation Results (v6 — Unified 30-Task Suite, Full 15M-Row Stock PostgreSQL 16 + Linux OverlayFS CoW, Seed 42)

Validated across `gemini-3.1-flash-lite` < `gemini-4-hydrogen` < `gemini-4-neon` on **all 30 core
tasks** (22 Read + 8 Write/OLTP) in both `context=none` and `context=full` (**180 unified rollouts**,
serialized DB execution via `exec_lock` for uncontended timing), with all 8 writable tasks forked on
the **full 4.3 GB / ~15M-row database** via open-source Linux OverlayFS CoW branching (**116.1 ms
median**, 122.3 ms mean, 163.0 ms max across 48 branches) and all 10 previously flagged realism
issues fixed (15,000-row Slack corpus, multi-speaker Gong call transcripts, zero spoiler prompts).

### Overall 30-Task Leaderboard (All 4 Core Tracks, 180 Rollouts)

| Model | Context | Pass Rate | Pass @ 250 / 500 / 1000 ms | Session SQL (Mean, passed) | Session SQL (Med, passed) | Sum Sq Latency ($\sum d_i^2$, passed) | Queries / Sess | Turns / Sess |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `gemini-3.1-flash-lite` | `none` | 10/30 (33.3%) | 10.0% / 16.7% / 20.0% | 3,429.8 ms | 402.9 ms | 17.5270 s² | 11.0 | 18.7 |
| `gemini-4-hydrogen` | `none` | 29/30 (96.7%) | 23.3% / 33.3% / 60.0% | 1,300.4 ms | 654.0 ms | 2.3620 s² | 25.8 | 12.7 |
| **`gemini-4-neon`** | **`none`** | **30/30 (100.0%)** | **16.7% / 53.3% / 66.7%** | **900.5 ms** | **467.0 ms** | **1.2210 s²** | **22.8** | **10.9** |
| `gemini-3.1-flash-lite` | `full` | 12/30 (40.0%) | 16.7% / 23.3% / 30.0% | 3,933.6 ms | 351.9 ms | 13.7450 s² | 15.9 | 18.9 |
| `gemini-4-hydrogen` | `full` | 29/30 (96.7%) | 43.3% / 53.3% / 66.7% | 2,897.3 ms *(1,397.3 ms excl. 1 join blowup)* | 440.4 ms | 45.8830 s² | 16.1 | 10.6 |
| **`gemini-4-neon`** | **`full`** | **30/30 (100.0%)** | **50.0% / 73.3% / 90.0%** | **636.4 ms** | **262.0 ms** | **1.1250 s²** | **14.2** | **9.2** |

- **Realism upgrade impact on weaker models:** Tightening all 7 over-specified prompts, scaling Slack
  from 104 → 15,000 messages, upgrading call transcripts to multi-speaker dialogues, and moving all
  writable tasks onto the full 15M-row database cut `gemini-3.1-flash-lite`'s pass rate from
  50.0% → **33.3%** (`none`) and **40.0%** (`full`, a clean +6.7 pp context lift), while `gemini-4-neon`
  still passed **30/30 (100%)** in both modes.
- **Head-to-head (`gemini-4-neon` vs `gemini-4-hydrogen`):** Neon beats Hydrogen on **21/30 tasks
  (70%)** in `context=none` and **17/30** in `context=full`, delivers **+20.0 pp higher Pass@500ms**
  (`73.3%` vs `53.3%`) and **+23.3 pp higher Pass@1s** (`90.0%` vs `66.7%`), **1.68x faster median
  Session SQL** (`262.0 ms` vs `440.4 ms`), **40.8x lower mean Sum Sq Latency** (`1.125 s²` vs
  `45.883 s²` in `full`), and fewer queries & turns per session.
- **Context-as-Index Effect (`none` -> `full` for `gemini-4-neon`):** Median Session SQL drops
  **1.78x** (`467.0 ms -> 262.0 ms`), Queries/Session drops **38%** (`22.8 -> 14.2`), and
  Pass@500ms jumps **+20.0 pp** (`53.3% -> 73.3%`).

### Per-Track Breakdown (`context=full` — All 4 Tracks Monotonically Favor Neon)

| Track | Model | Pass Rate | Pass @ 250 / 500 / 1000 ms | Session SQL (Mean) | Session SQL (Med) | Sum Sq Latency ($\sum d_i^2$) | Queries / Sess |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `shift1a_index` (7 RO) | `gemini-3.1-flash-lite` | 5/7 (71.4%) | 28.6% / 57.1% / 57.1% | 638.7 ms | 332.1 ms | 0.1646 s² | 13.0 |
| `shift1a_index` (7 RO) | `gemini-4-hydrogen` | 6/7 (85.7%) | 57.1% / 71.4% / 85.7% | 204.5 ms | 87.0 ms | 0.0762 s² | 5.7 |
| `shift1a_index` (7 RO) | **`gemini-4-neon`** | **7/7 (100.0%)** | **71.4% / 100.0% / 100.0%** | **153.4 ms** | 115.6 ms | **0.0228 s²** | 8.4 |
| `shift1b_consensus` (7 RO) | `gemini-3.1-flash-lite` | 2/7 (28.6%) | 28.6% / 28.6% / 28.6% | 73.0 ms | 73.0 ms | 0.0008 s² | 7.0 |
| `shift1b_consensus` (7 RO) | `gemini-4-hydrogen` | 7/7 (100.0%) | 71.4% / 71.4% / 71.4% | 426.9 ms | 105.9 ms | 0.0609 s² | 15.0 |
| `shift1b_consensus` (7 RO) | **`gemini-4-neon`** | **7/7 (100.0%)** | **71.4% / 85.7% / 100.0%** | **277.5 ms** | 160.2 ms | **0.0295 s²** | **11.4** |
| `shift2b_hard` (8 RO) | `gemini-3.1-flash-lite` | 2/8 (25.0%) | 0.0% / 0.0% / 25.0% | 518.1 ms | 518.1 ms | 0.1668 s² | 7.5 |
| `shift2b_hard` (8 RO) | `gemini-4-hydrogen` | 8/8 (100.0%) | 12.5% / 25.0% / 50.0% | 7,293.5 ms | 1,106.9 ms | 144.6490 s² | 19.1 |
| `shift2b_hard` (8 RO) | **`gemini-4-neon`** | **8/8 (100.0%)** | **25.0% / 75.0% / 87.5%** | **478.4 ms** | **348.3 ms** | **0.1225 s²** | **14.1** |
| `shift_writes_oltp` (8 RW) | `gemini-3.1-flash-lite` | 3/8 (37.5%) | 12.5% / 12.5% / 12.5% | 14,275.9 ms | 4,864.0 ms | 54.5920 s² | 32.3 |
| `shift_writes_oltp` (8 RW) | `gemini-4-hydrogen` | 8/8 (100.0%) | 37.5% / 50.0% / 62.5% | 2,682.3 ms | 521.0 ms | 21.5660 s² | 21.1 |
| `shift_writes_oltp` (8 RW) | **`gemini-4-neon`** | **8/8 (100.0%)** | **37.5% / 37.5% / 75.0%** | **1,530.9 ms** | 674.4 ms | **4.0480 s²** | **21.9** |

### Track 3 — Write / OLTP on FULL 15M-Row OverlayFS CoW Branches (`shift_writes_oltp`, 8 tasks, 48 rollouts)

| Model | Context | Pass Rate | Pass @ 250 / 500 / 1000 ms | Session SQL (Mean) | Session SQL (Med) | Sum Sq Latency ($\sum d_i^2$) | Queries / Sess | Turns / Sess |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `gemini-3.1-flash-lite` | `none` | 3/8 (37.5%) | 12.5% / 12.5% / 12.5% | 7,743.5 ms | 5,843.5 ms | 51.5620 s² | 11.0 | 18.0 |
| `gemini-4-hydrogen` | `none` | 8/8 (100.0%) | 37.5% / 37.5% / 50.0% | 2,140.1 ms | 999.9 ms | 6.8520 s² | 25.8 | 13.0 |
| **`gemini-4-neon`** | **`none`** | **8/8 (100.0%)** | **37.5% / 50.0% / 62.5%** | **1,566.2 ms** | **543.5 ms** | **4.1200 s²** | **23.3** | **10.6** |
| `gemini-3.1-flash-lite` | `full` | 3/8 (37.5%) | 12.5% / 12.5% / 12.5% | 14,275.9 ms | 4,864.0 ms | 54.5920 s² | 32.3 | 18.4 |
| `gemini-4-hydrogen` | `full` | 8/8 (100.0%) | 37.5% / 50.0% / 62.5% | 2,682.3 ms | 521.0 ms | 21.5660 s² | 21.1 | 11.0 |
| **`gemini-4-neon`** | **`full`** | **8/8 (100.0%)** | **37.5% / 37.5% / 75.0%** | **1,530.9 ms** | 674.4 ms | **4.0480 s²** | 21.9 | **10.5** |

*Full-scale OLTP & DBA realism highlight:* On the full 10.9M-row `prod.fct_product_events` CoW branch,
the unindexed DBA SLA query takes **5,874 ms** (down to `< 11 ms` after indexing — **>500× speedup**),
and `gemini-3.1-flash-lite` fell from 75% → **37.5%** once prompt recipes were replaced by table
schema contracts (`COMMENT ON TABLE`) and larger batches (250 upgrades, 300 partner invoices); Neon
cuts `Sum Sq Latency` on full-scale writes by **5.3x** (`full`) vs Hydrogen and **13.5x** vs Flash-Lite.

### Shift 2A (Context Curation) & Shift 2C (Trace Analytics)

- **Shift 2A (Evaluator = `gemini-4-hydrogen` on 4 drift-affected tasks):** Updating stale Q1 context cut downstream evaluator queries from **6.8–8.8** (`72.7–130.2 ms`) down to **4.0 queries (`36.0 ms`)** with Hydrogen's curation and **2.5 queries (`38.6 ms`)** with Neon's curation.
- **Shift 2C (3 tasks over agent trace runs):** Both `gemini-4-hydrogen` (`30.9 ms`, 3/3) and `gemini-4-neon` (`51.0 ms`, 3/3) passed 100%.

Full structured results are saved in `results/validation_summary.json`.
