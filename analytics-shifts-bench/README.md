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
4. **Pluggable Engine Interface (`QueryEngine`):** Starts with `PostgresEngine` (PostgreSQL 16,
   both read-only `analyst_ro` and writable `analyst_rw` roles with
   `max_parallel_workers_per_gather = 0` to mirror real shared-DB DBA guardrails so bad full-table
   scans genuinely hurt while indexed/rollup plans stay <150 ms and concurrent queries still
   parallelize across connections). For write/OLTP tasks, each rollout runs on an isolated database
   cloned from `asbench_oltp_tpl` (`CREATE DATABASE ... TEMPLATE`) and is graded by deterministic
   SQL postconditions (`scalar_eq`, `zero_rows`, `rows_eq`, `plan_no_seq_scan`, and server-side
   `EXPLAIN ANALYZE` latency SLA checks). Custom storage/query engines (e.g., DataFusion/Quail,
   DuckDB, SlateDB) can be swapped in via `analytics_bench.engines.QueryEngine`.
5. **Seedable realistic warehouse (`WorldConfig.from_seed(seed)`):** Deterministically builds a
   **~14.9M-row, 47-table, 7-schema** SaaS warehouse (`prod`, `raw`, `staging`, `legacy`, `ops`,
   `gtm`, `archive`) plus a compact writable operational template DB (`asbench_oltp_tpl`, ~1.4M
   rows with real `FK`/`CHECK`/`UNIQUE` constraints). Includes a 10.9M-row monthly-partitioned
   `prod.fct_product_events` table, SCD Type 2 `prod.dim_account_history`, half-open
   `[started_at, ended_at)` subscriptions, pre-aggregated rollups, deprecated tables, metric
   breaks, Simpson's paradox, a localized checkout conversion bug, and natural-prose Slack/dbt-PR/
   sales-call tables (zero `[bracketed]` tags, static leak-guarded). See
   [`BENCHMARK_DESIGN.md`](./BENCHMARK_DESIGN.md) for the empirical grounding and task-by-task
   justification (Redset VLDB 2024, Snowset VLDB 2023, dbt Discourse, Spider 2.0, LiveSQLBench /
   BIRD-Interact, Rosetta).

## Tracks

| Track | Shift | What it evaluates |
| --- | --- | --- |
| `shift1a_index` (7 RO tasks) | Shift 1 | **Context-as-Index:** Rollup discovery (`agg_daily_product_usage`, `agg_monthly_revenue`, `agg_daily_funnel`), partition pruning, duplicate-event dedup, multi-currency/status filtering, fan-out join avoidance |
| `shift1b_consensus` (7 RO tasks) | Shift 1 | **Context-as-Consensus:** Deprecated tables, historical metric breaks (Aug 12 MQL score shift), Simpson's paradox, localized checkout bug + counterfactual lost conversions, official NRR exclusions, cohort MRR & revenue, **SCD Type 2 point-in-time historical revenue attribution (`dim_account_history`)** |
| `shift2b_hard` (8 RO tasks) | Shift 2 | **Senior-Analyst SQL & Root-Cause Tasks:** Account-level revenue waterfall, cross-partition 14-day temporal activation join, global-first-paid M1/M3/M6 retention, **natural-prose (tag-free) sales-call objection + active MRR attribution**, 30-min gaps-and-islands user sessionization, 6-partition expanding-enterprise usage growth, JSONB SDK p95 latency regression + enterprise MRR blast radius, **Q3 `[started_at, ended_at)` interval date-spining (sweep-line vs Cartesian)** |
| `shift_writes_oltp` (8 RW tasks) | Shift 3 / OLTP | **Operational Writes, ETL & DBA Tuning:** Atomic multi-table plan upgrades + proration invoices + quarantine, idempotent out-of-order webhook state upserts, **multi-event CDC SCD Type 2 dimension merges** (sequential changes + no-ops + contiguity checks), partition-scoped August dedup + rollup backfill repair (1.2M events), **multi-currency FX normalization & DQ quarantine** partner invoice ingestion, read-after-write remediation + rollup refresh + updated KPIs, DBA JSONB expression/partial index tuning (`<5 ms` `EXPLAIN ANALYZE` SLA + zero `Seq Scan`s vs ~155 ms unindexed), **idempotent SLA credit memos enforcing a $1,000 cumulative per-account incident cap** + balance updates |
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

## Validation Results (v5 — Unified 30-Task Suite, PostgreSQL 16.16, Seed 42)

Validated across `gemini-3.1-flash-lite` < `gemini-4-hydrogen` < `gemini-4-neon` on **all 30 core
tasks** (22 Read + 8 Write/OLTP) in both `context=none` and `context=full` (**180 unified rollouts**,
serialized DB execution via `exec_lock` for uncontended timing), plus Shift 2A curation and Shift 2C
trace analytics.

### Overall 30-Task Leaderboard (All 4 Core Tracks, 180 Rollouts)

| Model | Context | Pass Rate | Pass @ 250 / 500 / 1000 ms | Session SQL (Mean, passed) | Session SQL (Med, passed) | Sum Sq Latency ($\sum d_i^2$, passed) | Queries / Sess | Turns / Sess |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `gemini-3.1-flash-lite` | `none` | 15/30 (50.0%) | 10.0% / 26.7% / 40.0% | 1,561.0 ms | 411.9 ms | 2.5641 s² | 11.9 | 16.9 |
| `gemini-4-hydrogen` | `none` | 29/30 (96.7%) | 20.0% / 40.0% / 70.0% | 976.4 ms | 603.1 ms | 0.8019 s² | 22.3 | 11.8 |
| **`gemini-4-neon`** | **`none`** | **30/30 (100.0%)** | **36.7% / 60.0% / 76.7%** | **640.3 ms** | **293.3 ms** | **0.3531 s²** | **19.8** | **10.2** |
| `gemini-3.1-flash-lite` | `full` | 14/30 (46.7%) | 16.7% / 30.0% / 40.0% | 1,367.2 ms | 354.0 ms | 2.0343 s² | 12.1 | 17.8 |
| `gemini-4-hydrogen` | `full` | 29/30 (96.7%) | 40.0% / 60.0% / 80.0% | 2,272.9 ms *(750.6 ms excl. 1 join blowup)* | 313.8 ms | 40.0411 s² | 14.0 | 10.0 |
| **`gemini-4-neon`** | **`full`** | **30/30 (100.0%)** | **56.7% / 83.3% / 93.3%** | **309.2 ms** | **198.2 ms** | **0.0928 s²** | **12.4** | **8.9** |

- **Head-to-head (`gemini-4-neon` vs `gemini-4-hydrogen`):** Neon beats Hydrogen on **23/30 tasks
  (77%)** in `context=full` (**22/30** in `context=none`), achieves **100% pass rate** on every track
  (vs Hydrogen's 29/30), **+23.3 pp higher Pass@500ms** (`83.3%` vs `60.0%` with context), **1.58x
  faster median Session SQL** (`198.2 ms` vs `313.8 ms`), **2.06x faster median Session SQL without
  context** (`293.3 ms` vs `603.1 ms`), and **fewer queries & turns per session**.
- **Realistic Context-as-Index Effect (`none` -> `full` for `gemini-4-neon`):** Mean Session SQL
  drops **2.07x** (`640.3 ms -> 309.2 ms`), Sum Sq Latency drops **3.81x** (`0.3531 -> 0.0928 s²`),
  Queries/Session drops **37%** (`19.8 -> 12.4`), and Pass@500ms jumps **+23.3 pp** (`60.0% -> 83.3%`).

### Per-Track Breakdown (`context=full` — All 4 Tracks Monotonically Favor Neon)

| Track | Model | Pass Rate | Pass @ 250 / 500 / 1000 ms | Session SQL (Mean) | Session SQL (Med) | Sum Sq Latency ($\sum d_i^2$) | Queries / Sess |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `shift1a_index` (7 RO) | `gemini-3.1-flash-lite` | 5/7 (71.4%) | 28.6% / 57.1% / 57.1% | 638.7 ms | 332.1 ms | 0.1646 s² | 13.0 |
| `shift1a_index` (7 RO) | `gemini-4-hydrogen` | 6/7 (85.7%) | 57.1% / 71.4% / 85.7% | 204.5 ms | 87.0 ms | 0.0762 s² | 5.7 |
| `shift1a_index` (7 RO) | **`gemini-4-neon`** | **7/7 (100.0%)** | **71.4% / 100.0% / 100.0%** | **153.4 ms** | 115.6 ms | **0.0228 s²** | 8.4 |
| `shift1b_consensus` (7 RO) | `gemini-3.1-flash-lite` | 3/7 (42.9%) | 28.6% / 42.9% / 42.9% | 184.4 ms | 169.2 ms | 0.0048 s² | 11.7 |
| `shift1b_consensus` (7 RO) | `gemini-4-hydrogen` | 7/7 (100.0%) | 71.4% / 71.4% / 85.7% | 375.0 ms | 100.1 ms | 0.0541 s² | 13.1 |
| `shift1b_consensus` (7 RO) | **`gemini-4-neon`** | **7/7 (100.0%)** | **71.4% / 85.7% / 100.0%** | **219.1 ms** | 160.2 ms | **0.0240 s²** | **10.9** |
| `shift2b_hard` (8 RO) | `gemini-3.1-flash-lite` | 2/8 (25.0%) | 0.0% / 12.5% / 25.0% | 497.3 ms | 497.3 ms | 0.1464 s² | 8.0 |
| `shift2b_hard` (8 RO) | `gemini-4-hydrogen` | 8/8 (100.0%) | 12.5% / 37.5% / 62.5% | 7,166.7 ms | 709.5 ms | 144.6480 s² | 18.4 |
| `shift2b_hard` (8 RO) | **`gemini-4-neon`** | **8/8 (100.0%)** | **25.0% / 75.0% / 87.5%** | **451.4 ms** | **338.3 ms** | **0.1189 s²** | **13.5** |
| `shift_writes_oltp` (8 RW) | `gemini-3.1-flash-lite` | 4/8 (50.0%) | 12.5% / 12.5% / 37.5% | 3,600.0 ms | 838.1 ms | 6.8374 s² | 13.5 |
| `shift_writes_oltp` (8 RW) | `gemini-4-hydrogen` | 8/8 (100.0%) | 25.0% / 62.5% / 87.5% | 590.9 ms | 311.3 ms | 0.3964 s² | 16.6 |
| `shift_writes_oltp` (8 RW) | **`gemini-4-neon`** | **8/8 (100.0%)** | **62.5% / 75.0% / 87.5%** | **382.1 ms** | **182.0 ms** | **0.1881 s²** | **16.0** |

### Track 3 — Write / OLTP (`shift_writes_oltp`, 8 tasks, 48 rollouts — both context modes)

| Model | Context | Pass Rate | Pass @ 250 / 500 / 1000 ms | Session SQL (Mean) | Session SQL (Med) | Sum Sq Latency ($\sum d_i^2$) | Queries / Sess | Turns / Sess |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `gemini-3.1-flash-lite` | `none` | 6/8 (75.0%) | 0.0% / 37.5% / 62.5% | 1,874.7 ms | 612.5 ms | 2.9179 s² | 14.2 | 15.4 |
| `gemini-4-hydrogen` | `none` | 8/8 (100.0%) | 25.0% / 50.0% / 75.0% | 1,139.0 ms | 399.8 ms | 1.2558 s² | 19.6 | 11.5 |
| **`gemini-4-neon`** | **`none`** | **8/8 (100.0%)** | **50.0% / 62.5% / 87.5%** | **507.4 ms** | **242.1 ms** | **0.2283 s²** | **18.2** | **8.4** |
| `gemini-3.1-flash-lite` | `full` | 4/8 (50.0%) | 12.5% / 12.5% / 37.5% | 3,600.0 ms | 838.1 ms | 6.8374 s² | 13.5 | 16.1 |
| `gemini-4-hydrogen` | `full` | 8/8 (100.0%) | 25.0% / 62.5% / 87.5% | 590.9 ms | 311.3 ms | 0.3964 s² | 16.6 | 9.8 |
| **`gemini-4-neon`** | **`full`** | **8/8 (100.0%)** | **62.5% / 75.0% / 87.5%** | **382.1 ms** | **182.0 ms** | **0.1881 s²** | **16.0** | **8.9** |

*Notable failure modes caught by SQL postconditions:* `gemini-3.1-flash-lite` repeatedly failed
multi-event SCD2 merges (overlapping intervals / broken contiguity), multi-currency FX partner
invoice normalization, and the $1,000 cumulative per-account SLA credit cap; meanwhile Neon beat
Hydrogen on **8/8** write tasks with context and **7/8** without context, cutting `Sum Sq Latency`
by **5.5x** (`none`) and **2.1x** (`full`).

### Shift 2A (Context Curation) & Shift 2C (Trace Analytics)

- **Shift 2A (Evaluator = `gemini-4-hydrogen` on 4 drift-affected tasks):** Updating stale Q1 context cut downstream evaluator queries from **6.8–8.8** (`72.7–130.2 ms`) down to **4.0 queries (`36.0 ms`)** with Hydrogen's curation and **2.5 queries (`38.6 ms`)** with Neon's curation.
- **Shift 2C (3 tasks over agent trace runs):** Both `gemini-4-hydrogen` (`30.9 ms`, 3/3) and `gemini-4-neon` (`51.0 ms`, 3/3) passed 100%.

Full structured results are saved in `results/validation_summary.json`.
