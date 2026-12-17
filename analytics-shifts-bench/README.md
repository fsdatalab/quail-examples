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
   inference latency is excluded. We also report **Penalized SQL (PAR-30s)**, assigning the 30s
   timeout budget to failed tasks so failing fast never looks faster than solving the task.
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
| `shift_writes_oltp` (8 RW tasks) | Shift 3 / OLTP | **Operational Writes, ETL & DBA Tuning:** Atomic multi-table plan upgrades + proration invoices + quarantine, idempotent out-of-order webhook state upserts, SCD Type 2 dimension merges (ignoring no-ops), partition-scoped August dedup + rollup backfill repair, dirty partner invoice DQ quarantine ingestion, read-after-write remediation + rollup refresh + updated KPIs, DBA JSONB expression/partial index tuning (`<5 ms` `EXPLAIN ANALYZE` SLA + zero `Seq Scan`s), idempotent SLA credit memos + account credit balance updates |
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

## Validation Results (v4 — PostgreSQL 16.16, Seed 42)

Validated across `gemini-3.1-flash-lite` < `gemini-4-hydrogen` < `gemini-4-neon` (180+ core runs
across Read + Write/OLTP tracks, plus Shift 2A curation and Shift 2C trace analytics).

### Track 3 — Write / OLTP / Operational DML & DDL (`shift_writes_oltp`, 8 tasks, 48 rollouts)

| Model | Context | Pass Rate | Pass <=250ms | **Mean SQL** | Median SQL | Penalized SQL (PAR-30s) | Avg Queries | Avg Turns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `gemini-3.1-flash-lite` | `none` | 5/8 (62.5%) | 0/8 (0.0%) | 1,316.1 ms | 433.6 ms | 12,378.6 ms | 18.8 | 17.6 |
| `gemini-4-hydrogen` | `none` | 8/8 (100.0%) | 4/8 (50.0%) | **462.0 ms** | 200.8 ms | **462.0 ms** | 14.6 | 9.4 |
| `gemini-4-neon` | `none` | 8/8 (100.0%) | 3/8 (37.5%) | **385.6 ms** | 275.1 ms | **385.6 ms** | **13.1** | **8.0** |
| `gemini-3.1-flash-lite` | `full` | 5/8 (62.5%) | 2/8 (25.0%) | 1,595.6 ms | 230.9 ms | 11,679.2 ms | 16.9 | 12.1 |
| `gemini-4-hydrogen` | `full` | 8/8 (100.0%) | 4/8 (50.0%) | **340.0 ms** | 258.4 ms | **340.0 ms** | 13.5 | 8.6 |
| `gemini-4-neon` | `full` | 8/8 (100.0%) | 4/8 (50.0%) | 500.3 ms *(241.9 ms excl. 1 Aug-dedup outlier)* | **234.6 ms** | 500.3 ms | 14.8 | **8.5** |

*Notable failure modes caught by SQL postconditions:* `gemini-3.1-flash-lite` failed 3/8 tasks in
both context modes — miscounting post-mutation deltas on SCD2 (`0` vs `45`) and SLA credit memos
(`0` vs `32`), and inserting dirty partner invoices before running duplicate checks (quarantining
43 rows instead of 5).

### v4 Realism Read Tasks (`1b_scd2_q1_enterprise_revenue`, `2b_date_spine_peak_active_subs`, natural-prose `2b_lost_objection_active_mrr`, 18 rollouts)

| Model | Context | Pass Rate | Pass <=250ms | **Mean SQL** | Median SQL | Penalized SQL (PAR-30s) | Avg Queries |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `gemini-3.1-flash-lite` | `none` | 2/3 (66.7%) | 0/3 (0.0%) | 396.7 ms | 367.3 ms | 10,293.3 ms | 16.7 |
| `gemini-4-hydrogen` | `none` | 3/3 (100.0%) | 0/3 (0.0%) | **987.1 ms** | 1,063.9 ms | **987.1 ms** | 26.0 |
| `gemini-4-neon` | `none` | 3/3 (100.0%) | 0/3 (0.0%) | **508.8 ms** | **365.0 ms** | **508.8 ms** | **21.3** |
| `gemini-3.1-flash-lite` | `full` | 2/3 (66.7%) | 0/3 (0.0%) | 656.6 ms | 272.1 ms | 10,565.9 ms | 13.3 |
| `gemini-4-hydrogen` | `full` | 2/3 (66.7%) | 1/3 (33.3%) | 286.1 ms | 191.7 ms | 10,222.1 ms | 15.0 |
| `gemini-4-neon` | `full` | **3/3 (100.0%)** | **2/3 (66.7%)** | **396.0 ms** | 222.3 ms | **396.0 ms** | **12.7** |

*Notable frontier separation:* Removing artificial `[bracketed]` tags from `gtm.call_transcripts`
caused both `flash-lite` (0/2) and `hydrogen` (`context=full`) to misclassify natural prose while
`neon` passed 2/2; on `2b_date_spine_peak_active_subs` (`context=none`), `neon` was **4.4x faster**
than `hydrogen` (`365.0 ms` vs `1,594.0 ms`), and providing the sweep-line hint in `context=full`
cut both to **~82–87 ms**.

### Core 20 Read Tasks Baseline (`shift1a_index` + `shift1b_consensus` + `shift2b_hard`, 120 rollouts)

| Model | Context | Pass Rate | Pass <=250ms | **Mean SQL** | Median SQL | Penalized SQL (PAR-30s) | Avg xOracle | Avg Queries |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `gemini-3.1-flash-lite` | `none` | 7/20 (35.0%) | 4/20 (20.0%) | 1,197.3 ms | 333.8 ms | 19,648.0 ms | 14.2x | 14.2 |
| `gemini-4-hydrogen` | `none` | 20/20 (100.0%) | 6/20 (30.0%) | **2,281.7 ms** *(753.0 ms excl. 1 timeout)* | **522.9 ms** | **2,281.7 ms** | **37.7x** | 19.8 |
| `gemini-4-neon` | `none` | 20/20 (100.0%) | **10/20 (50.0%)** | **400.5 ms** | **278.8 ms** | **400.5 ms** | **9.5x** | 17.1 |
| `gemini-3.1-flash-lite` | `full` | 10/20 (50.0%) | 4/20 (20.0%) | **995.6 ms** | 331.3 ms | **15,366.7 ms** | 25.0x | 13.2 |
| `gemini-4-hydrogen` | `full` | 20/20 (100.0%) | 13/20 (65.0%) | **344.1 ms** | 153.1 ms | **344.1 ms** | 3.3x | 8.4 |
| `gemini-4-neon` | `full` | 20/20 (100.0%) | 13/20 (65.0%) | **253.3 ms** | 189.3 ms | **253.3 ms** | 3.8x | 8.3 |

### Hydrogen vs. Neon Mean SQL Breakdown by Track

| Track | Context | `gemini-4-hydrogen` Mean SQL | `gemini-4-neon` Mean SQL | Neon Speedup |
| --- | --- | --- | --- | --- |
| `shift1a_index` (7 tasks) | `none` | 534.3 ms | **250.6 ms** | **2.13x** |
| `shift1b_consensus` (6 tasks) | `none` | 690.8 ms | **208.5 ms** | **3.31x** |
| `shift2b_hard` (7 tasks) | `none` | 5,392.6 ms (med 1,517.8 ms) | **714.9 ms** (med 585.2 ms) | **7.54x** (2.59x med) |
| `shift1a_index` (7 tasks) | `full` | 211.1 ms | **150.0 ms** | **1.41x** |
| `shift1b_consensus` (6 tasks) | `full` | 91.9 ms | 132.1 ms | 0.70x |
| `shift2b_hard` (7 tasks) | `full` | 693.3 ms | **460.5 ms** | **1.51x** |

### Context-as-Index Effect (`none` -> `full`)

- **`gemini-3.1-flash-lite`:** Accuracy +15 pp (`35.0% -> 50.0%`), Mean SQL `1,197.3 ms -> 995.6 ms`.
- **`gemini-4-hydrogen`:** Mean SQL **6.6x faster** (`2,281.7 ms -> 344.1 ms`), Median SQL **3.4x faster** (`522.9 ms -> 153.1 ms`), Avg Queries `19.8 -> 8.4`.
- **`gemini-4-neon`:** Mean SQL **1.58x faster** (`400.5 ms -> 253.3 ms`), Median SQL **1.47x faster** (`278.8 ms -> 189.3 ms`), Avg Queries `17.1 -> 8.3`.

### Shift 2A (Context Curation) & Shift 2C (Trace Analytics)

- **Shift 2A (Evaluator = `gemini-4-hydrogen` on 4 drift-affected tasks):** Updating stale Q1 context cut downstream evaluator queries from **6.8–8.8** (`72.7–130.2 ms`) down to **4.0 queries (`36.0 ms`)** with Hydrogen's curation and **2.5 queries (`38.6 ms`)** with Neon's curation.
- **Shift 2C (3 tasks over 120 runs / 1,621 real SQL executions):** Both `gemini-4-hydrogen` (`30.9 ms`, 3/3) and `gemini-4-neon` (`51.0 ms`, 3/3) passed 100%.

Full structured results are saved in `results/validation_summary.json`.
