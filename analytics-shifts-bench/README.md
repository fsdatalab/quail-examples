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
   read-only `analyst_ro` role with `max_parallel_workers_per_gather = 0` to mirror real shared-DB
   DBA guardrails so bad full-table scans genuinely hurt while indexed/rollup plans stay <150 ms
   and concurrent queries still parallelize across connections). Custom storage/query engines
   (e.g., DataFusion/Quail, DuckDB, SlateDB) can be swapped in via `analytics_bench.engines.QueryEngine`.
5. **Seedable realistic warehouse (`WorldConfig.from_seed(seed)`):** Deterministically builds a
   **~14.9M-row, 46-table, 7-schema** SaaS warehouse (`prod`, `raw`, `staging`, `legacy`, `ops`,
   `gtm`, `archive`) including a 10.9M-row monthly-partitioned `prod.fct_product_events` table
   (with bursty user sessions, August duplicate-event ETL retries, and a September JSONB SDK p95
   latency regression), pre-aggregated rollups, deprecated tables, metric breaks, Simpson's paradox,
   a localized checkout conversion bug, and unstructured Slack/dbt-PR/sales-call tables. Every
   task's ground truth and `oracle_sql_seconds` are compiled programmatically from the live DB.

## Tracks

| Track | Shift | What it evaluates |
| --- | --- | --- |
| `shift1a_index` (7 tasks) | Shift 1 | **Context-as-Index:** Rollup discovery (`agg_daily_product_usage`, `agg_monthly_revenue`, `agg_daily_funnel`), partition pruning, duplicate-event dedup, multi-currency/status filtering, fan-out join avoidance |
| `shift1b_consensus` (6 tasks) | Shift 1 | **Context-as-Consensus:** Deprecated tables, historical metric breaks (Aug 12 MQL score shift), Simpson's paradox, localized checkout bug + counterfactual lost conversions, official NRR exclusions, cohort MRR & revenue |
| `shift2b_hard` (7 tasks) | Shift 2 | **Senior-Analyst SQL & Root-Cause Tasks:** Account-level revenue waterfall, cross-partition 14-day temporal activation join, global-first-paid M1/M3/M6 retention, unstructured sales-call objection + active MRR attribution, 30-min gaps-and-islands user sessionization, 6-partition expanding-enterprise usage growth, JSONB SDK p95 latency regression + enterprise MRR blast radius |
| `shift2a_curation` (end-to-end) | Shift 2 | **Context Curation ("Shift Evals Left"):** Evaluates a *context-maintenance agent* rather than an ad-hoc analyst. Given a stale Q1 `./context/` directory, the curator investigates `ops.dbt_pull_requests`, `ops.slack_messages`, and live schemas and edits `./context/` in place. It is scored end-to-end by holding a fixed downstream analyst fixed and measuring downstream accuracy, `sql_seconds`, and query count before vs. after curation |
| `shift2c_traces` (3 tasks) | Shift 2 | **Trace Analytics:** Ingests real Shift-1/2B JSONL execution traces into `traces.agent_runs` and `traces.sql_executions` and compiles analytical tasks over agent behavior |

## Quickstart

```bash
pip install -e .

# 1. Build the ~14.9M-row PostgreSQL warehouse (~80s on 4 vCPUs)
python3 -m analytics_bench.cli setup-db --seed 42

# 2. Inspect all 20 programmatically compiled core tasks and oracle SQL timings
python3 -m analytics_bench.cli list-tasks --seed 42

# 3. Run all 20 core tasks (with & without context layer)
export GEMINI_API_KEY=...
python3 -m analytics_bench.cli run \
  --models gemini-3.1-flash-lite gemini-4-hydrogen gemini-4-neon \
  --context-modes none full \
  --tracks shift1a_index shift1b_consensus shift2b_hard \
  --workers 6 \
  --out results/v3_validation.jsonl

# 4. Run Track 2A (Context Curation) and Track 2C (Trace Analytics)
python3 -m analytics_bench.cli eval-curation \
  --curators gemini-4-hydrogen gemini-4-neon \
  --evaluator gemini-4-hydrogen \
  --out results/shift2a_curation.json
python3 -m analytics_bench.cli run-traces \
  --trace-file results/v3_validation.jsonl \
  --models gemini-4-hydrogen gemini-4-neon \
  --out results/shift2c_runs.jsonl
```

## Validation Results (v3 — PostgreSQL 16.16, Seed 42)

Validated across `gemini-3.1-flash-lite` < `gemini-4-hydrogen` < `gemini-4-neon` (120 core runs +
Shift 2A curation + Shift 2C trace analytics; DB execution serialized across runner workers so
`sql_seconds` is uncontended while intra-task parallel SQL runs freely across CPU cores).

### All 20 Realistic Tasks Combined (`shift1a_index` + `shift1b_consensus` + `shift2b_hard`)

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
