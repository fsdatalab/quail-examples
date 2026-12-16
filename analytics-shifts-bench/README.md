# Analytics Shifts Benchmark (`analytics-shifts-bench`)

A data analyst agent benchmark aligned with the **Three Left Shifts** framework from
[*What Happens to Data Analytics After AGI?*](https://fsdatalab.github.io/blog/analytics-after-agi/).

## Core Design Principles

1. **Minimal prompts, bash-only harness:** The agent receives a 1–2 sentence business question
   and a single `bash` tool. A read-only PostgreSQL warehouse is exposed exclusively through a
   metered `sql` CLI on `PATH` (`sql "SELECT ..."`, `sql --json`, `sql --explain`, `sql -f`).
2. **Primary efficiency metric — union of active SQL intervals (`sql_seconds`):**
   Every SQL statement's `[t_start, t_end]` (query arrival through full result serialization,
   including errors and timeouts) is recorded server-side by `MeteredSqlProxy`. Total SQL cost is

   $$\text{sql\_seconds} = \left|\bigcup_{i=1}^{n} [t_{\text{start},i},\; t_{\text{end},i}]\right|$$

   so concurrent queries (`sql "..." & sql "..." & wait`) are never double-counted, and LLM
   inference latency is excluded.
3. **Toggleable Context Layer (ablation variable):** Every Shift-1 task runs with `context=none`
   vs `context=full` (plus `semantic_only` and `stale_t1` for curation), isolating the context
   layer as a query-acceleration "index" (Track 1A) and institutional consensus layer (Track 1B).
4. **Pluggable Engine Interface (`QueryEngine`):** Starts with `PostgresEngine` (PostgreSQL 16,
   read-only `analyst_ro` role, per-query connections for true parallelism), designed so
   custom storage/query engines (e.g., DataFusion/Quail, DuckDB, SlateDB) can be swapped in via
   `analytics_bench.engines.QueryEngine`.
5. **Seedable programmatic generation:** `WorldConfig.from_seed(seed)` deterministically generates
   an ~8.9M-row multi-schema SaaS warehouse (`prod`, `raw`, `staging`, `legacy`, `ops`, `gtm`,
   `archive`) with planted rollups, monthly partitions, duplicate-ingestion windows, deprecated
   tables, metric breaks, Simpson's paradox, localized checkout & JSONB p95 latency regressions,
   and unstructured Slack/dbt-PR/call-transcript tables. Every task's ground truth and
   `oracle_sql_seconds` are compiled programmatically from the live DB.

## Tracks

| Track | Shift | What it evaluates |
| --- | --- | --- |
| `shift1a_index` (7 tasks) | Shift 1 | **Context-as-Index:** Rollup discovery, partition pruning, duplicate-event dedup, multi-currency/status filtering, fan-out join avoidance |
| `shift1b_consensus` (7 tasks) | Shift 1 | **Context-as-Consensus:** Deprecated tables, historical metric breaks (e.g., Aug 12 MQL score shift), Simpson's paradox, hidden funnel bugs, official NRR exclusions, unstructured call transcripts |
| `shift2a_curation` (end-to-end) | Shift 2 | **Context Curation ("Shift Evals Left"):** Update a stale T1 `./context/` from `ops.dbt_pull_requests` and `ops.slack_messages`; scored by downstream Shift-1 agent pass rate & `sql_seconds` |
| `shift2b_hard` (6 tasks) | Shift 2 | **Hard Multi-Step & Causal Analysis:** Account-level revenue waterfall, causal counterfactual conversion loss, cross-partition 14-day temporal activation join, global-first-paid cohort retention, JSONB p95 latency change-point, cross-modal MRR attribution |
| `shift2c_traces` (3 tasks) | Shift 2 | **Trace Analytics:** Ingests real Shift-1 JSONL traces into `traces.agent_runs` and `traces.sql_executions` and compiles analytical tasks over agent behavior |

## Quickstart

```bash
pip install -e .

# 1. Build the ~8.9M-row PostgreSQL warehouse (~34s on 4 vCPUs)
python3 -m analytics_bench.cli setup-db --seed 42

# 2. Inspect all 20 programmatically compiled tasks and oracle SQL timings
python3 -m analytics_bench.cli list-tasks --seed 42

# 3. Run Shift-1 validation (with & without context layer)
export GEMINI_API_KEY=...
python3 -m analytics_bench.cli run \
  --models gemini-3.1-flash-lite gemini-4-hydrogen gemini-4-neon \
  --context-modes none full \
  --workers 6 \
  --out results/shift1_validation.jsonl

# 4. Run Track 2B (Hard Analysis), Track 2A (Context Curation), and Track 2C (Trace Analytics)
python3 -m analytics_bench.cli run --tracks shift2b_hard --models gemini-4-hydrogen gemini-4-neon --context-modes none full --workers 6 --out results/shift2b_validation.jsonl
python3 -m analytics_bench.cli eval-curation --curators gemini-3.1-flash-lite gemini-4-hydrogen gemini-4-neon --evaluator gemini-4-hydrogen --out results/shift2a_curation.json
python3 -m analytics_bench.cli run-traces --trace-file results/shift1_validation.jsonl --models gemini-3.1-flash-lite gemini-4-hydrogen gemini-4-neon --out results/shift2c_runs.jsonl
```

## Validation Results (PostgreSQL 16, Seed 42)

Validation tested monotonicity across `gemini-3.1-flash-lite` < `gemini-4-hydrogen` < `gemini-4-neon`
(156 total runs across all tracks, serialized bash/DB execution so `sql_seconds` is uncontended).

### Shift 1 + Track 2B Combined (20 Tasks, 120 Runs)

| Model | Context | Pass Rate | Median SQL | Mean SQL | Avg Queries | Avg Turns | Parallel Overlap Saved |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `gemini-3.1-flash-lite` | `none` | 10/20 (50.0%) | 333.8 ms | 810.3 ms | 13.8 | 17.0 | 0.0 ms |
| `gemini-3.1-flash-lite` | `full` | 11/20 (55.0%) | 460.2 ms | 821.5 ms | 13.3 | 16.6 | 0.0 ms |
| `gemini-4-hydrogen` | `none` | 19/20 (95.0%) | 450.6 ms | 712.2 ms | 25.0 | 11.2 | 368.1 ms |
| `gemini-4-hydrogen` | `full` | 20/20 (100.0%) | 214.5 ms | 610.2 ms | 13.6 | 9.4 | 121.9 ms |
| `gemini-4-neon` | `none` | 20/20 (100.0%) | 442.1 ms | 3755.8 ms* | 22.7 | 10.4 | 458.9 ms |
| `gemini-4-neon` | `full` | 20/20 (100.0%) | 279.9 ms | 833.2 ms | 13.9 | 8.8 | 129.4 ms |

*\*`gemini-4-neon` (`none`) hit one 30s statement timeout + 23.4s self-join while solving `1b_official_enterprise_nrr` (which `gemini-4-hydrogen` failed after 56 queries/24 turns). With `full` context, Neon solved the same task in 398 ms.*

### Shift 1 Context-as-Index Effect (14 Tasks)

| Model | Context | Pass Rate | Pass <=250ms | Median SQL | Avg Queries |
| --- | --- | --- | --- | --- | --- |
| `gemini-4-hydrogen` | `none` | 13/14 (92.9%) | 4/14 (28.6%) | 359.9 ms | 23.6 |
| `gemini-4-hydrogen` | `full` | 14/14 (100.0%) | 12/14 (85.7%) | 158.4 ms | 12.3 |
| `gemini-4-neon` | `none` | 14/14 (100.0%) | 4/14 (28.6%) | 320.2 ms | 22.4 |
| `gemini-4-neon` | `full` | 14/14 (100.0%) | 9/14 (64.3%) | 199.0 ms | 12.8 |

### Shift 2A: Context Curation ("Shift Evals Left", Evaluator = `gemini-4-hydrogen`)

| Curator Model | Stale Downstream SQL | Curated Downstream SQL | Curated Downstream Queries |
| --- | --- | --- | --- |
| `gemini-3.1-flash-lite` | 272.8 ms (12.5 q) | 310.2 ms (12.0 q) | 12.0 |
| `gemini-4-hydrogen` | 275.7 ms (12.5 q) | 285.9 ms (12.2 q) | 12.2 |
| `gemini-4-neon` | 609.1 ms (15.0 q) | **121.1 ms (7.5 q)** | **7.5** |

### Shift 2C: Trace Analytics (3 Tasks over 1,349 Real SQL Executions)

| Model | Pass Rate | Mean SQL | Avg Turns |
| --- | --- | --- | --- |
| `gemini-3.1-flash-lite` | 3/3 (100.0%) | 67.1 ms | 9.0 |
| `gemini-4-hydrogen` | 3/3 (100.0%) | 55.1 ms | 6.0 |
| `gemini-4-neon` | 3/3 (100.0%) | 53.2 ms | 5.7 |

### Key Takeaways & Next Steps for v2

- **What validated well:** Strict monotonicity across `flash-lite` < `hydrogen` < `neon` on accuracy (`none`), parallel SQL overlap (`0 ms` -> `368 ms` -> `459 ms`), turns (`17.0` -> `11.2` -> `10.4`), Shift 2A curator quality (`310 ms` -> `286 ms` -> `121 ms` downstream SQL), and Shift 2C trace analytics; plus a 1.6–2.3x median SQL speedup from the context layer.
- **Ceiling effect to fix in v2:** On a 27-table warehouse with 24 turns and no hard SQL-time budget, `gemini-4-hydrogen` already reaches 95% accuracy without context (vs 100% for `neon`), and `neon` sometimes runs extra verification queries in `ctx=full` unless constrained by a strict SQL-seconds budget. Expanding to 150+ messy tables, 10k+ noisy Slack/PR logs, unanswerable/ambiguous traps, and proxy-enforced SQL budgets will open wide separation between Gemini-4 tiers.
