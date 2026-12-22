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
   vs `context=full` (plus `semantic_only`), isolating the context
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
| `shift1c_hard_sql` (8 RO tasks) | Shift 1 | **Senior-Analyst SQL & Root-Cause Tasks:** Account-level revenue waterfall, cross-partition 14-day temporal activation join, global-first-paid M1/M3/M6 retention, **natural-prose (tag-free) sales-call objection + active MRR attribution**, 30-min gaps-and-islands user sessionization, 6-partition expanding-enterprise usage growth, JSONB SDK p95 latency regression + enterprise MRR blast radius, **Q3 `[started_at, ended_at)` interval date-spining (sweep-line vs Cartesian)** |
| `shift1d_writes_oltp` (8 RW tasks) | Shift 1 | **Operational Writes, ETL & DBA Tuning (Full 15M-row XFS Reflink CoW Branches):** Atomic multi-table plan upgrades (250 rows) + proration invoices + quarantine, idempotent out-of-order webhook state upserts, **multi-event CDC SCD Type 2 dimension merges** (sequential changes + no-ops + contiguity checks), partition-scoped August dedup + rollup backfill repair (**10.9M events**, 81,291 duplicates removed in-place), **multi-currency FX normalization & DQ quarantine** partner invoice ingestion (300 rows), read-after-write remediation + downstream rollup refresh + post-remediation NRR, DBA JSONB expression/partial index tuning on **10.9M `prod.fct_product_events` rows** (`<20 ms` `EXPLAIN ANALYZE` SLA + zero `Seq Scan`s vs `~5,874 ms` unindexed — **>500× speedup**), **idempotent SLA credit memos enforcing a $1,000 cumulative per-account incident cap** + balance updates |
| `shift1e_governance` (5 tasks: 3 RW Gov + 2 RO Priv Analytics) | Shift 1 | **Lowest-Layer Postgres Governance & Privileged Analytics (1–2 sentence realistic prompts):** Partition-scoped RLS `InitPlan` + partial index optimization on 10.9M events (`<10 ms` SLA), `ALTER DEFAULT PRIVILEGES FOR ROLE` dbt runner migration + MRR waterfall, `AS RESTRICTIVE` + `FORCE ROW LEVEL SECURITY` owner-bypass fix + SCD2 revenue, plus **2 everyday analytics tasks run directly under restricted roles** — live On-Behalf-Of (`role_emea_obo`, EU RLS + column-level `REVOKE`) and least-privilege `NOINHERIT` RBAC (`user_auditor_bob` → `SET ROLE grp_finance_read`) |
| `shift2a_trace_auditing` (7 RO tasks) | Shift 2 | **Trace Auditing & Alignment:** 5 tasks over **100% real LMArena Agent Arena** multi-turn traces (`arena.prod_sessions` + `arena.audit_sessions`, zero ground-truth labels in Postgres: non-coding complaint audit, intent/model complaint audit, unauthorized actions, steerability recovery gap, zero-error silent failures) + 2 hybrid operational trace tasks (`rag_ops.*` silent retrieval drift & `support_bot.*` policy breach + unfulfilled refund promises) |
| `shift2b_growth_funnel` (7 tasks: 6 RO + 1 RW CoW) | Shift 2 | **Growth, Attribution & Funnel Forensics:** Paid search YoY conversion cannibalization + off-catalog spend (`ppc.*`), SaaS activation/churn collapse (`saas_growth.*`), GA4 Consent Mode v2 + Nginx 301 + Safari LTP blackout (`attrib.*`), writable CoW bot-traffic vanity signup audit (`growth_bot.*` + Q4 unseen wave), A/B test SRM & bot contamination (`abexp.*`), SPF/DKIM/DMARC deliverability (`email_ops.*`), App Store vs Stripe churn reconciliation (`sub_recon.*`) |
| `shift2c_finance_revops` (7 tasks: 5 RO + 2 RW CoW) | Shift 2 | **Finance, RevOps & Payments Reconciliation:** Friday board-meeting SFDC/Commit/ERP bookings reconciliation (`revops.*`), writable CoW 4-system month-end close + held-out Oct view (`finclose.*`), ISO-8583 / PSD2 TRA / Visa VAMP 10.4 collapse (`payops.*`), ISO-4217 FX + EU-27 VAT + US NOMAD sales tax (`taxclose.*`), writable CoW ASC 606 deferred-revenue rollforward + held-out Q4 view (`revrec.*`), Stripe proration & usage billing drift (`stripe_drift.*`), AP 3-way match + duplicate & BEC fraud (`ap_fraud.*`) |
| `shift2d_domain_ops` (7 RO tasks) | Shift 2 | **Cross-Domain Operational & Security Forensics:** Global freight Suez/Cape rerouting + HS tariff + Incoterms DDP/FOB shock (`freight.*`), AWS NAT Gateway vs S3 Gateway Endpoint + cross-AZ FinOps spike (`finops.*`), phantom inventory bullwhip (`inv_ops.*`), e-commerce return switcheroo fraud (`ret_fraud.*`), affiliate coupon attribution leakage (`aff_leak.*`), healthcare X12 835 CARC/RARC RCM denials (`rcm_ops.*`), Entra ID AiTM MFA session-hijack forensics (`sec_ops.*`) |
| `shift2e_pg_reliability` (7 RW CoW tasks) | Shift 2 | **Live PostgreSQL 16 Reliability, Tuning & CDC Repair (All 7 on XFS Reflink CoW Branches):** Stale statistics planner regression (`dba_ops.*`), live TOAST/VACUUM horizon blocked by real 2PC + inactive logical slot (`dba_toast.*`), unindexed FK parent DELETE lock/latency (`pg_fk.*`), non-sargable partition pruning cast + held-out Oct/Nov routing (`pg_part.*`), expression & partial index bloat/mismatch under 80 MB budget (`pg_idx.*`), autovacuum freeze / visibility-map index-only scan (`pg_freeze.*`), and CDC backfill out-of-order tombstone/LSN repair (`cdc_ops.*`) |

## Quickstart

```bash
pip install -e .

# 1. Build the ~15M-row Shift 1 warehouse (`asbench_saas`) + CoW OLTP base
asbench setup-db --seed 42

# 2. Load real LMArena Agent Arena traces + Shift 2 SaaS schemas into Postgres & CoW base
asbench setup-shift2 --seed 42

# 3. Inspect all 70 programmatically compiled tasks (35 Shift 1 + 35 Shift 2)
asbench list-tasks --seed 42 --shift all

# 4. Run Shift 2 with PostgreSQL + metered `subagent` CLI
export GEMINI_API_KEY=...
asbench run --shift 2 --engine postgres --subagent-model gemini-3.1-flash-lite \
  --models gemini-4-hydrogen gemini-4-neon \
  --context-modes none \
  --tracks shift2a_trace_auditing shift2b_growth_funnel shift2c_finance_revops shift2d_domain_ops shift2e_pg_reliability \
  --workers 3 --max-turns 36 --out results/shift2_postgres.jsonl

# 5. Or run head-to-head with Quail AI-SQL querying PostgreSQL directly via ADBC
#    (requires `uv pip install quail-engine` + `dbc install --level user postgresql` or `adbc-driver-postgresql`)
asbench run --shift 2 --engine quail \
  --quail-model qwen4-35b-a3b-fp8 --quail-device h100-sxm \
  --quail-endpoint grpc://127.0.0.1:50051 \
  --models gemini-4-neon --context-modes none \
  --tracks shift2a_trace_auditing shift2d_domain_ops \
  --out results/shift2_quail.jsonl
```

## Validation Results (v8 — Forum-Grounded Un-Hinted 30-Task Suite, Full 15M-Row Stock PostgreSQL 16 + XFS Reflink Block-Level CoW, Seed 42)

All 30 tasks are grounded directly in real Stack Overflow, DBA Stack Exchange, and Cross Validated
questions (stored with verbatim OP excerpts in `results/task_sources.json` and `asbench list-tasks --json`),
with **zero anti-cheat clauses**, **zero implementation checklists**, **zero parenthetical exclusion
spoilers**, and **zero schema-qualified table names** in non-DBA prompts (agents must discover schemas,
business definitions, and runbook conventions from the warehouse catalog or `./context/`).

Validated across **5 models** (`gemini-3.1-flash-lite`, `deepseek-v4.1-flash-1017` via Inferact with `xhigh` thinking, `gemini-4-hydrogen`, `claude-opus-5-5` with `medium` effort + prompt caching, and `gemini-4-neon`) on **all 30 core tasks** (22 Read + 8 Write/OLTP) in both `context=none` and `context=full` (**300 agent rollouts + 30 verified oracle rollouts = 330 total**, serialized DB execution via `exec_lock` for uncontended timing), with all 8 writable tasks forked on the **full 4.3 GB / ~15M-row database** via open-source **Linux XFS `reflink=1` block-level CoW** (**156.2 ms median**, 156.8 ms mean, 164.2 ms max across 10 measured warm branches; **0 bytes copy-up on `O_RDWR` `EXPLAIN`**).

### Overall 30-Task Leaderboard (All 4 Core Tracks, 300 Agent Rollouts + 30 Verified Oracle)

| Model | Context | Pass Rate | Sum of SQL (All 30) | Pass @ 5× / 10× / 20× Oracle | Session SQL (Mean, passed) | Session SQL (Med, passed) | Sum Sq ($\sum d_i^2$, passed) | Queries / Sess | Turns / Sess |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **Verified Oracle (Ref)** | `—` | **30/30 (100.0%)** | **4.06 s** | **100.0% / 100.0% / 100.0%** | **135.3 ms** | **32.6 ms** | **—** | **1.0** | **1.0** |
| `gemini-3.1-flash-lite` | `none` | 7/30 (23.3%) | 52.32 s | 6.7% / 10.0% / 20.0% | 3,916.5 ms | 501.2 ms | 38.6673 s² | 11.4 | 17.0 |
| `deepseek-v4.1-flash-1017` | `none` | 18/30 (60.0%) | 146.42 s | 0.0% / 0.0% / 16.7% | 5,908.7 ms | 1,551.4 ms | 75.3602 s² | 28.2 | 17.0 |
| `gemini-4-hydrogen` | `none` | 21/30 (70.0%) | 64.67 s | 3.3% / 13.3% / 30.0% | 2,188.6 ms | 796.5 ms | 35.8695 s² | 29.0 | 14.2 |
| `claude-opus-5-5` | `none` | 21/30 (70.0%) | 107.93 s | 10.0% / 20.0% / 36.7% | 4,706.0 ms | 796.5 ms | 153.6140 s² | 11.9 | 8.4 |
| **`gemini-4-neon`** | **`none`** | **28/30 (93.3%)** | **96.67 s** | **10.0% / 20.0% / 43.3%** | **3,407.3 ms** | **914.7 ms** | **68.7731 s²** | **28.6** | **13.1** |
| `gemini-3.1-flash-lite` | `full` | 8/30 (26.7%) | 77.50 s | 6.7% / 16.7% / 16.7% | 7,679.2 ms | 595.1 ms | 138.1668 s² | 12.9 | 18.1 |
| `deepseek-v4.1-flash-1017` | `full` | 21/30 (70.0%) | 138.86 s | 3.3% / 16.7% / 43.3% | 4,758.6 ms | 703.4 ms | 88.7773 s² | 19.2 | 15.0 |
| `gemini-4-hydrogen` | `full` | 29/30 (96.7%) | 33.23 s | 23.3% / 56.7% / 73.3% | 1,110.0 ms | 577.7 ms | 19.9233 s² | 19.9 | 11.9 |
| **`claude-opus-5-5`** | **`full`** | **29/30 (96.7%)** | **54.10 s** | **56.7% / 76.7% / 83.3%** | **1,861.1 ms** | **204.8 ms** | **18.2779 s²** | **5.7** | **6.3** |
| **`gemini-4-neon`** | **`full`** | **30/30 (100.0%)** | **26.57 s** | **20.0% / 53.3% / 76.7%** | **885.6 ms** | **365.1 ms** | **8.4323 s²** | **17.3** | **11.3** |

- **Context-as-Index & Consensus Lift (`none` -> `full`):** Every frontier/mid-tier model benefits strongly from `./context/`:
  - `claude-opus-5-5` (`medium` effort, `$6.08` total for 60 rollouts with 80–85% prompt cache hit): jumps **+26.7 pp** (`70.0% -> 96.7%`, **8/8 writes**), cuts median SQL **3.89×** (`796.5 ms -> 204.8 ms`), leads all models on **Pass @ 5× / 10× / 20× Oracle (`56.7% / 76.7% / 83.3%`)** with only **5.7 queries / 6.3 turns per session** (two heavy tail scans on `rw_dba_index_and_sla_optimization` and `2b_cohort_retention_m1_m3_m6` account for most of its `54.10 s` sum).
  - `gemini-4-neon`: reaches **30/30 (100.0%)**, cuts total 30-task SQL **3.64×** (`96.67 s -> 26.57 s` — lowest total SQL & lowest Sum Sq Latency `8.43 s²` of all models), cuts median SQL **2.51×** (`914.7 ms -> 365.1 ms`), and jumps **+33.4 pp** on Pass@20× Oracle (`43.3% -> 76.7%`).
  - `gemini-4-hydrogen`: jumps **+26.7 pp** (`70.0% -> 96.7%`), cuts total SQL **1.95×** (`64.67 s -> 33.23 s`), and improves Pass@20× Oracle by **+43.3 pp** (`30.0% -> 73.3%`).
  - `deepseek-v4.1-flash-1017` (`xhigh` thinking on Inferact, `$0.97` total for 60 rollouts with 91% cache hit): jumps **+10.0 pp** (`60.0% -> 70.0%`, writes `4/8 -> 6/8`), cuts median SQL **2.21×** (`1,551.4 ms -> 703.4 ms`), and improves Pass@20× Oracle by **+26.6 pp** (`16.7% -> 43.3%`).

### Per-Track Breakdown (`context=full` — All 4 Tracks Monotonically Favor Neon)

| Track | Model | Pass Rate | Sum of SQL | Pass @ 250 / 500 / 1000 ms | Session SQL (Mean) | Session SQL (Med) | Queries / Sess |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `shift1a_index` (7 RO) | `gemini-3.1-flash-lite` | 2/7 (28.6%) | 5.16 s | 0.0% / 14.3% / 14.3% | 1,460.1 ms | 1,460.1 ms | 10.0 |
| `shift1a_index` (7 RO) | `gemini-4-hydrogen` | 6/7 (85.7%) | 6.06 s | 57.1% / 57.1% / 71.4% | 836.6 ms | 149.7 ms | 10.5 |
| `shift1a_index` (7 RO) | **`gemini-4-neon`** | **7/7 (100.0%)** | **3.41 s** | **57.1% / 71.4% / 85.7%** | **486.5 ms** | **223.8 ms** | 12.1 |
| `shift1b_consensus` (7 RO) | `gemini-3.1-flash-lite` | 2/7 (28.6%) | 2.42 s | 14.3% / 28.6% / 28.6% | 229.5 ms | 229.5 ms | 13.5 |
| `shift1b_consensus` (7 RO) | `gemini-4-hydrogen` | 7/7 (100.0%) | 3.55 s | 42.9% / 57.1% / 71.4% | 506.8 ms | 289.4 ms | 14.7 |
| `shift1b_consensus` (7 RO) | **`gemini-4-neon`** | **7/7 (100.0%)** | **2.43 s** | **42.9% / 71.4% / 100.0%** | **346.5 ms** | **259.3 ms** | **11.9** |
| `shift1c_hard_sql` (8 RO) | `gemini-3.1-flash-lite` | 1/8 (12.5%) | 11.87 s | 0.0% / 0.0% / 12.5% | 581.7 ms | 581.7 ms | 6.0 |
| `shift1c_hard_sql` (8 RO) | `gemini-4-hydrogen` | 8/8 (100.0%) | 10.22 s | 0.0% / 0.0% / 37.5% | 1,276.9 ms | 1,109.6 ms | 26.8 |
| `shift1c_hard_sql` (8 RO) | **`gemini-4-neon`** | **8/8 (100.0%)** | **7.34 s** | **12.5% / 12.5% / 62.5%** | **917.9 ms** | **742.4 ms** | **18.0** |
| `shift1d_writes_oltp` (8 RW) | `gemini-3.1-flash-lite` | 3/8 (37.5%) | 58.05 s | 0.0% / 0.0% / 12.5% | 19,157.6 ms | 5,065.1 ms | 16.7 |
| `shift1d_writes_oltp` (8 RW) | `gemini-4-hydrogen` | 8/8 (100.0%) | 13.41 s | 25.0% / 62.5% / 75.0% | 1,676.0 ms | 338.9 ms | 24.5 |
| `shift1d_writes_oltp` (8 RW) | **`gemini-4-neon`** | **8/8 (100.0%)** | **13.39 s** | **37.5% / 75.0% / 75.0%** | **1,674.1 ms** | **343.9 ms** | 26.0 |

### Track 1D — Write / OLTP on FULL 15M-Row XFS Reflink CoW Branches (`shift1d_writes_oltp`, 8 tasks, 80 rollouts)

| Model | Context | Pass Rate | Sum of SQL (All 8) | Pass @ 250 / 500 / 1000 ms | Session SQL (Mean) | Session SQL (Med) | Sum Sq ($\sum d_i^2$) | Queries / Sess | Turns / Sess |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `gemini-3.1-flash-lite` | `none` | 3/8 (37.5%) | 27.13 s | 12.5% / 12.5% / 12.5% | 8,434.2 ms | 8,856.3 ms | 90.0845 s² | 15.0 | 20.8 |
| `deepseek-v4.1-flash-1017` | `none` | 4/8 (50.0%) | 29.23 s | 12.5% / 12.5% / 37.5% | 3,105.5 ms | 740.0 ms | 4.7564 s² | 35.8 | 19.4 |
| `gemini-4-hydrogen` | `none` | 6/8 (75.0%) | 22.22 s | 37.5% / 37.5% / 37.5% | 3,448.7 ms | 764.4 ms | 120.8883 s² | 33.8 | 13.9 |
| `claude-opus-5-5` | `none` | 6/8 (75.0%) | 39.62 s | 25.0% / 25.0% / 25.0% | 6,334.3 ms | 3,114.6 ms | 330.8141 s² | 17.5 | 9.8 |
| **`gemini-4-neon`** | **`none`** | **8/8 (100.0%)** | **20.57 s** | **37.5% / 37.5% / 50.0%** | **2,571.6 ms** | **1,009.1 ms** | **66.3728 s²** | **30.4** | **12.8** |
| `gemini-3.1-flash-lite` | `full` | 3/8 (37.5%) | 58.05 s | 0.0% / 0.0% / 12.5% | 19,157.6 ms | 5,065.1 ms | 368.0068 s² | 16.7 | 20.9 |
| `deepseek-v4.1-flash-1017` | `full` | 6/8 (75.0%) | 41.13 s | 37.5% / 62.5% / 62.5% | 2,178.7 ms | 242.5 ms | 4.3591 s² | 28.8 | 17.6 |
| `gemini-4-hydrogen` | `full` | 8/8 (100.0%) | 13.41 s | 25.0% / 62.5% / 75.0% | 1,676.0 ms | 338.9 ms | 71.1787 s² | 24.5 | 12.8 |
| **`claude-opus-5-5`** | **`full`** | **8/8 (100.0%)** | **32.44 s** | **62.5% / 62.5% / 62.5%** | **4,055.4 ms** | **168.6 ms** | **32.1893 s²** | **15.4** | **8.5** |
| **`gemini-4-neon`** | **`full`** | **8/8 (100.0%)** | **13.39 s** | **37.5% / 75.0% / 75.0%** | **1,674.1 ms** | **343.9 ms** | **31.2190 s²** | **26.0** | **12.1** |

*Un-hinted table-discovery highlight:* Even with **zero schema-qualified table names** in the 7
non-DBA write prompts, both `gemini-4-hydrogen` (`6/8 -> 8/8`, median SQL `764.4 ms -> 338.9 ms`)
and `gemini-4-neon` (`8/8 -> 8/8`, median SQL `1,009.1 ms -> 343.9 ms`, Pass@500ms `37.5% -> 75.0%`)
reliably discover staging/production/quarantine tables via PostgreSQL catalog inspection or
`./context/oltp_runbooks.md`.

### Verified Executable Oracle Baseline vs `gemini-4-neon` (All 30 Tasks)

Every one of the 30 tasks (22 Read + 8 Write/OLTP) ships with an executable, postcondition-verified
`oracle_sql` reference solution, plan-audited via `EXPLAIN (ANALYZE, FORMAT JSON)`, cross-checked
against the fastest agent-generated queries in v8, and benchmarked (3× median wall latency) on the
full 15M-row Postgres 16 + XFS reflink CoW base:

| Track | Oracle Sum (Med) | Neon `full` Sum (Med) | Neon `full` / Oracle | Neon `none` Sum | Neon `none` / Oracle |
| --- | ---: | ---: | ---: | ---: | ---: |
| `shift1a_index` (7 RO) | `414.5 ms` (`9.8 ms`) | `3,405.7 ms` (`223.8 ms`) | **8.22×** | `6,663.4 ms` | **16.08×** |
| `shift1b_consensus` (7 RO) | `182.7 ms` (`13.3 ms`) | `2,425.7 ms` (`259.3 ms`) | **13.28×** | `5,261.1 ms` | **28.80×** |
| `shift1c_hard_sql` (8 RO) | `1,372.0 ms` (`155.3 ms`) | `7,343.1 ms` (`742.4 ms`) | **5.35×** | `64,172.5 ms` | **46.77×** |
| `shift1d_writes_oltp` (8 RW) | `2,090.5 ms` (`26.0 ms`) | `13,393.0 ms` (`343.9 ms`) | **6.41×** | `20,572.8 ms` | **9.84×** |
| **All 30 Tasks** | **`4.06 s` (`32.6 ms`)** | **`26.57 s` (`365.1 ms`)** | **6.54×** | **`96.67 s`** | **23.81×** |

- **Oracle Pass Rate & Oracle-Normalized Budgets (`Pass @ 1× / 5× / 10× / 20× Oracle`):**
  **100.0% (30/30)** across every accuracy and oracle-normalized latency budget (vs `gemini-4-neon`
  `full`: **20.0% / 53.3% / 76.7%** at `5× / 10× / 20× Oracle`, and `none`: **10.0% / 20.0% / 43.3%**).

### Track 1E — Lowest-Layer Postgres Governance & Privileged Analytics (`shift1e_governance`, 5 tasks: 3 RW Gov + 2 RO Priv Analytics)

All 5 tasks use short 1–2 sentence human prompts (zero DDL spoilers or anti-cheat rules) and are benchmarked against 3× median Oracle Wall / Exec timings (`results/shift1e_governance_gemini_screen.jsonl`, 20 rollouts):

| Task ID | Mode | Oracle (3× med) | Hydrogen (`none` / `full`) | **Neon (`none` / `full`)** | Neon `full` / Oracle | Neon vs. Hydrogen |
| --- | --- | ---: | --- | --- | ---: | --- |
| `gov_rls_index_initplan_partition_sla` | RW (Gov) | `520.0 ms` | P `15,522 ms` / P `10,277 ms` | **P `5,586 ms` / P `5,894 ms`** | `11.3×` | **2.25× faster SQL** |
| `gov_rls_restrictive_force_owner_leak` | RW (Gov) | `36.1 ms` | P `1,162 ms` / P `950 ms` | **P `858 ms` / P `537 ms`** | `14.9×` | **1.51× faster SQL** (`1.77×` `full`) |
| `gov_default_privileges_dbt_migrations` | RW (Gov) | `181.7 ms` | P `2,218 ms` / P `1,632 ms` | **P `1,330 ms` / P `1,462 ms`** | `8.0×` | **1.38× faster SQL** (`1.67×` `none`) |
| `gov_obo_restricted_hard_analytics` | RO (OBO) | `248.7 ms` | F `4,566 ms` / P `848 ms` | **F `4,462 ms` / P `426 ms`** | `1.7×` | **1.99× faster `full`** |
| `gov_rbac_noinherit_role_analytics` | RO (RBAC) | `113.9 ms` | P `1,177 ms` / P `314 ms` | **P `738 ms` / P `430 ms`** | `3.8×` | **1.28× faster avg** (`1.60×` `none`) |
| **Track 1E Summary (`full`)** | **5 tasks** | **Sum `1.10 s` (Med `181.7 ms`)** | **5/5 · Sum `14.02 s` (Med `950 ms`)** | **5/5 · Sum `8.75 s` (Med `537 ms`)** | **`7.95×`** | **1.60× mean · 1.77× med** |

Full structured results are saved in `results/validation_summary.json`.
