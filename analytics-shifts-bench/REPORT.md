# Analytics Shifts Benchmark (`analytics-shifts-bench`) — Final Technical Report

**Version:** v8 (Final, 5-Model Cross-Provider Matrix) · **Repository:** `fsdatalab/quail-examples` (`analytics-shifts-bench/`) · **Seed:** `42` · **Evaluation Matrix:** 30 Core Tasks × 5 Models × 2 Contexts = **300 Agent Rollouts + 30 Verified Executable Oracle Rollouts (330 Total)** + Shift 2A (Context Curation) + Shift 2C (Trace Analytics).

---

## 1. Executive Summary

`analytics-shifts-bench` evaluates autonomous database and analytics agents across the **Three Left Shifts** (*Context-as-Index*, *Context-as-Consensus*, *Hard Multi-Step Analytics*, *Operational OLTP/ETL/DBA Writes*, *Context Curation*, and *Trace Analytics*) on a full-scale, **14.96M-row, 59-leaf-table stock PostgreSQL 16** enterprise SaaS warehouse.

### Headline Results (v8 Final, Un-Hinted Forum-Grounded 30-Task Suite)

- **Clean, monotonic model separation in both context regimes:**
  - `context=none`: `gemini-3.1-flash-lite` **23.3%** (7/30) < `gemini-4-hydrogen` **70.0%** (21/30) < `gemini-4-neon` **93.3%** (28/30).
  - `context=full`: `gemini-3.1-flash-lite` **26.7%** (8/30) < `gemini-4-hydrogen` **96.7%** (29/30) < `gemini-4-neon` **100.0%** (30/30).
- **Large, measurable Context Layer lift (`context=none` → `context=full`):**
  - **`gemini-4-neon`**: accuracy `93.3% → 100.0%`, total 30-task SQL **`96.67 s → 26.57 s` (3.64× faster)**, median passed session SQL **`914.7 ms → 365.1 ms` (2.51× faster)**, Sum Sq Latency **`68.77 s² → 8.43 s²` (8.16× lower)**, Pass@1000ms **`50.0% → 80.0%` (+30.0 pp)**.
  - **`gemini-4-hydrogen`**: accuracy **`70.0% → 96.7%` (+26.7 pp)**, total 30-task SQL **`64.67 s → 33.23 s` (1.95× faster)**, write/OLTP pass rate `6/8 → 8/8`, Pass@1000ms **`40.0% → 63.3%` (+23.3 pp)**.
- **Verified 30/30 Executable Oracle Floor (Always 100.0%):**
  - Every one of the 30 tasks has a plan-audited, postcondition-verified reference SQL solution totaling **`4.06 s`** across all 30 tasks (median **`32.6 ms`**, **100.0%** Pass Rate and **100.0%** on every Oracle-normalized latency budget `Pass @ 1× / 5× / 10× / 20× Oracle`).
  - Against this single-shot floor, `gemini-4-neon` (`full`) runs at **`6.54×` oracle** (`26.57 s`, hitting **20.0% / 53.3% / 76.7%** at `5× / 10× / 20× Oracle`) vs **`23.81×` oracle** without context (`96.67 s`, **10.0% / 20.0% / 43.3%**).
- **100% Open-Source Block-Level CoW Branching on Full 15M-Row PG16:**
  - Replaced file-level OverlayFS (which triggered a **13,039 ms / 2.6 GB copy-up** on the first `EXPLAIN` due to PostgreSQL opening relations `O_RDWR`) with **Linux XFS `reflink=1` block-level CoW** (`cp -a --reflink=always`): **156.2 ms median** warm branch startup on the full 4.3 GB PGDATA directory, **0 bytes copied** on `EXPLAIN` (`50.95 ms`, **256× faster**).

---

## 2. Everything That Made It Into the Final Benchmark

### 2.1 Warehouse World (`asbench_saas`, `seed=42`)

Built deterministically via `WorldConfig.from_seed(42)` (`src/analytics_bench/world/generator.py`). Enforces real `FOREIGN KEY`, `CHECK`, and `UNIQUE` constraints plus PostgreSQL `COMMENT ON TABLE` schema contracts.

| Schema | Leaf Tables | Live Rows | Key Contents |
| --- | ---: | ---: | --- |
| `prod` | 23 | 11,929,726 | 12 monthly partitions of `fct_product_events` (10,881,291 rows), `fct_invoices` (613,147), `fct_leads` (240,000), `fct_subscription_addons` (57,076), `fct_subscriptions` (45,000), `dim_accounts` (30,000), `dim_account_history` (SCD Type 2), pre-aggregated rollups (`agg_daily_product_usage`, `agg_monthly_revenue`, `agg_daily_funnel`), `fct_credit_memos`, `fct_ad_spend` |
| `raw` | 12 | 2,645,747 | Unindexed 2,400,000-row decoy `web_events_v1`, deprecated `salesforce_leads_v1`, raw Stripe/Zendesk/billing feeds |
| `legacy` | 6 | 350,447 | Deprecated reporting decoys (`mrr_snapshot_old`, `funnel_daily_v1`, etc.) |
| `ops` | 2 | 15,025 | 15,000 realistic multi-channel Slack messages (`ops.slack_messages`, GIN FTS indexed), `ops.dbt_pull_requests`, plus write-task operational queues (`webhook_state`, `billing_audit_log`, `data_quality_quarantine`, `remediation_queue`) |
| `staging` | 10 | 13,400 | Pending OLTP/ETL staging batches (250 plan upgrades, 300 dirty partner invoices, CDC SCD2 account changes, SLA credit requests, webhook events) |
| `archive` | 5 | 8,500 | Historical archive snapshots |
| `gtm` | 1 | 380 | 380 multi-speaker Gong-style sales call transcripts (`gtm.call_transcripts`) in natural prose with **zero `[bracketed]` tags** (verified by static leak-guard unit tests) |
| **Total** | **59** | **14,963,225** | **3,337 MB** DB size (`4.3 GB` PGDATA footprint on `/var/tmp/asbench_pg_cow/base`) |

### 2.2 Pluggable Engine & Block-Level XFS `reflink=1` CoW Branching

- **Engine Interface (`src/analytics_bench/engines/base.py`, `postgres.py`):** Clean `QueryEngine` ABC separating `execute_readonly` (`SET TRANSACTION READ ONLY`) and `execute_readwrite` (full DML/DDL transactions). Both `analyst_ro` and `analyst_rw` enforce `max_parallel_workers_per_gather = 0` so naive full-table scans genuinely hurt while indexed/rollup plans stay fast and concurrent bash queries (`sql ... & sql ... & wait`) parallelize across connections.
- **XFS `reflink=1` CoW Branching (`PostgresCoWBrancher`):**
  - **Root cause fixed (v7):** On file-level Linux OverlayFS, PostgreSQL's `O_RDWR` file open during read-only `EXPLAIN` triggered a **2.6 GB / 13,039 ms** file copy-up of `prod.fct_product_events`.
  - **Final solution:** Loopback XFS filesystem formatted with `reflink=1` at `/var/tmp/asbench_pg_cow`, sealing an immutable base PGDATA directory and cloning per-rollout branches via `cp -a --reflink=always` (4 KiB block-level CoW, zero per-branch `sudo` or mounts, portable `CREATE DATABASE ... TEMPLATE` fallback on non-Linux hosts).
  - **Measured performance (10 warm branches on full 4.3 GB / 14.96M-row base):** **156.2 ms median** (`156.8 ms` mean, `164.2 ms` max); first `EXPLAIN` on `prod.fct_product_events` dropped from **`13,039 ms` → `50.95 ms` (256× faster, 0 bytes copied)**.

### 2.3 Metered Bash-Only Agent Harness & Toggleable Context Layer

- **Harness (`src/analytics_bench/harness/`):** Agents receive a single `bash` tool and interact with PostgreSQL exclusively through a metered `sql` CLI (`sql "..."`, `sql --json`, `sql --explain`, `sql -f`) backed by `MeteredSqlProxy`. Every query's `[t_start, t_end]` is recorded server-side on a monotonic clock; parallel evaluations serialize DB execution via `exec_lock` for uncontended timing.
- **Context Layer (`src/analytics_bench/world/context.py`):** Toggleable `./context/` workspace directory supporting `none`, `full`, `semantic_only`, and `stale_t1` (Q1 stale docs for Shift 2A curation). Includes warehouse catalog/rollup pointers, metric consensus docs, `operational_notes.md`, and `oltp_runbooks.md`.

### 2.4 Forum-Grounded, Un-Hinted Prompt Design (All 30 Tasks)

- **Real-world provenance (`results/task_sources.json`):** Every one of the 30 tasks is grounded in a real Stack Overflow, DBA Stack Exchange, or Cross Validated question stored in `metadata["forum_reference"]` (`title`, `url`, verbatim OP `excerpt`).
- **Prompt hygiene enforced by unit tests (`TestPromptRealismAndForumReferences`):**
  - Zero anti-cheat clauses (`"without modifying, deleting, or inserting any rows"`).
  - Zero meta-hints (`"check table comments"`, `"check internal ops"`, `"semantic layer"`).
  - Zero parenthetical exclusion spoilers (`(excluding internal/sandbox)`).
  - Zero schema-qualified table names (`prod.*`, `staging.*`, `ops.*`, etc.) in all 29 non-DBA prompts — agents must discover tables and business rules from PostgreSQL catalogs, `COMMENT ON TABLE`, Slack/PR history, or `./context/`.

### 2.5 Deterministic Grading & Oracle Alignment

- **Read tasks (22):** Exact/tolerance-bounded JSON field grading (`answer.json`), including `abs_match` for sign-invariant magnitudes.
- **Write/OLTP tasks (8):** Deterministic SQL postcondition suite (`scalar_eq` supporting `int`, `float`, `Decimal`, and safe SQL `NULL` handling; `zero_rows`; `rows_eq`; `plan_no_seq_scan`; and 3-run median server-side `EXPLAIN ANALYZE` latency SLA `< 20.0 ms`).
- **Oracle-vs-policy alignment (v8):** Aligned 3 read oracles (`1a_addon_fanout_mrr`, `2b_lost_objection_active_mrr`, `2b_14d_lead_activation_join`) with `operational_notes.md` company-wide exclusion conventions so ground truth and documented policies match 100%.

---

## 3. Complete Metric Definitions

Every metric reported across `validation_summary.json`, `README.md`, and this report is strictly coupled per rollout (no best-of-N cherry-picking and no arbitrary timeout penalty constants):

| Metric | Formula / Definition | Unit | What It Measures |
| --- | --- | --- | --- |
| **Pass Rate** | $\frac{\text{passed rollouts}}{N}$ (exact match on all `answer.json` fields **and** all SQL postconditions for write tasks) | `%` (count/$N$) | End-to-end correctness |
| **Session SQL (`sql_seconds`)** | $\left\|\bigcup_{i=1}^{n} [t_{\text{start},i},\; t_{\text{end},i}]\right\|$ across all SQL calls in a session (including errors/timeouts; excludes LLM inference time) | `ms` or `s` | Primary DB compute efficiency; rewards concurrent bash SQL without double-counting overlap |
| **Sum of SQL (All 30 / Track)** | $\sum_{\text{all tasks}} \text{sql\_seconds}$ (both passed and failed rollouts) | `s` | Total warehouse wall-time cost of running the benchmark suite |
| **Session SQL (Mean & Median, passed)** | Mean and median of `sql_seconds` over **passing** rollouts only | `ms` | Typical SQL cost of a correct solution (avoids bias from fast early failures) |
| **Pass @ 5× / 10× / 20× Oracle** | Fraction of all $N$ tasks that **PASS** with $\text{sql\_seconds} \le k \cdot \text{oracle\_ms}$ ($k \in \{5, 10, 20\}$) | `%` | Task-difficulty-normalized accuracy + latency SLA where **Oracle is always 100.0%** |
| **Pass @ 250 / 500 / 1000 ms** | Fraction of all $N$ tasks that both **PASS** and finish with $\text{sql\_seconds} \le B$ for $B \in \{250, 500, 1000\}\text{ ms}$ | `%` | Fixed wall-clock interactive SLA bucket (complements Oracle-normalized budgets) |
| **Sum Sq Latency ($\sum d_i^2$)** | Mean (over passing rollouts) of $\sum_{i=1}^{n} (t_{\text{end},i} - t_{\text{start},i})^2$ | $\text{s}^2$ | Heavy-tail scan penalty: one 2 s full scan ($4.0\text{ s}^2$) costs 1,000× more than ten 20 ms indexed queries ($0.004\text{ s}^2$) |
| **Queries / Session** | Mean SQL query count per passing rollout | count | Round-trip query economy (complements $\sum d_i^2$) |
| **Turns / Session** | Mean agent bash-tool turns across all rollouts | count | Reasoning & exploration loop compactness |
| **Parallel Overlap Saved** | $\sum_{i=1}^{n} d_i - \text{sql\_seconds}$ (summed across 30 tasks) | `s` | Wall-time saved by issuing concurrent `sql ... & sql ... & wait` calls |
| **SQL Error Rate** | $\frac{\text{total SQL errors}}{\text{total SQL queries}}$ across all 30 tasks | `%` | Schema/syntax precision |
| **Oracle Ratio (`Neon / Oracle`)** | $\frac{\sum \text{agent sql\_seconds}}{\sum \text{oracle\_ms}}$ | `×` | Headroom between agent end-to-end session SQL and single-shot optimal SQL floor |
| **Token Usage** | Prompt, output, and reasoning (`thought`) tokens summed over 60 rollouts per model | tokens | Inference footprint |

---

## 4. Full Validation Results (v8 — 300 Agent Rollouts + 30 Verified Oracle, Seed 42)

### 4.1 Overall 30-Task Leaderboard

| Model | Context | Pass Rate | Sum of SQL (All 30) | Pass @ 5× / 10× / 20× Oracle | Pass @ 250 / 500 / 1000 ms | Session SQL Mean (passed) | Session SQL Med (passed) | Sum Sq ($\sum d_i^2$, passed) | Queries / Sess | Turns / Sess |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| *Verified Oracle (Ref)* | *1-shot* | *30/30 (100.0%)* | *4.06 s* | ***100.0% / 100.0% / 100.0%*** | *—* | *135.3 ms* | *32.6 ms* | *—* | *1.0* | *1.0* |
| `gemini-3.1-flash-lite` | `none` | 7/30 (23.3%) | 52.32 s | 6.7% / 10.0% / 20.0% | 6.7% / 10.0% / 13.3% | 3,916.5 ms | 501.2 ms | 38.6673 s² | 11.4 | 17.0 |
| `deepseek-v4.1-flash-1017` | `none` | 18/30 (60.0%) | 146.42 s | 0.0% / 0.0% / 16.7% | 3.3% / 10.0% / 23.3% | 5,908.7 ms | 1,551.4 ms | 75.3602 s² | 28.2 | 17.0 |
| `gemini-4-hydrogen` | `none` | 21/30 (70.0%) | 64.67 s | 3.3% / 13.3% / 30.0% | 16.7% / 23.3% / 40.0% | 2,188.6 ms | 796.5 ms | 35.8695 s² | 29.0 | 14.2 |
| `claude-opus-5-5` | `none` | 21/30 (70.0%) | 107.93 s | 10.0% / 20.0% / 36.7% | 20.0% / 30.0% / 40.0% | 4,706.0 ms | 796.5 ms | 153.6140 s² | 11.9 | 8.4 |
| **`gemini-4-neon`** | **`none`** | **28/30 (93.3%)** | **96.67 s** | **10.0% / 20.0% / 43.3%** | **20.0% / 33.3% / 50.0%** | **3,407.3 ms** | **914.7 ms** | **68.7731 s²** | **28.6** | **13.1** |
| `gemini-3.1-flash-lite` | `full` | 8/30 (26.7%) | 77.50 s | 6.7% / 16.7% / 16.7% | 3.3% / 10.0% / 16.7% | 7,679.2 ms | 595.1 ms | 138.1668 s² | 12.9 | 18.1 |
| `deepseek-v4.1-flash-1017` | `full` | 21/30 (70.0%) | 138.86 s | 3.3% / 16.7% / 43.3% | 23.3% / 33.3% / 43.3% | 4,758.6 ms | 703.4 ms | 88.7773 s² | 19.2 | 15.0 |
| `gemini-4-hydrogen` | `full` | 29/30 (96.7%) | 33.23 s | 23.3% / 56.7% / 73.3% | 30.0% / 43.3% / 63.3% | 1,110.0 ms | 577.7 ms | 19.9233 s² | 19.9 | 11.9 |
| **`claude-opus-5-5`** | **`full`** | **29/30 (96.7%)** | **54.10 s** | **56.7% / 76.7% / 83.3%** | **56.7% / 73.3% / 83.3%** | **1,861.1 ms** | **204.8 ms** | **18.2779 s²** | **5.7** | **6.3** |
| **`gemini-4-neon`** | **`full`** | **30/30 (100.0%)** | **26.57 s** | **20.0% / 53.3% / 76.7%** | **36.7% / 56.7% / 80.0%** | **885.6 ms** | **365.1 ms** | **8.4323 s²** | **17.3** | **11.3** |

### 4.2 Per-Track Breakdown (`context=none` vs `context=full`)

| Track | Model | Context | Pass Rate | Sum of SQL | Pass @ 250 / 500 / 1000 ms | Session SQL Mean | Session SQL Med | Sum Sq ($\sum d_i^2$) | Queries / Sess |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `shift1a_index` (7 RO) | `gemini-3.1-flash-lite` | `none` | 2/7 (28.6%) | 9.00 s | 0.0% / 14.3% / 14.3% | 770.0 ms | 770.0 ms | 0.1437 s² | 11.0 |
| `shift1a_index` (7 RO) | `gemini-3.1-flash-lite` | `full` | 2/7 (28.6%) | 5.16 s | 0.0% / 14.3% / 14.3% | 1,460.1 ms | 1,460.1 ms | 0.5497 s² | 10.0 |
| `shift1a_index` (7 RO) | `gemini-4-hydrogen` | `none` | 3/7 (42.9%) | 12.31 s | 14.3% / 14.3% / 42.9% | 469.6 ms | 537.9 ms | 0.2106 s² | 11.0 |
| `shift1a_index` (7 RO) | `gemini-4-hydrogen` | `full` | 6/7 (85.7%) | 6.06 s | 57.1% / 57.1% / 71.4% | 836.6 ms | 149.7 ms | 0.3959 s² | 10.5 |
| `shift1a_index` (7 RO) | `gemini-4-neon` | `none` | 6/7 (85.7%) | 6.66 s | 28.6% / 42.9% / 57.1% | 938.1 ms | 426.4 ms | 0.3565 s² | 29.0 |
| `shift1a_index` (7 RO) | **`gemini-4-neon`** | **`full`** | **7/7 (100.0%)** | **3.41 s** | **57.1% / 71.4% / 85.7%** | **486.5 ms** | **223.8 ms** | **0.1137 s²** | 12.1 |
| `shift1b_consensus` (7 RO) | `gemini-3.1-flash-lite` | `none` | 1/7 (14.3%) | 2.15 s | 14.3% / 14.3% / 14.3% | 71.6 ms | 71.6 ms | 0.0008 s² | 7.0 |
| `shift1b_consensus` (7 RO) | `gemini-3.1-flash-lite` | `full` | 2/7 (28.6%) | 2.42 s | 14.3% / 28.6% / 28.6% | 229.5 ms | 229.5 ms | 0.0098 s² | 13.5 |
| `shift1b_consensus` (7 RO) | `gemini-4-hydrogen` | `none` | 7/7 (100.0%) | 5.55 s | 14.3% / 42.9% / 71.4% | 792.3 ms | 591.0 ms | 0.1466 s² | 28.1 |
| `shift1b_consensus` (7 RO) | `gemini-4-hydrogen` | `full` | 7/7 (100.0%) | 3.55 s | 42.9% / 57.1% / 71.4% | 506.8 ms | 289.4 ms | 0.2064 s² | 14.7 |
| `shift1b_consensus` (7 RO) | `gemini-4-neon` | `none` | 7/7 (100.0%) | 5.26 s | 14.3% / 57.1% / 71.4% | 751.6 ms | 480.7 ms | 0.1304 s² | 26.3 |
| `shift1b_consensus` (7 RO) | **`gemini-4-neon`** | **`full`** | **7/7 (100.0%)** | **2.43 s** | **42.9% / 71.4% / 100.0%** | **346.5 ms** | **259.3 ms** | **0.0385 s²** | **11.9** |
| `shift1c_hard_sql` (8 RO) | `gemini-3.1-flash-lite` | `none` | 1/8 (12.5%) | 14.03 s | 0.0% / 0.0% / 12.5% | 501.2 ms | 501.2 ms | 0.1297 s² | 6.0 |
| `shift1c_hard_sql` (8 RO) | `gemini-3.1-flash-lite` | `full` | 1/8 (12.5%) | 11.87 s | 0.0% / 0.0% / 12.5% | 581.7 ms | 581.7 ms | 0.1953 s² | 6.0 |
| `shift1c_hard_sql` (8 RO) | `gemini-4-hydrogen` | `none` | 5/8 (62.5%) | 24.59 s | 0.0% / 0.0% / 12.5% | 3,662.6 ms | 2,284.7 ms | 5.2542 s² | 35.4 |
| `shift1c_hard_sql` (8 RO) | `gemini-4-hydrogen` | `full` | 8/8 (100.0%) | 10.22 s | 0.0% / 0.0% / 37.5% | 1,276.9 ms | 1,109.6 ms | 0.5657 s² | 26.8 |
| `shift1c_hard_sql` (8 RO) | `gemini-4-neon` | `none` | 7/8 (87.5%) | 64.17 s | 0.0% / 0.0% / 25.0% | 9,134.7 ms | 2,458.9 ms | 198.8017 s² | 28.7 |
| `shift1c_hard_sql` (8 RO) | **`gemini-4-neon`** | **`full`** | **8/8 (100.0%)** | **7.34 s** | **12.5% / 12.5% / 62.5%** | **917.9 ms** | **742.4 ms** | **0.2688 s²** | **18.0** |
| `shift1d_writes_oltp` (8 RW) | `gemini-3.1-flash-lite` | `none` | 3/8 (37.5%) | 27.13 s | 12.5% / 12.5% / 12.5% | 8,434.2 ms | 8,856.3 ms | 90.0845 s² | 15.0 |
| `shift1d_writes_oltp` (8 RW) | `gemini-3.1-flash-lite` | `full` | 3/8 (37.5%) | 58.05 s | 0.0% / 0.0% / 12.5% | 19,157.6 ms | 5,065.1 ms | 368.0068 s² | 16.7 |
| `shift1d_writes_oltp` (8 RW) | `gemini-4-hydrogen` | `none` | 6/8 (75.0%) | 22.22 s | 37.5% / 37.5% / 37.5% | 3,448.7 ms | 764.4 ms | 120.8883 s² | 33.8 |
| `shift1d_writes_oltp` (8 RW) | `gemini-4-hydrogen` | `full` | 8/8 (100.0%) | 13.41 s | 25.0% / 62.5% / 75.0% | 1,676.0 ms | 338.9 ms | 71.1787 s² | 24.5 |
| `shift1d_writes_oltp` (8 RW) | `gemini-4-neon` | `none` | 8/8 (100.0%) | 20.57 s | 37.5% / 37.5% / 50.0% | 2,571.6 ms | 1,009.1 ms | 66.3728 s² | 30.4 |
| `shift1d_writes_oltp` (8 RW) | **`gemini-4-neon`** | **`full`** | **8/8 (100.0%)** | **13.39 s** | **37.5% / 75.0% / 75.0%** | **1,674.1 ms** | **343.9 ms** | **31.2190 s²** | 26.0 |

### 4.3 Execution Telemetry & Token Usage (v8 — 3,906 SQL Queries Across 180 Rollouts)

| Model | Context | Total SQL Queries | SQL Errors (%) | Parallel Overlap Saved | Mean Wall / Sess | Mean LLM / Sess | Model Total Tokens (60 runs: Prompt / Output / Thought) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| `gemini-3.1-flash-lite` | `none` | 470 | 28 (6.0%) | 0.000 s | 23.9 s | 14.7 s | 6.18M / 219k / 0 |
| `gemini-3.1-flash-lite` | `full` | 505 | 21 (4.2%) | 0.000 s | 29.7 s | 18.8 s | *(combined above)* |
| `gemini-4-hydrogen` | `none` | 948 | 12 (1.3%) | 105.730 s | 68.3 s | 63.8 s | 18.77M / 225k / 375k |
| `gemini-4-hydrogen` | `full` | 600 | 9 (1.5%) | 82.690 s | 56.2 s | 53.6 s | *(combined above)* |
| `gemini-4-neon` | `none` | 863 | 19 (2.2%) | 47.275 s | 134.2 s | 123.6 s | 15.65M / 253k / 536k |
| `gemini-4-neon` | `full` | 520 | 10 (1.9%) | 28.227 s | 105.1 s | 102.9 s | *(combined above)* |

*Notable behavioral signal:* `gemini-3.1-flash-lite` saved `0.000 s` via parallel SQL (purely sequential), whereas `gemini-4-hydrogen` and `gemini-4-neon` actively exploited bash concurrency (`sql ... & sql ... & wait`), saving `188.4 s` and `75.5 s` of active SQL overlap respectively.

---

## 5. Verified 30/30 Oracle Reference Baseline & Verification Methodology

### 5.1 Track Summary: Oracle Floor vs `gemini-4-neon`

| Track | Oracle Sum (Med) | Neon `full` Sum (Med) | Neon `full` / Oracle | Neon `none` Sum | Neon `none` / Oracle |
| --- | ---: | ---: | ---: | ---: | ---: |
| `shift1a_index` (7 RO) | `414.5 ms` (`9.8 ms`) | `3,405.7 ms` (`223.8 ms`) | **8.22×** | `6,663.4 ms` | **16.08×** |
| `shift1b_consensus` (7 RO) | `182.7 ms` (`13.3 ms`) | `2,425.7 ms` (`259.3 ms`) | **13.28×** | `5,261.1 ms` | **28.80×** |
| `shift1c_hard_sql` (8 RO) | `1,372.0 ms` (`155.3 ms`) | `7,343.1 ms` (`742.4 ms`) | **5.35×** | `64,172.5 ms` | **46.77×** |
| `shift1d_writes_oltp` (8 RW) | `2,090.5 ms` (`26.0 ms`) | `13,393.0 ms` (`343.9 ms`) | **6.41×** | `20,572.8 ms` | **9.84×** |
| **All 30 Tasks** | **`4.06 s` (`32.6 ms`)** | **`26.57 s` (`365.1 ms`)** | **6.54×** | **`96.67 s`** | **23.81×** |

### 5.2 Complete 30-Task Per-Task Results (`oracle_ms` vs v8 Agent Runs)

| Task ID | Track | Oracle Wall (ms) | Oracle Exec (ms) | Neon `full` (ms) | Neon `none` (ms) | Hydrogen `full` (ms) | Flash-Lite `full` (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `1a_aug_api_calls` | `shift1a_index` | 7.7 | 0.09 | 96.9 (P) | 228.4 (P) | 11.8 (P) | 435.0 (P) |
| `1a_q3_paid_revenue_usd` | `shift1a_index` | 7.9 | 0.21 | 318.0 (P) | 1,034.8 (F) | 131.2 (P) | 578.4 (F) |
| `1a_enterprise_top_growth_industry` | `shift1a_index` | 8.6 | 0.51 | 660.5 (P) | 1,406.5 (P) | 1,040.0 (F) | 102.1 (F) |
| `1a_paid_search_lowest_cac` | `shift1a_index` | 9.8 | 1.17 | 116.4 (P) | 339.0 (P) | 82.1 (P) | 115.0 (F) |
| `1a_addon_fanout_mrr` | `shift1a_index` | 35.8 | 39.25 | 223.8 (P) | 513.9 (P) | 168.2 (P) | 147.5 (F) |
| `1a_sep_top_account_events` | `shift1a_index` | 100.7 | 149.28 | 176.0 (P) | 230.4 (P) | 842.2 (P) | 2,485.2 (P) |
| `1a_aug_alert_invoice_retention` | `shift1a_index` | 244.0 | 310.57 | 1,814.1 (P) | 2,910.4 (P) | 3,784.3 (P) | 1,301.0 (F) |
| `1b_enterprise_mqls_q3` | `shift1b_consensus` | 8.8 | 0.68 | 110.9 (P) | 230.8 (P) | 23.5 (P) | 259.3 (F) |
| `1b_metric_break_apples_to_apples` | `shift1b_consensus` | 9.3 | 1.59 | 93.7 (P) | 292.9 (P) | 34.5 (P) | 177.7 (F) |
| `1b_simpsons_paradox_conversion` | `shift1b_consensus` | 10.6 | 2.71 | 75.7 (P) | 266.6 (P) | 30.2 (P) | 59.0 (P) |
| `1b_checkout_bug_impact` | `shift1b_consensus` | 13.3 | 4.24 | 412.2 (P) | 703.3 (P) | 289.4 (P) | 366.5 (F) |
| `1b_q1_enterprise_cohort_mrr_rev` | `shift1b_consensus` | 29.4 | 24.08 | 259.3 (P) | 480.7 (P) | 542.4 (P) | 360.2 (F) |
| `1b_scd2_q1_enterprise_revenue` | `shift1b_consensus` | 55.3 | 59.10 | 716.0 (P) | 1,658.9 (P) | 1,600.8 (P) | 795.0 (F) |
| `1b_official_enterprise_nrr` | `shift1b_consensus` | 56.0 | 62.15 | 757.9 (P) | 1,627.9 (P) | 1,026.6 (P) | 400.0 (P) |
| `2b_lost_objection_active_mrr` | `shift1c_hard_sql` | 21.9 | 17.41 | 556.6 (P) | 229.4 (F) | 577.7 (P) | 350.4 (F) |
| `2b_date_spine_peak_active_subs` | `shift1c_hard_sql` | 28.9 | 29.95 | 135.3 (P) | 716.7 (P) | 969.0 (P) | 651.6 (F) |
| `2b_revenue_waterfall_q2_q3` | `shift1c_hard_sql` | 125.6 | 149.46 | 725.3 (P) | 1,765.7 (P) | 807.2 (P) | 583.1 (F) |
| `2b_cohort_retention_m1_m3_m6` | `shift1c_hard_sql` | 150.3 | 209.03 | 759.4 (P) | 32,812.3 (P) | 1,123.5 (P) | 1,337.8 (F) |
| `2b_14d_lead_activation_join` | `shift1c_hard_sql` | 160.3 | 156.35 | 1,366.4 (P) | 22,703.8 (P) | 1,543.8 (P) | 717.4 (F) |
| `2b_sep_query_sessions` | `shift1c_hard_sql` | 250.1 | 278.22 | 619.8 (P) | 999.7 (P) | 1,095.8 (P) | 581.7 (P) |
| `2b_latency_regression_mrr_impact` | `shift1c_hard_sql` | 282.7 | 317.93 | 1,640.6 (P) | 2,486.0 (P) | 2,234.5 (P) | 1,906.2 (F) |
| `2b_expanding_enterprise_usage` | `shift1c_hard_sql` | 352.2 | 516.30 | 1,539.7 (P) | 2,458.9 (P) | 1,863.8 (P) | 5,742.0 (F) |
| `rw_oltp_idempotent_webhook_upsert` | `shift1d_writes_oltp` | 6.3 | — | 143.2 (P) | 224.1 (P) | 139.0 (P) | 77.0 (F) |
| `rw_etl_scd2_dimension_merge` | `shift1d_writes_oltp` | 10.0 | — | 235.5 (P) | 195.0 (P) | 392.5 (P) | 164.9 (F) |
| `rw_oltp_credit_memo_and_balance` | `shift1d_writes_oltp` | 10.0 | — | 188.6 (P) | 1,310.2 (P) | 133.7 (P) | 121.1 (F) |
| `rw_dq_quarantine_partner_invoices` | `shift1d_writes_oltp` | 13.6 | — | 336.5 (P) | 143.4 (P) | 285.2 (P) | 116.4 (F) |
| `rw_oltp_atomic_plan_upgrades` | `shift1d_writes_oltp` | 38.4 | — | 378.8 (P) | 829.8 (P) | 257.5 (P) | 94.2 (F) |
| `rw_oltp_read_after_write_remediation` | `shift1d_writes_oltp` | 159.2 | — | 351.4 (P) | 1,188.5 (P) | 956.3 (P) | 608.5 (P) |
| `rw_etl_aug_dedup_backfill` | `shift1d_writes_oltp` | 777.7 | — | 3,233.2 (P) | 3,883.6 (P) | 2,933.2 (P) | 5,065.1 (P) |
| `rw_dba_index_and_sla_optimization` | `shift1d_writes_oltp` | 1,075.3 | — | 8,525.8 (P) | 12,798.2 (P) | 8,310.7 (P) | 51,799.1 (P) |

*(P = Passed, F = Failed. Oracle Wall is 3× median client wall latency; Oracle Exec is 3× median Postgres `EXPLAIN (ANALYZE, FORMAT JSON)` server `Execution Time` for read tasks.)*

### 5.3 Four-Layer Oracle Verification Methodology

1. **`EXPLAIN (ANALYZE, FORMAT JSON)` physical plan & scan-node audit (22 read tasks):** Eliminated avoidable `Seq Scan`s, unpushed joins, and missed rollups across 6 read oracles (reducing total 22-read oracle time from `2.53 s → 1.97 s`):
   - `1b_enterprise_mqls_q3`: `5.79 ms → 0.68 ms` exec (**8.5×**, switched to `prod.agg_daily_funnel`).
   - `1b_metric_break_apples_to_apples`: `12.96 ms → 1.59 ms` exec (**8.2×**, switched to `prod.agg_daily_funnel`).
   - `1b_q1_enterprise_cohort_mrr_rev`: `106.14 ms → 24.08 ms` exec (**4.4×**, join pushdown into subs/addons/invoices).
   - `2b_lost_objection_active_mrr`: `56.88 ms → 17.41 ms` exec (**3.3×**, join pushdown into subs/addons).
   - `1a_aug_alert_invoice_retention`: `441.26 ms → 310.57 ms` exec (`244.0 ms` wall, 2-index semi-join replacing 1.88M-row `Seq Scan`).
   - `1b_official_enterprise_nrr`: `71.49 ms → 62.15 ms` exec (fused single-pass `FILTER`).
2. **Adversarial "agent-beat-oracle" trace audit:** Cross-checked all 180 v8 agent runs to detect any instance where an agent's individual query beat our original oracle and adopted faster equivalent plans.
3. **Head-to-head A/B benchmarking of competing DML/DDL strategies on fresh 15M-row XFS CoW branches (3× median):**
   - `rw_dba_index_and_sla_optimization`: Full expression B-tree (`9,410.3 ms`) vs partial index with JSONB in `WHERE` (`4,129.4 ms`) vs **partial expression index `WHERE latency_ms >= 2000` short-circuiting the integer predicate before JSONB parsing (`1,075.3 ms`, 8.8× faster than full B-tree)**.
   - `rw_etl_aug_dedup_backfill`: `ROW_NUMBER()` + `COUNT(DISTINCT)` rebuild (`2,266.9 ms`) vs `MIN(ctid)` + `COUNT(DISTINCT)` (`1,789.8 ms`) vs `MIN(ctid)` + 2-level `HashAggregate` (`1,219.1 ms`) vs **single-pass incremental delta CTE (`DELETE ... RETURNING` → `UPDATE agg_daily_product_usage`, verified 0 cell diffs vs full recompute: `777.7 ms`, 2.9× faster)**.
4. **Automated CI postcondition verification:** `TestReflinkCoWBranching.test_all_8_write_oracles_execute_and_pass_postconditions` executes all 8 write `oracle_sql` solutions on fresh 15M-row CoW branches and asserts 100% postcondition pass.

---

## 6. Shift 1E — Lowest-Layer Postgres Governance (`shift1e_governance`, 5 Tasks)

Grounded in real Stack Overflow and DBA Stack Exchange questions where engineers struggle with subtle PostgreSQL 16 governance traps (RLS planner `InitPlan` vs `VOLATILE` helpers, `ALTER DEFAULT PRIVILEGES FOR ROLE` group-member pitfalls, transitive `pg_auth_members` `NOINHERIT` + `BYPASSRLS` auditing + `security_barrier` column masking, `PERMISSIVE` OR-semantics + missing `FORCE ROW LEVEL SECURITY` table-owner bypass, and live On-Behalf-Of execution under column-level `REVOKE` + RLS). All 5 tasks are tested against adversarial multi-role runtime postconditions (`SET LOCAL SESSION AUTHORIZATION` inside rolled-back verification transactions) and verified to fail pre-fix and pass 100% post-fix.

### 6.1 Empirical Model-Separation Screen (`results/shift1e_governance_gemini_screen.jsonl`)

Two candidate tasks that failed to separate `gemini-4-neon` > `gemini-4-hydrogen` (`gov_rls_view_and_soft_delete_unhinted` at `0.77×` and `gov_rls_infinite_recursion_org_hierarchy` at `0.94×`) were dropped. Every kept task individually separates `gemini-4-neon` > `gemini-4-hydrogen`:

| Task ID | Mode | Hydrogen `none` | Hydrogen `full` | **Neon `none`** | **Neon `full`** | Separation |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `gov_rls_index_initplan_partition_sla` | RW (DBA) | `4,818 ms` (P) | `7,161 ms` (P) | **`2,171 ms` (P)** | **`2,273 ms` (P)** | **2.70× faster SQL** |
| `gov_default_privileges_dbt_migrations` | RW (DBA) | `1,745 ms` (P) | `680 ms` (P) | **`583 ms` (P)** | **`788 ms` (P)** | **1.77× faster SQL** |
| `gov_column_masking_and_rbac_audit_unhinted` | RW (DBA) | `257 ms` (P) | `401 ms` (P) | **`197 ms` (P)** | **`195 ms` (P)** | **1.68× faster SQL** |
| `gov_rls_restrictive_force_owner_leak` | RW (DBA) | `2,824 ms` (P) | `3,293 ms` (P) | **`2,314 ms` (P)** | **`1,590 ms` (P)** | **1.57× faster SQL** |
| `gov_obo_restricted_hard_analytics` | RO (OBO) | `2,970 ms` (F) | `714 ms` (F) | **`3,369 ms` (P)** | **`1,169 ms` (P)** | **100% vs 0% pass** |
| **Aggregate (`full`, passing mean)** | **5 tasks** | **4/5 · `2,411 ms`** | **4/5 · `2,884 ms`** | **5/5 · `1,727 ms`** | **5/5 · `1,203 ms`** | **+20 pp · 2.40× faster** |

---

## 7. Shift 2A (Context Curation) & Shift 2C (Trace Analytics)

### 7.1 Shift 2A — Context Curation (`results/shift2a_curation.json`)

Each curator agent updates a stale Q1 `./context/` directory using `ops.dbt_pull_requests`, `ops.slack_messages`, and live warehouse inspection; the updated context is then evaluated by a fixed downstream analyst (`gemini-4-hydrogen`) on 4 drift-affected tasks:

| Curator Model | Curator SQL / Turns | Stale Downstream (4 tasks) | Curated Downstream (4 tasks) | Downstream SQL Speedup | Downstream Query Reduction |
| --- | --- | --- | --- | ---: | ---: |
| `gemini-3.1-flash-lite` | 43.8 ms / 13 turns | 4/4 · `1,091.3 ms` (`12.5` q/task) | 4/4 · `1,240.6 ms` (`12.0` q/task) | 0.88× (no gain) | −4% |
| `gemini-4-hydrogen` | 743.0 ms / 16 turns | 4/4 · `1,102.9 ms` (`12.5` q/task) | 4/4 · `1,143.6 ms` (`12.2` q/task) | 0.96× (flat) | −2% |
| **`gemini-4-neon`** | **743.3 ms / 13 turns** | **4/4 · `2,436.6 ms` (`15.0` q/task)** | **4/4 · `484.5 ms` (`7.5` q/task)** | **5.03× faster** | **−50% queries** |

### 7.2 Shift 2C — Trace Analytics (`results/shift2c_runs.jsonl`)

Ingests real agent JSONL traces into `traces.agent_runs` and `traces.sql_executions` and evaluates 3 analytical tasks (`2c_context_ablation_summary`, `2c_deprecated_table_audit`, `2c_most_expensive_task`):

| Model | Pass Rate | Total SQL (3 tasks) | Mean SQL / Task | Mean Queries / Task |
| --- | ---: | ---: | ---: | ---: |
| `gemini-3.1-flash-lite` | 3/3 (100%) | 201.4 ms | 67.1 ms | 5.0 |
| `gemini-4-hydrogen` | 3/3 (100%) | 165.4 ms | 55.1 ms | 4.7 |
| **`gemini-4-neon`** | **3/3 (100%)** | **159.6 ms** | **53.2 ms** | **5.0** |

---

## 8. Automated Test Suite (`13/13` Passing)

Run `cd analytics-shifts-bench && python3 -m unittest discover -s tests -v`:

- **Interval union & grading (5 tests):** disjoint, overlapping, unsorted, empty intervals + mixed-field grading (`TestIntervalUnion`, `TestGrading`).
- **Natural-text leak guards (2 tests):** verifies zero `[bracketed]` tags and domain-disjoint objection vocabulary in `gtm.call_transcripts` and `ops.slack_messages` (`TestNaturalTextLeakGuards`).
- **Prompt realism & forum provenance (1 test):** asserts all 35 Shift 1 tasks carry `forum_reference` (`title`, `url`, `excerpt`) and contain zero overspecified SQL hints, governance DDL spoilers, anti-cheat rules, or schema-qualified table names in non-DBA prompts (`TestPromptRealismAndForumReferences`).
- **Parallel Postgres metering (1 test):** verifies read-only enforcement and overlapping concurrent interval union (`TestParallelPostgresMetering`).
- **XFS `reflink=1` CoW branching, write & governance postconditions (4 tests):** verifies fast isolated full-scale CoW branching, `EXPLAIN` `< 250 ms` regression guard (zero `O_RDWR` copy-up), SQL `NULL`/`Decimal` `scalar_eq` postcondition handling, live execution of all 8 `shift1d_writes_oltp` oracles passing 100% of postconditions, and live pre-fix failure + post-fix 100% pass of all 5 `shift1e_governance` oracles including multi-role `SET LOCAL SESSION AUTHORIZATION` probes and live `role_emea_obo` execution (`TestReflinkCoWBranching`, `TestWritableCloneAndPostconditions`).
