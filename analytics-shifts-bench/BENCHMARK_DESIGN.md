# Analytics Shifts Benchmark — Empirical Design & Task Justification

This document explains **why every data property, schema quirk, metric, and task** in `analytics-shifts-bench` exists, grounding each decision in published empirical warehouse workload studies, practitioner analyses, and recent NL2SQL/database-agent benchmarks.

---

## 1. Empirical Sources & Workload Grounding

| Source | Key Empirical Finding | How `analytics-shifts-bench` Reflects It |
|---|---|---|
| **Redset: Amazon Redshift Fleet Study** (Saxena et al., VLDB 2024, [arXiv:2408.05184](https://arxiv.org/abs/2408.05184)) | Only **48.9%** of production warehouse queries are `SELECT` (**28.6%** of runtime). Writes/DML/CTAS account for **~40%+** (`INSERT` 19.5%, `COPY` 7.4% / 38.3% runtime, `DELETE` 6.6%, `UPDATE` 3.8%, `CTAS` 1.9% / 16.4% runtime). Table sizes are heavy-tailed; 86.6% of tables are untouched daily while 13.4% actively mutate. | Adds the **`shift_writes_oltp`** track (8 isolated read/write PostgreSQL tasks covering transactional multi-table DML, idempotent upserts, SCD2 merges, partition-scoped dedup/backfills, DQ quarantine ingestion, read-after-write remediation, and DBA index tuning) alongside 22 read tasks (~73% read / ~27% write across 30 core tasks). |
| **Snowset / Cloud Analytics Benchmark** (van Renen & Leis, VLDB 2023) | Production cloud warehouse workloads split into **59% read/write transforms**, 28% read-only BI, 13% write-only; median query scans 5.3 MB while tail scans are multi-GB. | Combines ~5–50 ms indexed/rollup queries with multi-second unpruned scans on a 10.9M-row partitioned `prod.fct_product_events` table and a 2.4M-row unindexed decoy `raw.web_events_v1`. |
| **LiveSQLBench & BIRD-Interact** (Li et al., ICLR 2026) | Enterprise database interaction spans **~65% BI reads and ~35% CRUD/DML/DDL** management tasks; write tasks require isolated DB state and **executable SQL postcondition test suites** rather than comparing SQL strings. | Forks the **full 4.3 GB / ~15M-row stock PostgreSQL 16 database** per rollout in **~150 ms O(1)** via **100% open-source block-level XFS `reflink=1` / Btrfs CoW branching** (`cp -a --reflink=always`, zero copy-up on `O_RDWR`, with `CREATE DATABASE ... TEMPLATE` fallback on non-Linux hosts), enforces real `FOREIGN KEY`, `CHECK`, and `UNIQUE` constraints plus `COMMENT ON TABLE` contracts, and grades every write task via deterministic SQL postconditions (`scalar_eq`, `zero_rows`, `rows_eq`, `plan_no_seq_scan`, server-side `EXPLAIN ANALYZE` latency SLA). |
| **dbt Discourse, r/analytics & HubSpot dbt Testing** (practitioner threads on analytics engineering traps) | Recurring real-world failure modes: **SCD Type 2** point-in-time snapshot joins (`valid_from`/`valid_to`), **fan-out** joins across 1-to-many tables, **date-spining** `[start_date, end_date)` intervals, **upstream schema drift / unexpected enum values**, broken incremental backfills (duplicate PKs), metric definition breaks, and **Simpson's paradox** mix shifts. | Plants every single one of these traps deterministically from a seedable `WorldConfig`: `prod.dim_account_history` (SCD2), `prod.fct_subscription_addons` (2.4x fan-out), half-open `[started_at, ended_at)` subscriptions, `staging.raw_partner_invoices_dirty` (orphans, unexpected enums, negatives, duplicates), August ETL duplicate retries, mid-quarter lead-score threshold break, and Q3 SMB promo Simpson's paradox. |
| **Spider 2.0** (Lei et al., ICLR 2025, [arXiv:2411.07763](https://arxiv.org/abs/2411.07763)) | Real enterprise workflows involve 100s of columns, multi-schema clutter (staging/legacy/archive tables), external docs/runbooks, and multi-turn bash+SQL iteration. | Provides 46 tables across 7 schemas (`prod`, `raw`, `staging`, `legacy`, `ops`, `gtm`, `archive`), deprecated decoy tables (`raw.salesforce_leads_v1`, `legacy.mrr_snapshot_old`), unstructured Slack/dbt-PR/transcript tables, and a single-tool `bash` agent harness with `sql` CLI. |
| **Rosetta** (PACMMOD Dec 2026, [doi:10.1145/3856368](https://doi.org/10.1145/3856368)) | Synthetic text benchmarks leak ground truth when using explicit `[bracketed]` tags; natural prose with **implicit realization** and **static leak guards** eliminates trivial regex shortcuts. | Upgraded `gtm.call_transcripts` to varied natural-language AE debrief prose with **zero `[bracketed]` tags** and a unit-tested static leak guard ensuring domain-disjoint classification across all objection categories. **Deliberate divergence from Rosetta:** we keep correctness and SQL efficiency **strictly coupled per rollout** (reporting `Pass Rate`, `Pass@Budget`, `Session SQL` over passed runs, `Sum Sq Latency` $\sum d_i^2$, and `Queries/Session`) rather than Rosetta's decoupled best-of-3 reporting, because a fast wrong query or a slow lucky retry should not be cherry-picked separately. |

---

## 2. Core Metrics & Harness Principles

1. **Pluggable Engine (`QueryEngine` ABC):** `PostgresEngine` implements both `execute_readonly` (`SET TRANSACTION READ ONLY`) and `execute_readwrite` (full DML/DDL/multi-statement `BEGIN; ... COMMIT;` transactions). Swapping in DuckDB, DataFusion, or Snowflake requires implementing only `QueryEngine`.
2. **Total Session SQL (`sql_seconds`, Union of Active Intervals):** Every `sql` invocation passes through `MeteredSqlProxy`, which records `[t_start, t_end]` on a monotonic clock and computes `merge_intervals_seconds(intervals)` across the entire session (not per-query average). Agents can run independent queries concurrently in bash (`sql "..." & sql "..." & wait`) without double-counting overlapping wall time.
3. **Coupled Accuracy + Efficiency Reporting (No Arbitrary Penalty Constants):**
   - **Pass Rate:** exact match on all JSON answer fields AND (for write tasks) all SQL postconditions.
   - **Pass@Budget (`Pass ≤250 / 500 / 1000 ms`):** fraction of all tasks that both PASS and finish under a strict total-session SQL latency budget — cleanly unifying accuracy and speed with zero magic penalty constants.
   - **Session SQL (Mean & Median, passed runs only):** total active DB wall time across the session for passing rollouts.
   - **Sum of Squared Query Latencies ($\sum_{i=1}^{n} d_i^2$, passed runs only):** quadratic penalty on heavy-tail slow scans (e.g., one 2 s full-table scan costs $4.0\text{ s}^2$ vs ten 20 ms indexed queries costing $0.004\text{ s}^2$).
   - **Queries / Session & Turns / Session:** directly measures query round-trip economy (note: because $a^2+b^2 < (a+b)^2$, squaring individual latencies penalizes tail scan blowups rather than query count, so `Queries / Session` is tracked alongside $\sum d_i^2$).
4. **Production DBA Guardrail:** Both `analyst_ro` and `analyst_rw` have `max_parallel_workers_per_gather = 0`, preventing a single naive full-table scan from saturating all CPU cores while still allowing concurrent independent queries across connections.

---

## 3. Complete Task Catalog & Empirical Justification (30 Core Tasks + Tracks 2A & 2C)

### Track 1A — Context-as-Index (`shift1a_index`, 7 Read Tasks)
Tests whether an agent discovers pre-aggregated rollups, partition pruning, deduplication, currency conversion, and fan-out avoidance to minimize `sql_seconds`.

| Task ID | Failure Mode / Empirical Motivation | Why Context / Reasoning Matters |
|---|---|---|
| `1a_aug_api_calls` | August ETL retry duplicates (~22%) on 10.9M-row partitioned `prod.fct_product_events` | Rollup `prod.agg_daily_product_usage` takes ~8 ms vs ~2.2 s naive scan (and avoids raw `COUNT(*)` overcount). |
| `1a_q3_paid_revenue_usd` | Multi-currency `amount_cents` vs `amount_usd_cents`, status filter, internal/sandbox exclusions | `prod.agg_monthly_revenue` answers in ~8 ms vs full `fct_invoices` join; avoids `legacy.mrr_snapshot_old`. |
| `1a_addon_fanout_mrr` | Classic 1-to-many join fan-out (`fct_subscriptions` × `fct_subscription_addons`) | Pre-aggregating active add-ons by `subscription_id` prevents ~2.4x overcounting of base MRR. |
| `1a_sep_top_account_events` | Partition pruning (`event_month = DATE '2026-09-01'`) vs `DATE_TRUNC(event_ts)` full scan | Pruning 11/12 partitions cuts SQL time by ~12x while counting `DISTINCT event_id`. |
| `1a_paid_search_lowest_cac` | Cross-fact attribution (`fct_ad_spend` + `agg_daily_funnel` / `fct_leads`) | Combines ad spend and converted paid leads cleanly without scanning deprecated `raw.salesforce_leads_v1`. |
| `1a_enterprise_top_growth_industry` | YoY industry revenue expansion across official enterprise accounts | Rollup `prod.agg_monthly_revenue` solves in ~9 ms instead of joining 613k invoices + accounts. |
| `1a_aug_alert_invoice_retention` | Cross-domain behavioral cohort join (`fct_product_events` Aug partition -> Sep paid invoices) | Must prune to `event_month = DATE '2026-08-01'` and apply official account exclusions. |

### Track 1B — Context-as-Consensus (`shift1b_consensus`, 7 Read Tasks)
Tests organizational truth discovery across unstructured `ops.slack_messages`, `ops.dbt_pull_requests`, SCD2 history, and statistical pitfalls.

| Task ID | Failure Mode / Empirical Motivation | Why Context / Reasoning Matters |
|---|---|---|
| `1b_enterprise_mqls_q3` | Deprecated table trap (`raw.salesforce_leads_v1`) + updated score threshold (`>=80`) | Context/Slack/PRs reveal the threshold change and spam/test exclusions. |
| `1b_metric_break_apples_to_apples` | Mid-quarter metric definition break (`is_qualified_at_ingest` shifts on Aug 12) | Naive `is_qualified_at_ingest` shows a fake drop; recomputing `lead_score >= 80` across Q2 & Q3 recovers true +11% growth. |
| `1b_simpsons_paradox_conversion` | Simpson's paradox from Q3 SMB promo surge (headline drops while all 3 segments improve) | Requires segment-level slicing rather than accepting headline blended conversion. |
| `1b_checkout_bug_impact` | Undocumented localized `(EU, Safari)` checkout regression after Sep 5 cookie change | Not documented in `context=full`; requires systematic slicing + counterfactual lost-paid calculation. |
| `1b_official_enterprise_nrr` | Official 12-month cohort NRR definition vs deprecated `legacy.mrr_snapshot_old` | Must discover exact cohort rules (Q3 2025 paying enterprise cohort, USD paid invoices, official exclusions). |
| `1b_q1_enterprise_cohort_mrr_rev` | 4-table fan-out-safe cohort analysis (`dim_accounts`, `fct_subscriptions`, `fct_subscription_addons`, `fct_invoices`) | Combining two independent 1-to-many facts requires separate pre-aggregation CTEs. |
| `1b_scd2_q1_enterprise_revenue` | **SCD Type 2 point-in-time attribution** (`prod.dim_account_history`) vs current `dim_accounts` | ~18% of enterprise accounts upgraded from `mid_market` in April; joining current `dim_accounts` overstates Q1 enterprise revenue by ~$12.9M (~25%). |

### Track 2B — Hard Multi-Step Analytics (`shift2b_hard`, 8 Read Tasks)
Long-horizon SQL & diagnostic tasks testing advanced window functions, cross-modal text+SQL joins, JSONB incident forensics, and algorithmic SQL efficiency.

| Task ID | Failure Mode / Empirical Motivation | Why It Separates Frontier Models |
|---|---|---|
| `2b_revenue_waterfall_q2_q3` | Full New / Expansion / Contraction / Churn SaaS revenue bridge | Requires `FULL OUTER JOIN` of Q2 & Q3 per-account USD paid revenue with official exclusions. |
| `2b_14d_lead_activation_join` | Bounded inequality temporal join (`lead.created_date .. +14d` against 10.9M events) | Must prune partitions (`2026-07`..`2026-10`) and use semi-join `EXISTS` instead of Cartesian explosion. |
| `2b_cohort_retention_m1_m3_m6` | Global first-event acquisition cohort retention across 12 monthly partitions | Must determine true first-ever event month globally before computing M1/M3/M6 logo retention. |
| `2b_lost_objection_active_mrr` | **Natural-prose sales call transcripts** (zero `[bracket]` tags!) + fan-out-safe active MRR join | Agent must inspect prose in `gtm.call_transcripts`, classify buyer objections accurately without regex tag shortcuts, and join pre-aggregated active MRR. |
| `2b_sep_query_sessions` | Gaps-and-islands 30-minute user sessionization on Sep `query_run` events | Partition-pruned `LAG(event_ts) OVER (PARTITION BY account_id, user_id ORDER BY event_ts)`. |
| `2b_expanding_enterprise_usage` | Cross-quarter revenue expanders joined against deduplicated Q2 vs Q3 event usage | Multi-partition indexed probe + August `COUNT(DISTINCT event_id)` deduplication. |
| `2b_latency_regression_mrr_impact` | JSONB `(payload_json::jsonb)->>'sdk'` p95 regression forensics + enterprise MRR blast radius | Isolates `py-2.5` spike start date, `PERCENTILE_CONT(0.95)`, and active MRR of impacted accounts. |
| `2b_date_spine_peak_active_subs` | **Half-open `[started_at, ended_at)` interval date-spining** across 92 days of Q3 2026 | O(N) event sweep-line (`+1` start / `-1` end + cumulative window sum) runs in ~26 ms vs ~1.5 s Cartesian `CROSS JOIN generate_series`. |

### Track 3 — Write / OLTP / Operational DML & DDL (`shift_writes_oltp`, 8 Writable Tasks)
Grounded in Redset (VLDB 2024), Snowset (VLDB 2023), LiveSQLBench, and BIRD-Interact (ICLR 2026). Every rollout forks an isolated **block-level XFS `reflink=1` CoW branch** of the **full 4.3 GB / ~15M-row stock PostgreSQL 16 warehouse** in ~150 ms with zero copy-up on `O_RDWR` (with `asbench_oltp_tpl` template fallback on non-Linux hosts) and is graded by deterministic SQL postconditions + optional `answer.json`.

| Task ID | Real-World Operational Workflow | SQL Postconditions Enforced |
|---|---|---|
| `rw_oltp_atomic_plan_upgrades` | Atomic multi-table OLTP billing upgrade (**250 pending rows**: 220 valid + 30 mixed invalid; subscription update + proration invoice + audit log + quarantine, guided by `COMMENT ON TABLE` / runbooks rather than SQL recipes) | Exact `applied=220` / `rejected=30`, exact post-upgrade MRR sum, exact invoice count & sum (`$81,125`), 220 audit rows, 30 quarantine rows, zero corruption of invalid subs. |
| `rw_oltp_idempotent_webhook_upsert` | Out-of-order, tie-broken `(event_ts, event_seq)`, and replay-safe webhook state upsert into `ops.webhook_state` | Exact row-for-row equality of entire `ops.webhook_state` table (verifies stale webhooks never regress newer existing state). |
| `rw_etl_scd2_dimension_merge` | Atomic multi-event CDC SCD Type 2 merge of `staging.incoming_account_changes` (10 two-event sequential accounts + 35 single-change accounts + 35 no-ops) into `prod.dim_account_history` + `dim_accounts` sync | Exact 55 new versions across 45 changed accounts (35 no-ops skipped), zero accounts with `!= 1` current row, zero overlapping intervals, **zero date gaps** (`valid_to + 1 = next_valid_from`), zero `dim_accounts` drift. |
| `rw_etl_aug_dedup_backfill` | Partition-scoped in-place deduplication of `prod.fct_product_events_2026_08` (**981,291 rows -> 900,000 clean** in the full **10.9M-row** partitioned table) + August-only rebuild of corrupted `prod.agg_daily_product_usage` | Zero duplicate `event_id`s in Aug partition, exact clean row count (`900,000`, `81,291` duplicates removed), exact Aug rollup match, and non-August rollup months verified completely untouched. |
| `rw_dq_quarantine_partner_invoices` | Schema-drift & multi-currency partner batch ingestion (**300 rows**) into constrained `prod.fct_invoices` (`FK`, `CHECK`, `PK`): FX-convert 50 `EUR`/`GBP` rows arriving with `amount_usd_cents IS NULL` using FY26 rates and route invalid rows to `ops.data_quality_quarantine` per `COMMENT ON TABLE` / runbooks | Exact 230 loaded invoices & FX-converted USD sum (`$444,630`) + exact `ops.data_quality_quarantine` breakdown across 5 violation codes (`orphan_account`: 15, `invalid_status`: 15, `unsupported_currency`: 15, `non_positive_amount`: 10, `duplicate_invoice_id`: 15). |
| `rw_oltp_read_after_write_remediation` | Apply `ops.remediation_queue` (`mark_internal_account` + `void_duplicate_invoice`), identify and refresh affected downstream Q3 revenue summary tables, and report post-remediation Q3 revenue & official Enterprise NRR | Zero pending queue rows, all targets updated, zero cell discrepancy between `prod.agg_monthly_revenue` and live `fct_invoices JOIN dim_accounts` across Q3, exact post-remediation KPIs. |
| `rw_dba_index_and_sla_optimization` | Pure on-call DBA latency alert (no index-type or `ANALYZE` hints): optimize slow cross-partition JSONB latency monitor query on the **full 10.9M-row `prod.fct_product_events`** | Unchanged `10,881,291` row count (anti-cheating), `EXPLAIN` has ZERO `Seq Scan` nodes, and 3-run median server-side `EXPLAIN ANALYZE` `Execution Time < 20.0 ms` (down from **~5,874 ms** unindexed — **>500× speedup**) with exact matching count (`12,500`). |
| `rw_oltp_credit_memo_and_balance` | Idempotent transactional SLA credit issuance (`prod.fct_credit_memos`, `prod.dim_accounts.credit_balance_usd_cents`, `ops.billing_audit_log`) enforcing a **$1,000 cumulative per-account incident cap** across pre-existing + multi-request batches in `request_id` order | Exact 48 total memos (8 pre-existing + 40 newly granted), zero unapproved memos, **zero accounts exceeding $1,000 (`100,000` cents)**, zero per-account credit balance mismatch, exact 48 audit entries. |

### Tracks 2A & 2C — Shift 2 Meta-Analytics
- **Track 2A (`eval-curation`):** Agents inspect stale `context/` + live warehouse + `ops.dbt_pull_requests`/`ops.slack_messages`, edit context files in place, and are graded deterministically by downstream Shift-1 pass-rate & SQL-time lift.
- **Track 2C (`run-traces`):** Ingests prior agent run JSONL traces into `ops.agent_runs` and `ops.agent_sql_queries`, asking agents to diagnose model/track regressions and heavy-tail SQL bottlenecks.
