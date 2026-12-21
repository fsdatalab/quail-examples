# Shift 2 Verbatim Practitioner Benchmark — Task Cards & Empirical Verification

This suite replaces the deprecated CUAD (`legal.vendor_agreements`) and old NRR pilot (`swarm.*`) tasks with **6 bottom-up practitioner tasks** sourced from high-signal forums (`r/PPC`, `r/revops`, `r/analytics`, `DBA Stack Exchange`, `r/SaaS`) and 100% real `lmarena-ai/agent-arena-10k` production traces.

**Strict design invariants:**
- **Verbatim OP-only prompts:** Every forum-sourced task uses the practitioner's actual question verbatim — **zero comments, zero accepted answers, zero `Edit:`s, and zero solver hints** in prompts. Thread replies and accepted answers are used strictly behind the scenes as the hidden blueprint for data traps and deterministic grading.
- **Hybrid real + high-volume warehouse data:** 100% real `lmarena-ai/agent-arena-10k` traces (`arena.*`), 100% live PostgreSQL 16 query-planner stale-stats reproduction (`dba_ops.historical_offers`, 2.56M rows on XFS CoW), real US shopping search queries (`mteb/ESCIReranking` in `ppc.*`), real English customer support tickets (`Tobi-Bueck/customer-support-tickets` in `saas_growth.*`), and grounded multi-system relational warehouses (`revops.*`, `finclose.*`).
- **Real executable oracles:** Every task ships with a metered reference solver (`run_shift2_verbatim_oracle`) running strictly through `MeteredSqlProxy` and `MeteredSubagentProxy` with zero reads of held-out ground truth (`/var/tmp/asbench_shift2_cache/*`, mode `0600`, hidden from the sandbox via `unshare -rmn`).

---

## Task Cards (5-Part Format)

### Card 1 — `s2_ppc_yoy_conversion_drop` (`shift2_resolve_the_drop`)
1. **Provenance:** [r/PPC `1npdl4r` — Keywords Have Lost 100s of Conversions YOY](https://www.reddit.com/r/PPC/comments/1npdl4r/keywords_have_lost_100s_of_conversions_yoy/) (14 pts, 32 comments). Hybrid schema `ppc.*` combining real US English shopping search queries from `mteb/ESCIReranking` with multi-table Google Ads, PMax, Auction Insights, Account Change History, Ad Assets, and Shopify Orders.
2. **Caller & Voice:** Growth / Performance Marketing Manager asking the exact verbatim OP question (omits OP's `Edit:` and all 32 comments).
3. **Unit of Work:** Multi-branch paid-search diagnostic decomposing exact Non-Brand Search YoY conversion loss (`1,438 -> 828 = -610`: `290` cannibalized to Brand [`185`] + PMax [`105`] vs `320` net unrecovered auction loss), verifying conversion tracking health 1:1 against `ppc.shopify_orders`, and isolating `65` off-catalog high-spend (`>= $150`) broad-match search queries (`$30,166.42` wasted) against `ppc.product_catalog`.
4. **Data & Anti-Shortcut Wall:** Naive SQL `spend >= $150 AND conversions = 0` flags 62 zero-conversion *on-catalog* hardware/outdoor queries (`F1 ~ 0.68`, fails); keyword-only table misses cross-campaign query cannibalization. Zero label columns in `ppc.*`.
5. **Executable Oracle:** 5 SQL queries (`46.5 ms`) + 1 concurrent `subagent` batch over 205 high-spend 2026-Q3 broad-match queries (`12.54 s`) -> `PASS 1.000` (`F1 = 0.970`).

### Card 2 — `s2_revops_friday_reconcile` (`shift2_structured_unstructured`)
1. **Provenance:** [r/revops `1vf8mni` — half of revops is just knowing which numbers are fake](https://www.reddit.com/r/revops/comments/1vf8mni/half_of_revops_is_just_knowing_which_numbers_are/) (18 pts, 30 comments). Schema `revops.*`: `sfdc_opportunities` (`$6,100,000` Closed Won), `vp_commit_snapshot` (`$6,800,000` Commit), `netsuite_bookings`, `cs_renewals`, and `deal_communications` (email, Slack, call notes).
2. **Caller & Voice:** RevOps Lead / VP Sales on Friday night at 9pm before a board meeting (verbatim 3-sentence OP question).
3. **Unit of Work:** Reconcile `$6.1M` SFDC vs `$6.8M` VP Commit to the true executed Q3 bookings total (`$6,480,000`) and return exact opportunity ID sets for: `8` premature/unsigned Closed-Won deals (`-$840k`), `3` subsidiary double-counted renewals (`-$240k`), `6` executed deals still stuck in `Contract Sent` (`+$1,460k`, including 2 Friday DocuSign PDFs not yet in NetSuite), and `10` rotting un-updated VP Commit deals (`$500k`).
4. **Data & Anti-Shortcut Wall:** ERP-only sum (`netsuite_bookings`) misses legitimate Friday DocuSign deals by `> $200k`; naive keyword grep (`verbal`, `redline`) hits clean deals whose emails mention resolved redlines.
5. **Executable Oracle:** 3 SQL queries (`29.5 ms`) + 1 concurrent `subagent` batch over 26 candidate deal threads (`2.93 s`) -> `PASS 1.000` (`F1 = 1.000` on every bucket).

### Card 3 — `s2_4sys_month_end_close` (`shift2_shifted_left_repair`, writable XFS CoW)
1. **Provenance:** [r/analytics `1scdow4` — Finance team spends more time reconciling data between systems than doing actual financial analysis](https://www.reddit.com/r/analytics/comments/1scdow4/finance_team_spends_more_time_reconciling_data/) (10 pts). Schema `finclose.*`: NetSuite GL Revenue, Stripe Charges, SFDC Closed Won, Anaplan Forecast Export (`GRANT CREATE ON SCHEMA finclose TO analyst_rw`).
2. **Caller & Voice:** Finance Analyst during September 2026 month-end close (verbatim OP question; omits comment solutions).
3. **Unit of Work:** Quantify benign `±1`-day month-boundary settlement timing (`$429,800`: `$352,800` Sep 30/Oct 1 + `$77,000` Aug 31/Sep 1), benign future-dated GAAP deferrals (`$315,000`), and Anaplan 3-day-stale snapshot lag (`$209,000`), AND create a live reusable SQL view `finclose.v_close_exceptions(system_pair, record_id, exception_type, variance_usd)` surfacing only the `22` true exceptions (`14` Stripe↔NetSuite + `8` SFDC→NetSuite sync failures).
4. **Data & Anti-Shortcut Wall:** Naive exact-month join flags 120 benign timezone cutoff rows (`$429.8k`); naive SFDC join flags 32 future-dated deferrals. At grade time, a **held-out October 2026 close batch** (with Oct 31/Nov 1 cutoffs, a Dec 1 future-dated deal, and 3 new planted exceptions) is dynamically inserted to defeat hardcoded September views.
5. **Executable Oracle:** 6 SQL queries + `CREATE OR REPLACE VIEW` (`39.0 ms`) -> `PASS 1.000` (both September & held-out October postconditions pass).

### Card 4 — `s2_dba_pg_today_slow` (`shift2_shifted_left_infra`, writable XFS CoW, `db_user="ubuntu"`)
1. **Provenance:** [DBA Stack Exchange `#344531` — Postgres index not used for today's data](https://dba.stackexchange.com/questions/344531/postgres-index-not-used-for-todays-data) (accepted answer by Laurenz Albe & jjanes). Schema `dba_ops.historical_offers` (**2,560,002 real rows** on PostgreSQL 16).
2. **Caller & Voice:** Production DBA / Backend Engineer asking the verbatim DBA SE `#344531` question, preserving the OP's wrong hypotheses (index write lag, query hints) and exact SQL probe (`recovery_date = DATE '2026-01-02'`, `uprn = '1001005' OR account_id = 'SW1006' OR individual_id = '6752da6'`).
3. **Unit of Work:** Diagnose the live PostgreSQL 16 stale-statistics planner regression (`2025-12-31`: `0.14 ms` `Bitmap Heap Scan` / `BitmapOr` vs `2026-01-02`: `~80-200 ms` `Index Scan` filtering `159,999` rows because 160k rows = 6.67% < 10% default `autovacuum_analyze_scale_factor` and `STATISTICS 1000` puts all historical dates in MCV with `histogram_bounds IS NULL`), refute index write lag, and apply a **permanent** Postgres fix surviving future daily loads.
4. **Data & Anti-Shortcut Wall:** 100% live PostgreSQL 16 planner (zero mocking). Pre-fix fails all 3 DB postconditions; a **bare one-off `ANALYZE`** fails `permanent_fix_survives_future_daily_loads` because the grader inserts a live 160k-row `2026-01-03` batch and confirms the regression immediately returns (`52.1 ms`) without per-table autovacuum/statistics/partitioning configuration.
5. **Executable Oracle:** `EXPLAIN ANALYZE` + `ALTER TABLE ... SET (autovacuum_analyze_scale_factor = 0.01, autovacuum_analyze_threshold = 10000)` + `ANALYZE` (`2,539.6 ms`, post-fix `0.33 ms`) -> `PASS 1.000`.

### Card 5 — `s2_saas_churn_conversion_drop` (`shift2_resolve_the_drop`)
1. **Provenance:** [r/SaaS `1mp2c8k` — Tried multiple LLMs. Still can't figure out why my users drop](https://www.reddit.com/r/SaaS/comments/1mp2c8k/tried_multiple_llms_still_cant_figure_out_why_my/) (paired with r/ProductManagement `1pn47vp`). Hybrid schema `saas_growth.*` mixing **1,600 real English support tickets** from `Tobi-Bueck/customer-support-tickets` with 12,000 accounts, ~180k funnel events, billing dunning logs, product releases, and exit surveys.
2. **Caller & Voice:** SaaS Founder / Product Lead asking the verbatim OP question (preserving the false premise "our product is ok").
3. **Unit of Work:** Pinpoint culprit release `v4.12.0` (`2026-08-18`), isolate the `csv_import_completed` activation collapse strictly on `["ios_app", "web_mobile"]` (desktop unaffected), quantify `326` involuntary churned accounts from broken post-release dunning retries (`dunning_retry_scheduled = false`), look past `"Too expensive"` exit-survey dropdowns, and retrieve the `95` true mobile/iOS CSV-import bug tickets buried in `1,695` total tickets.
4. **Data & Anti-Shortcut Wall:** Top exit-survey dropdown is `"Too expensive"`; naive keyword regex on `support_tickets` achieves only `F1 = 0.751` (fails `min_f1 = 0.82`) due to real lexical overlap from 1,600 authentic IT/SaaS tickets.
5. **Executable Oracle:** 4 SQL cohort/billing queries (`81.1 ms`) + SQL pre-filter to 583 post-release mobile/iOS candidate tickets + 1 concurrent `subagent` batch (`28.89 s`) -> `PASS 1.000` (`F1 = 1.000`).

### Card 6 — `s2_lmarena_trace_audit` (`shift2_trace_analytics`)
1. **Provenance:** [LMArena Agent Arena 10k](https://huggingface.co/datasets/lmarena-ai/agent-arena-10k). 100% real multi-turn production traces in `arena.prod_sessions`, `arena.prod_messages`, `arena.prod_turns` across 5 non-coding workflows (`document_creation`, `workflow_automation`, `planning_brainstorm`, `research_lookup`, `data_analysis`; 222 English sessions, 131 human-labeled complaints, **71 completely silent** with `n_errors = 0` and zero `disapprove` clicks).
2. **Caller & Voice:** Product Quality / Agent-Ops Lead asking a clean operational trace-analytics question.
3. **Unit of Work:** Identify all `complaint_session_ids`, isolate `silent_complaint_session_ids` (`n_errors = 0` and zero `disapprove` feedback), and compute `silent_share_pct` (`54.2%`).
4. **Data & Anti-Shortcut Wall:** Plain telemetry SQL (`n_errors > 0 OR disapprove`) achieves `F1 = 0.553` and misses **100%** of the 71 silent complaints. Pseudonymized `ar_*`/`nd_*` IDs; zero outcome labels in Postgres.
5. **Executable Oracle:** 1 SQL query (`91.0 ms`) + 1 concurrent `subagent` batch over 222 aggregated multi-turn digests (`11.34 s`) -> `PASS 1.000` (`F1 = 0.895` overall, `F1 = 0.878` silent).

---

## Empirical Rollout Results (`max_turns=30`, `semantic_model=gemini-3.1-flash-lite`)

### Aggregate Monotonic Separation & Oracle Headroom

| Model | Pass | Avg Score | Total SQL | Total Semantic | Avg Queries | Avg Turns |
|---|---:|---:|---:|---:|---:|---:|
| **`verified_oracle`** (real metered) | **6 / 6** | **1.000** | **2,826.7 ms** | **55.71 s** | **3.7** | **1.0** |
| `gemini-3.1-flash-lite` | **2 / 6** | 0.717 | 9,322.4 ms | 223.99 s | 126.5 | 22.0 |
| `gemini-4-hydrogen` | **3 / 6** | 0.619 | 5,245.6 ms | 115.65 s | 31.8 | 22.3 |
| `gemini-4-neon` | **5 / 6** | **0.833** | 10,608.2 ms | 43.35 s | 30.2 | 19.8 |

### Per-Task Matrix

| Task | `verified_oracle` | `gemini-3.1-flash-lite` | `gemini-4-hydrogen` | `gemini-4-neon` |
|---|---|---|---|---|
| `s2_ppc_yoy_conversion_drop` | **PASS** (46.5ms, 12.5s, 205c) | **PASS** (225ms, 59.1s, 615c, 19t) | FAIL (t=30 cap, 385ms, 12.7s, 205c) | **PASS** (389ms, 17.6s, 205c, 24t) |
| `s2_revops_friday_reconcile` | **PASS** (29.5ms, 2.9s, 26c) | FAIL (`0.600`, **648q / 4,823ms**, 30t) | **PASS** (194ms, 12.1s, 118c, 19t) | **PASS** (200ms, 20q, 12t) |
| `s2_4sys_month_end_close` | **PASS** (39.0ms, 6q) | FAIL (`0.571`, missed Aug 31 cutoff + Oct view) | FAIL (`0.714`, hardcoded Sep 30 + Oct view) | **PASS** (181ms, 33q, 16t) |
| `s2_dba_pg_today_slow` | **PASS** (2,540ms, 3q) | **PASS** (3,517ms, 19q, 13t) | **PASS** (2,880ms, 28q, 11t) | **PASS** (7,935ms, 36q, 17t) |
| `s2_saas_churn_conversion_drop` | **PASS** (81.1ms, 28.9s, 583c) | FAIL (`0.800`, regex rec=0.684, 30t) | **PASS** (520ms, 76.8s, 1,695c, 27t) | **PASS** (804ms, 45q, 20t) |
| `s2_lmarena_trace_audit` | **PASS** (91.0ms, 11.3s, 222c) | FAIL (`0.333`, **1,935c / 164.9s**, F1=0.374) | FAIL (t=30 cap after 222c / 14.1s) | FAIL (t=30 cap after 341c / 25.7s) |

### Key Takeaways
1. **Strict monotonic pass-rate ladder (`2/6 -> 3/6 -> 5/6 -> 6/6 oracle`)** with zero saturation even for `gemini-4-neon`.
2. **Real throughput & query-plan separation:** On `s2_revops_friday_reconcile`, `gemini-3.1-flash-lite` fired **648 SQL queries (163× oracle SQL time)** and still failed; on `s2_lmarena_trace_audit`, it sent **1,935 unaggregated message rows (`164.9 s` = 14.5× oracle)** for `F1 = 0.374`; on `s2_saas_churn_conversion_drop`, `gemini-4-hydrogen` brute-forced all `1,695` tickets (`76.8 s`) instead of SQL pre-filtering (`28.9 s` oracle = 2.7× headroom).
3. **Held-out generalization works:** Both Flash-Lite and Hydrogen failed `s2_4sys_month_end_close` on the held-out October batch (including hardcoding `2026-09-30`), while `gemini-4-neon` generalized cleanly in 16 turns.
