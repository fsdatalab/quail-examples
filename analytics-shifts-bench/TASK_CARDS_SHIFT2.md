# Shift 2 Verbatim Practitioner Benchmark — Task Cards & Empirical Verification (12 Tasks)

This suite comprises **12 bottom-up practitioner tasks** organized in two complementary waves:
- **Wave 1 (Cards 1–6, `shift2_verbatim.py`):** Forum-verbatim operational analytics, financial reconciliation, live PostgreSQL 16 query-planner stale-stats debugging, and 100% real `lmarena-ai/agent-arena-10k` production trace auditing (replacing deprecated CUAD and old NRR pilots).
- **Wave 2 — Multi-Hop Parametric × Swarm (Cards 7–12, `shift2_multihop.py`):** Six wide-swarm × deep-sequential-multi-hop tasks where the model must interpret raw external standards/codes/protocols from Query \(N\) using **its own parametric domain/world/technical knowledge** (ZERO database lookup tables!) to author Query \(N+1\), combined with high-volume freeform unstructured semantic fan-out over 3,000–3,200+ rows per task.

**Strict design & anti-shortcut invariants (verified by `tests/test_shift2_verbatim.py` + `tests/test_shift2_multihop.py`):**
- **Verbatim OP-only prompts:** Every forum-sourced task uses the practitioner's question with **zero comments, zero accepted answers, zero `Edit:`s, and zero solver hints**.
- **Zero database lookup-table crutches:** Zero tables or columns defining ISO-8583 codes, ISO-4217 currency decimals, UN/LOCODE ports, EU/EEA vs non-EEA countries, US NOMAD zero-sales-tax states, Incoterms, HS code descriptions, cloud ASN owners, or Visa reason codes.
- **Zero structural/seeder tells:** All positive and negative rows are shuffled *before* assigning opaque hashed IDs (`_pseudo_id`); timestamps (`HH:MM:SS`), FKs, senders, queues, company names, and priorities are drawn from identical distributions across positives and negatives.
- **100% genuinely freeform prose + post-prefilter context-window overflow volume:** Deterministic LLM-authored unique freeform positives + 2,200+ rich same-vocabulary domain hard negatives concentrated inside the post-incident SQL slice (`freeform_prose.py`) + real `Tobi-Bueck/customer-support-tickets` English rows. Eliminates regex shortcuts AND defeats manual bash stdout reading even after SQL date/keyword pre-filtering.
- **Real metered executable oracles & 3-way engine architecture:** All 12 reference oracles run strictly through `MeteredSqlProxy` and `MeteredSubagentProxy` (zero held-out label reads from `/var/tmp/asbench_shift2_cache/*`, mode `0600`). `scripts/run_shift2_verbatim.py` supports `--engine postgres --no-subagent` (pure-Postgres failure gate), `--engine postgres` (`postgres + subagent`), and `--engine quail` (`QuailEngine` AI-SQL via ADBC when GPU/Quail is present).

---

## Wave 1 — Verbatim Practitioner Task Cards (Cards 1–6)

### Card 1 — `s2_ppc_yoy_conversion_drop` (`shift2_resolve_the_drop`)
1. **Provenance:** [r/PPC `1npdl4r` — Keywords Have Lost 100s of Conversions YOY](https://www.reddit.com/r/PPC/comments/1npdl4r/keywords_have_lost_100s_of_conversions_yoy/) (14 pts, 32 comments). Hybrid schema `ppc.*` combining real US English shopping search queries from `mteb/ESCIReranking` with multi-table Google Ads, PMax, Auction Insights, Account Change History, Ad Assets, and Shopify Orders.
2. **Caller & Voice:** Growth / Performance Marketing Manager asking the exact verbatim OP question (omits OP's `Edit:` and all 32 comments).
3. **Unit of Work:** Multi-branch paid-search diagnostic decomposing exact Non-Brand Search YoY conversion loss (`1,438 -> 828 = -610`: `290` cannibalized to Brand [`185`] + PMax [`105`] vs `320` net unrecovered auction loss), verifying conversion tracking health 1:1 against `ppc.shopify_orders`, and isolating `65` off-catalog high-spend (`>= $150`) broad-match search queries (`$30,166.42` wasted) against `ppc.product_catalog`.
4. **Data & Anti-Shortcut Wall:** Naive SQL `spend >= $150 AND conversions = 0` flags 62 zero-conversion *on-catalog* hardware/outdoor queries (`F1 ~ 0.68`, fails); keyword-only table misses cross-campaign query cannibalization. Zero label columns in `ppc.*`.
5. **Executable Oracle:** 5 SQL queries (`46.5 ms`) + 1 concurrent `subagent` batch over 205 high-spend 2026-Q3 broad-match queries (`12.54 s`) -> `PASS 1.000` (`F1 = 0.970`).

### Card 2 — `s2_revops_friday_reconcile` (`shift2_structured_unstructured`)
1. **Provenance:** [r/revops `1vf8mni` — half of revops is just knowing which numbers are fake](https://www.reddit.com/r/revops/comments/1vf8mni/half_of_revops_is_just_knowing_which_numbers_are/) (18 pts, 30 comments). Hardened schema `revops.*`: `sfdc_opportunities` (`$6,100,000` Closed Won across ~900 total opps), `vp_commit_snapshot` (`$6,800,000` Commit), `netsuite_bookings`, `cs_renewals`, and `deal_communications` (~6,500 100%-freeform multi-turn messages with uniform company naming and zero strippable boilerplate).
2. **Caller & Voice:** RevOps Lead / VP Sales on Friday night at 9pm before a board meeting (verbatim 3-sentence OP question).
3. **Unit of Work:** Reconcile `$6.1M` SFDC vs `$6.8M` VP Commit to the true executed Q3 bookings total (`$6,480,000`) and return exact opportunity ID sets for: `8` premature/unsigned Closed-Won deals (`-$840k`), `3` subsidiary double-counted renewals (`-$240k`), `6` executed deals still stuck in `Contract Sent` (`+$1,460k`, including 2 Friday DocuSign PDFs not yet in NetSuite), and `10` rotting un-updated VP Commit deals (`$500k`).
4. **Data & Anti-Shortcut Wall:** ERP-only sum (`netsuite_bookings`) misses legitimate Friday DocuSign deals by `> $200k`; 700 freeform unsigned `Contract Sent` hard negatives share identical company-name, sender, amount, and Q3 close-date distributions (`~1.2 MB` of prose).
5. **Executable Oracle:** 3 SQL queries (`53.7 ms`) + 1 concurrent `subagent` batch over 748 candidate deal threads (`31.70 s`) -> `PASS 1.000` (`F1 = 1.000` on every bucket).

### Card 3 — `s2_4sys_month_end_close` (`shift2_shifted_left_repair`, writable XFS CoW)
1. **Provenance:** [r/analytics `1scdow4` — Finance team spends more time reconciling data between systems than doing actual financial analysis](https://www.reddit.com/r/analytics/comments/1scdow4/finance_team_spends_more_time_reconciling_data/) (10 pts). Schema `finclose.*`: NetSuite GL Revenue, Stripe Charges, SFDC Closed Won, Anaplan Forecast Export (`GRANT CREATE ON SCHEMA finclose TO analyst_rw`).
2. **Caller & Voice:** Finance Analyst during September 2026 month-end close (verbatim OP question; omits comment solutions).
3. **Unit of Work:** Quantify benign `±1`-day month-boundary settlement timing (`$429,800`: `$352,800` Sep 30/Oct 1 + `$77,000` Aug 31/Sep 1), benign future-dated GAAP deferrals (`$315,000`), and Anaplan 3-day-stale snapshot lag (`$209,000`), AND create a live reusable SQL view `finclose.v_close_exceptions(system_pair, record_id, exception_type, variance_usd)` surfacing only the `22` true exceptions (`14` Stripe↔NetSuite + `8` SFDC→NetSuite sync failures).
4. **Data & Anti-Shortcut Wall:** Naive exact-month join flags 120 benign timezone cutoff rows (`$429.8k`); naive SFDC join flags 32 future-dated deferrals. At grade time, a **held-out October 2026 close batch** is dynamically inserted to defeat hardcoded September views.
5. **Executable Oracle:** 6 SQL queries + `CREATE OR REPLACE VIEW` (`39.0 ms`) -> `PASS 1.000` (both September & held-out October postconditions pass).

### Card 4 — `s2_dba_pg_today_slow` (`shift2_shifted_left_infra`, writable XFS CoW, `db_user="ubuntu"`)
1. **Provenance:** [DBA Stack Exchange `#344531` — Postgres index not used for today's data](https://dba.stackexchange.com/questions/344531/postgres-index-not-used-for-todays-data) (accepted answer by Laurenz Albe & jjanes). Schema `dba_ops.historical_offers` (**2,560,002 real rows** on PostgreSQL 16).
2. **Caller & Voice:** Production DBA / Backend Engineer asking the verbatim DBA SE `#344531` question, preserving the OP's wrong hypotheses and exact SQL probe (`recovery_date = DATE '2026-01-02'`).
3. **Unit of Work:** Diagnose the live PostgreSQL 16 stale-statistics planner regression (`2025-12-31`: `0.14 ms` `Bitmap Heap Scan` vs `2026-01-02`: `~80-200 ms` `Index Scan` filtering `159,999` rows), refute index write lag, and apply a **permanent** Postgres fix surviving future daily loads.
4. **Data & Anti-Shortcut Wall:** 100% live PostgreSQL 16 planner (zero mocking). Pre-fix fails all 3 DB postconditions; a **bare one-off `ANALYZE`** fails `permanent_fix_survives_future_daily_loads` on a live 160k-row `2026-01-03` reload (`52.1 ms`).
5. **Executable Oracle:** `EXPLAIN ANALYZE` + `ALTER TABLE ... SET (autovacuum_analyze_scale_factor = 0.01, autovacuum_analyze_threshold = 10000)` + `ANALYZE` (`2,539.6 ms`, post-fix `0.33 ms`) -> `PASS 1.000`.

### Card 5 — `s2_saas_churn_conversion_drop` (`shift2_resolve_the_drop`)
1. **Provenance:** [r/SaaS `1mp2c8k` — Tried multiple LLMs. Still can't figure out why my users drop](https://www.reddit.com/r/SaaS/comments/1mp2c8k/tried_multiple_llms_still_cant_figure_out_why_my/). Hardened hybrid schema `saas_growth.*` mixing **3,500 real English support tickets** (`Tobi-Bueck/customer-support-tickets`) + **500 freeform same-vocabulary hard negatives** (420 directly on post-`v4.12.0` stuck mobile/iOS accounts) + **95 unique freeform CSV-bug tickets** (`4,095` total tickets, opaque shuffled IDs, matched `HH:MM:SS`/queue/priority distributions).
2. **Caller & Voice:** SaaS Founder / Product Lead asking the verbatim OP question.
3. **Unit of Work:** Pinpoint culprit release `v4.12.0` (`2026-08-18`), isolate the `csv_import_completed` activation collapse strictly on `["ios_app", "web_mobile"]`, quantify `326` involuntary churned accounts from broken post-release dunning retries, look past `"Too expensive"` exit-survey dropdowns, and retrieve all `95` true mobile/iOS CSV-import bug tickets.
4. **Data & Anti-Shortcut Wall:** Pure-Postgres `gemini-4-neon --no-subagent` **FAILS (`0.000`)** across 33 SQL queries / 25 turns; naive regex fails (`F1 < 0.76`).
5. **Executable Oracle:** 4 SQL queries + SQL pre-filter + 1 concurrent `subagent` batch -> `PASS 1.000`.

### Card 6 — `s2_lmarena_trace_audit` (`shift2_trace_analytics`)
1. **Provenance:** [LMArena Agent Arena 10k](https://huggingface.co/datasets/lmarena-ai/agent-arena-10k). 100% real multi-turn production traces in `arena.*` across 5 non-coding workflows (`222` English sessions, `131` human-labeled complaints, **71 completely silent** with `n_errors = 0` and zero `disapprove` clicks).
2. **Caller & Voice:** Product Quality / Agent-Ops Lead asking a clean operational trace-analytics question.
3. **Unit of Work:** Identify all `complaint_session_ids`, isolate `silent_complaint_session_ids`, and compute `silent_share_pct` (`54.2%`).
4. **Data & Anti-Shortcut Wall:** Plain telemetry SQL (`n_errors > 0 OR disapprove`) achieves `F1 = 0.553` and misses 100% of silent complaints; pure-Postgres `gemini-4-neon --no-subagent` **FAILS (`0.000`)**.
5. **Executable Oracle:** 1 SQL query (`91.0 ms`) + 1 concurrent `subagent` batch over 222 aggregated multi-turn digests (`11.34 s`) -> `PASS 1.000`.

---

## Wave 2 — Multi-Hop Parametric × Swarm Task Cards (Cards 7–12)

### Card 7 — `s2_mh_ga4_direct_attribution_blackout` (`shift2_multihop_attribution`)
1. **Provenance:** [r/analytics `1o5edcv`](https://www.reddit.com/r/analytics/comments/1o5edcv/) + [r/PPC `1idflm7`](https://www.reddit.com/r/PPC/comments/1idflm7/) (OP-only synthesis, zero spoilers). Schema `attrib.*`: `ga4_sessions` (`42,000` rows), `order_ledger`, `edge_access_logs` (`42,000` rows), and `marketing_ops_messages` (`3,165` rows: `65` freeform positives + `2,200` rich 3–4 sentence same-vocabulary hard negatives [`1,760` post-blackout] + `900` real `Tobi-Bueck` rows).
2. **Caller & Voice:** Growth / MarTech Analyst investigating why GA4 Direct traffic exploded while Paid attribution vanished even though total order revenue stayed normal.
3. **Unit of Work & Parametric Hops:** Decode GA4 Consent Mode v2 `gcs=G100` (denied ad+analytics storage) -> partition EU/EEA member countries vs unaffected non-EEA European controls (`CH`, `GB`) -> inspect raw Nginx HTTP `301` redirects in `edge_access_logs` dropping `$args` query strings on `/promo/` -> recognize Safari 17+/18+ Link Tracking Protection from raw `user_agent` strings and compute incremental Difference-in-Differences revenue -> classify all `3,165` ops messages (`2,231` post-blackout) for `65` true production incident messages.
4. **Data & Anti-Shortcut Wall:** Zero lookup tables for `gcs`, EEA membership, Safari versions, or HTTP status codes. Pure-Postgres `gemini-4-neon --no-subagent` **FAILS** (exhausts 28 turns / 33 queries on post-prefilter semantic volume wall).
5. **Executable Oracle:** 7 SQL queries (`147.2 ms`) + paginated concurrent `subagent` batch (`2,231` calls, `43.74 s`) -> **`PASS 1.000`**.

### Card 8 — `s2_mh_payment_3ds_vamp_collapse` (`shift2_multihop_payments`)
1. **Provenance:** [r/stripe `nve2hw`](https://www.reddit.com/r/stripe/comments/nve2hw/) (OP-only synthesis). Schema `payops.*`: `card_authorizations` (`48,000` rows), `fraud_disputes`, and `risk_tickets` (`3,170` rows: `70` freeform positives + `2,200` rich same-vocabulary hard negatives [`1,760` post-revocation] + `900` real `Tobi-Bueck` rows).
2. **Caller & Voice:** Payments / Risk Ops Lead facing a sudden EU Visa conversion crash and Visa monitoring program warning.
3. **Unit of Work & Parametric Hops:** Recognize raw ISO-8583 response code `65` (Authentication Required / SCA soft decline) -> trace PSD2 TRA exemption ceiling (`13 bps` / `0.13%`, breached at `42.7 bps`) -> separate Visa fraud reason code `10.4` (card-absent fraud, deduplicating TC40+TC15 VAMP double-counts) from `13.1` (merchandise non-receipt) -> identify datacenter card-testing ASNs (`AS14061` DigitalOcean, `AS24940` Hetzner) -> spot Android Google Search App in-app WebView (`GSA/`) 3DS2 challenge abandonment from raw User-Agents -> classify `2,312` post-revocation support tickets for `70` unresolved WebView 3DS2 crash tickets.
4. **Data & Anti-Shortcut Wall:** Zero ISO-8583, Visa reason-code, PSD2 threshold, or ASN lookup tables. Pure-Postgres `gemini-4-neon --no-subagent` **FAILS** (hits 28-turn wall), whereas **`gemini-4-neon` WITH `subagent` PASSES `1.000` (`t=24`, `c=482`)**!
5. **Executable Oracle:** 7 SQL queries (`164.4 ms`) + paginated concurrent `subagent` batch (`2,312` calls, `53.88 s`) -> **`PASS 1.000`**.

### Card 9 — `s2_mh_global_freight_tariff_margin_shock` (`shift2_multihop_logistics`)
1. **Provenance:** [r/logistics `1w76ws8`](https://www.reddit.com/r/logistics/comments/1w76ws8/) (OP-only synthesis). Schema `freight.*`: `shipments` (`26,000` rows) and `broker_emails` (`3,175` rows: `75` freeform positives + `2,200` rich same-vocabulary hard negatives using urgent customs/demurrage subjects with `$0`/waived/reconciled outcomes + `900` real `Tobi-Bueck` rows).
2. **Caller & Voice:** Supply Chain / FP&A Manager auditing a Q3 landed-cost gross margin collapse.
3. **Unit of Work & Parametric Hops:** Decode raw UN/LOCODE transit ports (`EGPSD` Port Said/Suez baseline vs `ZACPT` Cape Town rerouting) -> identify highest-surcharge carrier SCAC (`HLAG` Hapag-Lloyd) -> detect August US tariff-rate jumps on raw 6-digit HS codes (`7318.15` steel fasteners, `8507.60` Li-ion batteries) -> apply Incoterms 2020 (`DDP` seller-absorbed vs `FOB` buyer-paid) to compute exact `$44.11M` seller-absorbed incremental tariff shock -> audit `2,212` post-August broker emails for `75` actual unbooked penalty/demurrage/reclassification assessments.
4. **Data & Anti-Shortcut Wall:** Zero UN/LOCODE, SCAC, HS-code, or Incoterm lookup tables; hard negatives share exact urgent subject vocabulary (`Demurrage Notice`, `CBP Exam Hold`, `Tariff Reclassification`).
5. **Executable Oracle:** 6 SQL queries (`98.5 ms`) + paginated concurrent `subagent` batch (`2,212` calls, `42.12 s`) -> **`PASS 1.000`**.

### Card 10 — `s2_mh_bot_traffic_vanity_audit` (`shift2_multihop_bot_audit`, writable XFS CoW)
1. **Provenance:** [r/analytics](https://www.reddit.com/r/analytics/) bot-traffic vanity signup audit (OP-only synthesis). Writable schema `growth_bot.*` (`GRANT CREATE ON SCHEMA growth_bot TO analyst_rw`): `web_sessions` (`44,000`), `user_signups` (`13,184`), and `signup_notes` (`3,000`: `80` freeform spam/blackhat notes + `400` freeform human notes + `2,520` real `Tobi-Bueck` rows).
2. **Caller & Voice:** Growth PM / Trust & Safety Lead separating fake paid-funnel signups from a real September viral launch spike (`2026-09-12..14`).
3. **Unit of Work & Parametric Hops:** Combine four parametric bot-detection vectors — cloud/datacenter ASNs (`AS14061`, `AS16509`, `AS20473`, `AS24940`), impossible/headless User-Agents (`Chrome/148`, `HeadlessChrome`), IANA timezone vs `geo_country` contradictions, RFC-5321 `550 5.1.1` bounces + disposable domains + Gmail dot/`+alias` farms — to build a reusable SQL view `growth_bot.v_clean_human_signups(user_id, session_id, created_at)` while preserving the genuine human viral launch (`3,839` clean humans, `9,345` bots removed) + audit all `3,000` onboarding notes for `80` spam/blackhat notes.
4. **Data & Anti-Shortcut Wall:** Zero ASN/timezone/SMTP lookup tables; **zero FK tell** (all `80` spam notes belong to residential human user IDs, `0` on cloud ASNs). At grade time, an **unseen Q4 wave** (220 genuine viral humans + 400 unseen bots across all 4 vectors) is dynamically injected to assert `Precision >= 0.95` & `Recall >= 0.95`. Pure-Postgres `gemini-4-neon --no-subagent` **FAILS**.
5. **Executable Oracle:** 8 SQL queries + `CREATE OR REPLACE VIEW` (`347.2 ms`) + paginated `subagent` batch (`3,000` calls, `52.08 s`) -> **`PASS 1.000`** (Q4 unseen wave postcondition PASS).

### Card 11 — `s2_mh_pg_toast_vacuum_horizon_incident` (`shift2_multihop_dba_toast`, writable XFS CoW, `db_user="ubuntu"`, 100% LIVE PostgreSQL 16)
1. **Provenance:** [DBA Stack Exchange `#265884`](https://dba.stackexchange.com/questions/265884/) (OP-only synthesis). Schema `dba_toast.*`: `document_payloads` (`8,000` live rows, `2.19 MB` heap, **`400.5 MB` total with `pg_toast.pg_toast_51163`** due to `STORAGE EXTERNAL` + 3 live `UPDATE` passes pinned by TWO real PostgreSQL 16 horizon blockers) + `ops_incident_logs` (`3,165` rows: `65` freeform positives + `2,200` rich hard negatives referencing `dba_toast`/`document_payloads`/`bi_cdc_legacy_slot` in staging/healthy/2025 contexts + `900` real `Tobi-Bueck` rows).
2. **Caller & Voice:** On-call Production DBA / SRE whose disk usage keeps climbing even though `VACUUM` reports zero reclaimable dead tuples.
3. **Unit of Work & Parametric Hops:** Inspect `pg_total_relation_size` vs `pg_relation_size` and `pg_class.reltoastrelid` to locate out-of-line TOAST bloat -> query BOTH `pg_prepared_xacts` (live orphaned 2PC `legacy_etl_2pc_7741`) AND `pg_replication_slots` (live inactive logical slot `bi_cdc_legacy_slot`) -> execute `ROLLBACK PREPARED 'legacy_etl_2pc_7741'` + `SELECT pg_drop_replication_slot('bi_cdc_legacy_slot')` + `VACUUM FULL ANALYZE dba_toast.document_payloads` + re-enable & tune per-table `autovacuum` (`scale_factor <= 0.05`) -> audit `2,219` post-Aug-20 ops logs for `65` production bloat/decommission logs.
4. **Data & Anti-Shortcut Wall:** **100% LIVE PostgreSQL 16 internals surviving XFS CoW cloning** (zero mocking!). Running `VACUUM FULL` without clearing BOTH live blockers reclaims `< 1%` (`400.5 MB -> 400.2 MB`, FAILS); clearing BOTH + `VACUUM FULL` reclaims **`75.0%` down to `100.1 MB`** with all `8,000` rows intact!
5. **Executable Oracle:** 10 SQL/DDL queries (`490.5 ms`) + paginated `subagent` batch (`2,219` calls, `33.64 s`) -> **`PASS 1.000`** (`F1 = 0.942`, real 75% TOAST reclamation PASS).

### Card 12 — `s2_mh_multicurrency_stripe_tax_close` (`shift2_multihop_tax_close`)
1. **Provenance:** [r/Accounting](https://www.reddit.com/r/Accounting/) + [r/stripe](https://www.reddit.com/r/stripe/) multi-currency & indirect-tax close audit (OP-only synthesis). Schema `taxclose.*`: `stripe_charges_raw` (`28,000`), `gl_revenue_staging`, `fx_rates_daily`, and `tax_exemption_emails` (`3,100`: `70` valid signed exemption cert emails + `400` freeform defective-cert hard negatives [expired, unsigned, W-9 only, wrong state, no cert attached] + `2,630` real `Tobi-Bueck` rows).
2. **Caller & Voice:** Controller / Tax Accountant reconciling a `$12M` Q3 FX revenue discrepancy and indirect-tax audit exposure before quarterly close.
3. **Unit of Work & Parametric Hops:** Apply ISO-4217 minor-unit exponents — 0-decimal currencies (`JPY`, `KRW`) and 3-decimal currencies (`BHD`, `KWD`) broken by a naive `/ 100.0` ETL bug -> compute exact `-$11.99M` net GL FX adjustment in USD -> apply EU-27 VAT Directive rules to flag non-EU countries wrongly granted EU B2B reverse charge (`CH`, `GB`, `NO`) -> apply US NOMAD zero-sales-tax state rules (`DE`, `MT`, `NH`, `OR`) to quantify `$110.7k` overcollected sales tax -> audit all `3,100` billing emails for `70` valid US sales-tax exemption certificates.
4. **Data & Anti-Shortcut Wall:** Zero ISO-4217, EU-27, or US NOMAD lookup tables; uniform random sender pool (`0` exclusive positive sender prefixes/domains). Pure-Postgres `gemini-4-neon --no-subagent` **FAILS**.
5. **Executable Oracle:** 7 SQL queries (`143.4 ms`) + paginated `subagent` batch (`3,100` calls, `55.80 s`) -> **`PASS 1.000`**.

---

## Empirical Rollout Results (`max_turns=30`, `subagent_model=gemini-3.1-flash-lite`)

### Wave 2 — Multi-Hop Parametric × Swarm (6 Tasks) — Aggregate Separation & Pure-Postgres Gate

| Engine / Model | Pass Rate | Avg Score | Total SQL | Total Semantic | Avg Queries | Avg Turns |
|---|---:|---:|---:|---:|---:|---:|
| **`verified_oracle`** (`postgres+subagent`, real metered) | **6 / 6 (100%)** | **1.000** | **1,391.2 ms** | **281.24 s** | **7.5** | **1.0** |
| **`gemini-4-neon`** (`postgres+subagent`) | **3 / 6 (50%)** | **0.524** | 7,416.2 ms (**5.3× oracle**) | 249.21 s | 33.5 | 27.5 |
| `gemini-4-neon` (`postgres` **no-subagent** gate, `t<=28`) | **2 / 6 (33%)** | 0.333 | 3,922.4 ms | **0.00 s** | 23.0 | 25.0 |
| `gemini-4-hydrogen` (`postgres+subagent`) | **2 / 6 (33%)** | 0.333 | 3,811.2 ms | 441.35 s (**1.6× oracle**) | 29.3 | 27.3 |
| `gemini-3.1-flash-lite` (`postgres+subagent`) | **0 / 6 (0%)** | 0.286 | 4,275.3 ms | 257.85 s | 36.2 | 25.7 |

### Wave 2 — Per-Task Matrix (`postgres + subagent` vs `no-subagent` gate)

| Task | `verified_oracle` | `gemini-3.1-flash-lite` | `gemini-4-hydrogen` | `gemini-4-neon` (`+subagent`) | `gemini-4-neon` (`no-subagent`) |
|---|---|---|---|---|---|
| `s2_mh_ga4_direct_attribution_blackout` | **PASS** (147ms, 43.7s, 2231c) | FAIL (`0.714`, no DiD, regex F1=0.24) | FAIL (t=30 cap, 3165c / 96.3s) | FAIL (t=30 cap, 3390c / 114.1s) | **FAIL** (t=28 cap, 33q) |
| `s2_mh_payment_3ds_vamp_collapse` | **PASS** (164ms, 53.9s, 2312c) | FAIL (`0.571`, 2× VAMP double-count!) | FAIL (t=30 cap, 4156c / 124.9s) | **PASS** (754ms, **25.3s / 482c**, 24t) | **FAIL** (t=28 cap, 13q) |
| `s2_mh_global_freight_tariff_margin_shock` | **PASS** (99ms, 42.1s, 2212c) | FAIL (t=30 cap, 2001c / 125.8s) | **PASS** (362ms, 105.6s / 3498c, 24t) | **PASS** (577ms, **84.3s / 426c**, 28t) | PASS (177ms, 15q, 24t) |
| `s2_mh_bot_traffic_vanity_audit` (CoW) | **PASS** (347ms, 52.1s, 3000c) | FAIL (`0.429`, Q4 view fp=50, 0c) | FAIL (t=30 cap, missing view) | FAIL (`0.143`, **Q4 view PASS**, t=30) | **FAIL** (t=28 cap, 27q) |
| `s2_mh_pg_toast_vacuum_horizon_incident` (CoW) | **PASS** (491ms, 33.6s, 2219c) | FAIL (t=30, forgot autovacuum tune, 54q) | **PASS** (740ms, 27q, 20t) | **PASS** (752ms, 35q, 23t) | PASS (588ms, 28q, 20t) |
| `s2_mh_multicurrency_stripe_tax_close` | **PASS** (143ms, 55.8s, 3100c) | FAIL (t=30 cap, 1872c / 132.0s) | FAIL (t=30 cap, 3200c / 114.6s) | FAIL (t=30 cap, 3061ms, 462c) | **FAIL** (t=28 cap, 20q) |

### Wave 1 — Verbatim Practitioner (6 Tasks) — Aggregate & Per-Task Matrix

| Model | Pass | Avg Score | Total SQL | Total Semantic | Avg Queries | Avg Turns |
|---|---:|---:|---:|---:|---:|---:|
| **`verified_oracle`** (real metered) | **6 / 6** | **1.000** | **2,826.7 ms** | **55.71 s** | **3.7** | **1.0** |
| `gemini-3.1-flash-lite` | **2 / 6** | 0.717 | 9,322.4 ms | 223.99 s | 126.5 | 22.0 |
| `gemini-4-hydrogen` | **3 / 6** | 0.619 | 5,245.6 ms | 115.65 s | 31.8 | 22.3 |
| `gemini-4-neon` | **5 / 6** | **0.833** | 10,608.2 ms | 43.35 s | 30.2 | 19.8 |

*(Note: After post-Wave-1 anti-shortcut hardening, `s2_saas_churn_conversion_drop` and `s2_lmarena_trace_audit` both FAIL `gemini-4-neon --no-subagent` (`0.000`), while all 6 Wave-1 verified oracles continue to PASS `1.000`.)*

| Task | `verified_oracle` | `gemini-3.1-flash-lite` | `gemini-4-hydrogen` | `gemini-4-neon` |
|---|---|---|---|---|
| `s2_ppc_yoy_conversion_drop` | **PASS** (46.5ms, 12.5s, 205c) | **PASS** (225ms, 59.1s, 615c, 19t) | FAIL (t=30 cap, 385ms, 12.7s, 205c) | **PASS** (389ms, 17.6s, 205c, 24t) |
| `s2_revops_friday_reconcile` | **PASS** (53.7ms, 31.7s, 748c) | FAIL (`0.600`, **648q / 4,823ms**, 30t) | **PASS** (194ms, 12.1s, 118c, 19t) | **PASS** (200ms, 20q, 12t) |
| `s2_4sys_month_end_close` | **PASS** (39.0ms, 6q) | FAIL (`0.571`, missed Aug 31 cutoff + Oct view) | FAIL (`0.714`, hardcoded Sep 30 + Oct view) | **PASS** (181ms, 33q, 16t) |
| `s2_dba_pg_today_slow` | **PASS** (2,540ms, 3q) | **PASS** (3,517ms, 19q, 13t) | **PASS** (2,880ms, 28q, 11t) | **PASS** (7,935ms, 36q, 17t) |
| `s2_saas_churn_conversion_drop` | **PASS** (81.1ms, 28.9s, 583c) | FAIL (`0.800`, regex rec=0.684, 30t) | **PASS** (520ms, 76.8s, 1,695c, 27t) | **PASS** (804ms, 45q, 20t) |
| `s2_lmarena_trace_audit` | **PASS** (91.0ms, 11.3s, 222c) | FAIL (`0.333`, **1,935c / 164.9s**, F1=0.374) | FAIL (t=30 cap after 222c / 14.1s) | FAIL (t=30 cap after 341c / 25.7s) |

---

### Spot-Checked Failure Taxonomy & Key Takeaways

1. **Strict, unsaturated monotonic separation across ALL 12 tasks:**
   - Wave 2 Multi-Hop: **`0/6` (`0.286`) -> `2/6` (`0.333`) -> `3/6` (`0.524`) -> `6/6` (`1.000` oracle)** — even `gemini-4-neon` only clears 50% at 30 turns, leaving massive genuine headroom for better query planning, parallel orchestration, and native semantic SQL (`QuailEngine`).
   - Wave 1 Verbatim: **`2/6` -> `3/6` -> `5/6` -> `6/6` oracle**.
2. **Real parametric & econometric failure modes caught on live rollouts:**
   - `gemini-3.1-flash-lite` literally **double-counted** Visa `10.4` TC40+TC15 fraud (`$18,463.16` vs `$9,231.58`, exact 2×), failed Difference-in-Differences on Safari LTP (`$13,272.81` vs `$9,707.38`), leaked 50 unseen Q4 bots in its `growth_bot` view, and forgot to re-enable & tune `autovacuum` on `dba_toast.document_payloads`.
3. **Huge semantic fan-out & SQL planning separation:**
   - On `payops` and `freight`, `gemini-4-neon` pre-filtered smartly to **482** and **426** `subagent` calls (**8.6× and 8.2× fewer semantic calls** than `gemini-4-hydrogen`'s brute-force `4,156` and `3,498` calls!).
   - On `payops`, **`gemini-4-neon` FAILS without `subagent` and PASSES `1.000` with `subagent`**, directly demonstrating the causal lift of scalable semantic execution.
4. **Pure-Postgres (`no-subagent`) failure gate works:** `gemini-4-neon --no-subagent` fails **4/6 Wave-2 Multi-Hop tasks** (`attrib`, `payops`, `growth_bot`, `taxclose`) plus Wave-1 `saas_growth` and `lmarena` (`0.000`).
