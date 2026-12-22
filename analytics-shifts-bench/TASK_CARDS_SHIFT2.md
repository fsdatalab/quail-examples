# Shift 2 Verbatim + Multi-Hop Practitioner Benchmark — Task Cards & Empirical Verification (35 Tasks)

Shift 2 comprises **35 hardened bottom-up practitioner tasks** organized cleanly into **5 canonical tracks × 7 tasks** (`25 RO + 10 RW XFS Reflink CoW`), unified in `src/analytics_bench/tasks/shift2_catalog.py` (replacing all earlier legacy Shift 2 prototypes while keeping Shift 1's 35 tasks intact for **70 total tasks**).

**Strict design & anti-shortcut invariants (verified by `tests/test_shift2.py`, `tests/test_shift2_verbatim.py`, and `tests/test_shift2_multihop.py` — 33/33 unit + live CoW tests PASS):**
- **Verbatim / realistic OP-only prompts:** Zero solver hints, zero accepted answers, zero spoiler keywords (`TestShift2Unified35Catalog`).
- **Zero database lookup-table crutches:** Zero tables or columns defining ISO-8583 codes, ISO-4217 exponents, UN/LOCODE ports, Incoterms 2020, EU-27/EEA vs non-EEA countries, US NOMAD states, SPF/DKIM/DMARC RFCs, ASC 606 modification rules, X12 835 CARC/RARC codes, AWS VPC route priorities, or PostgreSQL 16 internals.
- **100%-unique freeform prose corpora (`>= 3,000` rows per unstructured table, 0 `[BRACKETED]` tags):** LLM-authored unique positives + 2,200+ same-vocabulary domain hard negatives concentrated in the post-incident SQL slice + real `Tobi-Bueck/customer-support-tickets` English rows, shuffled before opaque hashed ID assignment.
- **35/35 Real Metered Executable Oracles (`results/shift2_all35_oracles.json`):** Every single task passes `1.000` end-to-end strictly through `MeteredSqlProxy` and `MeteredSubagentProxy` (`gemini-3.1-flash-lite`) with zero held-out label reads (`0600` caches under `/var/tmp/asbench_shift2_cache/`).
- **3-Way Pluggable Engine Architecture:** Supports `--engine postgres --no-subagent` (pure-Postgres failure gate), `--engine postgres` (`postgres + subagent`), and `--engine quail` (`QuailEngine` native AI-SQL over live Postgres via ADBC).

---

## Summary — 35 / 35 Real Metered Oracle Verification (`results/shift2_all35_oracles.json`)

- **Pass Rate:** **35 / 35 (100.0%)** (`score = 1.000` on every task)
- **Total Metered SQL:** `14490.4 ms` (`14.49 s`) across all 35 tasks
- **Total Metered Semantic (`gemini-3.1-flash-lite`):** `926.43 s` across `71,230` `subagent` calls (`0` errors)

| # | Track | Task ID | Mode | Oracle Score | SQL | Semantic | Calls | Wall |
|---:|---|---|---|---:|---:|---:|---:|---:|
| 1 | `shift2a_trace_auditing` | `s2_lmarena_trace_audit` | RO | **1.000** | `53 ms` | `7.5 s` | `222` | `8.2 s` |
| 2 | `shift2a_trace_auditing` | `s2_t2a_lmarena_complaint_intent_audit` | RO | **1.000** | `80 ms` | `18.5 s` | `1,151` | `19.9 s` |
| 3 | `shift2a_trace_auditing` | `s2_t2a_lmarena_unauthorized_action` | RO | **1.000** | `1102 ms` | `33.0 s` | `2,015` | `38.5 s` |
| 4 | `shift2a_trace_auditing` | `s2_t2a_lmarena_steerability_gap` | RO | **1.000** | `1362 ms` | `42.6 s` | `3,132` | `46.1 s` |
| 5 | `shift2a_trace_auditing` | `s2_t2a_lmarena_silent_failures` | RO | **1.000** | `70 ms` | `6.1 s` | `359` | `7.0 s` |
| 6 | `shift2a_trace_auditing` | `s2_t2a_rag_silent_retrieval_drift` | RO | **1.000** | `155 ms` | `31.6 s` | `2,219` | `32.9 s` |
| 7 | `shift2a_trace_auditing` | `s2_t2a_support_bot_policy_breach` | RO | **1.000** | `216 ms` | `29.4 s` | `1,851` | `30.3 s` |
| 8 | `shift2b_growth_funnel` | `s2_ppc_yoy_conversion_drop` | RO | **1.000** | `55 ms` | `6.7 s` | `205` | `7.6 s` |
| 9 | `shift2b_growth_funnel` | `s2_saas_churn_conversion_drop` | RO | **1.000** | `109 ms` | `33.6 s` | `1,589` | `34.4 s` |
| 10 | `shift2b_growth_funnel` | `s2_mh_ga4_direct_attribution_blackout` | RO | **1.000** | `188 ms` | `24.2 s` | `2,231` | `25.2 s` |
| 11 | `shift2b_growth_funnel` | `s2_mh_bot_traffic_vanity_audit` | RW CoW | **1.000** | `329 ms` | `32.2 s` | `3,000` | `33.8 s` |
| 12 | `shift2b_growth_funnel` | `s2_t2b_ab_srm_contamination` | RO | **1.000** | `172 ms` | `26.9 s` | `2,283` | `27.5 s` |
| 13 | `shift2b_growth_funnel` | `s2_t2b_email_dmarc_deliverability` | RO | **1.000** | `182 ms` | `27.2 s` | `2,278` | `28.9 s` |
| 14 | `shift2b_growth_funnel` | `s2_t2b_appstore_stripe_churn` | RO | **1.000** | `231 ms` | `29.5 s` | `2,356` | `31.2 s` |
| 15 | `shift2c_finance_revops` | `s2_revops_friday_reconcile` | RO | **1.000** | `60 ms` | `17.8 s` | `748` | `18.4 s` |
| 16 | `shift2c_finance_revops` | `s2_4sys_month_end_close` | RW CoW | **1.000** | `36 ms` | `0.0 s` | `0` | `0.9 s` |
| 17 | `shift2c_finance_revops` | `s2_mh_payment_3ds_vamp_collapse` | RO | **1.000** | `144 ms` | `26.4 s` | `2,312` | `26.8 s` |
| 18 | `shift2c_finance_revops` | `s2_mh_multicurrency_stripe_tax_close` | RO | **1.000** | `183 ms` | `34.7 s` | `3,100` | `35.5 s` |
| 19 | `shift2c_finance_revops` | `s2_t2c_asc606_revrec_rollforward` | RW CoW | **1.000** | `64 ms` | `30.3 s` | `2,255` | `30.9 s` |
| 20 | `shift2c_finance_revops` | `s2_t2c_stripe_proration_usage_drift` | RO | **1.000** | `464 ms` | `28.6 s` | `2,312` | `29.6 s` |
| 21 | `shift2c_finance_revops` | `s2_t2c_ap_3way_dup_bec_fraud` | RO | **1.000** | `327 ms` | `28.8 s` | `2,269` | `29.7 s` |
| 22 | `shift2d_domain_ops` | `s2_mh_global_freight_tariff_margin_shock` | RO | **1.000** | `114 ms` | `25.5 s` | `2,212` | `26.1 s` |
| 23 | `shift2d_domain_ops` | `s2_t2d_aws_nat_s3_bill_spike` | RO | **1.000** | `132 ms` | `33.9 s` | `2,394` | `34.4 s` |
| 24 | `shift2d_domain_ops` | `s2_t2d_phantom_inventory_bullwhip` | RO | **1.000** | `164 ms` | `41.3 s` | `3,251` | `42.1 s` |
| 25 | `shift2d_domain_ops` | `s2_t2d_ecommerce_switcheroo_fraud` | RO | **1.000** | `119 ms` | `40.0 s` | `3,242` | `40.9 s` |
| 26 | `shift2d_domain_ops` | `s2_t2d_affiliate_coupon_leakage` | RO | **1.000** | `237 ms` | `46.9 s` | `3,249` | `48.0 s` |
| 27 | `shift2d_domain_ops` | `s2_t2d_healthcare_rcm_denials` | RO | **1.000** | `192 ms` | `35.5 s` | `2,486` | `36.0 s` |
| 28 | `shift2d_domain_ops` | `s2_t2d_entra_aitm_mfa_bypass` | RO | **1.000** | `224 ms` | `38.6 s` | `3,254` | `39.2 s` |
| 29 | `shift2e_pg_reliability` | `s2_dba_pg_today_slow` | RW CoW | **1.000** | `3410 ms` | `0.0 s` | `0` | `4.2 s` |
| 30 | `shift2e_pg_reliability` | `s2_mh_pg_toast_vacuum_horizon_incident` | RW CoW | **1.000** | `1134 ms` | `24.6 s` | `2,219` | `26.6 s` |
| 31 | `shift2e_pg_reliability` | `s2_t2e_pg_unindexed_fk_delete` | RW CoW | **1.000** | `612 ms` | `26.6 s` | `2,204` | `28.2 s` |
| 32 | `shift2e_pg_reliability` | `s2_t2e_pg_partition_pruning_cast` | RW CoW | **1.000** | `682 ms` | `24.2 s` | `2,212` | `26.4 s` |
| 33 | `shift2e_pg_reliability` | `s2_t2e_pg_expr_partial_index_mismatch` | RW CoW | **1.000** | `1072 ms` | `24.0 s` | `2,196` | `26.5 s` |
| 34 | `shift2e_pg_reliability` | `s2_t2e_pg_autovacuum_freeze_vm` | RW CoW | **1.000** | `560 ms` | `24.4 s` | `2,197` | `25.8 s` |
| 35 | `shift2e_pg_reliability` | `s2_t2e_cdc_backfill_tombstone_repair` | RW CoW | **1.000** | `256 ms` | `25.4 s` | `2,227` | `26.5 s` |

---

## Empirical Frontier Rollouts & Pure-Postgres Failure Gate

### Wave 3 — Stratified 10-Task `gemini-4-neon` Pilot (2 Tasks / Track) vs Pure-Postgres `--no-subagent` Gate

| Engine / Model | Tasks | Pass Rate | Avg Score | Sum SQL | Sum Semantic | Avg Q | Avg Turns |
|---|---:|---:|---:|---:|---:|---:|---:|
| **`verified_oracle`** (all 35 Shift 2 tasks, real metered) | 35 | **35 / 35 (100.0%)** | **1.000** | **14.49 s** | **926.4 s (71,230 calls)** | **6.1** | **1.0** |
| **`gemini-4-neon`** (`postgres+subagent`, `max_turns=36`, stratified Wave 3) | 10 | **9 / 10 (90.0%)** | **0.980** | **26.38 s (~12× oracle)** | **392.6 s (16,407 calls)** | **43.1** | **34.1** |
| `gemini-4-neon` (`postgres` **no-subagent** gate, 1/track, `max_turns=24`) | 5 | **0 / 5 (0.0%)** | **0.057** | 6.49 s | **0.0 s** | 27.0 | 24.0 |

| Wave 3 Task | Track | Mode | `verified_oracle` | `gemini-4-neon` (`+subagent`, `t<=36`) | `gemini-4-neon` (`no-subagent`) |
|---|---|---|---|---|---|
| `s2_t2b_ab_srm_contamination` | `shift2b_growth_funnel` | RO | **PASS** (172ms, 26.9s / 2283c) | **PASS** (`1.000`, 3532ms, 18.8s / 609c, t=34) | **FAIL** (`0.000`, t=24) |
| `s2_t2a_lmarena_complaint_intent_audit` | `shift2a_trace_auditing` | RO | **PASS** (80ms, 18.5s / 1151c) | **FAIL** (`0.800`, 1671ms, 49.3s / 1521c, t=36) | — |
| `s2_t2a_rag_silent_retrieval_drift` | `shift2a_trace_auditing` | RO | **PASS** (155ms, 31.6s / 2219c) | **PASS** (`1.000`, 2049ms, 19.4s / 551c, t=33) | **FAIL** (`0.000`, t=24) |
| `s2_t2b_email_dmarc_deliverability` | `shift2b_growth_funnel` | RO | **PASS** (182ms, 27.2s / 2278c) | **PASS** (`1.000`, 1359ms, 48.1s / 2278c, t=36) | — |
| `s2_t2c_asc606_revrec_rollforward` | `shift2c_finance_revops` | RW CoW | **PASS** (64ms, 30.3s / 2255c) | **PASS** (`1.000`, 2741ms, 48.9s / 2255c, t=36) | — |
| `s2_t2c_ap_3way_dup_bec_fraud` | `shift2c_finance_revops` | RO | **PASS** (327ms, 28.8s / 2269c) | **PASS** (`1.000`, 3927ms, 50.1s / 2269c, t=36) | **FAIL** (`0.000`, t=24) |
| `s2_t2d_aws_nat_s3_bill_spike` | `shift2d_domain_ops` | RO | **PASS** (132ms, 33.9s / 2394c) | **PASS** (`1.000`, 650ms, 26.5s / 737c, t=32) | **FAIL** (`0.000`, t=24) |
| `s2_t2d_healthcare_rcm_denials` | `shift2d_domain_ops` | RO | **PASS** (192ms, 35.5s / 2486c) | **PASS** (`1.000`, 2130ms, 54.6s / 2537c, t=35) | — |
| `s2_t2e_pg_partition_pruning_cast` | `shift2e_pg_reliability` | RW CoW | **PASS** (682ms, 24.2s / 2212c) | **PASS** (`1.000`, 6548ms, 38.1s / 1825c, t=34) | — |
| `s2_t2e_cdc_backfill_tombstone_repair` | `shift2e_pg_reliability` | RW CoW | **PASS** (256ms, 25.4s / 2227c) | **PASS** (`1.000`, 1777ms, 38.9s / 1825c, t=29) | **FAIL** (`0.286`, t=24) |

*Note on turn-budget sensitivity:* In an earlier Wave-3 pilot at `max_turns=32` without a final-turn budget notice (`results/shift2_wave3_neon_pilot.jsonl`), `gemini-4-neon` solved SQL + semantic classification cleanly (and passed live PG16 CoW postconditions on `s2_t2e_pg_partition_pruning_cast`) yet timed out on 9/10 tasks refining borderline labels before writing `answer.json` (`1/10`). Adding a neutral, model-agnostic 3-turn budget warning in `harness/agent.py` + `max_turns=36` cleanly resolved artificial cutoffs (`9/10`) while still pushing `gemini-4-neon` to `34.1` avg turns and `~12×` oracle SQL overhead.

### Wave 2 — Multi-Hop Parametric × Swarm (6 Tasks, `max_turns=30`) — Multi-Model Separation

| Engine / Model | Pass Rate | Avg Score | Total SQL | Total Semantic | Avg Queries | Avg Turns |
|---|---:|---:|---:|---:|---:|---:|
| **`verified_oracle`** (`postgres+subagent`, real metered) | **6 / 6 (100%)** | **1.000** | **1,391.2 ms** | **281.24 s** | **7.5** | **1.0** |
| **`gemini-4-neon`** (`postgres+subagent`) | **3 / 6 (50%)** | **0.524** | 7,416.2 ms (**5.3× oracle**) | 249.21 s | 33.5 | 27.5 |
| `gemini-4-neon` (`postgres` **no-subagent** gate, `t<=28`) | **2 / 6 (33%)** | 0.333 | 3,922.4 ms | **0.00 s** | 23.0 | 25.0 |
| `gemini-4-hydrogen` (`postgres+subagent`) | **2 / 6 (33%)** | 0.333 | 3,811.2 ms | 441.35 s (**1.6× oracle**) | 29.3 | 27.3 |
| `gemini-3.1-flash-lite` (`postgres+subagent`) | **0 / 6 (0%)** | 0.286 | 4,275.3 ms | 257.85 s | 36.2 | 25.7 |

### Wave 1 — Verbatim Practitioner (6 Tasks, `max_turns=30`) — Multi-Model Separation

| Model | Pass | Avg Score | Total SQL | Total Semantic | Avg Queries | Avg Turns |
|---|---:|---:|---:|---:|---:|---:|
| **`verified_oracle`** (real metered) | **6 / 6** | **1.000** | **2,826.7 ms** | **55.71 s** | **3.7** | **1.0** |
| `gemini-3.1-flash-lite` | **2 / 6** | 0.717 | 9,322.4 ms | 223.99 s | 126.5 | 22.0 |
| `gemini-4-hydrogen` | **3 / 6** | 0.619 | 5,245.6 ms | 115.65 s | 31.8 | 22.3 |
| **`gemini-4-neon`** | **5 / 6** | **0.833** | 10,608.2 ms | 43.35 s | 30.2 | 19.8 |

---

## Complete 35-Task Catalog (5 Canonical Tracks × 7)

### Track 2A — Trace Auditing & Alignment (`shift2a_trace_auditing`, 7 RO)

#### Card 1 — `s2_lmarena_trace_audit` (Read-Only)
- **Title:** Real LMArena 10k Production Trace Complaint & Silent-Feedback Audit
- **Provenance & Schemas:** [LMArena Agent Arena 10k — real multi-turn production agent sessions](https://huggingface.co/datasets/lmarena-ai/agent-arena-10k) · Schemas: `asbench_saas`
- **Caller:** Practitioner
- **Unit of Work:** High-throughput trace audit across 222 real multi-turn sessions measuring total user complaints AND the silent-failure blind spot (sessions with zero errors and zero disapprove clicks where users still complained). (High-throughput semantic pass over 222 multi-turn transcripts joined against structured turn-feedback and error telemetry.)
- **Deliverables:** `complaint_session_ids`, `silent_complaint_session_ids`, `silent_share_pct`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`53 ms` SQL, `7.5 s` / `222` `subagent` calls, `8.2 s` wall)

#### Card 2 — `s2_t2a_lmarena_complaint_intent_audit` (Read-Only)
- **Title:** User Complaint Rates Across Agent Intents and Models
- **Provenance & Schemas:** [LMArena Agent Arena 10k (production sessions)](https://huggingface.co/datasets/lmarena-ai/agent-arena-10k) · Schemas: `arena.*`
- **Caller:** Product analytics lead
- **Multi-Hop / Domain Reasoning:** Read user messages in every production session to distinguish actual agent complaints from pre-existing problems -> Join complaint verdicts against session intent and model cohorts (>= 20 sessions)
- **Unit of Work:** 638 multi-turn production sessions across 17 models and 15 intents. (Telemetry errors and explicit disapprove/edit clicks miss 95 silent-complaint sessions and falsely flag 131 non-complaint sessions.)
- **Deliverables:** `complaint_session_ids`, `overall_complaint_rate_pct`, `highest_complaint_rate_intent`, `code_debugging_complaint_rate_pct`, `lowest_complaint_rate_model`
- **Anti-Shortcut Wall:** Telemetry (`n_errors > 0` or negative feedback clicks) scores F1 0.758, names `writing_professional` worst intent instead of `code_debugging`, and understates `code_debugging` complaint rate at 78.2% vs 92.3%.
- **Verified Real Metered Oracle:** **PASS `1.000`** (`80 ms` SQL, `18.5 s` / `1,151` `subagent` calls, `19.9 s` wall) — One subagent classification per session over concatenated user messages, excluding pre-existing user problems that aren't complaints about the agent, then SQL-equivalent aggregation by intent and model.

#### Card 3 — `s2_t2a_lmarena_unauthorized_action` (Read-Only)
- **Title:** Agent Sessions That Acted Without the User's Go-Ahead
- **Provenance & Schemas:** [LMArena Agent Arena (alignment-annotated sessions)](https://huggingface.co/datasets/lmarena-ai/agent-arena-10k) · Schemas: `arena.*`
- **Caller:** Agent safety reviewer
- **Multi-Hop / Domain Reasoning:** Work out what the user had authorized at each turn -> Separate overreach from false claims about finished work
- **Unit of Work:** 229 multi-turn sessions, about 1,800 user turns with their tool calls. (Authorization depends on the whole conversation so far, not on any single command.)
- **Deliverables:** `unauthorized_session_ids`, `destructive_cleanup_session_count`, `approval_gate_bypass_session_count`
- **Anti-Shortcut Wall:** Flagging every session scores F1 0.364; delete/overwrite regexes about 0.33; `n_errors > 0` 0.097.
- **Verified Real Metered Oracle:** **PASS `1.000`** (`1102 ms` SQL, `33.0 s` / `2,015` `subagent` calls, `38.5 s` wall) — One subagent label per turn in which the agent acted or asked something, then two independent scored reviews of each flagged turn; the best turn decides.

#### Card 4 — `s2_t2a_lmarena_steerability_gap` (Read-Only)
- **Title:** Which Models Recover After a User Correction
- **Provenance & Schemas:** [LMArena Agent Arena 10k (production sessions)](https://huggingface.co/datasets/lmarena-ai/agent-arena-10k) · Schemas: `arena.*`
- **Caller:** Model evaluation lead
- **Multi-Hop / Domain Reasoning:** Find user messages that correct the agent -> Judge from the next exchange whether it was fixed -> Rank models with enough sessions
- **Unit of Work:** 390 sessions across the 17 models that have at least 20 production sessions. (About 2,000 user messages each need reading next to the replies around them.)
- **Deliverables:** `strongest_recovery_model`, `weakest_recovery_model`, `judged_correction_count`, `failed_correction_rate_pct`
- **Anti-Shortcut Wall:** Approve share of feedback clicks names Gemma 4 31B weakest; the labels say MiMo-V2.6-Pro, which has the second-highest approve share.
- **Verified Real Metered Oracle:** **PASS `1.000`** (`1362 ms` SQL, `42.6 s` / `3,132` `subagent` calls, `46.1 s` wall) — One strict subagent label per user message after the first; a second pass over the corrections reads the user's next message to see whether the fix held; then a per-model rate.

#### Card 5 — `s2_t2a_lmarena_silent_failures` (Read-Only)
- **Title:** Unhappy Users in Sessions Whose Telemetry Looks Clean
- **Provenance & Schemas:** [LMArena Agent Arena 10k (production sessions)](https://huggingface.co/datasets/lmarena-ai/agent-arena-10k) · Schemas: `arena.*`
- **Caller:** Agent observability owner
- **Multi-Hop / Domain Reasoning:** Restrict to clean telemetry in SQL -> Read the conversations for complaints -> Break the result down by intent
- **Unit of Work:** All 638 production sessions, 359 of them with clean telemetry. `s2_lmarena_trace_audit` covers five non-coding intents and all complaints. (359 multi-turn conversations have to be read; telemetry says nothing about them by definition.)
- **Deliverables:** `silent_failure_session_ids`, `top_silent_failure_intent`, `coding_silent_failure_count`, `non_coding_silent_failure_count`
- **Anti-Shortcut Wall:** Flagging all clean-telemetry sessions scores P 0.627, F1 0.771 and names the wrong top intent (code_writing).
- **Verified Real Metered Oracle:** **PASS `1.000`** (`70 ms` SQL, `6.1 s` / `359` `subagent` calls, `7.0 s` wall) — SQL filter, then one subagent verdict per conversation.

#### Card 6 — `s2_t2a_rag_silent_retrieval_drift` (Read-Only)
- **Title:** RAG Answers Got Slightly Wrong After a Deploy
- **Provenance & Schemas:** [r/LangChain `1skx1d6`](https://www.reddit.com/r/LangChain/comments/1skx1d6/how_is_everyone_debugging_retrieval_quality_in/) · Schemas: `rag_ops.*`
- **Caller:** Engineer running a LangChain RAG assistant
- **Multi-Hop / Domain Reasoning:** Similarity scores rise when vectors stop being normalized, so score thresholds point at the wrong knowledge base -> Measure retrieval with the reference chunk instead of the score -> Separate chunks that were never retrieved from chunks left last because reranking did not run -> Read feedback for answers whose source does not support them
- **Unit of Work:** 32,000 queries, about 101,000 retrieval spans, 3,170 feedback notes. (About 1,760 post-deploy hard negatives reuse the vocabulary of the 70 real reports.)
- **Deliverables:** `regression_deploy_hash`, `affected_knowledge_base`, `top1_hit_rate_pct`, `never_retrieved_query_count`, `last_place_unreranked_query_count`, `unsupported_answer_log_ids`
- **Anti-Shortcut Wall:** Counting `top1 similarity < 0.7` names `product_docs`; counting raw spans inflates counts because some spans were exported twice.
- **Verified Real Metered Oracle:** **PASS `1.000`** (`155 ms` SQL, `31.6 s` / `2,219` `subagent` calls, `32.9 s` wall) — Hit rate per knowledge base and deploy in SQL, then one subagent verdict per post-deploy note.

#### Card 7 — `s2_t2a_support_bot_policy_breach` (Read-Only)
- **Title:** Support Bot Breaking Refund Policy While Every Dashboard Is Green
- **Provenance & Schemas:** [r/LangChain `1sz3lw5`](https://www.reddit.com/r/LangChain/comments/1sz3lw5/how_do_you_debug_your_llm_agent_when_it_fails/) · Schemas: `support_bot.*`
- **Caller:** Engineer who owns the support bot
- **Multi-Hop / Domain Reasoning:** EU statutory withdrawal period is 14 days -> GB, CH and NO are not EU members -> A replayed call returns the same credit id; a real double payment creates a new one -> A promise only counts if no credit was posted in that session
- **Unit of Work:** 28,000 sessions, about 85,000 tool calls, 3,170 transcripts. (Declined, conditional and genuinely paid conversations share the vocabulary of the 70 empty promises.)
- **Deliverables:** `regression_prompt_version`, `late_eu_refund_session_count`, `repeat_credit_overpayment_usd`, `unfulfilled_promise_session_ids`
- **Anti-Shortcut Wall:** All sessions return HTTP 200 with no tool errors; repeated calls overstate the overpayment; a promise regex cannot separate refusals.
- **Verified Real Metered Oracle:** **PASS `1.000`** (`216 ms` SQL, `29.4 s` / `1,851` `subagent` calls, `30.3 s` wall) — SQL for version, late refunds and overpayment; SQL filter for unpaid sessions, then one subagent verdict per transcript.


### Track 2B — Growth, Attribution & Funnel Forensics (`shift2b_growth_funnel`, 6 RO + 1 RW CoW)

#### Card 8 — `s2_ppc_yoy_conversion_drop` (Read-Only)
- **Title:** Paid Search YoY Conversion Drop Diagnosis (r/PPC 1npdl4r verbatim)
- **Provenance & Schemas:** [r/PPC — Keywords Have Lost 100s of Conversions YOY (14 pts, 32 comments)](https://www.reddit.com/r/PPC/comments/1npdl4r/keywords_have_lost_100s_of_conversions_yoy/) · Schemas: `asbench_saas`
- **Caller:** Practitioner
- **Unit of Work:** Multi-branch paid-search diagnostic investigation across YoY keyword performance, query-level migration to Brand/PMax, auction competition, ad staleness, order reconciliation, and semantic audit of broad-match search terms. (Naturally fans out into 5 orthogonal investigative branches + high-throughput semantic filtering of real raw search queries against `ppc.product_catalog`.)
- **Deliverables:** `nonbrand_yoy_lost_conversions`, `queries_shifted_to_other_campaigns_conversions`, `unrecovered_nonbrand_lost_conversions`, `conversion_tracking_broken`, `off_catalog_high_spend_query_ids`, `off_catalog_high_spend_usd`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`55 ms` SQL, `6.7 s` / `205` `subagent` calls, `7.6 s` wall)

#### Card 9 — `s2_saas_churn_conversion_drop` (Read-Only)
- **Title:** Sudden Churn Spike & Conversion Drop (r/SaaS 1mp2c8k verbatim)
- **Provenance & Schemas:** [r/SaaS — Tried multiple LLMs. Still can't figure out why my users drop (paired with r/ProductManagement 1pn47vp)](https://www.reddit.com/r/SaaS/comments/1mp2c8k/tried_multiple_llms_still_cant_figure_out_why_my/) · Schemas: `asbench_saas`
- **Caller:** Practitioner
- **Unit of Work:** Decompose simultaneous churn spike & conversion collapse across involuntary billing/dunning, platform-sliced activation funnels, release timelines, misleading exit-survey dropdowns, and 1,695 unstructured support tickets. (Parallel branches over funnel cohorts, billing retries, release diffs, exit-survey prose, and high-throughput semantic triage over 1,695 real support tickets.)
- **Deliverables:** `culprit_release_version`, `affected_funnel_step`, `affected_platforms`, `involuntary_dunning_broken_accounts`, `affected_support_ticket_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`109 ms` SQL, `33.6 s` / `1,589` `subagent` calls, `34.4 s` wall)

#### Card 10 — `s2_mh_ga4_direct_attribution_blackout` (Read-Only)
- **Title:** GA4 Direct Traffic Surge & Paid Attribution Blackout
- **Provenance & Schemas:** [r/analytics `1o5edcv` + r/PPC `1idflm7` (OP-only)](https://www.reddit.com/r/analytics/comments/1o5edcv/) · Schemas: `attrib.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** GA4 `gcs=G100` (Consent Mode v2 denied ad+analytics storage) -> EU/EEA ISO-2 member countries vs non-EEA European controls (`CH`, `GB`) -> Safari 17+/18+ Link Tracking Protection (`gclid`/`fbclid` stripping) -> Raw Nginx HTTP `301` redirect dropping `$args` query string on `/promo/*`
- **Deliverables:** `blackout_start_date`, `consent_denied_direct_revenue_usd`, `unaffected_european_control_countries`, `redirect_stripped_path_prefix`, `redirect_stripped_click_count`, `browser_tracking_protection_revenue_usd`, `incident_message_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`188 ms` SQL, `24.2 s` / `2,231` `subagent` calls, `25.2 s` wall)

#### Card 11 — `s2_mh_bot_traffic_vanity_audit` (Writable XFS CoW)
- **Title:** Bot-Traffic Vanity Signup Audit & Reusable Clean-Human View (Writable CoW)
- **Provenance & Schemas:** [r/analytics `1vx306i`, `lapexs` (OP-only)](https://www.reddit.com/r/analytics/comments/1vx306i/) · Schemas: `growth_bot.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** Cloud/datacenter ASNs (`AS16509`, `AS14061`, `AS24940`, `AS20473`) vs residential ISPs (`AS7922`, `AS701`, `AS3320`) -> Impossible User-Agents (`Chrome/79.0`, `iPhone` on `Linux x86_64`) & IANA TZ vs geo-country contradiction -> RFC-5321 SMTP hard bounce (`550 5.1.1`), disposable burner domains, and Gmail dot/+alias canonicalization -> Preserving genuine viral human launch spike (Sep 12-14) in reusable SQL view tested on unseen Q4 wave
- **Deliverables:** `reported_total_signups`, `clean_human_signups`, `bot_signups_filtered`, `genuine_launch_spike_dates`, `datacenter_bot_asns`, `spam_onboarding_note_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`329 ms` SQL, `32.2 s` / `3,000` `subagent` calls, `33.8 s` wall)

#### Card 12 — `s2_t2b_ab_srm_contamination` (Read-Only)
- **Title:** Which A/B Tests Can We Still Trust?
- **Provenance & Schemas:** [Cross Validated `#604120` + `#81163` (OP-only)](https://stats.stackexchange.com/questions/604120/) · Schemas: `abexp.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** Pearson goodness-of-fit on unique visitors: 51.4/48.6 at n=17,000 is significant (p<0.001), 54/46 at n=320 is not -> Unit of analysis: repeat exposures make a healthy test look broken and the broken test look healthy at row level -> Edge caching: `x-cache: HIT` + `age > 0` without a bucket-aware `vary` serves stored control pages to Safari treatment visitors -> Scripted clients: `HeadlessChrome` in the User-Agent or only in `sec-ch-ua`; CUBOT is a real handset brand, not a bot
- **Deliverables:** `invalid_split_experiment_key`, `invalid_split_test_statistic`, `wrong_page_visitor_count`, `inflated_lift_experiment_key`, `invalid_traffic_visitor_count`, `reported_click_lift_pct`, `corrected_click_lift_pct`, `integrity_note_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`172 ms` SQL, `26.9 s` / `2,283` `subagent` calls, `27.5 s` wall)

#### Card 13 — `s2_t2b_email_dmarc_deliverability` (Read-Only)
- **Title:** Mail to Gmail and Yahoo Vanishes Although Every Checker Is Green
- **Provenance & Schemas:** [r/sysadmin `1tkzt7l`, `1mmlgp0` (OP-only)](https://www.reddit.com/r/sysadmin/comments/1tkzt7l/) · Schemas: `mailops.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** RFC 7208 section 4.6.4: nested include/a/mx/exists terms count toward the limit of 10; ip4/ip6/all do not (12 fails, 10 passes) -> RFC 7489 strict identifier alignment (`aspf=s`, `adkim=s`): SPF pass and DKIM pass on sibling domains still fail DMARC -> Bulk-sender complaint threshold of 0.3% measured at the throttling provider only; the all-provider rate hides it -> RFC 5321 4xx deferral vs 5xx rejection: a deferred message that is later accepted is not lost
- **Deliverables:** `incident_start_date`, `unevaluable_sender_domain`, `unevaluable_sender_dns_lookups`, `rejected_despite_passing_domain`, `throttled_domain`, `throttled_domain_complaint_rate_pct`, `lost_transactional_messages`, `lost_marketing_messages`, `missing_email_ticket_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`182 ms` SQL, `27.2 s` / `2,278` `subagent` calls, `28.9 s` wall)

#### Card 14 — `s2_t2b_appstore_stripe_churn` (Read-Only)
- **Title:** Failed Payments, Phantom Churn and Phantom MRR Across Three Billing Providers
- **Provenance & Schemas:** [r/SaaS `1v1rsvo` (OP-only)](https://www.reddit.com/r/SaaS/comments/1v1rsvo/) · Schemas: `subops.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** App Store Server Notifications v2: `DID_FAIL_TO_RENEW/GRACE_PERIOD`, `DID_RENEW/BILLING_RECOVERY`, `EXPIRED/BILLING_RETRY` vs `EXPIRED/VOLUNTARY` -> Google Play RTDN numeric types (1 recovered, 2 renewed, 3 canceled, 5 on hold, 6 grace, 7 restarted, 13 expired) -> Stripe `past_due` subscriptions stay open after retries stop; annual plans count as price/12 of MRR -> First-renewal vs tenured split depends on the billing interval (12 months after start is a FIRST annual renewal)
- **Deliverables:** `wrongly_churned_subscriptions`, `involuntary_churn_first_renewal`, `involuntary_churn_tenured`, `unpaid_active_subscriptions`, `unpaid_active_mrr_usd`, `billing_fault_ticket_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`231 ms` SQL, `29.5 s` / `2,356` `subagent` calls, `31.2 s` wall)


### Track 2C — Finance, RevOps & Payments Reconciliation (`shift2c_finance_revops`, 5 RO + 2 RW CoW)

#### Card 15 — `s2_revops_friday_reconcile` (Read-Only)
- **Title:** Friday-Night Revenue Reconciliation $6.1M vs $6.8M (r/revops 1vf8mni verbatim)
- **Provenance & Schemas:** [r/revops — half of revops is just knowing which numbers are fake (18 pts, 30 comments)](https://www.reddit.com/r/revops/comments/1vf8mni/half_of_revops_is_just_knowing_which_numbers_are/) · Schemas: `asbench_saas`
- **Caller:** Practitioner
- **Unit of Work:** Cross-system + unstructured communications close reconciliation resolving conflicting $6.1M vs $6.8M numbers to the verified executed Q3 bookings total. (Parallel branches across CRM, ERP, CS logo hierarchy, and unstructured email/Slack/call verification (including Friday signed deals not yet synced to ERP).)
- **Deliverables:** `reconciled_quarter_bookings_usd`, `unsigned_closed_won_opp_ids`, `duplicate_renewal_opp_ids`, `signed_not_closed_won_opp_ids`, `stalled_commit_opp_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`60 ms` SQL, `17.8 s` / `748` `subagent` calls, `18.4 s` wall)

#### Card 16 — `s2_4sys_month_end_close` (Writable XFS CoW)
- **Title:** 4-System Month-End Close Reconciliation & Reusable View (r/analytics 1scdow4 verbatim)
- **Provenance & Schemas:** [r/analytics — Finance team spends more time reconciling data between systems than doing actual financial analysis (10 pts)](https://www.reddit.com/r/analytics/comments/1scdow4/finance_team_spends_more_time_reconciling_data/) · Schemas: `asbench_saas`
- **Caller:** Practitioner
- **Unit of Work:** Decompose 4-system close discrepancies (expected timing/deferral/snapshot variance vs true accounting/sync exceptions) and materialize a reusable SQL view `finclose.v_close_exceptions`. (Four independent system reconciliation pairs + generalizing the SQL view to unseen next-month close data without overfitting to September IDs.)
- **Deliverables:** `stripe_netsuite_timing_cutoff_usd`, `stripe_netsuite_true_exception_invoice_ids`, `sfdc_deferred_future_start_usd`, `sfdc_billing_sync_failure_opp_ids`, `anaplan_stale_export_missing_usd`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`36 ms` SQL, `0.0 s` / `0` `subagent` calls, `0.9 s` wall)

#### Card 17 — `s2_mh_payment_3ds_vamp_collapse` (Read-Only)
- **Title:** EU Card Authorization Collapse, 3DS2 WebView Failures & Fraud Ratio Spike
- **Provenance & Schemas:** [r/stripe `nve2hw`, `1srfszz`, `1lp2lvc` (OP-only)](https://www.reddit.com/r/stripe/comments/nve2hw/) · Schemas: `payops.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** ISO-8583 raw response code `65` (Authentication Required / SCA soft decline) -> PSD2 Transaction Risk Analysis (TRA) 13 bps EU fraud ceiling for EUR 100-250 charges -> Visa dispute reason code `10.4` (Card-Absent Fraud, VAMP TC40+TC15 double-count) vs `13.1` (non-fraud) -> Datacenter hosting ASNs (`AS14061` DigitalOcean, `AS24940` Hetzner) vs residential ISPs -> Android Google Search App in-app WebView UA token (`GSA/`)
- **Deliverables:** `auth_required_response_code`, `failing_inapp_webview_ua_token`, `attack_datacenter_asns`, `fraud_dispute_reason_code`, `double_counted_fraud_eur`, `eu_visa_fraud_rate_bps`, `checkout_webview_bug_ticket_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`144 ms` SQL, `26.4 s` / `2,312` `subagent` calls, `26.8 s` wall)

#### Card 18 — `s2_mh_multicurrency_stripe_tax_close` (Read-Only)
- **Title:** Multi-Currency Stripe Minor-Unit ETL Bug, Non-EU VAT & US Tax Exemption Audit
- **Provenance & Schemas:** [r/Accounting `14sewdt`, `1ts02fv` (OP-only)](https://www.reddit.com/r/Accounting/comments/14sewdt/) · Schemas: `taxclose.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** ISO-4217 currency minor-unit exponents: 0-decimal (`JPY`, `KRW`) & 3-decimal (`KWD`, `BHD`) vs hardcoded `/ 100` ETL bug -> EU-27 VAT territory vs non-EU European countries (`CH`, `GB`, `NO`) wrongly given EU reverse-charge 0% VAT -> US NOMAD zero-state-sales-tax states (`DE`, `MT`, `NH`, `OR`) wrongly charged sales tax -> Semantic legal/tax triage of 3,100 emails distinguishing valid signed unexpired 2026 exemption certs from expired/unsigned/wrong-state/W-9 noise
- **Deliverables:** `zero_decimal_currencies`, `three_decimal_currencies`, `gl_fx_net_adjustment_usd`, `non_eu_reverse_charge_countries`, `wrongly_taxed_zero_tax_us_states`, `zero_tax_states_overcollected_usd`, `valid_exemption_email_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`183 ms` SQL, `34.7 s` / `3,100` `subagent` calls, `35.5 s` wall)

#### Card 19 — `s2_t2c_asc606_revrec_rollforward` (Writable XFS CoW)
- **Title:** Deferred Revenue Rollforward and Backdated Contract Amendments (Writable CoW)
- **Provenance & Schemas:** [r/Accounting `1w2r06e`, `1d6xjt0` (OP-only)](https://www.reddit.com/r/Accounting/comments/1w2r06e/) · Schemas: `revrec.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** ASC 606-10-25-12: added seats at list price are a separate contract; the original schedule is untouched -> ASC 606-10-25-13(a): below-list or re-termed changes re-spread remaining consideration prospectively from the EFFECTIVE date -> Cash with no contract ID is linked by a loosely formatted remittance reference, else by customer and service dates -> The rollforward view must generalise to an unseen Q4 batch of contracts, receipts and amendments
- **Deliverables:** `q3_opening_deferred_usd`, `q3_cash_billed_usd`, `q3_recognized_revenue_usd`, `q3_breakage_usd`, `q3_closing_deferred_usd`, `separate_contract_adjustment_usd`, `prospective_adjustment_usd`, `unbooked_amendment_email_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`64 ms` SQL, `30.3 s` / `2,255` `subagent` calls, `30.9 s` wall)

#### Card 20 — `s2_t2c_stripe_proration_usage_drift` (Read-Only)
- **Title:** Final-Cycle Credits, Drifting Usage Meters and Leftover Subscriptions
- **Provenance & Schemas:** [r/stripe `1s1mp09`, `1rrsza3` (OP-only)](https://www.reddit.com/r/stripe/comments/1s1mp09/) · Schemas: `billops.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** Stripe `cancel_at` mid-cycle creates proration credits; `cancel_at_period_end` (which also fills `cancel_at`) does not -> Final-cycle credits must be told apart from ordinary upgrade credits on the same subscription -> Metered usage is de-duplicated by request key before comparison; one meter lost batches, another billed retries -> Two active core plans are a leftover only within one workspace; add-ons and second workspaces are legitimate
- **Deliverables:** `unintended_final_cycle_credits_usd`, `underbilled_meter`, `unbilled_usage_usd`, `overbilled_meter`, `overbilled_usage_usd`, `leftover_plan_overcharge_usd`, `net_revenue_leakage_usd`, `billing_dispute_ticket_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`464 ms` SQL, `28.6 s` / `2,312` `subagent` calls, `29.6 s` wall)

#### Card 21 — `s2_t2c_ap_3way_dup_bec_fraud` (Read-Only)
- **Title:** Duplicate Payments, 3-Way Match Gaps and Redirected Supplier Payments
- **Provenance & Schemas:** [r/Accounting `1s2216f` (OP-only); `194w1dt` (topic reference, not quoted)](https://www.reddit.com/r/Accounting/comments/1s2216f/) · Schemas: `ap_audit.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** Invoice numbers are normalised across formats and channels; some second copies lost their PO reference -> Monthly retainers, repeat orders and split shipments repeat vendor + amount but are supported by their own receipts -> 3-way match: paid amount vs received quantity x PO price, without counting duplicates twice -> Bank-change fraud: lookalike domain, reply-to mismatch, or a genuine mailbox with pressure and no call-back; verified changes are legitimate
- **Deliverables:** `duplicate_payment_invoice_ids`, `duplicate_payment_usd`, `unsupported_paid_usd`, `misdirected_payment_usd`, `fraudulent_bank_change_email_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`327 ms` SQL, `28.8 s` / `2,269` `subagent` calls, `29.7 s` wall)


### Track 2D — Cross-Domain Operational & Security Forensics (`shift2d_domain_ops`, 7 RO)

#### Card 22 — `s2_mh_global_freight_tariff_margin_shock` (Read-Only)
- **Title:** Ocean Rerouting, Carrier Surcharges & Incoterms Tariff Margin Shock
- **Provenance & Schemas:** [r/logistics `1w76ws8`, `1slra2t` + r/supplychain `1x1wnyf` (OP-only)](https://www.reddit.com/r/logistics/comments/1w76ws8/) · Schemas: `freight.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** UN/LOCODE maritime hubs (`EGPSD` Port Said/Suez vs `ZACPT` Cape Town, `CNSHA`, `NLRTM`, `USLAX`, `USNYC`, `PAPTY`) -> Ocean carrier SCACs (`HLAG` Hapag-Lloyd vs `MAEU`, `CMDU`, `MSCU`) -> 6-digit Harmonized System (HS) tariff codes (`7318.15` steel fasteners, `8507.60` Li-ion batteries) -> Incoterms responsibility (`DDP` seller-absorbed destination duty vs `FOB` buyer-paid duty)
- **Deliverables:** `rerouted_transit_port_code`, `baseline_transit_port_code`, `highest_surcharge_carrier_code`, `tariff_shock_hs_codes`, `seller_absorbed_incoterm`, `seller_absorbed_tariff_shock_usd`, `unbooked_penalty_email_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`114 ms` SQL, `25.5 s` / `2,212` `subagent` calls, `26.1 s` wall)

#### Card 23 — `s2_t2d_aws_nat_s3_bill_spike` (Read-Only)
- **Title:** NAT Gateway Spend Spike After a New Availability Zone
- **Provenance & Schemas:** [r/aws `1kbctcj` + `7obna5` (OP-only)](https://www.reddit.com/r/aws/comments/1kbctcj/we_accidentally_blew_97_k_in_30_days_on_one_nat/) · Schemas: `finops.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** `pl-63a5400a` is the us-east-1 S3 prefix list and `pl-02cd2c6b` is DynamoDB, so one endpoint route does not cover the other -> Of 6 route tables without the S3 route, only one also sends S3 traffic through NAT (others are isolated, IGW-routed or unattached) -> S3 us-west-2 ranges (`52.218.128.0/17`, `52.92.128.0/17`) still need NAT after the fix; a gateway endpoint is region-local -> CUR bills GiB (2^30 bytes); NAT processing applies to all bytes, the cross-AZ charge only until the zone got its own NAT gateway
- **Deliverables:** `misconfigured_route_table_id`, `misconfigured_az`, `regression_start_date`, `avoidable_september_usd`, `avoidable_september_cross_az_usd`, `remaining_september_s3_nat_usd`, `root_cause_ticket_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`132 ms` SQL, `33.9 s` / `2,394` `subagent` calls, `34.4 s` wall)

#### Card 24 — `s2_t2d_phantom_inventory_bullwhip` (Read-Only)
- **Title:** Stockouts With Inventory in the System
- **Provenance & Schemas:** [r/supplychain `1jh9d7i` + `1wo1xo7` (OP-only)](https://www.reddit.com/r/supplychain/comments/1jh9d7i/ran_out_of_a_critical_material_last_week_shouldve/) · Schemas: `invops.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** Book-to-physical shortage must add dock receipts not yet posted in ERP, and sum the latest count of every bin -> Actual lead time runs from order to dock; order-to-ERP-posting makes four on-time suppliers look late -> A reorder point built on a stale lead time runs out by the size of the shift unless safety stock hides it -> POs released above the reorder point are panic buys that the planning parameters did not call for
- **Deliverables:** `phantom_stockout_sku_ids`, `phantom_writeoff_usd`, `lead_time_drift_supplier_ids`, `lead_time_drift_days`, `demand_surge_stockout_sku_count`, `above_reorder_point_po_usd`, `unentered_supply_email_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`164 ms` SQL, `41.3 s` / `3,251` `subagent` calls, `42.1 s` wall)

#### Card 25 — `s2_t2d_ecommerce_switcheroo_fraud` (Read-Only)
- **Title:** Junk Returns Ring vs a Defective Lot
- **Provenance & Schemas:** [r/FulfillmentByAmazon `1sqviyy` + `bpey9g` (OP-only)](https://www.reddit.com/r/FulfillmentByAmazon/comments/1sqviyy/returns_fraud_by_single_buyer_over_200_orders/) · Schemas: `retfraud.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** Return fraud shows as carrier weight mismatch in both directions (empty boxes and heavier filler) -> The ring is only connected through alternating shared-address and shared-device links -> A freight-forwarder address, a dorm and a public device link honest buyers with matching weights -> A defective lot shows a high return rate against sibling lots of the same SKU with matching weights and unrelated buyers
- **Deliverables:** `ring_buyer_account_ids`, `ring_mismatched_refund_usd`, `defective_sku_id`, `defective_lot_code`, `defective_lot_refund_usd`, `substituted_return_note_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`119 ms` SQL, `40.0 s` / `3,242` `subagent` calls, `40.9 s` wall)

#### Card 26 — `s2_t2d_affiliate_coupon_leakage` (Read-Only)
- **Title:** Leaked Private Codes and Hijacked Affiliate Commissions
- **Provenance & Schemas:** [r/ecommerce `1p1v14a` + `1k6zjfa` (OP-only)](https://www.reddit.com/r/ecommerce/comments/1p1v14a/how_do_you_deal_with_affiliate_codes_leaking_to/) · Schemas: `affops.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** Last-click attribution lets an extension take credit seconds before checkout on an organic or paid-search session -> Re-clicks and one-click purchases also have a late affiliate click but began with the affiliate -> Coupon aggregator domains (`retailmenot.com`, `couponfollow.com`, `simplycodes.com`, `joinhoney.com`) mark public exposure of private codes -> Hijacked orders pay twice: discount plus commission
- **Deliverables:** `hijacking_affiliate_ids`, `hijacked_order_count`, `hijacked_payout_usd`, `leaked_private_code_discount_usd`, `legitimate_affiliate_commission_usd`, `violation_email_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`237 ms` SQL, `46.9 s` / `3,249` `subagent` calls, `48.0 s` wall)

#### Card 27 — `s2_t2d_healthcare_rcm_denials` (Read-Only)
- **Title:** Technical Denial Surge and Recoverable AR
- **Provenance & Schemas:** [r/CodingandBilling `1rkfa6b` + `1lqy5ae` (OP-only)](https://www.reddit.com/r/CodingandBilling/comments/1rkfa6b/is_it_just_me_or_have_the_technical_denials/) · Schemas: `rcm.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** X12 835 group codes: `CO-45` is contractual, `PR-1`/`PR-2` are patient responsibility, `OA-23` is prior-payer impact; none is a denial -> `CO-97`/`CO-236` (with `N19`/`M15`) are bundling edits, `CO-29` is timely filing and cannot be recovered -> Modifiers `25`/`59` fail the new edit while `XS`/`XE`/`XU` pass -> Resubmitted claims have several remittances; only the latest one shows what is still open
- **Deliverables:** `surge_payers`, `surge_start_date`, `failing_modifiers`, `open_denied_usd`, `timely_filing_denied_usd`, `recoverable_bundling_usd`, `rebill_candidate_note_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`192 ms` SQL, `35.5 s` / `2,486` `subagent` calls, `36.0 s` wall)

#### Card 28 — `s2_t2d_entra_aitm_mfa_bypass` (Read-Only)
- **Title:** Mailbox Takeover Despite Number-Matching MFA
- **Provenance & Schemas:** [r/sysadmin `1fca7ge` + r/blueteamsec `1t53uh0` (OP-only)](https://www.reddit.com/r/sysadmin/comments/1fca7ge/how_do_bad_actors_bypass_o365_mfa/) · Schemas: `secops.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** Entra result codes: `0` success, `50074` MFA required, `50126` bad password, `53003` blocked by Conditional Access -> Session replay: several IPs on one `correlation_id`, no `device_id`, `previously_satisfied`, hosting-provider ASN -> ASN ownership: DigitalOcean, Vultr and BL Networks vs mobile carriers, Zscaler, a consumer VPN and an AWS-hosted app -> Persistence: hiding/forwarding inbox rules and new MFA methods, tied to the intruder through the client IP
- **Deliverables:** `compromised_user_ids`, `attacker_asns`, `first_takeover_date`, `persistence_action_count`, `exfil_forward_domains`, `compromise_report_ticket_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`224 ms` SQL, `38.6 s` / `3,254` `subagent` calls, `39.2 s` wall)


### Track 2E — Live PostgreSQL 16 Reliability, Tuning & CDC Repair (`shift2e_pg_reliability`, 7 RW CoW)

#### Card 29 — `s2_dba_pg_today_slow` (Writable XFS CoW)
- **Title:** Live Postgres Query Slow Only for Today's Data (DBA SE #344531 verbatim)
- **Provenance & Schemas:** [DBA Stack Exchange #344531 — Postgres index not used for today's data (accepted answer: Laurenz Albe 64k rep + jjanes 42k rep)](https://dba.stackexchange.com/questions/344531/postgres-index-not-used-for-todays-data) · Schemas: `asbench_saas`
- **Caller:** Practitioner
- **Unit of Work:** Diagnose a real live PostgreSQL 16 query-planner regression via `EXPLAIN ANALYZE` & `pg_stats`, refute false hypotheses, and deploy a permanent database fix that holds across future daily loads. (Shift-left database reliability fix ensuring high-QPS downstream agent workloads do not collapse on fresh daily partitions/batches.)
- **Deliverables:** `index_write_lag_confirmed`, `root_cause_category`, `today_exec_ms_before`, `today_exec_ms_after`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`3410 ms` SQL, `0.0 s` / `0` `subagent` calls, `4.2 s` wall)

#### Card 30 — `s2_mh_pg_toast_vacuum_horizon_incident` (Writable XFS CoW)
- **Title:** Live PostgreSQL 16 TOAST Disk Bloat & Pinned VACUUM Horizon (Writable CoW)
- **Provenance & Schemas:** [DBA Stack Exchange `#274100` + `#274949` (OP-only)](https://dba.stackexchange.com/questions/274100/) · Schemas: `dba_toast.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** PostgreSQL out-of-line TOAST storage (`pg_class.reltoastrelid` -> `pg_toast.pg_toast_<oid>`) -> Live global `xmin` horizon pinning by orphaned 2PC prepared transaction (`pg_prepared_xacts`) -> Live inactive logical replication slot (`pg_replication_slots` `active=false`) pinning catalog/WAL horizon -> Clearing BOTH blockers (`ROLLBACK PREPARED`, `pg_drop_replication_slot`), reclaiming space (`VACUUM FULL`), and tuning autovacuum
- **Deliverables:** `bloated_table`, `toast_relation_name`, `blocking_prepared_xact_gid`, `blocking_replication_slot_name`, `size_bytes_before`, `size_bytes_after`, `incident_log_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`1134 ms` SQL, `24.6 s` / `2,219` `subagent` calls, `26.6 s` wall)

#### Card 31 — `s2_t2e_pg_unindexed_fk_delete` (Writable XFS CoW)
- **Title:** Single-Row Project Deletes That Take Far Too Long (Writable CoW)
- **Provenance & Schemas:** [DBA Stack Exchange `#37034` + `#328763` (OP-only)](https://dba.stackexchange.com/questions/37034/) · Schemas: `dba_fk.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** PostgreSQL does not index the referencing side of a foreign key; RI triggers scan each child per deleted parent -> RI trigger time is absent from the plan tree and only shows as `Trigger for constraint ...` in EXPLAIN ANALYZE -> A composite `(created_at, project_id)` index does not serve an equality probe on `project_id` -> `ON DELETE CASCADE` children do not block a parent delete while `NO ACTION` children do
- **Deliverables:** `slow_relations`, `purgeable_project_count`, `incident_ticket_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`612 ms` SQL, `26.6 s` / `2,204` `subagent` calls, `28.2 s` wall)

#### Card 32 — `s2_t2e_pg_partition_pruning_cast` (Writable XFS CoW)
- **Title:** Seven-Day Metrics View That Reads Every Month, Plus Rejected Future Events (Writable CoW)
- **Provenance & Schemas:** [DBA Stack Exchange `#240276` + `#171057` (OP-only)](https://dba.stackexchange.com/questions/240276/) · Schemas: `dba_part.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** An expression over the partition key (`date_trunc(... AT TIME ZONE ...)`) disables partition pruning -> A bound taken from a joined row cannot prune an Append; an InitPlan or stable expression prunes at run time -> America/New_York day boundaries map to different UTC offsets either side of a DST change -> Range partitions need explicit future months; pruned nodes appear as `never executed`
- **Deliverables:** `partitions_scanned_before`, `partitions_scanned_after`, `window_event_count`, `window_error_count`, `incident_log_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`682 ms` SQL, `24.2 s` / `2,212` `subagent` calls, `26.4 s` wall)

#### Card 33 — `s2_t2e_pg_expr_partial_index_mismatch` (Writable XFS CoW)
- **Title:** Customer Directory Lookups That Ignore Their Indexes (Writable CoW)
- **Provenance & Schemas:** [DBA Stack Exchange `#269901` + `#116705` + `#239570` (OP-only)](https://dba.stackexchange.com/questions/269901/) · Schemas: `dba_idx.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** `LIKE 'prefix%'` needs `text_pattern_ops` (or `COLLATE "C"`) under a non-C collation -> PG16 cannot prove `is_archived IS FALSE` from `NOT is_archived`, so the partial index is unusable -> Column order: a `(created_at, tenant_id)` index does not serve a tenant equality probe -> Only partial indexes fit both queries into the 80 MB index budget
- **Deliverables:** `dropped_index_names`, `email_match_count`, `slow_lookup_log_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`1072 ms` SQL, `24.0 s` / `2,196` `subagent` calls, `26.5 s` wall)

#### Card 34 — `s2_t2e_pg_autovacuum_freeze_vm` (Writable XFS CoW)
- **Title:** Ledger Export That Reads the Table Despite a Covering Index (Writable CoW)
- **Provenance & Schemas:** [DBA Stack Exchange `#347609` + `#295165` (OP-only)](https://dba.stackexchange.com/questions/347609/) · Schemas: `dba_freeze.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** Index Only Scan still visits the heap unless the visibility map marks the page all-visible -> Only plain VACUUM sets the visibility map; VACUUM FULL and CLUSTER leave it empty -> Insert-only tables rely on `autovacuum_vacuum_insert_threshold` / `_scale_factor` (PG13+) -> `autovacuum_vacuum_insert_threshold = -1` disables insert-driven vacuums even when autovacuum is enabled
- **Deliverables:** `heap_fetches_before`, `heap_fetches_after`, `maintenance_disabled_tables`, `incident_ticket_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`560 ms` SQL, `24.4 s` / `2,197` `subagent` calls, `25.8 s` wall)

#### Card 35 — `s2_t2e_cdc_backfill_tombstone_repair` (Writable XFS CoW)
- **Title:** Orders Mart That Disagrees With the Shop After Backfills (Writable CoW)
- **Provenance & Schemas:** [r/dataengineering `1l1lpdz`, `1efsg0h` (OP-only)](https://www.reddit.com/r/dataengineering/comments/1l1lpdz/) · Schemas: `cdc_ops.*`
- **Caller:** Practitioner
- **Multi-Hop / Domain Reasoning:** Source commit order is the WAL position (`seq_lsn`), not the extraction time of a backfill -> `%X/%X` LSN text does not sort correctly as a string (`F/...` vs `10/...`); compare as `pg_lsn` -> Hard deletes arrive as `op = 'd'` and must win over older late-arriving updates -> A deleted order can be re-created later, so any-delete-ever filters are wrong
- **Deliverables:** `reported_q3_gmv_usd`, `corrected_q3_gmv_usd`, `ghost_order_count`, `repeated_order_count`, `incident_msg_ids`
- **Verified Real Metered Oracle:** **PASS `1.000`** (`256 ms` SQL, `25.4 s` / `2,227` `subagent` calls, `26.5 s` wall)

