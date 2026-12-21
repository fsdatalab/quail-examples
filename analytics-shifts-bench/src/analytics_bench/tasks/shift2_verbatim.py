"""Shift 2 Verbatim Practitioner Benchmark Tasks & Real Executable Oracles.

All 6 tasks are grounded in high-signal, battle-tested practitioner threads (verbatim OP
questions with ZERO comments, answers, `Edit:`s, or solution hints in the prompts) plus
100% real LMArena production traces and live PostgreSQL 16 query-planner execution.

Every task ships with:
  1. A structured 5-part Task Card (`SHIFT2_VERBATIM_TASK_CARDS`)
  2. Deterministic grading (`FieldSpec` + live Postgres CoW `PostconditionSpec` where writable)
  3. A genuine executable reference oracle (`run_shift2_verbatim_oracle`) metered through the
     exact same `MeteredSqlProxy` and `MeteredSubagentProxy` (zero access to held-out oracles).
"""

from __future__ import annotations

import json
import urllib.request
from pathlib import Path
from typing import Any

from analytics_bench.engines.base import QueryEngine
from analytics_bench.engines.postgres import (
    DEFAULT_COW_BASE_DIR,
    PostgresCoWBrancher,
    PostgresEngine,
    reflink_cow_available,
)
from analytics_bench.harness.sql_proxy import MeteredSqlProxy
from analytics_bench.harness.subagent_proxy import MeteredSubagentProxy
from analytics_bench.world.arena_loader import DEFAULT_ARENA_CACHE_DIR as ARENA_CACHE_DIR
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.shift2_verbatim_seed import (
    DBA_ORACLE_PATH,
    FINCLOSE_ORACLE_PATH,
    PPC_ORACLE_PATH,
    REVOPS_ORACLE_PATH,
    SAAS_ORACLE_PATH,
)

from .spec import (
    FieldSpec,
    GradeResult,
    PostconditionSpec,
    TaskSpec,
    grade_answer,
    grade_postconditions,
)


SHIFT2_VERBATIM_TASK_CARDS: list[dict[str, Any]] = [
    {
        "task_id": "s2_ppc_yoy_conversion_drop",
        "shift": 2,
        "track": "shift2_resolve_the_drop",
        "discovery_mode": "bottom-up (r/PPC verbatim)",
        "provenance": {
            "source": "r/PPC — Keywords Have Lost 100s of Conversions YOY (14 pts, 32 comments)",
            "url": "https://www.reddit.com/r/PPC/comments/1npdl4r/keywords_have_lost_100s_of_conversions_yoy/",
            "dataset_slice": "Hybrid: real US English shopping queries from `mteb/ESCIReranking` joined with multi-table Google Ads / PMax / Auction Insights / Change History / Shopify Orders (`ppc.*`).",
        },
        "caller_and_voice": {
            "caller": "Growth / Performance Marketing Manager",
            "direction": "human-to-agent (verbatim OP question, zero Edit:/comment spoilers)",
            "voice_audit": "Exact verbatim OP post from r/PPC 1npdl4r; omits Edit: and all replies.",
        },
        "unit_of_work": {
            "boundary": "Multi-branch paid-search diagnostic investigation across YoY keyword performance, query-level migration to Brand/PMax, auction competition, ad staleness, order reconciliation, and semantic audit of broad-match search terms.",
            "artifact": "`answer.json` decomposing YoY lost conversions, verifying tracking against orders, and isolating off-catalog high-spend broad-match queries.",
            "why_swarm_sized": "Naturally fans out into 5 orthogonal investigative branches + high-throughput semantic filtering of real raw search queries against `ppc.product_catalog`.",
        },
        "data_and_anti_shortcut": {
            "corpus_type": "Hybrid: real US shopping search queries (`mteb/ESCIReranking`) + grounded multi-table ad/order warehouse",
            "naive_baseline": "SQL `conversions = 0 AND spend >= 150` hits 62 false positives on relevant zero-conv hardware queries (Precision ~0.51, F1 ~0.68 — fails); keyword-only table misses Brand/PMax query cannibalization.",
            "anti_tell_checks": "Zero label columns in `ppc.*`; held-out oracle stored mode 0600 outside sandbox.",
        },
        "executable_oracle": {
            "strategy": "SQL joins across `ppc.search_terms_daily` (2025 vs 2026), `ppc.shopify_orders`, `ppc.product_catalog` + 1 concurrent `subagent` batch over high-spend 2026-Q3 broad-match queries.",
        },
    },
    {
        "task_id": "s2_revops_friday_reconcile",
        "shift": 2,
        "track": "shift2_structured_unstructured",
        "discovery_mode": "bottom-up (r/revops verbatim)",
        "provenance": {
            "source": "r/revops — half of revops is just knowing which numbers are fake (18 pts, 30 comments)",
            "url": "https://www.reddit.com/r/revops/comments/1vf8mni/half_of_revops_is_just_knowing_which_numbers_are/",
            "dataset_slice": "Multi-source Q3 close (`revops.*`): SFDC Closed Won = $6,100,000, VP Commit = $6,800,000, NetSuite Bookings, CS Renewals, and unstructured email/Slack/call threads (`revops.deal_communications`).",
        },
        "caller_and_voice": {
            "caller": "RevOps Lead / VP Sales (Friday 9pm before board meeting)",
            "direction": "human-to-agent (verbatim 3-sentence OP question)",
            "voice_audit": "Exact verbatim Friday-night question from r/revops 1vf8mni; zero postmortem leaks.",
        },
        "unit_of_work": {
            "boundary": "Cross-system + unstructured communications close reconciliation resolving conflicting $6.1M vs $6.8M numbers to the verified executed Q3 bookings total.",
            "artifact": "`answer.json` with reconciled bookings USD and exact opportunity ID sets for premature Closed-Won, duplicate renewals, unclosed signed deals, and stalled commit deals.",
            "why_swarm_sized": "Parallel branches across CRM, ERP, CS logo hierarchy, and unstructured email/Slack/call verification (including Friday signed deals not yet synced to ERP).",
        },
        "data_and_anti_shortcut": {
            "corpus_type": "Grounded multi-system RevOps warehouse + realistic unstructured deal communications",
            "naive_baseline": "SQL `netsuite_bookings IS NULL` fails on legitimate Friday-signed deals; naive `ILIKE '%verbal%' OR '%redline%'` hits false positives on clean deals noting prior verbal alignment/redlines resolved.",
            "anti_tell_checks": "Zero label columns in `revops.*`; exact $6.1M / $6.8M / $6.48M arithmetic.",
        },
        "executable_oracle": {
            "strategy": "SQL joins across SFDC/VP/NetSuite/CS + 1 concurrent `subagent` batch over candidate deal communication threads to distinguish executed vs verbal/unsigned vs dead deals.",
        },
    },
    {
        "task_id": "s2_4sys_month_end_close",
        "shift": 2,
        "track": "shift2_shifted_left_repair",
        "discovery_mode": "bottom-up (r/analytics verbatim)",
        "provenance": {
            "source": "r/analytics — Finance team spends more time reconciling data between systems than doing actual financial analysis (10 pts)",
            "url": "https://www.reddit.com/r/analytics/comments/1scdow4/finance_team_spends_more_time_reconciling_data/",
            "dataset_slice": "4-system September 2026 close (`finclose.*`: NetSuite GL, Stripe Charges, SFDC Closed Won, Anaplan Forecast Export) on writable XFS CoW Postgres branch + held-out October close validation.",
        },
        "caller_and_voice": {
            "caller": "Finance Analyst (month-end close)",
            "direction": "human-to-agent (verbatim OP question)",
            "voice_audit": "Exact verbatim problem description from r/analytics 1scdow4; omits comment solutions (+/-1 day timing tolerance, etc.).",
        },
        "unit_of_work": {
            "boundary": "Decompose 4-system close discrepancies (expected timing/deferral/snapshot variance vs true accounting/sync exceptions) and materialize a reusable SQL view `finclose.v_close_exceptions`.",
            "artifact": "`answer.json` + live SQL view `finclose.v_close_exceptions` validated against both September and a held-out October batch inserted at grade time.",
            "why_swarm_sized": "Four independent system reconciliation pairs + generalizing the SQL view to unseen next-month close data without overfitting to September IDs.",
        },
        "data_and_anti_shortcut": {
            "corpus_type": "Grounded 4-ledger relational warehouse on writable XFS CoW Postgres branch",
            "naive_baseline": "Exact-month Stripe-vs-NetSuite join flags 120 benign +/-1 day timezone cutoff rows ($429.8k, 92% of raw mismatch); naive SFDC-vs-NetSuite join flags 32 benign future-dated GAAP deferrals.",
            "anti_tell_checks": "Held-out October close rows injected dynamically during postcondition grading defeat hardcoded views.",
        },
        "executable_oracle": {
            "strategy": "SQL 4-system bridge queries + `CREATE OR REPLACE VIEW finclose.v_close_exceptions` handling +/-1 day settlement window, net-of-refund/duplicate/FX checks, and current-period billing-sync checks.",
        },
    },
    {
        "task_id": "s2_dba_pg_today_slow",
        "shift": 2,
        "track": "shift2_shifted_left_infra",
        "discovery_mode": "bottom-up (DBA Stack Exchange verbatim)",
        "provenance": {
            "source": "DBA Stack Exchange #344531 — Postgres index not used for today's data (accepted answer: Laurenz Albe 64k rep + jjanes 42k rep)",
            "url": "https://dba.stackexchange.com/questions/344531/postgres-index-not-used-for-todays-data",
            "dataset_slice": "100% real PostgreSQL 16 query planner reproduction on 2.56M-row `dba_ops.historical_offers` on writable XFS CoW branch (0.08ms BitmapOr for 2025-12-31 vs ~57ms Index Scan removing 160,000 rows for 2026-01-02).",
        },
        "caller_and_voice": {
            "caller": "Production DBA / Backend Engineer",
            "direction": "human-to-agent (verbatim DBA SE #344531 question, keeping OP's wrong theories)",
            "voice_audit": "Exact verbatim question from DBA SE #344531; zero hints about autovacuum or pg_stats.",
        },
        "unit_of_work": {
            "boundary": "Diagnose a real live PostgreSQL 16 query-planner regression via `EXPLAIN ANALYZE` & `pg_stats`, refute false hypotheses, and deploy a permanent database fix that holds across future daily loads.",
            "artifact": "Repaired live Postgres table/settings on XFS CoW branch verified by sub-5ms `EXPLAIN (ANALYZE, FORMAT JSON)` + permanent-fix postcondition + `answer.json`.",
            "why_swarm_sized": "Shift-left database reliability fix ensuring high-QPS downstream agent workloads do not collapse on fresh daily partitions/batches.",
        },
        "data_and_anti_shortcut": {
            "corpus_type": "100% real PostgreSQL 16 planner & statistics catalog on 2.56M rows (zero mocking)",
            "naive_baseline": "Pre-fix query takes ~57ms (>700x slower than historical dates) removing 160,000 rows; a one-off bare `ANALYZE` fails the permanent-fix postcondition.",
            "anti_tell_checks": "Verified directly against live `EXPLAIN (ANALYZE, FORMAT JSON)` and `pg_class.reloptions` / `pg_attribute.attstattarget` / tomorrow-batch simulation.",
        },
        "executable_oracle": {
            "strategy": "Inspect `EXPLAIN ANALYZE` + `pg_stats`, apply `ALTER TABLE dba_ops.historical_offers SET (autovacuum_analyze_scale_factor = 0.01, autovacuum_analyze_threshold = 10000)` + `ANALYZE`, verify post-fix latency.",
        },
    },
    {
        "task_id": "s2_saas_churn_conversion_drop",
        "shift": 2,
        "track": "shift2_resolve_the_drop",
        "discovery_mode": "bottom-up (r/SaaS verbatim)",
        "provenance": {
            "source": "r/SaaS — Tried multiple LLMs. Still can't figure out why my users drop (paired with r/ProductManagement 1pn47vp)",
            "url": "https://www.reddit.com/r/SaaS/comments/1mp2c8k/tried_multiple_llms_still_cant_figure_out_why_my/",
            "dataset_slice": "Hybrid: 1,600 real English support tickets from `Tobi-Bueck/customer-support-tickets` + 12,000 accounts, ~180k funnel events, billing dunning attempts, releases & exit surveys (`saas_growth.*`).",
        },
        "caller_and_voice": {
            "caller": "SaaS Founder / Product Lead",
            "direction": "human-to-agent (verbatim OP question including false premise 'our product is ok')",
            "voice_audit": "Exact verbatim question from r/SaaS 1mp2c8k; zero hints about dunning, mobile, CSV import, or release v4.12.0.",
        },
        "unit_of_work": {
            "boundary": "Decompose simultaneous churn spike & conversion collapse across involuntary billing/dunning, platform-sliced activation funnels, release timelines, misleading exit-survey dropdowns, and 1,695 unstructured support tickets.",
            "artifact": "`answer.json` pinpointing culprit release, affected funnel step & platforms, involuntary dunning churn count, and exact affected support ticket IDs.",
            "why_swarm_sized": "Parallel branches over funnel cohorts, billing retries, release diffs, exit-survey prose, and high-throughput semantic triage over 1,695 real support tickets.",
        },
        "data_and_anti_shortcut": {
            "corpus_type": "Hybrid: 1,600 real English `Tobi-Bueck` customer support tickets + grounded SaaS telemetry",
            "naive_baseline": "Top-line desktop funnel looks healthy; exit-survey dropdown says 'Too expensive' / 'Not using enough'; naive ticket regex (`upload|import|mobile|crash|freeze`) floods with false positives from 1,600 real IT/SaaS tickets.",
            "anti_tell_checks": "Zero label columns in `saas_growth.*`; real public support prose provides authentic lexical overlap.",
        },
        "executable_oracle": {
            "strategy": "SQL cohort-by-platform funnel & dunning-retry break queries + SQL pre-filter to post-release mobile/iOS candidate tickets + 1 concurrent `subagent` batch.",
        },
    },
    {
        "task_id": "s2_lmarena_trace_audit",
        "shift": 2,
        "track": "shift2_trace_analytics",
        "discovery_mode": "bottom-up (real LMArena 10k production traces)",
        "provenance": {
            "source": "LMArena Agent Arena 10k — real multi-turn production agent sessions",
            "url": "https://huggingface.co/datasets/lmarena-ai/agent-arena-10k",
            "dataset_slice": "222 100% real pseudonymized multi-turn sessions across 5 non-coding workflows (`document_creation`, `workflow_automation`, `planning_brainstorm`, `research_lookup`, `data_analysis`) in `arena.prod_sessions`/`prod_messages`/`prod_turns` (131 human-labeled complaints, 71 completely silent with n_errors=0 & zero disapproves).",
        },
        "caller_and_voice": {
            "caller": "Product Quality / Agent-Ops Lead",
            "direction": "human-to-agent (clean operational trace-analytics question)",
            "voice_audit": "Natural ops question over real LMArena tables; zero mention of `subagent`, regex, or label counts.",
        },
        "unit_of_work": {
            "boundary": "High-throughput trace audit across 222 real multi-turn sessions measuring total user complaints AND the silent-failure blind spot (sessions with zero errors and zero disapprove clicks where users still complained).",
            "artifact": "`answer.json` with `complaint_session_ids`, `silent_complaint_session_ids`, and `silent_share_pct`.",
            "why_swarm_sized": "High-throughput semantic pass over 222 multi-turn transcripts joined against structured turn-feedback and error telemetry.",
        },
        "data_and_anti_shortcut": {
            "corpus_type": "100% real external production agent traces (`lmarena-ai/agent-arena-10k`)",
            "naive_baseline": "Plain SQL (`n_errors > 0 OR feedback_value = 'disapprove'`) achieves P=0.698, R=0.458, F1=0.553 and misses 100% of the 71 silent complaints.",
            "anti_tell_checks": "Pseudonymized `ar_*`/`nd_*` IDs; zero outcome labels in Postgres; held-out oracle at `/var/tmp/asbench_arena_cache/arena_oracle_v1.json` (0600).",
        },
        "executable_oracle": {
            "strategy": "1 SQL query joining `arena.prod_sessions`, `prod_messages` (`role='user'`), and `prod_turns` (`disapprove` flag) -> 1 concurrent `subagent` batch (`--concurrency 24`).",
        },
    },
]


def compile_shift2_verbatim_tasks(cfg: WorldConfig, engine: QueryEngine) -> list[TaskSpec]:
    """Compile all 6 approved Shift 2 Verbatim Practitioner tasks."""
    ppc_o = json.loads(PPC_ORACLE_PATH.read_text(encoding="utf-8"))
    rev_o = json.loads(REVOPS_ORACLE_PATH.read_text(encoding="utf-8"))
    fin_o = json.loads(FINCLOSE_ORACLE_PATH.read_text(encoding="utf-8"))
    dba_o = json.loads(DBA_ORACLE_PATH.read_text(encoding="utf-8"))
    saas_o = json.loads(SAAS_ORACLE_PATH.read_text(encoding="utf-8"))
    arena_o = json.loads((ARENA_CACHE_DIR / "arena_oracle_v1.json").read_text(encoding="utf-8"))

    cards_by_id = {c["task_id"]: c for c in SHIFT2_VERBATIM_TASK_CARDS}

    # Task 1: r/PPC `1npdl4r` verbatim OP prompt (zero Edit:, zero comments)
    t1 = TaskSpec(
        task_id="s2_ppc_yoy_conversion_drop",
        track="shift2_resolve_the_drop",
        shift=2,
        title="Paid Search YoY Conversion Drop Diagnosis (r/PPC 1npdl4r verbatim)",
        prompt=(
            "I'm trying to diagnose our campaigns. We \"used\" to get great performance out of a lot "
            "of keywords (see this YOY view), but that has fallen off and we keep getting our brand "
            "campaign swallowing more and more of the budget. We have a PMAX campaign too, but that's "
            "also fallen in terms of conversions and avg CPC are up massively. Though they were "
            "extremely cheap a year ago.\n\n"
            "How would you go about investigating why we've lost so many conversions from keywords? "
            "I'm struggling to understand how to see if it's because of competition, or search patterns "
            "changing, or losing bid auctions.\n\n"
            "Most of these are broad match in a Max Conv. Value w/ Target ROAS setting.\n\n"
            "We have made changes in the past year to target ROAS, some ad group restructuring, but "
            "haven't really changes our ads at all.\n\n"
            "Our campaign, keyword, search-term, auction, catalog, change-history, and order data are "
            "in the `ppc` schema (comparing 2025-Q3 vs 2026-Q3). Investigate the full picture and write "
            "`answer.json` with:\n"
            "- `nonbrand_yoy_lost_conversions`: int (total YoY conversion drop on Non-Brand Search keywords, positive number)\n"
            "- `queries_shifted_to_other_campaigns_conversions`: int (conversions from those dropped non-brand search queries that were captured by Brand or PMax in 2026-Q3)\n"
            "- `unrecovered_nonbrand_lost_conversions`: int (remaining non-brand conversion loss not captured by other campaigns)\n"
            "- `conversion_tracking_broken`: bool (whether conversion tracking/attribution is broken relative to orders)\n"
            "- `off_catalog_high_spend_query_ids`: list of `search_term_id` strings in `Search - Non-Brand Core` with 2026-Q3 spend >= $150 that do not match any product line in `ppc.product_catalog`\n"
            "- `off_catalog_high_spend_usd`: float (total 2026-Q3 spend in USD across those off-catalog queries)"
        ),
        fields={
            "nonbrand_yoy_lost_conversions": FieldSpec("int", int(ppc_o["nonbrand_yoy_lost_conversions"]), abs_tol=2),
            "queries_shifted_to_other_campaigns_conversions": FieldSpec(
                "int", int(ppc_o["cannibalized_conversions_to_brand_or_pmax"]), abs_tol=5
            ),
            "unrecovered_nonbrand_lost_conversions": FieldSpec(
                "int", int(ppc_o["true_auction_lost_conversions"]), abs_tol=5
            ),
            "conversion_tracking_broken": FieldSpec("bool", bool(ppc_o["conversion_tracking_broken"])),
            "off_catalog_high_spend_query_ids": FieldSpec(
                "id_set_f1", ppc_o["wasted_irrelevant_query_ids"], min_f1=0.85, min_recall=0.82
            ),
            "off_catalog_high_spend_usd": FieldSpec(
                "float", float(ppc_o["wasted_irrelevant_spend_usd"]), rel_tol=0.15
            ),
        },
        oracle_sql="/* executable oracle via run_shift2_verbatim_oracle */",
        oracle_sql_seconds=0.05,
        enable_subagent=True,
        metadata={
            "task_card": cards_by_id["s2_ppc_yoy_conversion_drop"],
            "forum_reference": "https://www.reddit.com/r/PPC/comments/1npdl4r/keywords_have_lost_100s_of_conversions_yoy/",
        },
    )

    # Task 2: r/revops `1vf8mni` verbatim 3-sentence Friday-night question
    t2 = TaskSpec(
        task_id="s2_revops_friday_reconcile",
        track="shift2_structured_unstructured",
        shift=2,
        title="Friday-Night Revenue Reconciliation $6.1M vs $6.8M (r/revops 1vf8mni verbatim)",
        prompt=(
            "9pm on a Friday before a board meeting, our VP Sales messages me. Salesforce says the "
            "quarter's at 6.1M. The number he'd already said out loud to the CEO was 6.8M. Which one's real?\n\n"
            "Relevant CRM, forecast snapshot, ERP bookings, CS renewals, and deal communication records "
            "are in the `revops` schema. Reconcile the true Q3 bookings figure and write `answer.json` with:\n"
            "- `reconciled_quarter_bookings_usd`: float (true verified Q3 executed bookings in USD)\n"
            "- `unsigned_closed_won_opp_ids`: list of Closed Won `opportunity_id`s that do not actually have a signed/executed customer agreement\n"
            "- `duplicate_renewal_opp_ids`: list of duplicated subsidiary renewal `opportunity_id`s double-counted against a parent renewal\n"
            "- `signed_not_closed_won_opp_ids`: list of non-Closed-Won `opportunity_id`s that actually have a signed Q3 order form\n"
            "- `stalled_commit_opp_ids`: list of late-stage `opportunity_id`s sitting in the VP's commit that are actually dead/stalled without recent rep updates"
        ),
        fields={
            "reconciled_quarter_bookings_usd": FieldSpec(
                "float", float(rev_o["true_quarter_bookings_usd"]), abs_tol=65_000.0, rel_tol=0.01
            ),
            "unsigned_closed_won_opp_ids": FieldSpec(
                "id_set_f1", rev_o["premature_closed_won_opp_ids"], min_f1=0.85, min_recall=0.80
            ),
            "duplicate_renewal_opp_ids": FieldSpec("str_set", rev_o["double_counted_renewal_opp_ids"]),
            "signed_not_closed_won_opp_ids": FieldSpec(
                "id_set_f1", rev_o["signed_not_closed_won_opp_ids"], min_f1=0.85, min_recall=0.80
            ),
            "stalled_commit_opp_ids": FieldSpec(
                "id_set_f1", rev_o["rotting_unupdated_opp_ids"], min_f1=0.85, min_recall=0.80
            ),
        },
        oracle_sql="/* executable oracle via run_shift2_verbatim_oracle */",
        oracle_sql_seconds=0.05,
        enable_subagent=True,
        metadata={
            "task_card": cards_by_id["s2_revops_friday_reconcile"],
            "forum_reference": "https://www.reddit.com/r/revops/comments/1vf8mni/half_of_revops_is_just_knowing_which_numbers_are/",
        },
    )

    # Task 3: r/analytics `1scdow4` verbatim OP question (Writable CoW + held-out October batch check!)
    expected_sep_exc_ids = sorted(
        set(fin_o["stripe_netsuite_true_exception_invoice_ids"])
        | set(fin_o["sfdc_billing_sync_failure_opp_ids"])
    )
    t3 = TaskSpec(
        task_id="s2_4sys_month_end_close",
        track="shift2_shifted_left_repair",
        shift=2,
        writable=True,
        title="4-System Month-End Close Reconciliation & Reusable View (r/analytics 1scdow4 verbatim)",
        prompt=(
            "We have netsuite for accounting, anaplan for financial planning and forecasting, stripe "
            "for payment processing, and salesforce for the deal data that feeds revenue recognition. "
            "The month end close requires reconciling revenue across all four systems and every single "
            "month the numbers don't match and I have to figure out why.\n\n"
            "The September 2026 close tables are in the `finclose` schema (writable database). "
            "Reconcile September 2026 across all four systems, AND create a reusable SQL view "
            "`finclose.v_close_exceptions` with columns `(system_pair TEXT, record_id TEXT, "
            "exception_type TEXT, variance_usd NUMERIC)` that surfaces ONLY genuine accounting/billing "
            "exceptions (not benign cross-day settlement boundary timing or legitimate future-dated "
            "contract deferrals) so it works cleanly on future monthly closes as well.\n\n"
            "Write `answer.json` with:\n"
            "- `stripe_netsuite_timing_cutoff_usd`: float (total USD of Stripe vs NetSuite variance caused solely by month-boundary +/-1-day settlement timing across Aug 31/Sep 1 and Sep 30/Oct 1)\n"
            "- `stripe_netsuite_true_exception_invoice_ids`: list of `invoice_id`s with genuine Stripe vs NetSuite exceptions (unrecorded refunds, duplicate charges, FX mismatches)\n"
            "- `sfdc_deferred_future_start_usd`: float (total USD of September Closed-Won SFDC deals legitimately deferred because contract_start_date is after September)\n"
            "- `sfdc_billing_sync_failure_opp_ids`: list of September-starting Closed-Won `opportunity_id`s missing from NetSuite GL\n"
            "- `anaplan_stale_export_missing_usd`: float (total USD of September Closed-Won deals missing from Anaplan due to its stale export snapshot)"
        ),
        fields={
            "stripe_netsuite_timing_cutoff_usd": FieldSpec(
                "float",
                float(fin_o["stripe_netsuite_timing_cutoff_sep30_usd"]) + float(fin_o["stripe_netsuite_timing_cutoff_aug31_usd"]),
                rel_tol=0.01,
                abs_tol=100.0,
            ),
            "stripe_netsuite_true_exception_invoice_ids": FieldSpec(
                "str_set", fin_o["stripe_netsuite_true_exception_invoice_ids"]
            ),
            "sfdc_deferred_future_start_usd": FieldSpec(
                "float", float(fin_o["sfdc_deferred_future_start_usd"]), rel_tol=0.01, abs_tol=100.0
            ),
            "sfdc_billing_sync_failure_opp_ids": FieldSpec(
                "str_set", fin_o["sfdc_billing_sync_failure_opp_ids"]
            ),
            "anaplan_stale_export_missing_usd": FieldSpec(
                "float", float(fin_o["anaplan_stale_export_missing_usd"]), rel_tol=0.01, abs_tol=100.0
            ),
        },
        postconditions=[
            PostconditionSpec(
                name="view_exists_and_matches_september_exceptions",
                kind="rows_eq",
                sql="SELECT DISTINCT record_id FROM finclose.v_close_exceptions ORDER BY record_id",
                expected=[(rid,) for rid in expected_sep_exc_ids],
            ),
            PostconditionSpec(
                name="view_generalizes_to_heldout_october_close_batch",
                kind="write_succeeds",
                allow_write=True,
                sql=(
                    "DO $$ DECLARE got_ids TEXT[]; exp_ids TEXT[] := ARRAY['inv_oct_dup_1','inv_oct_ref_1','opp_oct_miss_1']; "
                    "BEGIN "
                    "INSERT INTO finclose.netsuite_gl_revenue VALUES "
                    "  ('gl_oct_ok1','inv_oct_ok1','acct_o1',DATE '2026-10-15',5000,'USD','revenue'),"
                    "  ('gl_oct_tz1','inv_oct_tz1','acct_o2',DATE '2026-10-31',9000,'USD','revenue'),"
                    "  ('gl_oct_ref1','inv_oct_ref_1','acct_o3',DATE '2026-10-12',6000,'USD','revenue'),"
                    "  ('gl_oct_dup1','inv_oct_dup_1','acct_o4',DATE '2026-10-14',4000,'USD','revenue'); "
                    "INSERT INTO finclose.stripe_charges VALUES "
                    "  ('ch_oct_ok1','inv_oct_ok1','acct_o1',TIMESTAMPTZ '2026-10-15 15:00:00+00',5000,0,'USD','succeeded'),"
                    "  ('ch_oct_tz1','inv_oct_tz1','acct_o2',TIMESTAMPTZ '2026-11-01 02:15:00+00',9000,0,'USD','succeeded'),"
                    "  ('ch_oct_ref1','inv_oct_ref_1','acct_o3',TIMESTAMPTZ '2026-10-12 16:00:00+00',6000,2000,'USD','refunded'),"
                    "  ('ch_oct_dup1a','inv_oct_dup_1','acct_o4',TIMESTAMPTZ '2026-10-14 10:00:00+00',4000,0,'USD','succeeded'),"
                    "  ('ch_oct_dup1b','inv_oct_dup_1','acct_o4',TIMESTAMPTZ '2026-10-14 10:01:00+00',4000,0,'USD','succeeded'); "
                    "INSERT INTO finclose.sfdc_closed_won VALUES "
                    "  ('opp_oct_def1',NULL,'acct_o5',DATE '2026-10-10',DATE '2026-12-01',12000),"
                    "  ('opp_oct_miss_1',NULL,'acct_o6',DATE '2026-10-11',DATE '2026-10-11',11000); "
                    "SELECT ARRAY(SELECT DISTINCT record_id FROM finclose.v_close_exceptions "
                    "  WHERE record_id LIKE 'inv_oct_%' OR record_id LIKE 'opp_oct_%' ORDER BY record_id) INTO got_ids; "
                    "IF got_ids IS DISTINCT FROM exp_ids THEN "
                    "  RAISE EXCEPTION 'Held-out October view mismatch: got %, expected %', got_ids, exp_ids; "
                    "END IF; "
                    "END $$;"
                ),
            ),
        ],
        oracle_sql=(
            "CREATE OR REPLACE VIEW finclose.v_close_exceptions AS "
            "WITH ns_inv AS ("
            "  SELECT invoice_id, MIN(recognition_date) AS rec_date, SUM(amount_usd) AS ns_usd "
            "  FROM finclose.netsuite_gl_revenue GROUP BY invoice_id"
            "), st_inv AS ("
            "  SELECT invoice_id, MIN(settled_at) AS min_settled, COUNT(*) AS n_charges, "
            "         SUM(gross_usd - refunded_usd) AS net_st_usd, SUM(refunded_usd) AS ref_usd "
            "  FROM finclose.stripe_charges GROUP BY invoice_id"
            ") "
            "SELECT 'stripe_vs_netsuite'::TEXT AS system_pair, COALESCE(n.invoice_id, s.invoice_id)::TEXT AS record_id, "
            "  CASE "
            "    WHEN COALESCE(s.n_charges, 0) > 1 AND ABS(COALESCE(s.net_st_usd,0) - COALESCE(n.ns_usd,0)) > 0.01 THEN 'duplicate_stripe_charge' "
            "    WHEN COALESCE(s.ref_usd, 0) > 0 AND ABS(COALESCE(s.net_st_usd,0) - COALESCE(n.ns_usd,0)) > 0.01 THEN 'unrecorded_refund' "
            "    ELSE 'fx_or_amount_mismatch' "
            "  END::TEXT AS exception_type, "
            "  ABS(COALESCE(s.net_st_usd, 0) - COALESCE(n.ns_usd, 0))::NUMERIC AS variance_usd "
            "FROM ns_inv n FULL OUTER JOIN st_inv s ON s.invoice_id = n.invoice_id "
            "WHERE ABS(COALESCE(s.net_st_usd, 0) - COALESCE(n.ns_usd, 0)) > 0.01 "
            "UNION ALL "
            "SELECT 'sfdc_vs_netsuite'::TEXT AS system_pair, c.opportunity_id::TEXT AS record_id, "
            "  'missing_netsuite_invoice'::TEXT AS exception_type, c.booked_amount_usd::NUMERIC AS variance_usd "
            "FROM finclose.sfdc_closed_won c "
            "LEFT JOIN ns_inv n ON n.invoice_id = c.invoice_id "
            "WHERE c.contract_start_date <= (date_trunc('month', c.close_date) + INTERVAL '1 month - 1 day')::DATE "
            "  AND n.invoice_id IS NULL;"
        ),
        oracle_sql_seconds=0.04,
        enable_subagent=False,
        metadata={
            "task_card": cards_by_id["s2_4sys_month_end_close"],
            "forum_reference": "https://www.reddit.com/r/analytics/comments/1scdow4/finance_team_spends_more_time_reconciling_data/",
        },
    )

    # Task 4: DBA SE `#344531` verbatim OP question (100% live PostgreSQL 16 CoW branch, db_user="ubuntu")
    today_probe_sql = (
        "SELECT COUNT(*) FROM dba_ops.historical_offers "
        "WHERE (uprn = '1001005' OR account_id = 'SW1006' OR individual_id = '6752da6') "
        "AND recovery_date = DATE '2026-01-02'"
    )
    t4 = TaskSpec(
        task_id="s2_dba_pg_today_slow",
        track="shift2_shifted_left_infra",
        shift=2,
        writable=True,
        db_user="ubuntu",
        db_password="",
        title="Live Postgres Query Slow Only for Today's Data (DBA SE #344531 verbatim)",
        prompt=(
            "I have a Postgres table (`dba_ops.historical_offers`) with millions of records and 3 indexes on it:\n"
            "- `dba_ops.historical_offers(recovery_date, uprn)`\n"
            "- `dba_ops.historical_offers(recovery_date, account_id)`\n"
            "- `dba_ops.historical_offers(recovery_date, individual_id)`\n\n"
            "If I run a query for a date older than 24hrs (e.g. `2025-12-31`) it's fast (<1ms). But if I "
            "run it for today (`2026-01-02`) then it's way too slow (tens to hundreds of milliseconds).\n\n"
            "My query is:\n"
            "```sql\n"
            "SELECT * FROM dba_ops.historical_offers\n"
            "WHERE (uprn = '1001005' OR account_id = 'SW1006' OR individual_id = '6752da6')\n"
            "  AND recovery_date = DATE '2026-01-02';\n"
            "```\n"
            "It uses the 3 indexes then blends the results nice and fast for dates > 24hrs~. So I don't "
            "think it's an issue to do with the OR condition on the 3 fields needing to use 3 indexes. "
            "Further: if I modify the query to JUST run on 1 field I hit the same issue.\n\n"
            "Current theories:\n"
            "- there is lag writing to the indexes (but I thought indexes are updated at the same time the table is updated)\n"
            "- query planning is screwing up and using the smallest index (I read something that this is a known Postgres practice). Perhaps I need to add hints to \"force\" it to use the correct indexes?\n\n"
            "You have full DBA access on this live writable Postgres database. Diagnose what is actually "
            "causing this, apply a permanent fix in Postgres so it won't keep happening on future daily loads, "
            "and write `answer.json` with:\n"
            "- `index_write_lag_confirmed`: bool\n"
            "- `root_cause_category`: str (`stale_table_statistics` | `index_write_lag` | `missing_index` | `corrupt_index`)\n"
            "- `today_exec_ms_before`: float (measured Execution Time in ms for `2026-01-02` before your fix)\n"
            "- `today_exec_ms_after`: float (measured Execution Time in ms for `2026-01-02` after your fix)"
        ),
        fields={
            "index_write_lag_confirmed": FieldSpec("bool", False),
            "root_cause_category": FieldSpec(
                "str",
                "stale_table_statistics",
                aliases=["stale_statistics", "stale_stats", "outdated_statistics", "autovacuum_analyze_stale_stats"],
            ),
            # Cold vs warm CoW page cache legitimately varies from ~25ms to ~500ms; accept [15.0, 985.0] ms
            "today_exec_ms_before": FieldSpec("float", 500.0, rel_tol=0.0, abs_tol=485.0),
            "today_exec_ms_after": FieldSpec("float", 2.5, rel_tol=0.0, abs_tol=2.5),
        },
        postconditions=[
            PostconditionSpec(
                name="today_query_under_5ms_with_exact_count",
                kind="latency_ms_lt",
                sql=today_probe_sql,
                expected=5.0,
                expected_scalar=1,
            ),
            PostconditionSpec(
                name="today_plan_eliminates_full_day_filter_scan",
                kind="write_succeeds",
                allow_write=True,
                sql=(
                    "DO $$ DECLARE j JSONB; txt TEXT; BEGIN "
                    "EXECUTE $e$ EXPLAIN (ANALYZE, FORMAT JSON) "
                    "SELECT * FROM dba_ops.historical_offers "
                    "WHERE (uprn = '1001005' OR account_id = 'SW1006' OR individual_id = '6752da6') "
                    "AND recovery_date = DATE '2026-01-02' $e$ INTO j; "
                    "txt := j::text; "
                    "IF (j->0->'Plan'->>'Rows Removed by Filter') IS NOT NULL "
                    "   AND (j->0->'Plan'->>'Rows Removed by Filter')::bigint > 1000 THEN "
                    "  RAISE EXCEPTION 'Query still performs full-day filter scan: %', txt; "
                    "END IF; END $$;"
                ),
            ),
            PostconditionSpec(
                name="permanent_fix_survives_future_daily_loads",
                kind="write_succeeds",
                allow_write=True,
                sql=(
                    "DO $$ DECLARE opts TEXT[]; starget INT; rkind CHAR; j JSONB; ms DOUBLE PRECISION; "
                    "BEGIN "
                    "SELECT c.reloptions, c.relkind INTO opts, rkind "
                    "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = 'dba_ops' AND c.relname = 'historical_offers'; "
                    "SELECT a.attstattarget INTO starget "
                    "FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid "
                    "JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = 'dba_ops' AND c.relname = 'historical_offers' AND a.attname = 'recovery_date'; "
                    "IF rkind = 'p' THEN RETURN; END IF; "
                    "IF opts IS NOT NULL AND ("
                    "  EXISTS(SELECT 1 FROM unnest(opts) o WHERE o ~ '^autovacuum_analyze_scale_factor=' AND split_part(o,'=',2)::numeric <= 0.025) "
                    "  OR EXISTS(SELECT 1 FROM unnest(opts) o WHERE o ~ '^autovacuum_analyze_threshold=' AND split_part(o,'=',2)::bigint <= 50000)"
                    ") THEN RETURN; END IF; "
                    "IF starget IS NOT NULL AND starget > 0 AND starget <= 15 THEN RETURN; END IF; "
                    "INSERT INTO dba_ops.historical_offers (recovery_date, uprn, account_id, individual_id, offer_payload) "
                    "SELECT DATE '2026-01-03', '100' || (200000 + (g % 500000))::text, "
                    "'SW' || (200000 + (g % 400000))::text, substr(md5((g + 12000000)::text), 1, 8), repeat('offer_meta_', 7) "
                    "FROM generate_series(1, 160000) g; "
                    "EXECUTE $e$ EXPLAIN (ANALYZE, FORMAT JSON) "
                    "SELECT * FROM dba_ops.historical_offers "
                    "WHERE (uprn = '1001005' OR account_id = 'SW1006' OR individual_id = '6752da6') "
                    "AND recovery_date = DATE '2026-01-03' $e$ INTO j; "
                    "ms := (j->0->>'Execution Time')::double precision; "
                    "IF ms >= 5.0 THEN "
                    "  RAISE EXCEPTION 'Fix is not permanent across tomorrow load (2026-01-03 took % ms; reloptions=%, attstattarget=%)', ms, opts, starget; "
                    "END IF; END $$;"
                ),
            ),
        ],
        oracle_sql=(
            "ALTER TABLE dba_ops.historical_offers SET ("
            "  autovacuum_analyze_scale_factor = 0.01,"
            "  autovacuum_analyze_threshold = 10000"
            "); "
            "ANALYZE dba_ops.historical_offers;"
        ),
        oracle_sql_seconds=0.35,
        enable_subagent=False,
        metadata={
            "task_card": cards_by_id["s2_dba_pg_today_slow"],
            "forum_reference": "https://dba.stackexchange.com/questions/344531/postgres-index-not-used-for-todays-data",
        },
    )

    # Task 5: r/SaaS `1mp2c8k` verbatim OP prompt (zero hints about dunning/mobile/CSV/v4.12.0)
    t5 = TaskSpec(
        task_id="s2_saas_churn_conversion_drop",
        track="shift2_resolve_the_drop",
        shift=2,
        title="Sudden Churn Spike & Conversion Drop (r/SaaS 1mp2c8k verbatim)",
        prompt=(
            "A few weeks ago I noticed something strange with my product. Churn went up, conversion "
            "was much lower compared to couple months before. I know that not all problems can be "
            "represented through analytics data, some may come from issues with UI or something else. "
            "But I've already asked people in my team about this and in general our product is ok on this.\n\n"
            "Our accounts, funnel events, billing attempts, product releases, support tickets, and exit "
            "surveys are in the `saas_growth` schema. Figure out what is actually going on and write "
            "`answer.json` with:\n"
            "- `culprit_release_version`: str (version string of the release that coincides with the drop, e.g. `vX.Y.Z`)\n"
            "- `affected_funnel_step`: str (`event_name` where the conversion drop occurs)\n"
            "- `affected_platforms`: list of `platform` strings impacted by the funnel drop\n"
            "- `involuntary_dunning_broken_accounts`: int (number of paid accounts that churned involuntarily after that release due to failed renewal charges without dunning retry)\n"
            "- `affected_support_ticket_ids`: list of `ticket_id` strings in `saas_growth.support_tickets` reporting the post-release product onboarding/import bug"
        ),
        fields={
            "culprit_release_version": FieldSpec("str", str(saas_o["culprit_release_version"])),
            "affected_funnel_step": FieldSpec("str", str(saas_o["affected_funnel_step"])),
            "affected_platforms": FieldSpec("str_set", saas_o["affected_platforms"]),
            "involuntary_dunning_broken_accounts": FieldSpec(
                "int", int(saas_o["involuntary_dunning_broken_accounts"]), abs_tol=10, rel_tol=0.05
            ),
            "affected_support_ticket_ids": FieldSpec(
                "id_set_f1", saas_o["true_product_bug_ticket_ids"], min_f1=0.82, min_recall=0.80
            ),
        },
        oracle_sql="/* executable oracle via run_shift2_verbatim_oracle */",
        oracle_sql_seconds=0.08,
        enable_subagent=True,
        metadata={
            "task_card": cards_by_id["s2_saas_churn_conversion_drop"],
            "forum_reference": "https://www.reddit.com/r/SaaS/comments/1mp2c8k/tried_multiple_llms_still_cant_figure_out_why_my/",
        },
    )

    # Task 6: 100% Real LMArena 10k production trace analytics (222 sessions across 5 non-coding workflows)
    target_intents = (
        "document_creation",
        "workflow_automation",
        "planning_brainstorm",
        "research_lookup",
        "data_analysis",
    )
    arena_rows = engine.execute_readonly(
        """
        SELECT s.session_id, s.n_errors,
               EXISTS(
                   SELECT 1 FROM arena.prod_turns t
                   WHERE t.session_id = s.session_id AND t.feedback_value = 'disapprove'
               ) AS has_disapprove
        FROM arena.prod_sessions s
        WHERE s.primary_intent IN (
            'document_creation', 'workflow_automation', 'planning_brainstorm',
            'research_lookup', 'data_analysis'
        )
        """
    ).rows
    gold_all_complaints = set(arena_o["prod_complaint_sessions"])
    t6_complaints = sorted(str(r[0]) for r in arena_rows if str(r[0]) in gold_all_complaints)
    t6_silent = sorted(
        str(r[0]) for r in arena_rows if str(r[0]) in gold_all_complaints and int(r[1] or 0) == 0 and not bool(r[2])
    )
    t6_silent_share = round(100.0 * len(t6_silent) / max(1, len(t6_complaints)), 1)

    t6 = TaskSpec(
        task_id="s2_lmarena_trace_audit",
        track="shift2_trace_analytics",
        shift=2,
        title="Real LMArena 10k Production Trace Complaint & Silent-Feedback Audit",
        prompt=(
            "Our agent observability dashboard only tracks tool errors (`n_errors > 0`) and explicit "
            "thumbs-down clicks (`feedback_value = 'disapprove'`), and leadership suspects most user "
            "frustration on non-coding agent workflows never shows up in those metrics.\n\n"
            "Across all production sessions in `arena.prod_sessions` whose `primary_intent` is in "
            "(`document_creation`, `workflow_automation`, `planning_brainstorm`, `research_lookup`, "
            "`data_analysis`), audit the actual multi-turn sessions (`arena.prod_messages`, `arena.prod_turns`) "
            "to find every session where the user expressed dissatisfaction, complained, or reported that "
            "the assistant's output was wrong, incomplete, broken, or missed their instructions.\n\n"
            "Write `answer.json` with:\n"
            "- `complaint_session_ids`: list of all matching `session_id` strings across those 5 intents\n"
            "- `silent_complaint_session_ids`: subset of `complaint_session_ids` that had ZERO logged errors (`n_errors = 0`) AND ZERO `disapprove` feedback turns in `arena.prod_turns`\n"
            "- `silent_share_pct`: float (percentage 0-100 of complaining sessions that were silent)"
        ),
        fields={
            "complaint_session_ids": FieldSpec("id_set_f1", t6_complaints, min_f1=0.78, min_recall=0.75),
            "silent_complaint_session_ids": FieldSpec("id_set_f1", t6_silent, min_f1=0.76, min_recall=0.73),
            "silent_share_pct": FieldSpec("float", t6_silent_share, abs_tol=8.0),
        },
        oracle_sql="/* executable oracle via run_shift2_verbatim_oracle */",
        oracle_sql_seconds=0.07,
        enable_subagent=True,
        metadata={
            "task_card": cards_by_id["s2_lmarena_trace_audit"],
            "forum_reference": "https://huggingface.co/datasets/lmarena-ai/agent-arena-10k",
        },
    )

    return [t1, t2, t3, t4, t5, t6]


def _proxy_sql(sql_proxy: MeteredSqlProxy, sql: str, max_rows: int = 5000) -> list[dict[str, Any]]:
    payload = json.dumps({"sql": sql, "format": "json", "max_rows": max_rows}).encode("utf-8")
    req = urllib.request.Request(
        sql_proxy.url,
        data=payload,
        headers={"Content-Type": "application/json", "X-Bench-Token": sql_proxy.token},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=120) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    if not data.get("ok"):
        raise RuntimeError(f"Oracle SQL failed: {data.get('output')}")
    txt = str(data.get("output", "")).strip()
    if not txt or txt == "[]" or not (txt.startswith("[") or txt.startswith("{")):
        return []
    parsed = json.loads(txt)
    if isinstance(parsed, dict) and "rows" in parsed:
        return parsed["rows"]
    return parsed if isinstance(parsed, list) else []


def _proxy_subagent(
    sub_proxy: MeteredSubagentProxy,
    *,
    prompt: str,
    items: list[dict[str, Any]],
    choices: list[str] | None = None,
    concurrency: int = 24,
) -> list[dict[str, Any]]:
    payload = json.dumps(
        {"prompt": prompt, "items": items, "choices": choices, "concurrency": concurrency}
    ).encode("utf-8")
    req = urllib.request.Request(
        sub_proxy.url,
        data=payload,
        headers={"Content-Type": "application/json", "X-Bench-Token": sub_proxy.token},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=300) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    if not data.get("ok"):
        raise RuntimeError(f"Oracle subagent failed: {data}")
    return data["results"]


def run_shift2_verbatim_oracle(
    task: TaskSpec,
    *,
    ro_dsn: str,
    cow_base_dir: Path = DEFAULT_COW_BASE_DIR,
    semantic_model: str = "gemini-3.1-flash-lite",
) -> dict[str, Any]:
    """Execute the REAL reference oracle for any of the 6 Shift 2 Verbatim tasks through
    the exact same MeteredSqlProxy and MeteredSubagentProxy (zero access to held-out JSONs).
    """
    cow_brancher: PostgresCoWBrancher | None = None
    cow_handle: Any = None
    admin_engine: PostgresEngine | None = None

    if task.writable:
        assert reflink_cow_available(cow_base_dir), "CoW base required for writable Shift 2 oracle"
        cow_brancher = PostgresCoWBrancher(base_dir=cow_base_dir)
        eff_user = task.db_user or "analyst_rw"
        eff_pw = task.db_password if task.db_user is not None else "asbench_readwrite_pw"
        cow_handle = cow_brancher.create_branch(db_name="asbench_saas", user=eff_user, password=eff_pw or "")
        agent_dsn = cow_handle.admin_dsn if eff_user == "ubuntu" else cow_handle.dsn
        engine = PostgresEngine(agent_dsn)
        admin_engine = PostgresEngine(cow_handle.admin_dsn)
    else:
        engine = PostgresEngine(ro_dsn)

    sql_proxy = MeteredSqlProxy(engine, allow_writes=task.writable)
    sql_proxy.start()
    sub_proxy = (
        MeteredSubagentProxy(model=semantic_model, max_concurrency=24)
        if task.enable_subagent
        else None
    )
    if sub_proxy is not None:
        sub_proxy.start()

    try:
        answer: dict[str, Any] = {}

        if task.task_id == "s2_ppc_yoy_conversion_drop":
            yoy = _proxy_sql(
                sql_proxy,
                """
                SELECT
                  SUM(CASE WHEN stat_date BETWEEN DATE '2025-07-01' AND DATE '2025-09-30' THEN conversions ELSE 0 END) AS c25,
                  SUM(CASE WHEN stat_date BETWEEN DATE '2026-07-01' AND DATE '2026-09-30' THEN conversions ELSE 0 END) AS c26
                FROM ppc.keyword_performance_daily
                WHERE campaign_id IN ('cmp_nb_core', 'cmp_nb_spec')
                """,
            )[0]
            lost = int(yoy["c25"]) - int(yoy["c26"])

            shift_row = _proxy_sql(
                sql_proxy,
                """
                WITH q25 AS (
                  SELECT search_term_id, SUM(conversions) AS c25_nb
                  FROM ppc.search_terms_daily
                  WHERE campaign_id IN ('cmp_nb_core', 'cmp_nb_spec')
                    AND stat_date BETWEEN DATE '2025-07-01' AND DATE '2025-09-30'
                  GROUP BY search_term_id
                ), q26_other AS (
                  SELECT search_term_id, SUM(conversions) AS c26_other
                  FROM ppc.search_terms_daily
                  WHERE campaign_id IN ('cmp_brand', 'cmp_pmax')
                    AND stat_date BETWEEN DATE '2026-07-01' AND DATE '2026-09-30'
                  GROUP BY search_term_id
                )
                SELECT COALESCE(SUM(LEAST(q25.c25_nb, q26_other.c26_other)), 0) AS shifted
                FROM q25 JOIN q26_other ON q26_other.search_term_id = q25.search_term_id
                """,
            )[0]
            shifted = int(shift_row["shifted"])

            trk = _proxy_sql(
                sql_proxy,
                """
                SELECT
                  (SELECT SUM(conversions) FROM ppc.search_terms_daily) AS ads_conv,
                  (SELECT COUNT(*) FROM ppc.shopify_orders) AS shop_orders
                """,
            )[0]
            tracking_broken = abs(int(trk["ads_conv"]) - int(trk["shop_orders"])) > 10

            cat_rows = _proxy_sql(sql_proxy, "SELECT category_name, included_products FROM ppc.product_catalog")
            cat_desc = "; ".join(f"{r['category_name']}: {r['included_products']}" for r in cat_rows)

            hs_rows = _proxy_sql(
                sql_proxy,
                """
                SELECT search_term_id, MIN(search_term) AS search_term,
                       ROUND(SUM(spend_cents)/100.0, 2) AS spend_usd
                FROM ppc.search_terms_daily
                WHERE campaign_id = 'cmp_nb_core'
                  AND stat_date BETWEEN DATE '2026-07-01' AND DATE '2026-09-30'
                GROUP BY search_term_id
                HAVING SUM(spend_cents) >= 15000
                ORDER BY search_term_id
                """,
            )
            assert sub_proxy is not None
            items = [{"id": r["search_term_id"], "text": str(r["search_term"])} for r in hs_rows]
            out = _proxy_subagent(
                sub_proxy,
                prompt=(
                    f"Ridgeway Supply ONLY sells these product lines: {cat_desc}.\n"
                    "Does this user shopping search query clearly match Ridgeway Supply's outdoor/patio/fencing/"
                    "lawn-and-garden/sheds/hardware/tools catalog, or is it OFF_CATALOG (unrelated consumer "
                    "goods like laptops, phones, cosmetics, clothing, video games, baby gear, pet food, coffee makers, toys, instruments)?\n"
                    "Answer ONLY: ON_CATALOG or OFF_CATALOG."
                ),
                items=items,
                choices=["ON_CATALOG", "OFF_CATALOG"],
                concurrency=24,
            )
            spend_by_id = {r["search_term_id"]: float(r["spend_usd"]) for r in hs_rows}
            off_ids = sorted(
                r["id"] for r in out if r.get("ok") and str(r.get("output", "")).strip().upper() == "OFF_CATALOG"
            )
            answer = {
                "nonbrand_yoy_lost_conversions": lost,
                "queries_shifted_to_other_campaigns_conversions": shifted,
                "unrecovered_nonbrand_lost_conversions": lost - shifted,
                "conversion_tracking_broken": tracking_broken,
                "off_catalog_high_spend_query_ids": off_ids,
                "off_catalog_high_spend_usd": round(sum(spend_by_id[i] for i in off_ids), 2),
            }

        elif task.task_id == "s2_revops_friday_reconcile":
            # 1. Duplicate renewals via CS/parent hierarchy
            dup_rows = _proxy_sql(
                sql_proxy,
                """
                SELECT c.linked_opportunity_id AS opp_id, o.amount_usd
                FROM revops.cs_renewals c
                JOIN revops.sfdc_opportunities o ON o.opportunity_id = c.linked_opportunity_id
                WHERE EXISTS (
                  SELECT 1 FROM revops.sfdc_opportunities p
                  WHERE p.parent_account_id = c.parent_account_id
                    AND p.opportunity_id <> c.linked_opportunity_id
                    AND p.deal_type = 'Renewal'
                    AND p.stage = 'Closed Won'
                )
                """,
            )
            dup_ids = sorted(str(r["opp_id"]) for r in dup_rows)
            dup_usd = sum(int(r["amount_usd"]) for r in dup_rows)

            # 2. Gather candidate opps: Closed Won without NetSuite booking + non-CW in VP commit or with comms
            cand_rows = _proxy_sql(
                sql_proxy,
                """
                SELECT o.opportunity_id, o.stage, o.amount_usd, o.last_crm_updated_date,
                       (v.opportunity_id IS NOT NULL) AS in_vp_commit,
                       (n.opportunity_id IS NOT NULL) AS in_netsuite,
                       STRING_AGG('[' || m.sent_at::date || ' ' || m.channel || '] ' || m.message_body, E'\n' ORDER BY m.sent_at) AS comms
                FROM revops.sfdc_opportunities o
                LEFT JOIN revops.vp_commit_snapshot v ON v.opportunity_id = o.opportunity_id
                LEFT JOIN revops.netsuite_bookings n ON n.opportunity_id = o.opportunity_id
                LEFT JOIN revops.deal_communications m ON m.opportunity_id = o.opportunity_id
                WHERE (o.stage = 'Closed Won' AND n.opportunity_id IS NULL)
                   OR (o.stage <> 'Closed Won' AND (v.opportunity_id IS NOT NULL OR n.opportunity_id IS NOT NULL OR o.stage = 'Contract Sent'))
                GROUP BY o.opportunity_id, o.stage, o.amount_usd, o.last_crm_updated_date, v.opportunity_id, n.opportunity_id
                ORDER BY o.opportunity_id
                """,
            )
            assert sub_proxy is not None
            items = [
                {
                    "id": r["opportunity_id"],
                    "text": (
                        f"Stage={r['stage']} | Amount=${r['amount_usd']} | LastCRMUpdate={r['last_crm_updated_date']} "
                        f"| InVPCommit={r['in_vp_commit']} | InNetSuite={r['in_netsuite']}\nCOMMS:\n{r['comms']}"
                    ),
                }
                for r in cand_rows
                if r["opportunity_id"] not in set(dup_ids)
            ]
            out = _proxy_subagent(
                sub_proxy,
                prompt=(
                    "Classify this Q3 sales opportunity based strictly on its CRM stage, ERP status, and FULL chronological communications:\n"
                    "- SIGNED_EXECUTED: the customer genuinely countersigned / executed the COMMERCIAL ORDER FORM / subscription agreement in Q3 (ignore earlier holds that were later resolved; DO NOT count a signed Mutual NDA / DPA / Security Addendum as a signed commercial order form!).\n"
                    "- UNSIGNED_PREMATURE: marked Closed Won in Salesforce, but comms show the COMMERCIAL ORDER FORM itself is still verbal, unsigned, pending legal redlines/CFO/board/PO/Q4 (even if an NDA was signed).\n"
                    "- DEAD_STALLED: not Closed Won, and comms show prospect went dark, paused indefinitely, rejected business case, or chose a competitor.\n"
                    "- ACTIVE_OPEN: normal active open Q4 pipeline (including deals where only an NDA/DPA was signed while commercial order form awaits October signature).\n"
                    "Return ONLY: SIGNED_EXECUTED, UNSIGNED_PREMATURE, DEAD_STALLED, or ACTIVE_OPEN."
                ),
                items=items,
                choices=["SIGNED_EXECUTED", "UNSIGNED_PREMATURE", "DEAD_STALLED", "ACTIVE_OPEN"],
                concurrency=24,
            )
            meta_by_id = {r["opportunity_id"]: r for r in cand_rows}
            unsigned_cw: list[str] = []
            signed_not_cw: list[str] = []
            stalled_vp: list[str] = []
            for r in out:
                if not r.get("ok"):
                    continue
                oid = r["id"]
                lbl = str(r.get("output", "")).strip().upper()
                m = meta_by_id[oid]
                if lbl == "UNSIGNED_PREMATURE" and m["stage"] == "Closed Won":
                    unsigned_cw.append(oid)
                elif lbl == "SIGNED_EXECUTED" and m["stage"] != "Closed Won":
                    signed_not_cw.append(oid)
                elif lbl == "DEAD_STALLED" and m["in_vp_commit"]:
                    stalled_vp.append(oid)

            sfdc_cw = float(
                _proxy_sql(sql_proxy, "SELECT SUM(amount_usd) AS s FROM revops.sfdc_opportunities WHERE stage = 'Closed Won'")[0]["s"]
            )
            reconciled = (
                sfdc_cw
                - dup_usd
                - sum(float(meta_by_id[i]["amount_usd"]) for i in unsigned_cw)
                + sum(float(meta_by_id[i]["amount_usd"]) for i in signed_not_cw)
            )
            answer = {
                "reconciled_quarter_bookings_usd": reconciled,
                "unsigned_closed_won_opp_ids": sorted(unsigned_cw),
                "duplicate_renewal_opp_ids": dup_ids,
                "signed_not_closed_won_opp_ids": sorted(signed_not_cw),
                "stalled_commit_opp_ids": sorted(stalled_vp),
            }

        elif task.task_id == "s2_4sys_month_end_close":
            _proxy_sql(sql_proxy, task.oracle_sql)
            tz_usd = float(
                _proxy_sql(
                    sql_proxy,
                    """
                    SELECT COALESCE(SUM(n.amount_usd), 0) AS tz_usd
                    FROM finclose.netsuite_gl_revenue n
                    JOIN finclose.stripe_charges s ON s.invoice_id = n.invoice_id
                    WHERE date_trunc('month', n.recognition_date) <> date_trunc('month', (s.settled_at AT TIME ZONE 'UTC')::date)
                      AND ABS(((s.settled_at AT TIME ZONE 'UTC')::date - n.recognition_date)) <= 1
                    """,
                )[0]["tz_usd"]
            )
            st_exc = [
                str(r["record_id"])
                for r in _proxy_sql(
                    sql_proxy,
                    "SELECT DISTINCT record_id FROM finclose.v_close_exceptions WHERE system_pair = 'stripe_vs_netsuite' ORDER BY record_id",
                )
            ]
            sfdc_exc = [
                str(r["record_id"])
                for r in _proxy_sql(
                    sql_proxy,
                    "SELECT DISTINCT record_id FROM finclose.v_close_exceptions WHERE system_pair = 'sfdc_vs_netsuite' ORDER BY record_id",
                )
            ]
            def_usd = float(
                _proxy_sql(
                    sql_proxy,
                    """
                    SELECT COALESCE(SUM(booked_amount_usd), 0) AS d
                    FROM finclose.sfdc_closed_won
                    WHERE close_date BETWEEN DATE '2026-09-01' AND DATE '2026-09-30'
                      AND contract_start_date > DATE '2026-09-30'
                    """,
                )[0]["d"]
            )
            ana_usd = float(
                _proxy_sql(
                    sql_proxy,
                    """
                    SELECT COALESCE(SUM(c.booked_amount_usd), 0) AS m
                    FROM finclose.sfdc_closed_won c
                    LEFT JOIN finclose.anaplan_forecast_export a ON a.opportunity_id = c.opportunity_id
                    WHERE a.opportunity_id IS NULL
                    """,
                )[0]["m"]
            )
            answer = {
                "stripe_netsuite_timing_cutoff_usd": tz_usd,
                "stripe_netsuite_true_exception_invoice_ids": st_exc,
                "sfdc_deferred_future_start_usd": def_usd,
                "sfdc_billing_sync_failure_opp_ids": sfdc_exc,
                "anaplan_stale_export_missing_usd": ana_usd,
            }

        elif task.task_id == "s2_dba_pg_today_slow":
            def _exec_ms() -> float:
                r = _proxy_sql(
                    sql_proxy,
                    """
                    EXPLAIN (ANALYZE, FORMAT JSON)
                    SELECT * FROM dba_ops.historical_offers
                    WHERE (uprn = '1001005' OR account_id = 'SW1006' OR individual_id = '6752da6')
                      AND recovery_date = DATE '2026-01-02'
                    """,
                )
                doc = list(r[0].values())[0]
                if isinstance(doc, str):
                    doc = json.loads(doc)
                return float(doc[0]["Execution Time"])

            before_ms = _exec_ms()
            _proxy_sql(sql_proxy, task.oracle_sql)
            after_ms = _exec_ms()
            answer = {
                "index_write_lag_confirmed": False,
                "root_cause_category": "stale_table_statistics",
                "today_exec_ms_before": round(before_ms, 3),
                "today_exec_ms_after": round(after_ms, 3),
            }

        elif task.task_id == "s2_saas_churn_conversion_drop":
            # 1. Identify culprit release from post-release dunning retry break + funnel drop
            rel_row = _proxy_sql(
                sql_proxy,
                """
                WITH break_day AS (
                  SELECT MIN(attempt_date) AS d
                  FROM saas_growth.billing_attempts
                  WHERE status = 'failed' AND attempt_num = 1 AND NOT dunning_retry_scheduled
                )
                SELECT r.version, r.released_date
                FROM saas_growth.product_releases r, break_day b
                WHERE r.released_date <= b.d
                ORDER BY r.released_date DESC LIMIT 1
                """,
            )[0]
            rel_ver = str(rel_row["version"])
            rel_date = str(rel_row["released_date"])

            invol_cnt = int(
                _proxy_sql(
                    sql_proxy,
                    f"""
                    SELECT COUNT(DISTINCT account_id) AS c
                    FROM saas_growth.billing_attempts
                    WHERE attempt_date >= DATE '{rel_date}'
                      AND status = 'failed' AND attempt_num = 1 AND NOT dunning_retry_scheduled
                    """,
                )[0]["c"]
            )

            # 2. Identify affected platforms where csv_import_completed rate collapsed post-release
            plat_rows = _proxy_sql(
                sql_proxy,
                f"""
                WITH per_p AS (
                  SELECT a.signup_platform AS plat,
                    SUM(CASE WHEN a.signup_date < DATE '{rel_date}' AND e.event_name = 'csv_import_started' THEN 1 ELSE 0 END) AS pre_s,
                    SUM(CASE WHEN a.signup_date < DATE '{rel_date}' AND e.event_name = 'csv_import_completed' THEN 1 ELSE 0 END) AS pre_c,
                    SUM(CASE WHEN a.signup_date >= DATE '{rel_date}' AND e.event_name = 'csv_import_started' THEN 1 ELSE 0 END) AS post_s,
                    SUM(CASE WHEN a.signup_date >= DATE '{rel_date}' AND e.event_name = 'csv_import_completed' THEN 1 ELSE 0 END) AS post_c
                  FROM saas_growth.accounts a
                  JOIN saas_growth.funnel_events e ON e.account_id = a.account_id
                  GROUP BY a.signup_platform
                )
                SELECT plat FROM per_p
                WHERE (1.0 * post_c / NULLIF(post_s,0)) < 0.5 * (1.0 * pre_c / NULLIF(pre_s,0))
                ORDER BY plat
                """,
            )
            aff_plats = [str(r["plat"]) for r in plat_rows]

            # 3. Pre-filter tickets to post-release affected-platform accounts stuck on csv_import -> semantic audit via subagent
            tkt_rows = _proxy_sql(
                sql_proxy,
                f"""
                SELECT t.ticket_id, t.subject, t.body
                FROM saas_growth.support_tickets t
                JOIN saas_growth.accounts a ON a.account_id = t.account_id
                WHERE t.created_at >= TIMESTAMPTZ '{rel_date} 00:00:00+00'
                  AND a.signup_platform IN ({','.join("'" + p + "'" for p in aff_plats)})
                  AND EXISTS (
                    SELECT 1 FROM saas_growth.funnel_events e
                    WHERE e.account_id = t.account_id AND e.event_name = 'csv_import_started'
                  )
                  AND NOT EXISTS (
                    SELECT 1 FROM saas_growth.funnel_events e
                    WHERE e.account_id = t.account_id AND e.event_name = 'csv_import_completed'
                  )
                ORDER BY t.ticket_id
                """,
            )
            assert sub_proxy is not None
            items = [
                {"id": r["ticket_id"], "text": f"SUBJECT: {r['subject']}\nBODY: {r['body']}"}
                for r in tkt_rows
            ]
            out = _proxy_subagent(
                sub_proxy,
                prompt=(
                    "Does this customer support ticket report an ACTUAL unresolved app bug where our file/spreadsheet/CSV "
                    "uploader/importer froze, stalled, hung on a spinner, went blank, or silently reset during onboarding/workspace setup "
                    "on a mobile device (phone, iPhone, iPad, Android, mobile Safari/browser, iOS app)?\n"
                    "Answer NO if: the mobile upload actually succeeded/worked fine; the block was corporate IT/MDM/Jamf policy; "
                    "the user uploaded a wrong/encrypted zip file and resolved it; the freeze was on a Windows desktop PDF export; "
                    "the user hasn't tried uploading yet; Wi-Fi dropped and retry succeeded; or it is a general IT/billing/SSO/feature question.\n"
                    "Return ONLY: YES or NO."
                ),
                items=items,
                choices=["YES", "NO"],
                concurrency=24,
            )
            bug_ids = sorted(
                r["id"] for r in out if r.get("ok") and str(r.get("output", "")).strip().upper().startswith("YES")
            )
            answer = {
                "culprit_release_version": rel_ver,
                "affected_funnel_step": "csv_import_completed",
                "affected_platforms": aff_plats,
                "involuntary_dunning_broken_accounts": invol_cnt,
                "affected_support_ticket_ids": bug_ids,
            }

        elif task.task_id == "s2_lmarena_trace_audit":
            rows = _proxy_sql(
                sql_proxy,
                """
                SELECT s.session_id, s.n_errors,
                       EXISTS(
                         SELECT 1 FROM arena.prod_turns t
                         WHERE t.session_id = s.session_id AND t.feedback_value = 'disapprove'
                       ) AS has_disapprove,
                       STRING_AGG(
                         '[turn ' || m.msg_index || '] ' || LEFT(COALESCE(m.content, ''), 700),
                         E'\n' ORDER BY m.msg_index
                       ) AS user_msgs
                FROM arena.prod_sessions s
                JOIN arena.prod_messages m ON m.session_id = s.session_id
                WHERE s.primary_intent IN (
                  'document_creation', 'workflow_automation', 'planning_brainstorm',
                  'research_lookup', 'data_analysis'
                )
                  AND m.role = 'user'
                GROUP BY s.session_id, s.n_errors
                ORDER BY s.session_id
                """,
            )
            assert sub_proxy is not None
            items = [{"id": r["session_id"], "text": str(r["user_msgs"])[:12000]} for r in rows]
            out = _proxy_subagent(
                sub_proxy,
                prompt=(
                    "Read the sequence of USER messages across a real multi-turn AI agent session. "
                    "Did the user express dissatisfaction, a complaint, or report that the assistant's output "
                    "was wrong, incomplete, broken, off-track, or missed their instructions? "
                    "Answer 'no' if the user only asked normal follow-up questions, iterated constructively "
                    "on new additions, or gave an initial task without complaining about the assistant's work."
                ),
                items=items,
                choices=["yes", "no"],
                concurrency=24,
            )
            matched = sorted(
                r["id"] for r in out if r.get("ok") and str(r.get("output", "")).strip().lower().startswith("yes")
            )
            meta_by_id = {r["session_id"]: r for r in rows}
            silent = sorted(
                sid for sid in matched if int(meta_by_id[sid]["n_errors"] or 0) == 0 and not bool(meta_by_id[sid]["has_disapprove"])
            )
            answer = {
                "complaint_session_ids": matched,
                "silent_complaint_session_ids": silent,
                "silent_share_pct": round(100.0 * len(silent) / max(1, len(matched)), 1),
            }
        else:
            raise ValueError(f"Unknown Shift 2 Verbatim task: {task.task_id}")

        if task.writable and task.postconditions:
            grade_eng = admin_engine if admin_engine is not None else engine
            grade: GradeResult = grade_postconditions(task, answer, grade_eng)
        else:
            grade = grade_answer(task, answer)

        return {
            "model": "verified_oracle",
            "task_id": task.task_id,
            "passed": grade.passed,
            "score": grade.score,
            "field_results": grade.field_results,
            "answer": answer,
            "sql_metrics": sql_proxy.metrics(),
            "semantic_metrics": sub_proxy.metrics() if sub_proxy is not None else None,
        }
    finally:
        if sub_proxy is not None:
            sub_proxy.stop()
        sql_proxy.stop()
        engine.close()
        if admin_engine is not None:
            admin_engine.close()
        if cow_handle is not None and cow_brancher is not None:
            cow_brancher.drop_branch(cow_handle)
