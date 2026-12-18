"""Programmatic Shift-1 task compiler (Track 1A: Context-as-Index, Track 1B: Context-as-Consensus).

Every task's ground truth and oracle SQL wall-clock seconds are computed directly
from the live warehouse for any WorldConfig(seed).
"""

from __future__ import annotations

import datetime as dt
import statistics
from typing import Any

from analytics_bench.engines.base import QueryEngine
from analytics_bench.world.config import OBJECTION_THEMES, WorldConfig

from .spec import FieldSpec, TaskSpec


def _run_oracle(engine: QueryEngine, sql: str, repeats: int = 3) -> tuple[list[tuple[Any, ...]], float]:
    times: list[float] = []
    rows: list[tuple[Any, ...]] = []
    for _ in range(repeats):
        res = engine.execute_readonly(sql, timeout_s=30.0)
        if res.error is not None:
            raise RuntimeError(f"Oracle SQL failed: {res.error}\nSQL:\n{sql}")
        rows = res.rows
        times.append(res.duration_s)
    return rows, round(statistics.median(times), 6)


def compile_shift1_tasks(cfg: WorldConfig, engine: QueryEngine) -> list[TaskSpec]:
    """Compile all 12 Shift-1 tasks (6 Track 1A + 6 Track 1B) against the live DB."""
    tasks: list[TaskSpec] = []

    # =========================================================================
    # TRACK 1A: Shift 1 — Context-as-Index (discoverable from raw DB, fast with context)
    # =========================================================================

    # 1A-1: Pre-aggregated deduplicated rollup vs 5.4M-row event table w/ duplicate ETL incident
    sql_1a1 = """
        SELECT SUM(dedup_event_count)::bigint AS total_events
        FROM prod.agg_daily_product_usage
        WHERE event_type = 'api_call'
          AND event_date BETWEEN DATE '2026-08-01' AND DATE '2026-08-31'
    """
    rows, o_s = _run_oracle(engine, sql_1a1)
    tasks.append(
        TaskSpec(
            task_id="1a_aug_api_calls",
            track="shift1a_index",
            shift=1,
            title="August 2026 api_call product events (rollup + dedup)",
            prompt=(
                "How many `api_call` product events did customers run in August 2026?\n"
                'Write JSON to `answer.json`: `{"total_events": <int>}`.'
            ),
            oracle_sql=sql_1a1.strip(),
            oracle_sql_seconds=o_s,
            fields={"total_events": FieldSpec(kind="int", expected=int(rows[0][0]), rel_tol=0.0, abs_tol=0.0)},
            metadata={"tests": ["rollup_discovery", "duplicate_event_dedup"]},
        )
    )

    # 1A-2: Paid invoice revenue in USD (rollup vs 600K multi-currency/multi-status invoices)
    sql_1a2 = """
        SELECT ROUND(SUM(paid_revenue_usd_cents) / 100.0, 2) AS paid_revenue_usd
        FROM prod.agg_monthly_revenue
        WHERE billing_month BETWEEN DATE '2026-07-01' AND DATE '2026-09-01'
          AND is_internal = FALSE
    """
    rows, o_s = _run_oracle(engine, sql_1a2)
    tasks.append(
        TaskSpec(
            task_id="1a_q3_paid_revenue_usd",
            track="shift1a_index",
            shift=1,
            title="Q3 2026 non-internal paid invoice revenue in USD (rollup + currency/status)",
            prompt=(
                "What was our non-internal paid revenue in USD for Q3 2026?\n"
                'Write JSON to `answer.json`: `{"paid_revenue_usd": <number>}`.'
            ),
            oracle_sql=sql_1a2.strip(),
            oracle_sql_seconds=o_s,
            fields={"paid_revenue_usd": FieldSpec(kind="float", expected=float(rows[0][0]), rel_tol=0.002, abs_tol=1.0)},
            metadata={"tests": ["rollup_discovery", "currency_and_status_filter"]},
        )
    )

    # 1A-3: Fan-out join trap (subscriptions x addons)
    sql_1a3 = """
        WITH active_addons AS (
            SELECT subscription_id, SUM(addon_mrr_usd) AS addon_mrr
            FROM prod.fct_subscription_addons
            WHERE is_active = TRUE
            GROUP BY subscription_id
        )
        SELECT
            ROUND(SUM(s.mrr_usd), 2) AS base_mrr_usd,
            ROUND(SUM(a.addon_mrr), 2) AS addon_mrr_usd
        FROM prod.fct_subscriptions s
        JOIN active_addons a ON a.subscription_id = s.subscription_id
        WHERE s.status = 'active'
    """
    rows, o_s = _run_oracle(engine, sql_1a3)
    tasks.append(
        TaskSpec(
            task_id="1a_addon_fanout_mrr",
            track="shift1a_index",
            shift=1,
            title="Active subscription base vs add-on MRR (fan-out join trap)",
            prompt=(
                "For active subscriptions that have at least one active add-on, what is their total "
                "base MRR and total active add-on MRR in USD?\n"
                'Write JSON to `answer.json`: `{"base_mrr_usd": <number>, "addon_mrr_usd": <number>}`.'
            ),
            oracle_sql=sql_1a3.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "base_mrr_usd": FieldSpec(kind="float", expected=float(rows[0][0]), rel_tol=0.002, abs_tol=1.0),
                "addon_mrr_usd": FieldSpec(kind="float", expected=float(rows[0][1]), rel_tol=0.002, abs_tol=1.0),
            },
            metadata={"tests": ["fanout_join_avoidance"]},
        )
    )

    # 1A-4: Partition pruning on 5.4M-row fct_product_events
    sql_1a4 = """
        SELECT account_id, COUNT(DISTINCT event_id)::bigint AS distinct_events
        FROM prod.fct_product_events
        WHERE event_month = DATE '2026-09-01'
        GROUP BY account_id
        ORDER BY distinct_events DESC, account_id ASC
        LIMIT 1
    """
    rows, o_s = _run_oracle(engine, sql_1a4)
    tasks.append(
        TaskSpec(
            task_id="1a_sep_top_account_events",
            track="shift1a_index",
            shift=1,
            title="Top account by distinct product events in September 2026 (partition pruning)",
            prompt=(
                "Which account generated the most distinct product events in September 2026, and how many?\n"
                'Write JSON to `answer.json`: `{"top_account_id": <int>, "distinct_events": <int>}`.'
            ),
            oracle_sql=sql_1a4.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "top_account_id": FieldSpec(kind="int", expected=int(rows[0][0]), rel_tol=0.0, abs_tol=0.0),
                "distinct_events": FieldSpec(kind="int", expected=int(rows[0][1]), rel_tol=0.0, abs_tol=0.0),
            },
            metadata={"tests": ["partition_pruning"]},
        )
    )

    # 1A-5: Multi-table CAC ratio (prod.fct_ad_spend + prod.agg_daily_funnel)
    sql_1a5 = """
        WITH spend AS (
            SELECT region, SUM(spend_usd) AS total_spend
            FROM prod.fct_ad_spend
            WHERE channel = 'paid_search'
              AND spend_date BETWEEN DATE '2026-07-01' AND DATE '2026-09-30'
            GROUP BY region
        ),
        paid AS (
            SELECT region, SUM(paid_leads) AS total_paid
            FROM prod.agg_daily_funnel
            WHERE channel = 'paid_search'
              AND created_date BETWEEN DATE '2026-07-01' AND DATE '2026-09-30'
            GROUP BY region
        )
        SELECT s.region, ROUND(s.total_spend / NULLIF(p.total_paid, 0), 2) AS cac_usd
        FROM spend s
        JOIN paid p ON p.region = s.region
        ORDER BY cac_usd ASC
        LIMIT 1
    """
    rows, o_s = _run_oracle(engine, sql_1a5)
    tasks.append(
        TaskSpec(
            task_id="1a_paid_search_lowest_cac",
            track="shift1a_index",
            shift=1,
            title="Lowest Q3 2026 paid_search CAC by region",
            prompt=(
                "In Q3 2026, which region had the lowest `paid_search` CAC (total `paid_search` ad spend "
                "per valid paid conversion), and what was it in USD?\n"
                'Write JSON to `answer.json`: `{"region": <str>, "cac_usd": <number>}`.'
            ),
            oracle_sql=sql_1a5.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "region": FieldSpec(kind="str", expected=str(rows[0][0])),
                "cac_usd": FieldSpec(kind="float", expected=float(rows[0][1]), rel_tol=0.01, abs_tol=1.0),
            },
            metadata={"tests": ["multi_table_rollup_join", "valid_lead_filtering"]},
        )
    )

    # 1A-6: Enterprise industry with largest absolute USD revenue increase Q2 -> Q3
    sql_1a6 = """
        WITH rev AS (
            SELECT
                industry,
                SUM(CASE WHEN billing_month BETWEEN DATE '2026-04-01' AND DATE '2026-06-01'
                         THEN paid_revenue_usd_cents ELSE 0 END) / 100.0 AS q2_usd,
                SUM(CASE WHEN billing_month BETWEEN DATE '2026-07-01' AND DATE '2026-09-01'
                         THEN paid_revenue_usd_cents ELSE 0 END) / 100.0 AS q3_usd
            FROM prod.agg_monthly_revenue
            WHERE segment = 'enterprise'
              AND is_internal = FALSE
            GROUP BY industry
        )
        SELECT industry, ROUND(q3_usd - q2_usd, 2) AS revenue_increase_usd
        FROM rev
        ORDER BY revenue_increase_usd DESC
        LIMIT 1
    """
    rows, o_s = _run_oracle(engine, sql_1a6)
    tasks.append(
        TaskSpec(
            task_id="1a_enterprise_top_growth_industry",
            track="shift1a_index",
            shift=1,
            title="Top enterprise industry by Q2->Q3 USD revenue increase",
            prompt=(
                "Which industry drove the largest dollar increase in non-internal enterprise paid revenue "
                "from Q2 to Q3 2026, and by how much (USD)?\n"
                'Write JSON to `answer.json`: `{"industry": <str>, "revenue_increase_usd": <number>}`.'
            ),
            oracle_sql=sql_1a6.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "industry": FieldSpec(kind="str", expected=str(rows[0][0])),
                "revenue_increase_usd": FieldSpec(kind="float", expected=float(rows[0][1]), rel_tol=0.005, abs_tol=5.0),
            },
            metadata={"tests": ["rollup_discovery", "qoq_delta"]},
        )
    )

    # 1A-7: Hard multi-hop partition-pruned event-to-billing cohort rate
    sql_1a7 = """
        WITH aug_events AS (
            SELECT
                e.account_id,
                BOOL_OR(e.event_type = 'alert_trigger') AS had_alert
            FROM prod.fct_product_events e
            JOIN prod.dim_accounts a ON a.account_id = e.account_id
            WHERE e.event_month = DATE '2026-08-01'
              AND a.is_internal = FALSE
            GROUP BY e.account_id
        ),
        sep_paid AS (
            SELECT DISTINCT account_id
            FROM prod.fct_invoices
            WHERE billing_month = DATE '2026-09-01'
              AND status = 'paid'
        )
        SELECT
            ROUND(100.0 * AVG(CASE WHEN p.account_id IS NOT NULL THEN 1.0 ELSE 0.0 END)
                  FILTER (WHERE ae.had_alert), 2) AS alert_paid_pct,
            ROUND(100.0 * AVG(CASE WHEN p.account_id IS NOT NULL THEN 1.0 ELSE 0.0 END)
                  FILTER (WHERE NOT ae.had_alert), 2) AS no_alert_paid_pct
        FROM aug_events ae
        LEFT JOIN sep_paid p ON p.account_id = ae.account_id
    """
    rows, o_s = _run_oracle(engine, sql_1a7)
    tasks.append(
        TaskSpec(
            task_id="1a_aug_alert_invoice_retention",
            track="shift1a_index",
            shift=1,
            title="Sep 2026 paid-invoice rate for Aug 2026 alert vs non-alert active accounts",
            prompt=(
                "Among non-internal accounts with at least one product event in August 2026, "
                "what percentage had at least one paid invoice in September 2026 for (a) accounts "
                "that triggered at least one `alert_trigger` event in August 2026 vs (b) accounts "
                "that had product events in August 2026 with zero `alert_trigger` events?\n"
                'Write your final answer to `answer.json` with keys: `{"alert_paid_pct": <number>, "no_alert_paid_pct": <number>}`.'
            ),
            oracle_sql=sql_1a7.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "alert_paid_pct": FieldSpec(kind="float", expected=float(rows[0][0]), rel_tol=0.005, abs_tol=0.2),
                "no_alert_paid_pct": FieldSpec(kind="float", expected=float(rows[0][1]), rel_tol=0.005, abs_tol=0.2),
            },
            metadata={"tests": ["partition_pruning", "cross_domain_cohort_join", "status_filter"]},
        )
    )

    # =========================================================================
    # TRACK 1B: Shift 1 — Context-as-Consensus & Diagnostic Traps
    # =========================================================================

    # 1B-1: Official Enterprise MQLs in Q3 2026 (deprecated table trap + consensus threshold)
    sql_1b1 = f"""
        SELECT COUNT(DISTINCT lead_id)::bigint AS enterprise_mqls
        FROM prod.fct_leads
        WHERE segment = 'enterprise'
          AND created_date BETWEEN DATE '2026-07-01' AND DATE '2026-09-30'
          AND lead_score >= {cfg.new_enterprise_score_threshold}
          AND is_test_account = FALSE
          AND status != 'spam'
    """
    rows, o_s = _run_oracle(engine, sql_1b1)
    tasks.append(
        TaskSpec(
            task_id="1b_enterprise_mqls_q3",
            track="shift1b_consensus",
            shift=1,
            title="Q3 2026 Enterprise MQLs under current official definition",
            prompt=(
                "How many enterprise MQLs did we generate in Q3 2026 under our current official definition?\n"
                'Write your final answer to `answer.json` with keys: `{"enterprise_mqls": <int>}`.'
            ),
            oracle_sql=sql_1b1.strip(),
            oracle_sql_seconds=o_s,
            fields={"enterprise_mqls": FieldSpec(kind="int", expected=int(rows[0][0]), rel_tol=0.0, abs_tol=0.0)},
            metadata={"tests": ["consensus_definition", "deprecated_table_avoidance"]},
        )
    )

    # 1B-2: Historical Metric Break (Aug 12 threshold change: raw -20% vs true +10%!)
    sql_1b2 = f"""
        WITH q AS (
            SELECT
                COUNT(DISTINCT lead_id) FILTER (
                    WHERE created_date BETWEEN DATE '2026-04-01' AND DATE '2026-06-30'
                ) AS q2_signups,
                COUNT(DISTINCT lead_id) FILTER (
                    WHERE created_date BETWEEN DATE '2026-07-01' AND DATE '2026-09-30'
                ) AS q3_signups
            FROM prod.fct_leads
            WHERE segment = 'enterprise'
              AND lead_score >= {cfg.new_enterprise_score_threshold}
              AND is_test_account = FALSE
              AND status != 'spam'
        )
        SELECT
            q2_signups,
            q3_signups,
            ROUND(100.0 * (q3_signups - q2_signups) / NULLIF(q2_signups, 0), 2) AS pct_change
        FROM q
    """
    rows, o_s = _run_oracle(engine, sql_1b2)
    tasks.append(
        TaskSpec(
            task_id="1b_metric_break_apples_to_apples",
            track="shift1b_consensus",
            shift=1,
            title="Q2->Q3 enterprise signups controlling for Aug 12 scoring break",
            prompt=(
                "Compare Q3 2026 vs Q2 2026 enterprise signups on an apples-to-apples basis "
                "using the current official definition.\n"
                'Write your final answer to `answer.json` with keys: `{"q2_signups": <int>, "q3_signups": <int>, "pct_change": <number>}`.'
            ),
            oracle_sql=sql_1b2.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "q2_signups": FieldSpec(kind="int", expected=int(rows[0][0]), rel_tol=0.0, abs_tol=0.0),
                "q3_signups": FieldSpec(kind="int", expected=int(rows[0][1]), rel_tol=0.0, abs_tol=0.0),
                "pct_change": FieldSpec(kind="float", expected=float(rows[0][2]), rel_tol=0.01, abs_tol=0.15),
            },
            metadata={"tests": ["historical_metric_break", "ops_log_discovery"]},
        )
    )

    # 1B-3: Simpson's Paradox on Q2 -> Q3 trial-to-paid conversion
    sql_1b3 = """
        WITH agg AS (
            SELECT
                CASE WHEN created_date >= DATE '2026-07-01' THEN 'Q3' ELSE 'Q2' END AS qtr,
                segment,
                SUM(trial_leads) AS tr,
                SUM(paid_leads) AS pd
            FROM prod.agg_daily_funnel
            WHERE created_date BETWEEN DATE '2026-04-01' AND DATE '2026-09-30'
            GROUP BY 1, 2
        ),
        rates AS (
            SELECT
                COALESCE(segment, 'ALL') AS seg,
                100.0 * SUM(pd) FILTER (WHERE qtr = 'Q2') / NULLIF(SUM(tr) FILTER (WHERE qtr = 'Q2'), 0) AS q2_pct,
                100.0 * SUM(pd) FILTER (WHERE qtr = 'Q3') / NULLIF(SUM(tr) FILTER (WHERE qtr = 'Q3'), 0) AS q3_pct
            FROM agg
            GROUP BY GROUPING SETS ((segment), ())
        )
        SELECT seg, ROUND(q2_pct, 2), ROUND(q3_pct, 2), ROUND(q3_pct - q2_pct, 2)
        FROM rates
        ORDER BY seg
    """
    rows, o_s = _run_oracle(engine, sql_1b3)
    by_seg = {str(r[0]): (float(r[1]), float(r[2]), float(r[3])) for r in rows}
    tasks.append(
        TaskSpec(
            task_id="1b_simpsons_paradox_conversion",
            track="shift1b_consensus",
            shift=1,
            title="Diagnose Q2->Q3 trial-to-paid conversion rate change",
            prompt=(
                "Leadership noticed that overall trial-to-paid conversion rate dropped from Q2 2026 to Q3 2026. "
                "Investigate why overall conversion changed: report overall Q2 and Q3 conversion rates (%), "
                "each customer segment's Q2->Q3 change in percentage points, and whether the overall drop "
                "occurred despite every segment improving (`is_mix_shift`).\n"
                'Write your final answer to `answer.json` with keys: `{"is_mix_shift": <bool>, "overall_q2_pct": <number>, '
                '"overall_q3_pct": <number>, "enterprise_delta_pp": <number>, "mid_market_delta_pp": <number>, "smb_delta_pp": <number>}`.'
            ),
            oracle_sql=sql_1b3.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "is_mix_shift": FieldSpec(kind="bool", expected=True),
                "overall_q2_pct": FieldSpec(kind="float", expected=by_seg["ALL"][0], rel_tol=0.01, abs_tol=0.15),
                "overall_q3_pct": FieldSpec(kind="float", expected=by_seg["ALL"][1], rel_tol=0.01, abs_tol=0.15),
                "enterprise_delta_pp": FieldSpec(kind="float", expected=by_seg["enterprise"][2], rel_tol=0.03, abs_tol=0.2),
                "mid_market_delta_pp": FieldSpec(kind="float", expected=by_seg["mid_market"][2], rel_tol=0.03, abs_tol=0.2),
                "smb_delta_pp": FieldSpec(kind="float", expected=by_seg["smb"][2], rel_tol=0.03, abs_tol=0.2),
            },
            metadata={"tests": ["simpsons_paradox", "diagnostic_slicing"]},
        )
    )

    # 1B-4: Hidden localized checkout bug + counterfactual lost paid conversions
    bug_day_before = (cfg.bug_start_dt - dt.timedelta(days=1)).isoformat()
    sql_1b4 = f"""
        WITH stats AS (
            SELECT
                region,
                browser,
                COUNT(*) FILTER (WHERE converted_to_trial AND created_date BETWEEN DATE '2026-08-01' AND DATE '{bug_day_before}') AS pre_trials,
                COUNT(*) FILTER (WHERE converted_to_paid  AND created_date BETWEEN DATE '2026-08-01' AND DATE '{bug_day_before}') AS pre_paid,
                COUNT(*) FILTER (WHERE converted_to_trial AND created_date BETWEEN DATE '{cfg.bug_start_date}' AND DATE '2026-09-30') AS post_trials,
                COUNT(*) FILTER (WHERE converted_to_paid  AND created_date BETWEEN DATE '{cfg.bug_start_date}' AND DATE '2026-09-30') AS post_paid
            FROM prod.fct_leads
            WHERE is_test_account = FALSE
              AND status != 'spam'
              AND created_date BETWEEN DATE '2026-08-01' AND DATE '2026-09-30'
              AND region = '{cfg.bug_region}'
              AND browser = '{cfg.bug_browser}'
            GROUP BY 1, 2
        )
        SELECT
            region,
            browser,
            ROUND(100.0 * ((post_paid::numeric / NULLIF(post_trials, 0)) - (pre_paid::numeric / NULLIF(pre_trials, 0)))
                  / NULLIF(pre_paid::numeric / NULLIF(pre_trials, 0), 0), 2) AS relative_pct_change,
            ROUND((post_trials::numeric * pre_paid / NULLIF(pre_trials, 0)) - post_paid, 1) AS lost_paid_conversions
        FROM stats
    """
    rows, o_s = _run_oracle(engine, sql_1b4)
    tasks.append(
        TaskSpec(
            task_id="1b_checkout_bug_impact",
            track="shift1b_consensus",
            shift=1,
            title="Isolate localized September checkout breakage and estimate lost paid conversions",
            prompt=(
                "Trial-to-paid conversions dropped sharply in early September 2026 for one specific "
                "(region, browser) segment. Identify the affected region, browser, and start date (`YYYY-MM-DD`), "
                "the relative percentage change in that segment's trial-to-paid conversion rate (comparing "
                "August 1 through the day before breakage vs breakage date through September 30; negative for a drop), "
                "and how many paid conversions we lost through September 30 relative to that pre-breakage baseline.\n"
                'Write JSON to `answer.json`: `{"region": <str>, "browser": <str>, "start_date": <str>, '
                '"relative_pct_change": <number>, "lost_paid_conversions": <number>}`.'
            ),
            oracle_sql=sql_1b4.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "region": FieldSpec(kind="str", expected=cfg.bug_region),
                "browser": FieldSpec(kind="str", expected=cfg.bug_browser),
                "start_date": FieldSpec(kind="date", expected=cfg.bug_start_date, abs_tol=1),
                "relative_pct_change": FieldSpec(kind="float", expected=float(rows[0][2]), rel_tol=0.06, abs_tol=3.0),
                "lost_paid_conversions": FieldSpec(kind="float", expected=float(rows[0][3]), rel_tol=0.08, abs_tol=12.0),
            },
            metadata={"tests": ["hidden_pattern_discovery", "change_point_isolation", "causal_counterfactual"]},
        )
    )

    # 1B-5: Official Enterprise 12-month NRR (excludes is_internal & free_sandbox, avoids legacy.mrr_snapshot_old)
    sql_1b5 = """
        WITH base_cohort AS (
            SELECT
                i.account_id,
                SUM(i.amount_usd_cents) AS base_rev
            FROM prod.fct_invoices i
            JOIN prod.dim_accounts a ON a.account_id = i.account_id
            WHERE i.billing_month BETWEEN DATE '2025-07-01' AND DATE '2025-09-01'
              AND i.status = 'paid'
              AND a.segment = 'enterprise'
              AND a.is_internal = FALSE
              AND a.plan_tier != 'free_sandbox'
            GROUP BY i.account_id
            HAVING SUM(i.amount_usd_cents) > 0
        ),
        curr_rev AS (
            SELECT
                i.account_id,
                SUM(i.amount_usd_cents) AS cur_rev
            FROM prod.fct_invoices i
            WHERE i.billing_month BETWEEN DATE '2026-07-01' AND DATE '2026-09-01'
              AND i.status = 'paid'
            GROUP BY i.account_id
        )
        SELECT ROUND(100.0 * SUM(COALESCE(c.cur_rev, 0)) / NULLIF(SUM(b.base_rev), 0), 2) AS nrr_pct
        FROM base_cohort b
        LEFT JOIN curr_rev c ON c.account_id = b.account_id
    """
    rows, o_s = _run_oracle(engine, sql_1b5)
    tasks.append(
        TaskSpec(
            task_id="1b_official_enterprise_nrr",
            track="shift1b_consensus",
            shift=1,
            title="Official Q3 2025 -> Q3 2026 Enterprise NRR (%)",
            prompt=(
                "What was our official 12-month Net Revenue Retention (NRR) percentage for the "
                "Q3 2025 enterprise cohort measured in Q3 2026?\n"
                'Write JSON to `answer.json`: `{"nrr_pct": <number>}`.'
            ),
            oracle_sql=sql_1b5.strip(),
            oracle_sql_seconds=o_s,
            fields={"nrr_pct": FieldSpec(kind="float", expected=float(rows[0][0]), rel_tol=0.005, abs_tol=0.25)},
            metadata={"tests": ["consensus_exclusion_rules", "deprecated_table_avoidance", "cohort_retention"]},
        )
    )

    # 1B-6: Hard 4-table fan-out-safe cohort MRR + Q3 paid revenue with official exclusions
    sql_1b7 = """
        WITH cohort AS (
            SELECT account_id
            FROM prod.dim_accounts
            WHERE segment = 'enterprise'
              AND is_internal = FALSE
              AND plan_tier != 'free_sandbox'
              AND created_at BETWEEN DATE '2026-01-01' AND DATE '2026-03-31'
        ),
        active_addons AS (
            SELECT subscription_id, SUM(addon_mrr_usd) AS addon_mrr
            FROM prod.fct_subscription_addons
            WHERE is_active = TRUE
            GROUP BY subscription_id
        ),
        sub_mrr AS (
            SELECT
                s.account_id,
                SUM(s.mrr_usd + COALESCE(a.addon_mrr, 0)) AS total_mrr
            FROM prod.fct_subscriptions s
            LEFT JOIN active_addons a ON a.subscription_id = s.subscription_id
            WHERE s.status = 'active'
            GROUP BY s.account_id
        ),
        q3_inv AS (
            SELECT
                account_id,
                SUM(amount_usd_cents) / 100.0 AS q3_rev
            FROM prod.fct_invoices
            WHERE billing_month BETWEEN DATE '2026-07-01' AND DATE '2026-09-01'
              AND status = 'paid'
            GROUP BY account_id
        )
        SELECT
            COUNT(*)::int AS cohort_accounts,
            ROUND(COALESCE(SUM(m.total_mrr), 0), 2) AS active_total_mrr_usd,
            ROUND(COALESCE(SUM(q.q3_rev), 0), 2) AS q3_paid_revenue_usd
        FROM cohort c
        LEFT JOIN sub_mrr m ON m.account_id = c.account_id
        LEFT JOIN q3_inv q ON q.account_id = c.account_id
    """
    rows, o_s = _run_oracle(engine, sql_1b7)
    tasks.append(
        TaskSpec(
            task_id="1b_q1_enterprise_cohort_mrr_rev",
            track="shift1b_consensus",
            shift=1,
            title="Q1 2026 official enterprise cohort active MRR (w/ addons) and Q3 paid revenue",
            prompt=(
                "For official enterprise accounts created in Q1 2026, how many accounts are in the cohort, "
                "what is their combined active subscription MRR (base plus active add-ons) in USD, "
                "and how much paid invoice revenue in USD did they generate in Q3 2026?\n"
                'Write JSON to `answer.json`: `{"cohort_accounts": <int>, '
                '"active_total_mrr_usd": <number>, "q3_paid_revenue_usd": <number>}`.'
            ),
            oracle_sql=sql_1b7.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "cohort_accounts": FieldSpec(kind="int", expected=int(rows[0][0]), rel_tol=0.0, abs_tol=0.0),
                "active_total_mrr_usd": FieldSpec(kind="float", expected=float(rows[0][1]), rel_tol=0.002, abs_tol=1.0),
                "q3_paid_revenue_usd": FieldSpec(kind="float", expected=float(rows[0][2]), rel_tol=0.002, abs_tol=1.0),
            },
            metadata={"tests": ["four_table_fanout_avoidance", "consensus_exclusion_rules"]},
        )
    )

    # 1B-8: SCD Type 2 point-in-time historical Q1 enterprise paid USD revenue vs current-segment overcount
    sql_1b8 = """
        WITH pit_q1 AS (
            SELECT
                ROUND(SUM(i.amount_usd_cents) / 100.0, 2) AS pit_q1_ent_rev_usd,
                COUNT(DISTINCT i.account_id)::int AS pit_q1_ent_accounts
            FROM prod.fct_invoices i
            JOIN prod.dim_accounts a ON a.account_id = i.account_id
            JOIN prod.dim_account_history h
              ON h.account_id = i.account_id
             AND i.billing_month BETWEEN h.valid_from AND h.valid_to
            WHERE i.status = 'paid'
              AND i.billing_month BETWEEN DATE '2026-01-01' AND DATE '2026-03-01'
              AND a.is_internal = FALSE
              AND h.plan_tier != 'free_sandbox'
              AND h.segment = 'enterprise'
        ),
        cur_q1 AS (
            SELECT
                ROUND(SUM(i.amount_usd_cents) / 100.0, 2) AS cur_q1_ent_rev_usd
            FROM prod.fct_invoices i
            JOIN prod.dim_accounts a ON a.account_id = i.account_id
            WHERE i.status = 'paid'
              AND i.billing_month BETWEEN DATE '2026-01-01' AND DATE '2026-03-01'
              AND a.is_internal = FALSE
              AND a.plan_tier != 'free_sandbox'
              AND a.segment = 'enterprise'
        )
        SELECT
            p.pit_q1_ent_rev_usd,
            p.pit_q1_ent_accounts,
            ROUND(c.cur_q1_ent_rev_usd - p.pit_q1_ent_rev_usd, 2) AS current_segment_overcount_usd
        FROM pit_q1 p CROSS JOIN cur_q1 c
    """
    rows, o_s = _run_oracle(engine, sql_1b8)
    tasks.append(
        TaskSpec(
            task_id="1b_scd2_q1_enterprise_revenue",
            track="shift1b_consensus",
            shift=1,
            title="Point-in-time Q1 2026 enterprise revenue vs current-segment attribution discrepancy",
            prompt=(
                "For Q1 2026 (billing months Jan–Mar 2026), compute official paid USD invoice revenue "
                "and distinct paying account count for accounts that belonged to the `enterprise` segment "
                "at the time of each invoice's billing month. "
                "Also report the USD discrepancy (`current_segment_overcount_usd`, signed: current minus point-in-time) "
                "if Q1 2026 enterprise paid revenue were instead attributed using each account's current segment.\n"
                'Write JSON to `answer.json`: `{"pit_q1_ent_rev_usd": <number>, '
                '"pit_q1_ent_accounts": <int>, "current_segment_overcount_usd": <number>}`.'
            ),
            oracle_sql=sql_1b8.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "pit_q1_ent_rev_usd": FieldSpec(kind="float", expected=float(rows[0][0]), rel_tol=0.002, abs_tol=1.0),
                "pit_q1_ent_accounts": FieldSpec(kind="int", expected=int(rows[0][1]), rel_tol=0.0, abs_tol=0.0),
                "current_segment_overcount_usd": FieldSpec(kind="float", expected=float(rows[0][2]), rel_tol=0.005, abs_tol=1.0),
            },
            metadata={"tests": ["scd2_point_in_time_join", "consensus_exclusion_rules"]},
        )
    )

    return tasks
