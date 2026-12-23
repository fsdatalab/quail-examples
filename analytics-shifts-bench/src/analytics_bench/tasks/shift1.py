"""Programmatic Shift-1 task compiler (Track 1A: Context-as-Index, Track 1B: Context-as-Consensus).

Every task's ground truth and oracle SQL wall-clock seconds are computed directly
from the live warehouse for any WorldConfig(seed).
"""

from __future__ import annotations

import datetime as dt
import statistics
from typing import Any

from analytics_bench.engines.base import QueryEngine
from analytics_bench.world.config import WorldConfig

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
                "How many `api_call` product events did we have in August 2026?\n"
                'Write JSON to `answer.json`: `{"total_events": <int>}`.'
            ),
            oracle_sql=sql_1a1.strip(),
            oracle_sql_seconds=o_s,
            fields={"total_events": FieldSpec(kind="int", expected=int(rows[0][0]), rel_tol=0.0, abs_tol=0.0)},
            metadata={
                "tests": ["rollup_discovery", "duplicate_event_dedup"],
                "forum_reference": {
                    "title": "Postgres count unique result in GROUP BY (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/39226184/postgres-count-unique-result-in-group-by",
                    "excerpt": "I need to count unique 'parent_id' for each month.",
                },
            },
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
                "I would like the sum of every paid invoice amount converted to USD for Q3 2026.\n"
                'Write JSON to `answer.json`: `{"paid_revenue_usd": <number>}`.'
            ),
            oracle_sql=sql_1a2.strip(),
            oracle_sql_seconds=o_s,
            fields={"paid_revenue_usd": FieldSpec(kind="float", expected=float(rows[0][0]), rel_tol=0.002, abs_tol=1.0)},
            metadata={
                "tests": ["rollup_discovery", "currency_and_status_filter"],
                "forum_reference": {
                    "title": "Sum of multiple invoices amount converted to a currency (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/34292347/sum-of-multiple-invoices-amount-converted-to-a-currency",
                    "excerpt": "I would like to make a sum of every payment amount converted to USD grouped by month/year.",
                },
            },
        )
    )

    # 1A-3: Fan-out join trap (subscriptions x addons, excluding internal/sandbox accounts per company reporting policy)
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
        JOIN prod.dim_accounts acc ON acc.account_id = s.account_id
        JOIN active_addons a ON a.subscription_id = s.subscription_id
        WHERE s.status = 'active'
          AND acc.is_internal = FALSE
          AND acc.plan_tier != 'free_sandbox'
    """
    rows, o_s = _run_oracle(engine, sql_1a3)
    tasks.append(
        TaskSpec(
            task_id="1a_addon_fanout_mrr",
            track="shift1a_index",
            shift=1,
            title="Active subscription base vs add-on MRR (fan-out join trap)",
            prompt=(
                "For active subscriptions that have at least one active add-on, I want to see the total "
                "base MRR and the total active add-on MRR (USD).\n"
                'Write JSON to `answer.json`: `{"base_mrr_usd": <number>, "addon_mrr_usd": <number>}`.'
            ),
            oracle_sql=sql_1a3.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "base_mrr_usd": FieldSpec(kind="float", expected=float(rows[0][0]), rel_tol=0.002, abs_tol=1.0),
                "addon_mrr_usd": FieldSpec(kind="float", expected=float(rows[0][1]), rel_tol=0.002, abs_tol=1.0),
            },
            metadata={
                "tests": ["fanout_join_avoidance"],
                "forum_reference": {
                    "title": "Avoiding double counting values when aggregating tables used in joins (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/75475917/avoiding-double-counting-values-when-aggregating-tables-used-in-joins",
                    "excerpt": "I have two tables that have a parent/child relationship. Both tables have an amount column that I want to aggregate in one query, so I can see the total amount for the parent and the children.",
                },
            },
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
                "Which account had the most product events in September 2026, "
                "and how many events did they have?\n"
                'Write JSON to `answer.json`: `{"top_account_id": <int>, "event_count": <int>}`.'
            ),
            oracle_sql=sql_1a4.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "top_account_id": FieldSpec(kind="int", expected=int(rows[0][0]), rel_tol=0.0, abs_tol=0.0),
                "event_count": FieldSpec(kind="int", expected=int(rows[0][1]), rel_tol=0.0, abs_tol=0.0),
            },
            metadata={
                "tests": ["partition_pruning"],
                "forum_reference": {
                    "title": "Getting data for a user in a month (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/27919685/getting-data-for-a-user-in-a-month",
                    "excerpt": "How can I find for each month which user played the most?",
                },
            },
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
                "For Q3 2026 `paid_search`, I want to calculate the cost of paid acquisition by dividing "
                "ad spend by paid leads per region — which region had the lowest cost (USD) and what was it?\n"
                'Write JSON to `answer.json`: `{"region": <str>, "cac_usd": <number>}`.'
            ),
            oracle_sql=sql_1a5.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "region": FieldSpec(kind="str", expected=str(rows[0][0])),
                "cac_usd": FieldSpec(kind="float", expected=float(rows[0][1]), rel_tol=0.01, abs_tol=1.0),
            },
            metadata={
                "tests": ["multi_table_rollup_join", "valid_lead_filtering"],
                "forum_reference": {
                    "title": "SUM multiplied by number of rows (query with joins) (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/47821078/sum-multiplied-by-number-of-rows-query-with-joins",
                    "excerpt": "I want to calculate the cost of lead acquisition by dividing spend for ads in this campaign by number of leads generated.",
                },
            },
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
                "Which industry had the highest dollar growth in enterprise paid revenue between "
                "Q2 2026 and Q3 2026? How much (USD)?\n"
                'Write JSON to `answer.json`: `{"industry": <str>, "revenue_increase_usd": <number>}`.'
            ),
            oracle_sql=sql_1a6.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "industry": FieldSpec(kind="str", expected=str(rows[0][0])),
                "revenue_increase_usd": FieldSpec(kind="float", expected=float(rows[0][1]), rel_tol=0.005, abs_tol=5.0),
            },
            metadata={
                "tests": ["rollup_discovery", "qoq_delta"],
                "forum_reference": {
                    "title": "highest percentage growth (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/46149996/highest-percentage-growth",
                    "excerpt": "Which segment had the highest growth between 2014 and 2015? How much?",
                },
            },
        )
    )

    # 1A-7: Hard multi-hop partition-pruned event-to-billing cohort rate
    sql_1a7 = """
        WITH aug_accts AS (
            SELECT DISTINCT account_id
            FROM prod.fct_product_events
            WHERE event_month = DATE '2026-08-01'
        ),
        alert_accts AS (
            SELECT DISTINCT account_id
            FROM prod.fct_product_events
            WHERE event_month = DATE '2026-08-01'
              AND event_type = 'alert_trigger'
        ),
        sep_paid AS (
            SELECT DISTINCT account_id
            FROM prod.fct_invoices
            WHERE billing_month = DATE '2026-09-01'
              AND status = 'paid'
        ),
        base AS (
            SELECT
                aa.account_id,
                (al.account_id IS NOT NULL) AS had_alert,
                (p.account_id IS NOT NULL) AS paid_sep
            FROM aug_accts aa
            JOIN prod.dim_accounts a ON a.account_id = aa.account_id
            LEFT JOIN alert_accts al ON al.account_id = aa.account_id
            LEFT JOIN sep_paid p ON p.account_id = aa.account_id
            WHERE a.is_internal = FALSE
        )
        SELECT
            ROUND(100.0 * COUNT(*) FILTER (WHERE had_alert AND paid_sep)
                  / NULLIF(COUNT(*) FILTER (WHERE had_alert), 0), 2) AS alert_paid_pct,
            ROUND(100.0 * COUNT(*) FILTER (WHERE NOT had_alert AND paid_sep)
                  / NULLIF(COUNT(*) FILTER (WHERE NOT had_alert), 0), 2) AS no_alert_paid_pct
        FROM base
    """
    rows, o_s = _run_oracle(engine, sql_1a7)
    tasks.append(
        TaskSpec(
            task_id="1a_aug_alert_invoice_retention",
            track="shift1a_index",
            shift=1,
            title="Sep 2026 paid-invoice rate for Aug 2026 alert vs non-alert active accounts",
            prompt=(
                "Among customer accounts active in August 2026, what % paid an invoice in September 2026 "
                "for accounts with an `alert_trigger` event in August vs accounts without one?\n"
                'Write JSON to `answer.json`: `{"alert_paid_pct": <number>, "no_alert_paid_pct": <number>}`.'
            ),
            oracle_sql=sql_1a7.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "alert_paid_pct": FieldSpec(kind="float", expected=float(rows[0][0]), rel_tol=0.005, abs_tol=0.2),
                "no_alert_paid_pct": FieldSpec(kind="float", expected=float(rows[0][1]), rel_tol=0.005, abs_tol=0.2),
            },
            metadata={
                "tests": ["partition_pruning", "cross_domain_cohort_join", "status_filter"],
                "forum_reference": {
                    "title": "How to get a conditional calculation that I want with SQL (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/69963926/how-to-get-a-conditional-calculation-that-i-want-with-sql",
                    "excerpt": "Conditional percentage calculation splitting users who triggered a specific event_name vs those who did not.",
                },
            },
        )
    )

    # =========================================================================
    # TRACK 1B: Shift 1 — Context-as-Consensus & Diagnostic Traps
    # =========================================================================

    # 1B-1: Official Enterprise MQLs in Q3 2026 (deprecated table trap + consensus threshold recomputed from prod.fct_leads)
    sql_1b1 = f"""
        SELECT COUNT(*)::bigint AS enterprise_mqls
        FROM prod.fct_leads
        WHERE segment = 'enterprise'
          AND created_date BETWEEN DATE '2026-07-01' AND DATE '2026-09-30'
          AND lead_score >= {cfg.new_enterprise_score_threshold}
          AND NOT is_test_account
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
                "How many qualified enterprise leads (MQLs) did we have in Q3 2026?\n"
                'Write JSON to `answer.json`: `{"enterprise_mqls": <int>}`.'
            ),
            oracle_sql=sql_1b1.strip(),
            oracle_sql_seconds=o_s,
            fields={"enterprise_mqls": FieldSpec(kind="int", expected=int(rows[0][0]), rel_tol=0.0, abs_tol=0.0)},
            metadata={
                "tests": ["consensus_definition", "deprecated_table_avoidance"],
                "forum_reference": {
                    "title": "To pull out data using superset sqllab from same column twice using different conditions (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/73453936/to-pull-out-data-using-superset-sqllab-from-same-column-twice-using-different-co",
                    "excerpt": "My table schema consists of Source of lead, Qualified (yes/no). What I want is to pull out Count(Qualified).",
                },
            },
        )
    )

    # 1B-2: Historical Metric Break (Aug 12 threshold change: raw -20% vs true +10%; current rule applied to both quarters)
    sql_1b2 = f"""
        WITH q AS (
            SELECT
                COUNT(*) FILTER (
                    WHERE created_date BETWEEN DATE '2026-04-01' AND DATE '2026-06-30'
                )::bigint AS q2_signups,
                COUNT(*) FILTER (
                    WHERE created_date BETWEEN DATE '2026-07-01' AND DATE '2026-09-30'
                )::bigint AS q3_signups
            FROM prod.fct_leads
            WHERE segment = 'enterprise'
              AND created_date BETWEEN DATE '2026-04-01' AND DATE '2026-09-30'
              AND lead_score >= {cfg.new_enterprise_score_threshold}
              AND NOT is_test_account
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
                "I want to calculate the change in qualified enterprise signups from Q2 2026 to Q3 2026 "
                "(Q2 count, Q3 count, and % change).\n"
                'Write JSON to `answer.json`: `{"q2_signups": <int>, "q3_signups": <int>, "pct_change": <number>}`.'
            ),
            oracle_sql=sql_1b2.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "q2_signups": FieldSpec(kind="int", expected=int(rows[0][0]), rel_tol=0.0, abs_tol=0.0),
                "q3_signups": FieldSpec(kind="int", expected=int(rows[0][1]), rel_tol=0.0, abs_tol=0.0),
                "pct_change": FieldSpec(kind="float", expected=float(rows[0][2]), rel_tol=0.01, abs_tol=0.15),
            },
            metadata={
                "tests": ["historical_metric_break", "ops_log_discovery"],
                "forum_reference": {
                    "title": "How to calculate difference from one month to another in SQL? (postgres) (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/69091814/how-to-calculate-difference-from-one-month-to-another-in-sql-postgres",
                    "excerpt": "I want to calculate the difference of leads from one period to another (percentage change).",
                },
            },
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
                "Why did our trial-to-paid conversion rate move from Q2 to Q3 2026? Report the overall "
                "Q2 and Q3 rates (%), the Q2->Q3 change by segment (in percentage points), and the "
                'primary driver (`"mix_shift"`, `"broad_decline"`, `"single_segment_drop"`, `"localized_bug"`, or `"metric_change"`).\n'
                'Write JSON to `answer.json`: `{"driver": <str>, "overall_q2_pct": <number>, '
                '"overall_q3_pct": <number>, "enterprise_delta_pp": <number>, "mid_market_delta_pp": <number>, "smb_delta_pp": <number>}`.'
            ),
            oracle_sql=sql_1b3.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "driver": FieldSpec(
                    kind="str",
                    expected="mix_shift",
                    aliases=["mix shift", "segment_mix_shift", "simpsons_paradox", "simpson's paradox"],
                ),
                "overall_q2_pct": FieldSpec(kind="float", expected=by_seg["ALL"][0], rel_tol=0.01, abs_tol=0.15),
                "overall_q3_pct": FieldSpec(kind="float", expected=by_seg["ALL"][1], rel_tol=0.01, abs_tol=0.15),
                "enterprise_delta_pp": FieldSpec(kind="float", expected=by_seg["enterprise"][2], rel_tol=0.03, abs_tol=0.2),
                "mid_market_delta_pp": FieldSpec(kind="float", expected=by_seg["mid_market"][2], rel_tol=0.03, abs_tol=0.2),
                "smb_delta_pp": FieldSpec(kind="float", expected=by_seg["smb"][2], rel_tol=0.03, abs_tol=0.2),
            },
            metadata={
                "tests": ["simpsons_paradox", "diagnostic_slicing"],
                "forum_reference": {
                    "title": "How do I know if I'm seeing Simpson's paradox? (Cross Validated)",
                    "url": "https://stats.stackexchange.com/questions/624698/how-do-i-know-if-im-seeing-simpsons-paradox",
                    "excerpt": "I need an analysis on (1) the overall headline results and (2) the breakdowns by relevant dimensions — the broken-down groups look wildly different from the headline results.",
                },
            },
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
                "Our trial-to-paid conversions dropped sharply in September 2026 compared to before September. "
                "Isolate the affected slice (as a list of the exact dimension values), the date (`YYYY-MM-DD`) "
                "it started, the % change vs prior baseline, and roughly how many paid conversions were lost "
                "through Sep 30.\n"
                'Write JSON to `answer.json`: `{"affected_slice": [<str>, ...], "start_date": <str>, '
                '"relative_pct_change": <number>, "lost_paid_conversions": <number>}`.'
            ),
            oracle_sql=sql_1b4.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "affected_slice": FieldSpec(kind="str_set", expected=[cfg.bug_region, cfg.bug_browser]),
                "start_date": FieldSpec(kind="date", expected=cfg.bug_start_date, abs_tol=1),
                "relative_pct_change": FieldSpec(kind="float", expected=float(rows[0][2]), rel_tol=0.06, abs_tol=3.0),
                "lost_paid_conversions": FieldSpec(kind="float", expected=float(rows[0][3]), rel_tol=0.08, abs_tol=12.0),
            },
            metadata={
                "tests": ["hidden_pattern_discovery", "change_point_isolation", "causal_counterfactual"],
                "forum_reference": {
                    "title": "Google Analytics: My paid search conversion fall over 15% from september and on? (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/60757320/google-analytics-my-paid-search-conversion-fall-over-15-from-september-and-on",
                    "excerpt": "I noticed that my conversions made a drastic change in September and on compared to before September. Any suggestions on what this could be?",
                },
            },
        )
    )

    # 1B-5: Official Enterprise 12-month NRR (excludes is_internal & free_sandbox, avoids legacy.mrr_snapshot_old)
    sql_1b5 = """
        WITH ent AS (
            SELECT account_id
            FROM prod.dim_accounts
            WHERE segment = 'enterprise'
              AND is_internal = FALSE
              AND plan_tier != 'free_sandbox'
        ),
        agg AS (
            SELECT
                i.account_id,
                SUM(i.amount_usd_cents) FILTER (
                    WHERE i.billing_month BETWEEN DATE '2025-07-01' AND DATE '2025-09-01'
                ) AS base_rev,
                SUM(i.amount_usd_cents) FILTER (
                    WHERE i.billing_month BETWEEN DATE '2026-07-01' AND DATE '2026-09-01'
                ) AS cur_rev
            FROM prod.fct_invoices i
            JOIN ent e ON e.account_id = i.account_id
            WHERE i.status = 'paid'
              AND (
                  i.billing_month BETWEEN DATE '2025-07-01' AND DATE '2025-09-01'
                  OR i.billing_month BETWEEN DATE '2026-07-01' AND DATE '2026-09-01'
              )
            GROUP BY i.account_id
            HAVING COALESCE(
                SUM(i.amount_usd_cents) FILTER (
                    WHERE i.billing_month BETWEEN DATE '2025-07-01' AND DATE '2025-09-01'
                ), 0
            ) > 0
        )
        SELECT ROUND(100.0 * COALESCE(SUM(cur_rev), 0) / NULLIF(SUM(base_rev), 0), 2) AS nrr_pct
        FROM agg
    """
    rows, o_s = _run_oracle(engine, sql_1b5)
    tasks.append(
        TaskSpec(
            task_id="1b_official_enterprise_nrr",
            track="shift1b_consensus",
            shift=1,
            title="Official Q3 2025 -> Q3 2026 Enterprise NRR (%)",
            prompt=(
                "What is our 12-month Net Revenue Retention (NRR %) for the Q3 2025 enterprise cohort "
                "measured in Q3 2026?\n"
                'Write JSON to `answer.json`: `{"nrr_pct": <number>}`.'
            ),
            oracle_sql=sql_1b5.strip(),
            oracle_sql_seconds=o_s,
            fields={"nrr_pct": FieldSpec(kind="float", expected=float(rows[0][0]), rel_tol=0.005, abs_tol=0.25)},
            metadata={
                "tests": ["consensus_exclusion_rules", "deprecated_table_avoidance", "cohort_retention"],
                "forum_reference": {
                    "title": "Postgres code to calculate customer revenue retention by month (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/76650737/postgres-code-to-calculate-customer-revenue-retention-by-month",
                    "excerpt": "Calculate customer revenue retention (%) for one year grouped by cohort.",
                },
            },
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
        cohort_subs AS (
            SELECT s.subscription_id, s.mrr_usd
            FROM prod.fct_subscriptions s
            JOIN cohort c ON c.account_id = s.account_id
            WHERE s.status = 'active'
        )
        SELECT
            (SELECT COUNT(*)::int FROM cohort) AS cohort_accounts,
            ROUND(
                COALESCE((SELECT SUM(mrr_usd) FROM cohort_subs), 0)
                + COALESCE((
                    SELECT SUM(a.addon_mrr_usd)
                    FROM prod.fct_subscription_addons a
                    JOIN cohort_subs cs ON cs.subscription_id = a.subscription_id
                    WHERE a.is_active = TRUE
                ), 0),
                2
            ) AS active_total_mrr_usd,
            ROUND(
                COALESCE((
                    SELECT SUM(i.amount_usd_cents) / 100.0
                    FROM prod.fct_invoices i
                    JOIN cohort c ON c.account_id = i.account_id
                    WHERE i.billing_month BETWEEN DATE '2026-07-01' AND DATE '2026-09-01'
                      AND i.status = 'paid'
                ), 0),
                2
            ) AS q3_paid_revenue_usd
    """
    rows, o_s = _run_oracle(engine, sql_1b7)
    tasks.append(
        TaskSpec(
            task_id="1b_q1_enterprise_cohort_mrr_rev",
            track="shift1b_consensus",
            shift=1,
            title="Q1 2026 official enterprise cohort active MRR (w/ addons) and Q3 paid revenue",
            prompt=(
                "For enterprise accounts created in Q1 2026, how many accounts are in that cohort, "
                "what is their current active MRR (including add-ons, USD), and how much paid revenue "
                "did they generate in Q3 2026?\n"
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
            metadata={
                "tests": ["four_table_fanout_avoidance", "consensus_exclusion_rules"],
                "forum_reference": {
                    "title": "LTV analysis in SQL, group users by month of user creation then sum their all-time revenue (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/49151232/ltv-analysis-in-sql-group-users-by-month-of-user-creation-then-sum-their-all-ti",
                    "excerpt": "I'm trying to create a query that buckets users by their creation period, counts them, and sums their revenue.",
                },
            },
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
                "For Q1 2026 paid invoices, how much revenue (USD) and how many paying accounts belonged "
                "to customers who were in the `enterprise` segment at that time, and how much would using "
                "each account's current segment overstate it (USD)?\n"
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
            metadata={
                "tests": ["scd2_point_in_time_join", "consensus_exclusion_rules"],
                "forum_reference": {
                    "title": "Join Fact table to SCD Type 2 ... how to write query? (DBA Stack Exchange)",
                    "url": "https://dba.stackexchange.com/questions/184639/join-fact-table-to-scd-type-2-how-to-write-query-sql-server",
                    "excerpt": "I have a fact table and a type 2 dimension table. How would I join the fact to the dimension table so I know which company it belonged to at that date?",
                },
            },
        )
    )

    return tasks
