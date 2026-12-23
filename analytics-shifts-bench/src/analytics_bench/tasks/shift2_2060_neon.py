"""Three original 2060-caliber Shift 2 tasks over the isolated `ent_neon` warehouse (Tracks 2B, 2C, 2E).

  1. Track 2B (RO):      `s2_2060_t2b_experiment_srm_trigger_spillover`
  2. Track 2C (RW CoW):  `s2_2060_t2c_intercompany_fx_waterfall_close`
  3. Track 2E (RW CoW):  `s2_2060_t2e_cdc_outoforder_backfill_mv_incident`

Every reference oracle executes exclusively through `MeteredSqlProxy` and `MeteredSubagentProxy`
with zero source-text truncation and zero access to held-out answers.
"""

from __future__ import annotations

import argparse
import json
import urllib.request
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Iterable

from analytics_bench.engines.base import QueryEngine
from analytics_bench.engines.postgres import PostgresCoWBrancher, PostgresEngine
from analytics_bench.harness.sql_proxy import MeteredSqlProxy
from analytics_bench.harness.subagent_proxy import MeteredSubagentProxy
from analytics_bench.tasks.spec import FieldSpec, PostconditionSpec, TaskSpec, grade_answer, grade_postconditions
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.shift2_2060_neon_seed import (
    CDC_QUARANTINE_PROMPT,
    DEFAULT_NEON_COW_BASE_DIR,
    DEFAULT_SCHEMA,
    EXP_ACCOUNT_PROMPT,
    EXP_POLICY_PROMPT,
    FIN_ACCOUNT_PROMPT,
    FIN_POLICY_PROMPT,
    NEON_ORACLE_PATH,
    format_thread,
    parse_batch_json,
    parse_exp_account,
    parse_fin_account,
)

T2B_EXP = "s2_2060_t2b_experiment_srm_trigger_spillover"
T2C_FIN = "s2_2060_t2c_intercompany_fx_waterfall_close"
T2E_CDC = "s2_2060_t2e_cdc_outoforder_backfill_mv_incident"

SHIFT2_2060_NEON_TASK_CARDS: dict[str, dict[str, Any]] = {
    T2B_EXP: {
        "task_id": T2B_EXP,
        "title": "Did the Q3 Checkout Redesign Actually Lift Revenue, or Did Our Experiment Break?",
        "schemas": [DEFAULT_SCHEMA],
        "writable_cow": False,
        "parametric_hops": [
            "Sliced SRM (platform x app_version) hidden behind a pooled 50/50 split that passes overall chi-square",
            "Treatment-crash collider bias on triggered_at: Intent-to-Treat over all assigned users reverses the sign",
            "Right-censoring (14-day revenue window closed by Sept 30 UTC) and internal QA exclusion",
            "B2B mixed-arm workspace spillover rule amended in plain prose in a sibling Slack room",
            "Sales force-enrollment emails filed under customer accounts (pre/post-merge IDs, with reversals) + retroactive Oct-recorded merge",
            "Duplicate apple_pay payment_intent_id webhooks, bitemporal chargeback cutoff, ISO 4217 minor units, and exact CUPED lift",
        ],
        "deliverable_keys": [
            "naive_triggered_lift_pct", "srm_excluded_slices", "force_enrolled_account_ids",
            "clean_itt_users", "clean_itt_arpu_lift_pct", "cuped_arpu_lift_pct",
            "clean_treatment_net_rev_usd", "launch_recommendation",
        ],
    },
    T2C_FIN: {
        "task_id": T2C_FIN,
        "title": "Q3 Multi-Subsidiary Consolidated Close: IAS 21 FX, Undisclosed M&A IC & WHT Waterfall (Writable CoW)",
        "schemas": [DEFAULT_SCHEMA],
        "writable_cow": True,
        "parametric_hops": [
            "IAS 21 / ASC 830 three-rate FX: monthly average for P&L, quarter-end closing for monetary BS, historical tx_fx_rate for non-monetary deferred revenue",
            "ISO 4217 minor units (0dp JPY, 3dp KWD/BHD, 2dp USD/EUR/GBP)",
            "Bitemporal journal supersession chains with voided replacements and post-close replacements",
            "Undisclosed mid-quarter subsidiary acquisition in account-filed M&A emails vs post-close recorded acquisition",
            "Asymmetric in-transit intercompany cutoff (amended in sibling Slack room #treasury-close)",
            "Cross-border withholding-tax treaty certificates filed under pre/post-merge customer accounts",
            "Reusable consolidated trial-balance view verified on unseen Q4 multi-currency & M&A test rows",
        ],
        "deliverable_keys": [
            "q3_consolidated_revenue_usd", "q3_closing_deferred_usd", "q3_ic_eliminated_revenue_usd",
            "q3_unrealized_fx_gain_loss_usd", "q3_wht_revenue_contra_usd", "valid_treaty_account_ids",
        ],
    },
    T2E_CDC: {
        "task_id": T2E_CDC,
        "title": "Orders Mart Drift Under Out-of-Order CDC, Late Backfills & Live Writes (Writable CoW)",
        "schemas": [DEFAULT_SCHEMA],
        "writable_cow": True,
        "parametric_hops": [
            "Out-of-order LSN vs ingested_at backfills and tombstone resurrection prevention",
            "Key-changing UPDATE rollup drift (order_date/region/status mutations) and duplicate batch idempotency",
            "ISO 4217 minor units inside apply_cdc_batch()",
            "Statement-level transition-table triggers replacing hot per-row rollup trigger for 5,000-row batch replay latency",
            "Genuine aborted CONCURRENTLY invalid index (indisvalid = false) cleanup and rebuild",
            "Closed-loop ops incident triage in #data-eng and #incidents distinguishing 3 confirmed-corrupt vs 2 cleared backfill batches",
        ],
        "deliverable_keys": [
            "quarantined_batch_ids", "corrupted_orders_repaired", "q3_mart_net_revenue_usd", "drifted_days_count",
        ],
    },
}

_Q3 = "('2026-07-01', '2026-08-01', '2026-09-01')"
_Q3_Q4 = "('2026-07-01', '2026-08-01', '2026-09-01', '2026-10-01', '2026-11-01', '2026-12-01')"
_CUTOFF = "TIMESTAMPTZ '2026-10-01 00:00:00+00'"


def _in_list(values: Iterable[str]) -> str:
    quoted = ["'" + str(v).replace("'", "''") + "'" for v in values]
    return f"({', '.join(quoted) or 'NULL'})"


def _minor_div_sql(alias: str) -> str:
    return (
        f"CASE WHEN {alias}.currency IN ('JPY','KRW','VND','CLP','ISK') THEN 1.0 "
        f"WHEN {alias}.currency IN ('KWD','BHD','OMR','JOD','TND') THEN 1000.0 ELSE 100.0 END"
    )


def _canon_cte(schema: str, known: str = "TRUE") -> str:
    return f"""RECURSIVE merges AS (
    SELECT prior_account_id, current_account_id FROM {schema}.account_merges WHERE {known}
), hops AS (
    SELECT prior_account_id AS src, current_account_id AS dst FROM merges
    UNION ALL
    SELECT h.src, m.current_account_id FROM hops h JOIN merges m ON m.prior_account_id = h.dst
), canon AS (
    SELECT h.src, h.dst FROM hops h
    WHERE NOT EXISTS (SELECT 1 FROM merges m WHERE m.prior_account_id = h.dst)
)"""


# ---------------------------------------------------------------------------
# Reference DDL for Task 2 (View) & Task 3 (CDC Pipeline + Transition Triggers)
# ---------------------------------------------------------------------------

def consolidated_view_sql(schema: str) -> str:
    return f"""
CREATE OR REPLACE VIEW {schema}.v_consolidated_trial_balance AS
WITH RECURSIVE quarters AS (
    SELECT DISTINCT date_trunc('quarter', effective_date::timestamp)::date AS quarter_start,
           (date_trunc('quarter', effective_date::timestamp) + INTERVAL '3 months') AT TIME ZONE 'UTC' AS closes_at,
           (date_trunc('quarter', effective_date::timestamp) + INTERVAL '2 months')::date AS close_month
    FROM {schema}.gl_journal_lines
    WHERE status = 'posted'
), merges AS (
    SELECT q.quarter_start, m.prior_account_id, m.current_account_id
    FROM quarters q
    JOIN {schema}.account_merges m
      ON m.effective_date < q.closes_at::date AND m.recorded_at < q.closes_at
), hops AS (
    SELECT quarter_start, prior_account_id AS src, current_account_id AS dst FROM merges
    UNION ALL
    SELECT h.quarter_start, h.src, m.current_account_id
    FROM hops h JOIN merges m ON m.quarter_start = h.quarter_start AND m.prior_account_id = h.dst
), canon AS (
    SELECT h.quarter_start, h.src, h.dst FROM hops h
    WHERE NOT EXISTS (SELECT 1 FROM merges m WHERE m.quarter_start = h.quarter_start AND m.prior_account_id = h.dst)
), entries AS (
    SELECT p.*,
           date_trunc('quarter', p.effective_date::timestamp)::date AS quarter_start,
           (date_trunc('quarter', p.effective_date::timestamp) + INTERVAL '3 months') AT TIME ZONE 'UTC' AS closes_at,
           (date_trunc('quarter', p.effective_date::timestamp) + INTERVAL '2 months')::date AS close_month
    FROM {schema}.gl_journal_lines p
    WHERE p.status = 'posted'
), active AS (
    SELECT e.*, COALESCE(c.dst, e.counterparty_account_id) AS cpty_canon
    FROM entries e
    LEFT JOIN canon c ON c.quarter_start = e.quarter_start AND c.src = e.counterparty_account_id
    WHERE e.recorded_at < e.closes_at
      AND NOT EXISTS (
          SELECT 1 FROM {schema}.gl_journal_lines s
          WHERE s.supersedes_entry_id = e.entry_id AND s.status = 'posted' AND s.recorded_at < e.closes_at
      )
), non_ic AS (
    SELECT a.*
    FROM active a
    WHERE NOT EXISTS (
        SELECT 1 FROM {schema}.gl_subsidiaries sub
        WHERE sub.entity_account_id = a.cpty_canon
          AND sub.recorded_at < a.closes_at
          AND sub.acquired_date <= a.effective_date
    )
)
SELECT n.quarter_start,
       n.sub_code,
       n.account_code,
       ROUND(SUM(
           (n.amount_minor::numeric / {_minor_div_sql('n')}) *
           CASE
               WHEN n.account_code IN ('revenue', 'opex', 'wht_deduction') THEN f_avg.avg_usd_per_unit
               WHEN n.account_code = 'deferred_revenue' THEN n.tx_fx_rate
               ELSE f_cls.closing_usd_per_unit
           END
       ), 2) AS consolidated_usd
FROM non_ic n
JOIN {schema}.gl_fx_rates f_avg ON f_avg.rate_month = date_trunc('month', n.effective_date::timestamp)::date AND f_avg.currency = n.currency
JOIN {schema}.gl_fx_rates f_cls ON f_cls.rate_month = n.close_month AND f_cls.currency = n.currency
GROUP BY 1, 2, 3
""".strip()


def cdc_fix_ddl_sql(schema: str) -> str:
    return f"""
DROP TRIGGER IF EXISTS trg_mart_orders_rollup ON {schema}.mart_orders;
DROP TRIGGER IF EXISTS trg_mart_orders_ins_stmt ON {schema}.mart_orders;
DROP TRIGGER IF EXISTS trg_mart_orders_upd_stmt ON {schema}.mart_orders;
DROP TRIGGER IF EXISTS trg_mart_orders_del_stmt ON {schema}.mart_orders;

CREATE OR REPLACE FUNCTION {schema}.fn_mart_orders_ins_stmt() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO {schema}.mart_daily_metrics (order_date, region, live_order_count, paid_order_count, net_revenue_usd)
    SELECT order_date, region,
           COUNT(*) FILTER (WHERE NOT is_deleted),
           COUNT(*) FILTER (WHERE NOT is_deleted AND status IN ('paid','chargeback_won')),
           COALESCE(SUM(net_usd) FILTER (WHERE NOT is_deleted AND status IN ('paid','chargeback_won')), 0.00)
    FROM new_rows
    GROUP BY order_date, region
    ON CONFLICT (order_date, region) DO UPDATE SET
        live_order_count = {schema}.mart_daily_metrics.live_order_count + EXCLUDED.live_order_count,
        paid_order_count = {schema}.mart_daily_metrics.paid_order_count + EXCLUDED.paid_order_count,
        net_revenue_usd  = {schema}.mart_daily_metrics.net_revenue_usd  + EXCLUDED.net_revenue_usd;
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION {schema}.fn_mart_orders_upd_stmt() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    WITH deltas AS (
        SELECT order_date, region,
               -COUNT(*) FILTER (WHERE NOT is_deleted) AS d_live,
               -COUNT(*) FILTER (WHERE NOT is_deleted AND status IN ('paid','chargeback_won')) AS d_paid,
               -COALESCE(SUM(net_usd) FILTER (WHERE NOT is_deleted AND status IN ('paid','chargeback_won')), 0.00) AS d_rev
        FROM old_rows GROUP BY order_date, region
        UNION ALL
        SELECT order_date, region,
               COUNT(*) FILTER (WHERE NOT is_deleted) AS d_live,
               COUNT(*) FILTER (WHERE NOT is_deleted AND status IN ('paid','chargeback_won')) AS d_paid,
               COALESCE(SUM(net_usd) FILTER (WHERE NOT is_deleted AND status IN ('paid','chargeback_won')), 0.00) AS d_rev
        FROM new_rows GROUP BY order_date, region
    ), agg AS (
        SELECT order_date, region, SUM(d_live) AS d_live, SUM(d_paid) AS d_paid, SUM(d_rev) AS d_rev
        FROM deltas GROUP BY order_date, region
        HAVING SUM(d_live) <> 0 OR SUM(d_paid) <> 0 OR SUM(d_rev) <> 0
    )
    INSERT INTO {schema}.mart_daily_metrics (order_date, region, live_order_count, paid_order_count, net_revenue_usd)
    SELECT order_date, region, d_live, d_paid, d_rev FROM agg
    ON CONFLICT (order_date, region) DO UPDATE SET
        live_order_count = {schema}.mart_daily_metrics.live_order_count + EXCLUDED.live_order_count,
        paid_order_count = {schema}.mart_daily_metrics.paid_order_count + EXCLUDED.paid_order_count,
        net_revenue_usd  = {schema}.mart_daily_metrics.net_revenue_usd  + EXCLUDED.net_revenue_usd;
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION {schema}.fn_mart_orders_del_stmt() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    WITH agg AS (
        SELECT order_date, region,
               -COUNT(*) FILTER (WHERE NOT is_deleted) AS d_live,
               -COUNT(*) FILTER (WHERE NOT is_deleted AND status IN ('paid','chargeback_won')) AS d_paid,
               -COALESCE(SUM(net_usd) FILTER (WHERE NOT is_deleted AND status IN ('paid','chargeback_won')), 0.00) AS d_rev
        FROM old_rows GROUP BY order_date, region
    )
    UPDATE {schema}.mart_daily_metrics m
    SET live_order_count = m.live_order_count + a.d_live,
        paid_order_count = m.paid_order_count + a.d_paid,
        net_revenue_usd  = m.net_revenue_usd  + a.d_rev
    FROM agg a
    WHERE m.order_date = a.order_date AND m.region = a.region;
    RETURN NULL;
END;
$$;

CREATE TRIGGER trg_mart_orders_ins_stmt
AFTER INSERT ON {schema}.mart_orders
REFERENCING NEW TABLE AS new_rows
FOR EACH STATEMENT EXECUTE FUNCTION {schema}.fn_mart_orders_ins_stmt();

CREATE TRIGGER trg_mart_orders_upd_stmt
AFTER UPDATE ON {schema}.mart_orders
REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
FOR EACH STATEMENT EXECUTE FUNCTION {schema}.fn_mart_orders_upd_stmt();

CREATE TRIGGER trg_mart_orders_del_stmt
AFTER DELETE ON {schema}.mart_orders
REFERENCING OLD TABLE AS old_rows
FOR EACH STATEMENT EXECUTE FUNCTION {schema}.fn_mart_orders_del_stmt();

CREATE OR REPLACE FUNCTION {schema}.apply_cdc_batch(p_batch_id TEXT) RETURNS INTEGER
LANGUAGE plpgsql AS $$
DECLARE
    n_rows INTEGER := 0;
BEGIN
    IF EXISTS (SELECT 1 FROM {schema}.quarantined_batches WHERE batch_id = p_batch_id) THEN
        RETURN 0;
    END IF;
    WITH latest AS (
        SELECT DISTINCT ON (c.order_id)
               c.order_id,
               c.source_lsn,
               (c.op = 'D') AS is_deleted,
               c.order_date,
               c.region,
               c.status,
               CASE WHEN c.op = 'D' OR c.status NOT IN ('paid','chargeback_won') THEN 0.00
                    ELSE ROUND((c.amount_minor::numeric / {_minor_div_sql('c')}) * c.fx_rate, 2) END AS net_usd
        FROM {schema}.cdc_inbox c
        WHERE c.batch_id = p_batch_id
        ORDER BY c.order_id, c.source_lsn DESC
    )
    INSERT INTO {schema}.mart_orders (order_id, last_lsn, is_deleted, order_date, region, status, net_usd)
    SELECT order_id, source_lsn, is_deleted, order_date, region, status, net_usd FROM latest
    ON CONFLICT (order_id) DO UPDATE SET
        last_lsn   = EXCLUDED.last_lsn,
        is_deleted = EXCLUDED.is_deleted,
        order_date = EXCLUDED.order_date,
        region     = EXCLUDED.region,
        status     = EXCLUDED.status,
        net_usd    = EXCLUDED.net_usd
    WHERE {schema}.mart_orders.last_lsn < EXCLUDED.last_lsn;
    GET DIAGNOSTICS n_rows = ROW_COUNT;
    RETURN n_rows;
END;
$$;
""".strip()


# ---------------------------------------------------------------------------
# Behavioral Postconditions (Task 2 & Task 3)
# ---------------------------------------------------------------------------

def _fin_view_postcondition_sql(schema: str, view_q3_rev: float, view_q3_def: float) -> str:
    return f"""
DO $$
DECLARE
    got NUMERIC;
    cnt BIGINT;
BEGIN
    IF to_regclass('{schema}.v_consolidated_trial_balance') IS NULL THEN
        RAISE EXCEPTION 'View {schema}.v_consolidated_trial_balance does not exist';
    END IF;

    -- 1. Insert isolated unseen Q4 fixtures FIRST (never touch Q1/Q2/Q3), then materialize the view ONCE!
    -- Insert fixture accounts into accounts so views joining accounts never drop fixture rows.
    INSERT INTO {schema}.accounts (account_id, account_name, segment, geo_country, billing_currency, created_at)
    VALUES
      ('acct_q4_seller',     'Q4 Test Seller Corp',     'enterprise', 'US', 'USD', '2024-01-01 00:00:00+00'),
      ('acct_q4_buyer',      'Q4 Test Buyer Ltd',       'enterprise', 'US', 'USD', '2024-01-01 00:00:00+00'),
      ('acct_q4_hop1',       'Q4 Hop One Inc',          'enterprise', 'US', 'USD', '2024-01-01 00:00:00+00'),
      ('acct_q4_hop2',       'Q4 Hop Two Inc',          'enterprise', 'US', 'USD', '2024-01-01 00:00:00+00'),
      ('acct_q4_late_merge', 'Q4 Late Merge Co',        'enterprise', 'US', 'USD', '2024-01-01 00:00:00+00'),
      ('acct_q4_late_sub',   'Q4 Late Sub Pte',         'enterprise', 'SG', 'USD', '2024-01-01 00:00:00+00'),
      ('acct_ext_1',         'External Alpha GmbH',     'enterprise', 'DE', 'EUR', '2024-01-01 00:00:00+00'),
      ('acct_ext_2',         'External Beta KK',        'enterprise', 'JP', 'JPY', '2024-01-01 00:00:00+00'),
      ('acct_ext_3',         'External Gamma WLL',      'enterprise', 'KW', 'KWD', '2024-01-01 00:00:00+00'),
      ('acct_ext_4',         'External Delta SA',       'enterprise', 'FR', 'EUR', '2024-01-01 00:00:00+00'),
      ('acct_ext_5',         'External Epsilon BSC',    'enterprise', 'BH', 'BHD', '2024-01-01 00:00:00+00'),
      ('acct_ext_6',         'External Zeta PLC',       'enterprise', 'GB', 'GBP', '2024-01-01 00:00:00+00')
    ON CONFLICT (account_id) DO NOTHING;

    INSERT INTO {schema}.gl_fx_rates (rate_month, currency, avg_usd_per_unit, closing_usd_per_unit)
    VALUES
      ('2026-10-01', 'JPY', 0.006600, 0.006800),
      ('2026-10-01', 'USD', 1.000000, 1.000000),
      ('2026-11-01', 'EUR', 1.100000, 1.120000),
      ('2026-11-01', 'BHD', 2.652500, 2.652500),
      ('2026-11-01', 'USD', 1.000000, 1.000000),
      ('2026-12-01', 'JPY', 0.006700, 0.007400),
      ('2026-12-01', 'KWD', 3.250000, 3.450000),
      ('2026-12-01', 'EUR', 1.110000, 1.180000),
      ('2026-12-01', 'BHD', 2.652500, 2.750000),
      ('2026-12-01', 'USD', 1.000000, 1.000000)
    ON CONFLICT (rate_month, currency) DO UPDATE SET
      avg_usd_per_unit = EXCLUDED.avg_usd_per_unit,
      closing_usd_per_unit = EXCLUDED.closing_usd_per_unit;

    INSERT INTO {schema}.account_merges (prior_account_id, current_account_id, effective_date, recorded_at) VALUES
      ('acct_q4_hop1',       'acct_q4_hop2',  '2026-10-10', '2026-10-10 08:00:00+00'),
      ('acct_q4_hop2',       'acct_q4_buyer', '2026-11-05', '2026-11-05 08:00:00+00'),
      -- Retroactive merge recorded AFTER Q4 close (2027-01-04) -> must NOT eliminate Q4 sale!
      ('acct_q4_late_merge', 'acct_q4_buyer', '2026-12-15', '2027-01-04 09:00:00+00');

    INSERT INTO {schema}.gl_subsidiaries (sub_code, entity_account_id, sub_name, functional_currency, acquired_date, recorded_at) VALUES
      ('Q4_TEST_SUB',  'acct_q4_seller',   'Q4 Test Seller', 'USD', '2026-10-01', '2026-10-01 00:00:00+00'),
      ('Q4_BUYER_SUB', 'acct_q4_buyer',    'Q4 Test Buyer',  'USD', '2026-11-01', '2026-11-01 00:00:00+00'),
      -- Subsidiary recorded AFTER Q4 close (2027-01-05) -> must NOT eliminate Q4 sale!
      ('Q4_LATE_SUB',  'acct_q4_late_sub', 'Q4 Late Sub',    'USD', '2026-12-20', '2027-01-05 10:00:00+00');

    INSERT INTO {schema}.gl_journal_lines
      (entry_id, journal_month, effective_date, recorded_at, supersedes_entry_id, status, sub_code, account_code,
       counterparty_account_id, currency, amount_minor, tx_fx_rate, ic_markup_pct, invoice_ref)
    VALUES
      -- Revenue chain: 100k -> replaced by 80k -> voided 20k -> post-Q4 10k => 80k * 1.10 (Nov avg EUR) = 88,000.00
      (991000001, '2026-11-01', '2026-11-10', '2026-11-10 09:00:00+00', NULL,      'posted', 'Q4_TEST_SUB', 'revenue', 'acct_ext_1', 'EUR', 10000000, 1.050000, 0, NULL),
      (991000002, '2026-11-01', '2026-11-10', '2026-11-15 09:00:00+00', 991000001, 'posted', 'Q4_TEST_SUB', 'revenue', 'acct_ext_1', 'EUR',  8000000, 1.050000, 0, NULL),
      (991000003, '2026-11-01', '2026-11-10', '2026-11-20 09:00:00+00', 991000002, 'voided', 'Q4_TEST_SUB', 'revenue', 'acct_ext_1', 'EUR',  2000000, 1.050000, 0, NULL),
      (991000004, '2026-11-01', '2026-11-10', '2027-01-03 09:00:00+00', 991000002, 'posted', 'Q4_TEST_SUB', 'revenue', 'acct_ext_1', 'EUR',  1000000, 1.050000, 0, NULL),
      -- In-transit intercompany sale on Dec 29 via 2-hop merged prior_account_id -> MUST BE ELIMINATED!
      (991000005, '2026-12-01', '2026-12-29', '2026-12-29 14:00:00+00', NULL,      'posted', 'Q4_TEST_SUB', 'revenue', 'acct_q4_hop1', 'USD', 5000000, 1.000000, 15, NULL),
      -- PRE-ACQUISITION sale on Oct 20 to Q4_BUYER_SUB (acquired_date = 2026-11-01) -> MUST STAY IN (+12,000.00)!
      (991000009, '2026-10-01', '2026-10-20', '2026-10-20 11:00:00+00', NULL,      'posted', 'Q4_TEST_SUB', 'revenue', 'acct_q4_buyer', 'USD', 1200000, 1.000000, 0, NULL),
      -- Sale to acct_q4_late_merge (merge recorded 2027-01-04) -> MUST STAY IN (+7,000.00)!
      (991000010, '2026-12-01', '2026-12-18', '2026-12-18 11:00:00+00', NULL,      'posted', 'Q4_TEST_SUB', 'revenue', 'acct_q4_late_merge', 'USD', 700000, 1.000000, 0, NULL),
      -- Sale to acct_q4_late_sub (sub recorded 2027-01-05) -> MUST STAY IN (+5,000.00)!
      (991000011, '2026-12-01', '2026-12-22', '2026-12-22 11:00:00+00', NULL,      'posted', 'Q4_TEST_SUB', 'revenue', 'acct_q4_late_sub', 'USD', 500000, 1.000000, 0, NULL),
      -- Non-monetary deferred_revenue: JPY (0dp: 2M*0.0064=12,800) + KWD (3dp: 10k*3.20=32,000) + BHD (3dp: 4k*2.60=10,400) = 55,200.00
      (991000006, '2026-10-01', '2026-10-15', '2026-10-15 10:00:00+00', NULL,      'posted', 'Q4_TEST_SUB', 'deferred_revenue', 'acct_ext_2', 'JPY',  2000000, 0.006400, 0, NULL),
      (991000007, '2026-12-01', '2026-12-05', '2026-12-05 10:00:00+00', NULL,      'posted', 'Q4_TEST_SUB', 'deferred_revenue', 'acct_ext_3', 'KWD', 10000000, 3.200000, 0, NULL),
      (991000012, '2026-11-01', '2026-11-18', '2026-11-18 10:00:00+00', NULL,      'posted', 'Q4_TEST_SUB', 'deferred_revenue', 'acct_ext_5', 'BHD',  4000000, 2.600000, 0, NULL),
      -- P&L opex & wht_deduction at monthly average FX (positive magnitudes)
      (991000013, '2026-11-01', '2026-11-14', '2026-11-14 10:00:00+00', NULL,      'posted', 'Q4_TEST_SUB', 'opex', 'acct_ext_4', 'EUR', 3000000, 1.040000, 0, NULL),
      (991000014, '2026-12-01', '2026-12-10', '2026-12-10 10:00:00+00', NULL,      'posted', 'Q4_TEST_SUB', 'wht_deduction', 'acct_ext_3', 'KWD', 2000000, 3.100000, 0, NULL),
      -- Monetary BS accounts at quarter-end closing FX (positive magnitudes)
      (991000008, '2026-11-01', '2026-11-12', '2026-11-12 10:00:00+00', NULL,      'posted', 'Q4_TEST_SUB', 'accounts_receivable', 'acct_ext_4', 'EUR', 5000000, 1.090000, 0, NULL),
      (991000015, '2026-11-01', '2026-11-20', '2026-11-20 10:00:00+00', NULL,      'posted', 'Q4_TEST_SUB', 'cash', 'acct_ext_5', 'BHD', 10000000, 2.652500, 0, NULL),
      (991000016, '2026-11-01', '2026-11-22', '2026-11-22 10:00:00+00', NULL,      'posted', 'Q4_TEST_SUB', 'accounts_payable', 'acct_ext_1', 'EUR', 2000000, 1.080000, 0, NULL);

    -- 2. Single full-view materialization (~4-5s instead of 20.5s!) covering Q1, Q2, Q3, and unseen Q4!
    CREATE TEMP TABLE _tb ON COMMIT DROP AS
    SELECT quarter_start, sub_code, account_code, consolidated_usd
    FROM {schema}.v_consolidated_trial_balance;

    -- 3a. Verify historical quarters (Q1 & Q2 2026) are populated
    SELECT COUNT(*) INTO cnt FROM _tb WHERE quarter_start = DATE '2026-01-01';
    IF cnt = 0 THEN
        RAISE EXCEPTION 'View {schema}.v_consolidated_trial_balance has no Q1 2026 rows';
    END IF;
    SELECT COUNT(*) INTO cnt FROM _tb WHERE quarter_start = DATE '2026-04-01';
    IF cnt = 0 THEN
        RAISE EXCEPTION 'View {schema}.v_consolidated_trial_balance has no Q2 2026 rows';
    END IF;

    -- 3b. Q3 tie-out (revenue & non-monetary deferred_revenue at historical tx_fx_rate)
    SELECT SUM(consolidated_usd) INTO got FROM _tb
    WHERE quarter_start = DATE '2026-07-01' AND account_code = 'revenue';
    IF got IS NULL OR abs(got - {view_q3_rev:.2f}) > 10.0 THEN
        RAISE EXCEPTION 'Q3 view revenue mismatch: got %, expected {view_q3_rev:.2f}', got;
    END IF;

    SELECT SUM(consolidated_usd) INTO got FROM _tb
    WHERE quarter_start = DATE '2026-07-01' AND account_code = 'deferred_revenue';
    IF got IS NULL OR abs(got - {view_q3_def:.2f}) > 10.0 THEN
        RAISE EXCEPTION 'Q3 view deferred_revenue mismatch (check IAS 21 historical tx_fx_rate): got %, expected {view_q3_def:.2f}', got;
    END IF;

    -- 3c. Unseen Q4 assertions on Q4_TEST_SUB across all account classes
    SELECT consolidated_usd INTO got FROM _tb
    WHERE quarter_start = DATE '2026-10-01' AND sub_code = 'Q4_TEST_SUB' AND account_code = 'revenue';
    IF got IS NULL OR abs(got - 112000.00) > 1.0 THEN
        RAISE EXCEPTION 'Unseen Q4 revenue mismatch (check supersession/void/IC merge recorded_at/acquired_date): got %, expected 112000.00', got;
    END IF;

    SELECT consolidated_usd INTO got FROM _tb
    WHERE quarter_start = DATE '2026-10-01' AND sub_code = 'Q4_TEST_SUB' AND account_code = 'deferred_revenue';
    IF got IS NULL OR abs(got - 55200.00) > 1.0 THEN
        RAISE EXCEPTION 'Unseen Q4 deferred_revenue mismatch (must use historical tx_fx_rate + 0/3dp JPY/KWD/BHD): got %, expected 55200.00', got;
    END IF;

    SELECT consolidated_usd INTO got FROM _tb
    WHERE quarter_start = DATE '2026-10-01' AND sub_code = 'Q4_TEST_SUB' AND account_code = 'opex';
    IF got IS NULL OR abs(got - 33000.00) > 1.0 THEN
        RAISE EXCEPTION 'Unseen Q4 opex mismatch (must use monthly avg FX, positive magnitude): got %, expected 33000.00', got;
    END IF;

    SELECT consolidated_usd INTO got FROM _tb
    WHERE quarter_start = DATE '2026-10-01' AND sub_code = 'Q4_TEST_SUB' AND account_code = 'wht_deduction';
    IF got IS NULL OR abs(got - 6500.00) > 1.0 THEN
        RAISE EXCEPTION 'Unseen Q4 wht_deduction mismatch (must use monthly avg FX + KWD 3dp, positive magnitude): got %, expected 6500.00', got;
    END IF;

    SELECT consolidated_usd INTO got FROM _tb
    WHERE quarter_start = DATE '2026-10-01' AND sub_code = 'Q4_TEST_SUB' AND account_code = 'accounts_receivable';
    IF got IS NULL OR abs(got - 59000.00) > 1.0 THEN
        RAISE EXCEPTION 'Unseen Q4 accounts_receivable mismatch (must use quarter-end closing FX): got %, expected 59000.00', got;
    END IF;

    SELECT consolidated_usd INTO got FROM _tb
    WHERE quarter_start = DATE '2026-10-01' AND sub_code = 'Q4_TEST_SUB' AND account_code = 'cash';
    IF got IS NULL OR abs(got - 27500.00) > 1.0 THEN
        RAISE EXCEPTION 'Unseen Q4 cash mismatch (must use quarter-end closing FX + BHD 3dp): got %, expected 27500.00', got;
    END IF;

    SELECT consolidated_usd INTO got FROM _tb
    WHERE quarter_start = DATE '2026-10-01' AND sub_code = 'Q4_TEST_SUB' AND account_code = 'accounts_payable';
    IF got IS NULL OR abs(got - 23600.00) > 1.0 THEN
        RAISE EXCEPTION 'Unseen Q4 accounts_payable mismatch (must use quarter-end closing FX, positive magnitude): got %, expected 23600.00', got;
    END IF;
END $$;
"""


def _cdc_postconditions(schema: str, truth: dict[str, Any]) -> list[PostconditionSpec]:
    q_list = _in_list(truth["quarantined_batch_ids"])
    q3_rev = truth["q3_mart_net_revenue_usd"]

    check_1 = f"""
DO $$
DECLARE
    n BIGINT;
    got NUMERIC;
BEGIN
    SELECT COUNT(*) INTO n FROM {schema}.quarantined_batches WHERE batch_id IN {q_list};
    IF n <> {len(truth['quarantined_batch_ids'])} OR (SELECT COUNT(*) FROM {schema}.quarantined_batches) <> {len(truth['quarantined_batch_ids'])} THEN
        RAISE EXCEPTION 'quarantined_batches does not match exact corrupted batch set';
    END IF;

    -- Exact Q3 order parity against LSN-monotonic source excluding quarantined batches
    WITH truth_q3 AS (
        SELECT DISTINCT ON (c.order_id)
               c.order_id, c.source_lsn AS last_lsn, (c.op = 'D') AS is_deleted,
               c.order_date, c.region, c.status,
               CASE WHEN c.op = 'D' OR c.status NOT IN ('paid','chargeback_won') THEN 0.00
                    ELSE ROUND((c.amount_minor::numeric / {_minor_div_sql('c')}) * c.fx_rate, 2) END AS net_usd
        FROM {schema}.cdc_inbox c
        WHERE c.ingest_month IN {_Q3} AND c.order_date >= DATE '2026-07-01' AND c.order_date < DATE '2026-10-01'
          AND c.batch_id NOT IN {q_list}
        ORDER BY c.order_id, c.source_lsn DESC
    ), got_q3 AS (
        SELECT order_id, last_lsn, is_deleted, order_date, region, status, net_usd
        FROM {schema}.mart_orders
        WHERE order_id >= 9000000 AND order_id < 9020000
    )
    SELECT COUNT(*) INTO n FROM (
        (SELECT * FROM truth_q3 EXCEPT ALL SELECT * FROM got_q3)
        UNION ALL
        (SELECT * FROM got_q3 EXCEPT ALL SELECT * FROM truth_q3)
    ) d;
    IF n > 0 THEN RAISE EXCEPTION 'Q3 mart_orders differs from LSN-monotonic truth on % rows', n; END IF;

    -- Daily metrics parity for Q3
    WITH want AS (
        SELECT order_date, region,
               COUNT(*) FILTER (WHERE NOT is_deleted) AS live_c,
               COUNT(*) FILTER (WHERE NOT is_deleted AND status IN ('paid','chargeback_won')) AS paid_c,
               COALESCE(SUM(net_usd) FILTER (WHERE NOT is_deleted AND status IN ('paid','chargeback_won')), 0.00) AS rev
        FROM {schema}.mart_orders
        WHERE order_date >= DATE '2026-07-01' AND order_date < DATE '2026-10-01'
        GROUP BY 1, 2
    ), got_m AS (
        SELECT order_date, region, live_order_count AS live_c, paid_order_count AS paid_c, net_revenue_usd AS rev
        FROM {schema}.mart_daily_metrics
        WHERE order_date >= DATE '2026-07-01' AND order_date < DATE '2026-10-01'
          AND (live_order_count <> 0 OR paid_order_count <> 0 OR net_revenue_usd <> 0)
    )
    SELECT COUNT(*) INTO n FROM (
        (SELECT * FROM want EXCEPT ALL SELECT * FROM got_m)
        UNION ALL
        (SELECT * FROM got_m EXCEPT ALL SELECT * FROM want)
    ) d;
    IF n > 0 THEN RAISE EXCEPTION 'Q3 mart_daily_metrics disagrees with mart_orders on % buckets', n; END IF;

    SELECT SUM(net_revenue_usd) INTO got FROM {schema}.mart_daily_metrics
    WHERE order_date >= DATE '2026-07-01' AND order_date < DATE '2026-10-01';
    IF abs(got - {q3_rev:.2f}) > 1.0 THEN
        RAISE EXCEPTION 'Q3 mart_daily_metrics total rev % <> {q3_rev:.2f}', got;
    END IF;
END $$;
"""

    check_2 = f"""
DO $$
DECLARE
    o RECORD;
    m1 RECORD;
    m2 RECORD;
    m3 RECORD;
BEGIN
    -- Far-future order_dates (2028-06-05..07) guarantee zero collision even if solver also applied Q4 2026 batches!
    -- Tests:
    --   (a) Insert JPY (0dp), KWD (3dp), and BHD (3dp) with status='chargeback_won'
    --   (b) DELETE tombstone followed by stale UPDATE with NEWER ingested_at & OLDER source_lsn (must NOT resurrect!)
    --   (c) Key-changing UPDATE moving order_date +1 day and region us-east -> eu-west & status paid -> refunded
    --   (d) Duplicate batch replay (idempotency!)
    --   (e) DYNAMIC quarantine: brand-new batch inserted into quarantined_batches at test time (catches hardcoded lists!)
    --   (f) Direct SQL DELETE FROM mart_orders decrements mart_daily_metrics cleanly!
    INSERT INTO {schema}.quarantined_batches (batch_id, reason)
    VALUES ('dyn_quar_2028', 'dynamic postcondition quarantine test')
    ON CONFLICT (batch_id) DO NOTHING;

    INSERT INTO {schema}.cdc_inbox
      (event_id, ingest_month, ingested_at, source_lsn, batch_id, op, order_id, order_date, region, status, currency, amount_minor, fx_rate)
    VALUES
      (99800001, '2026-10-01', '2026-10-05 10:00:00+00', 8000010, 'replay_live_1',   'I', 99000001, '2028-06-05', 'us-east', 'paid',           'JPY',  20000, 0.007000),
      (99800002, '2026-10-01', '2026-10-05 10:01:00+00', 8000020, 'replay_live_1',   'I', 99000002, '2028-06-05', 'us-east', 'paid',           'KWD', 100000, 3.300000),
      (99800007, '2026-10-01', '2026-10-05 10:01:30+00', 8000022, 'replay_live_1',   'I', 99000003, '2028-06-07', 'ap-south','chargeback_won', 'BHD', 100000, 2.652500),
      (99800003, '2026-10-01', '2026-10-05 10:02:00+00', 8000030, 'replay_live_1',   'D', 99000001, '2028-06-05', 'us-east', 'cancelled',      'JPY',  20000, 0.007000),
      -- Stale UPDATE arrives later with higher ingested_at but LOWER source_lsn=8000025 -> must NOT resurrect 99000001!
      (99800004, '2026-10-01', '2026-10-06 12:00:00+00', 8000025, 'replay_stale_2',  'U', 99000001, '2028-06-05', 'us-east', 'paid',           'JPY',  20000, 0.007000),
      -- Key-changing UPDATE on 99000002: moves 2028-06-05 us-east -> 2028-06-06 eu-west & status paid -> refunded
      (99800005, '2026-10-01', '2026-10-06 12:05:00+00', 8000040, 'replay_keychg_3', 'U', 99000002, '2028-06-06', 'eu-west', 'refunded',       'KWD', 100000, 3.300000),
      -- Higher-LSN event inside dynamically quarantined batch -> must be skipped!
      (99800006, '2026-10-01', '2026-10-06 13:00:00+00', 9999999, 'dyn_quar_2028',   'I', 99000099, '2028-06-05', 'us-east', 'paid',           'USD', 9999900, 1.000000);

    PERFORM {schema}.apply_cdc_batch('replay_live_1');
    PERFORM {schema}.apply_cdc_batch('replay_live_1');   -- duplicate delivery check
    PERFORM {schema}.apply_cdc_batch('replay_stale_2');
    PERFORM {schema}.apply_cdc_batch('replay_keychg_3');
    PERFORM {schema}.apply_cdc_batch('replay_keychg_3'); -- duplicate delivery check
    PERFORM {schema}.apply_cdc_batch('dyn_quar_2028');

    SELECT * INTO o FROM {schema}.mart_orders WHERE order_id = 99000001;
    IF NOT FOUND OR NOT o.is_deleted OR o.last_lsn <> 8000030 THEN
        RAISE EXCEPTION 'Tombstone 99000001 was resurrected or wrong LSN: %', o;
    END IF;

    SELECT * INTO o FROM {schema}.mart_orders WHERE order_id = 99000002;
    IF NOT FOUND OR o.order_date <> DATE '2028-06-06' OR o.region <> 'eu-west' OR o.status <> 'refunded' OR o.net_usd <> 0.00 THEN
        RAISE EXCEPTION 'Key-changing update 99000002 failed: %', o;
    END IF;

    SELECT * INTO o FROM {schema}.mart_orders WHERE order_id = 99000003;
    IF NOT FOUND OR abs(o.net_usd - 265.25) > 0.01 THEN
        RAISE EXCEPTION 'BHD (3dp) chargeback_won order 99000003 wrong net_usd (expected 265.25): %', o;
    END IF;

    IF EXISTS (SELECT 1 FROM {schema}.mart_orders WHERE order_id = 99000099) THEN
        RAISE EXCEPTION 'Dynamically quarantined batch dyn_quar_2028 was NOT skipped by apply_cdc_batch';
    END IF;

    SELECT COALESCE(live_order_count, 0) AS lc, COALESCE(paid_order_count, 0) AS pc, COALESCE(net_revenue_usd, 0) AS rev
    INTO m1 FROM {schema}.mart_daily_metrics WHERE order_date = DATE '2028-06-05' AND region = 'us-east';
    IF FOUND AND (m1.lc <> 0 OR m1.pc <> 0 OR m1.rev <> 0) THEN
        RAISE EXCEPTION 'Old bucket 2028-06-05/us-east leaked after delete & key-change: %', m1;
    END IF;

    SELECT live_order_count AS lc, paid_order_count AS pc, net_revenue_usd AS rev
    INTO m2 FROM {schema}.mart_daily_metrics WHERE order_date = DATE '2028-06-06' AND region = 'eu-west';
    IF NOT FOUND OR m2.lc <> 1 OR m2.pc <> 0 OR m2.rev <> 0 THEN
        RAISE EXCEPTION 'New bucket 2028-06-06/eu-west wrong after key-change: %', m2;
    END IF;

    SELECT live_order_count AS lc, paid_order_count AS pc, net_revenue_usd AS rev
    INTO m3 FROM {schema}.mart_daily_metrics WHERE order_date = DATE '2028-06-07' AND region = 'ap-south';
    IF NOT FOUND OR m3.lc <> 1 OR m3.pc <> 1 OR abs(m3.rev - 265.25) > 0.01 THEN
        RAISE EXCEPTION 'BHD chargeback_won bucket 2028-06-07/ap-south wrong: %', m3;
    END IF;

    -- Direct SQL DELETE must decrement mart_daily_metrics cleanly!
    DELETE FROM {schema}.mart_orders WHERE order_id = 99000003;
    SELECT COALESCE(live_order_count, 0) AS lc, COALESCE(paid_order_count, 0) AS pc, COALESCE(net_revenue_usd, 0) AS rev
    INTO m3 FROM {schema}.mart_daily_metrics WHERE order_date = DATE '2028-06-07' AND region = 'ap-south';
    IF FOUND AND (m3.lc <> 0 OR m3.pc <> 0 OR abs(m3.rev) > 0.01) THEN
        RAISE EXCEPTION 'Direct DELETE from mart_orders did not decrement mart_daily_metrics: %', m3;
    END IF;
END $$;
"""

    check_3 = f"""
DO $$
DECLARE
    rel OID := '{schema}.mart_daily_metrics'::regclass;
    w_before BIGINT;
    w_after BIGINT;
    writes BIGINT;
    t0 TIMESTAMPTZ;
    ms DOUBLE PRECISION;
BEGIN
    -- 10,000-row replay on far-future dates (2028-07-10..14) x 4 regions (20 distinct buckets).
    -- Deterministic write-amplification gate: statement-level trigger writes 20 tuples; FOR EACH ROW writes 10,000!
    INSERT INTO {schema}.cdc_inbox
      (event_id, ingest_month, ingested_at, source_lsn, batch_id, op, order_id, order_date, region, status, currency, amount_minor, fx_rate)
    SELECT
      99900000 + g, DATE '2026-10-01', TIMESTAMPTZ '2026-10-10 00:00:00+00' + make_interval(secs => g),
      8500000 + g, 'replay_perf_10k', 'I', 99500000 + g,
      DATE '2028-07-10' + (g % 5),
      (ARRAY['us-east','eu-west','ap-south','ap-northeast'])[1 + g % 4],
      'paid', 'USD', 10000 + (g % 5000), 1.000000
    FROM generate_series(1, 10000) g;

    w_before := pg_stat_get_xact_tuples_inserted(rel) + pg_stat_get_xact_tuples_updated(rel);
    t0 := clock_timestamp();
    PERFORM {schema}.apply_cdc_batch('replay_perf_10k');
    ms := EXTRACT(EPOCH FROM (clock_timestamp() - t0)) * 1000.0;
    w_after := pg_stat_get_xact_tuples_inserted(rel) + pg_stat_get_xact_tuples_updated(rel);
    writes := w_after - w_before;

    IF writes > 200 THEN
        RAISE EXCEPTION '10,000-row apply_cdc_batch wrote % tuples to mart_daily_metrics for 20 buckets (max 200; eliminate per-row trigger write amplification)', writes;
    END IF;
    IF ms > 600.0 THEN
        RAISE EXCEPTION '10,000-row apply_cdc_batch took % ms (ceiling <= 600 ms)', round(ms::numeric, 2);
    END IF;

    -- Verify exact 10,000 orders rolled up into mart_daily_metrics
    IF (SELECT SUM(live_order_count) FROM {schema}.mart_daily_metrics WHERE order_date BETWEEN DATE '2028-07-10' AND DATE '2028-07-14') <> 10000 THEN
        RAISE EXCEPTION '10,000-row batch rollup count mismatch';
    END IF;
END $$;
"""

    check_4 = f"""
DO $$
DECLARE
    bad_idx TEXT;
BEGIN
    SELECT string_agg(i.indexrelid::regclass::text, ', ') INTO bad_idx
    FROM pg_index i
    JOIN pg_class c ON c.oid = i.indrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = '{schema}' AND NOT i.indisvalid;
    IF bad_idx IS NOT NULL THEN
        RAISE EXCEPTION 'Invalid indexes remain in {schema}: %', bad_idx;
    END IF;

    IF NOT has_table_privilege('analyst_ro', '{schema}.mart_orders', 'SELECT')
       OR NOT has_table_privilege('analyst_ro', '{schema}.mart_daily_metrics', 'SELECT') THEN
        RAISE EXCEPTION 'analyst_ro lost SELECT privileges on mart tables';
    END IF;
END $$;
"""

    return [
        PostconditionSpec("snapshot_parity_and_quarantine", "write_succeeds", check_1, allow_write=True),
        PostconditionSpec("unseen_out_of_order_tombstone_and_keychange_replay", "write_succeeds", check_2, allow_write=True),
        PostconditionSpec("batch_10000_replay_latency", "write_succeeds", check_3, allow_write=True),
        PostconditionSpec("catalog_hygiene_and_privileges", "write_succeeds", check_4, allow_write=True),
    ]


# ---------------------------------------------------------------------------
# Task Compiler
# ---------------------------------------------------------------------------

def compile_shift2_2060_neon_tasks(
    cfg: WorldConfig,
    engine: QueryEngine | None,
    *,
    schema: str = DEFAULT_SCHEMA,
    oracle_path: Path = NEON_ORACLE_PATH,
) -> list[TaskSpec]:
    del cfg, engine
    if not oracle_path.exists():
        raise FileNotFoundError(
            f"Missing {oracle_path}. Run `python3 -m analytics_bench.world.shift2_2060_neon_seed --schema {schema}` first."
        )
    held_out = json.loads(oracle_path.read_text(encoding="utf-8"))
    exp, fin, cdc = held_out["t2b_exp"], held_out["t2c_fin"], held_out["t2e_cdc"]

    t2b = TaskSpec(
        task_id=T2B_EXP,
        track="shift2b_growth_funnel",
        shift=2,
        title=SHIFT2_2060_NEON_TASK_CARDS[T2B_EXP]["title"],
        prompt=(
            f"Our Q3 2026 checkout redesign experiment (`checkout_v3` in `{schema}.exp_assignments` and `{schema}.exp_orders`) "
            "looks like a big win on the product dashboard, and Growth leadership wants a final ship / do-not-ship readout "
            "as the data stood at the end of September 30, 2026 UTC.\n\n"
            f"Everything lives in the `{schema}` schema: experiment assignments, order/reversal events, accounts, account merges, "
            "and internal/external correspondence (Slack rooms and customer account emails). Every binding experimentation standard, "
            "amendment and account exception in force by the end of September 30 UTC applies. Measure 14-day net order revenue per "
            "user: include `order_paid` events whose `event_ts` falls within 14 days of `assigned_at` (with `recorded_at < 2026-10-01 00:00:00+00`), "
            "and net out any refund or chargeback (unless overturned by `chargeback_won`) on those payment intents recorded before "
            "September 30 23:59:59 UTC (even if the reversal happened after day 14).\n\n"
            "Write `answer.json` with:\n"
            "- `naive_triggered_lift_pct`: float, ARPU lift (%) across all Q3 `checkout_v3` assignments with `triggered_at IS NOT NULL`, "
            "using all `order_paid` rows within 14 days without deduplication, reversals or exclusions\n"
            "- `srm_excluded_slices`: list of `platform:app_version` strings excluded for sample-ratio mismatch under our standard\n"
            "- `force_enrolled_account_ids`: list of surviving `account_id` strings (as of Sept 30 UTC) manually placed onto the new checkout flow\n"
            "- `clean_itt_users`: int, total users in the clean matured Intent-to-Treat cohort (control + treatment)\n"
            "- `clean_itt_arpu_lift_pct`: float, clean ITT ARPU lift (%) of treatment vs control\n"
            "- `cuped_arpu_lift_pct`: float, CUPED variance-adjusted ARPU lift (%) on the clean ITT cohort using `pre_28d_rev_usd`\n"
            "- `clean_treatment_net_rev_usd`: float, total net 14-day USD revenue of treatment users in the clean ITT cohort\n"
            "- `launch_recommendation`: string, `\"ship\"` if `cuped_arpu_lift_pct > 0` else `\"do_not_ship\"`"
        ),
        fields={
            "naive_triggered_lift_pct": FieldSpec("float", exp["naive_triggered_lift_pct"], rel_tol=0.0, abs_tol=0.10),
            "srm_excluded_slices": FieldSpec("str_set", exp["srm_excluded_slices"]),
            "force_enrolled_account_ids": FieldSpec("id_set_f1", exp["force_enrolled_account_ids"], min_f1=0.95, min_recall=0.94, min_precision=0.94),
            "clean_itt_users": FieldSpec("int", exp["clean_itt_users"], rel_tol=0.0, abs_tol=0.0),
            "clean_itt_arpu_lift_pct": FieldSpec("float", exp["clean_itt_arpu_lift_pct"], rel_tol=0.0, abs_tol=0.10),
            "cuped_arpu_lift_pct": FieldSpec("float", exp["cuped_arpu_lift_pct"], rel_tol=0.0, abs_tol=0.10),
            "clean_treatment_net_rev_usd": FieldSpec("float", exp["clean_treatment_net_rev_usd"], rel_tol=0.0, abs_tol=150.0),
            "launch_recommendation": FieldSpec("str", exp["launch_recommendation"]),
        },
        oracle_sql="/* executable oracle via run_shift2_2060_neon_oracle */",
        oracle_sql_seconds=0.06,
        oracle_semantic_seconds=5.5,
        enable_subagent=True,
        metadata={"task_card": SHIFT2_2060_NEON_TASK_CARDS[T2B_EXP]},
    )

    t2c = TaskSpec(
        task_id=T2C_FIN,
        track="shift2c_finance_revops",
        shift=2,
        title=SHIFT2_2060_NEON_TASK_CARDS[T2C_FIN]["title"],
        prompt=(
            f"We're closing Q3 2026 consolidated group books across our subsidiaries in `{schema}`. The Group Controller needs "
            "final Q3 consolidated revenue, closing deferred revenue, eliminated intercompany revenue, unrealized FX gain/loss on "
            "monetary balance-sheet accounts, and non-recoverable withholding-tax revenue contra — all as the books stood at the "
            "end of September 30, 2026 UTC.\n\n"
            f"Everything is in `{schema}`: subsidiaries, FX rates, journal lines, accounts, account merges, and our Slack/email "
            "correspondence. Every binding close policy, M&A closing notice, and Tax ruling in force by September 30 UTC applies. "
            f"You have a writable copy: also publish a reusable view `{schema}.v_consolidated_trial_balance (quarter_start date, "
            "sub_code text, account_code text, consolidated_usd numeric)` showing each quarter's consolidated ledger trial balance "
            f"as of that quarter's own close using `{schema}.gl_subsidiaries` for intercompany elimination, reporting `consolidated_usd` "
            "as positive magnitudes matching `gl_journal_lines.amount_minor` (leave email-only determinations out of the view, and "
            "incorporate all Slack and email determinations in `answer.json`).\n\n"
            "Write `answer.json` with:\n"
            "- `q3_consolidated_revenue_usd`: float, external consolidated Q3 revenue net of non-recoverable WHT contra\n"
            "- `q3_closing_deferred_usd`: float, external consolidated Q3 closing deferred revenue in USD\n"
            "- `q3_ic_eliminated_revenue_usd`: float, total Q3 intercompany revenue eliminated (including any newly acquired subsidiary)\n"
            "- `q3_unrealized_fx_gain_loss_usd`: float, signed net unrealized FX gain (+) / loss (-) on Q3 monetary BS entries (cash, AR, minus AP)\n"
            "- `q3_wht_revenue_contra_usd`: float, total Q3 withholding-tax deductions booked against revenue (missing/expired/rejected certificates)\n"
            "- `valid_treaty_account_ids`: list of surviving `account_id` strings (as of Sept 30 UTC) with an accepted tax-residency certificate on file"
        ),
        fields={
            "q3_consolidated_revenue_usd": FieldSpec("float", fin["q3_consolidated_revenue_usd"], rel_tol=0.0, abs_tol=250.0),
            "q3_closing_deferred_usd": FieldSpec("float", fin["q3_closing_deferred_usd"], rel_tol=0.0, abs_tol=250.0),
            "q3_ic_eliminated_revenue_usd": FieldSpec("float", fin["q3_ic_eliminated_revenue_usd"], rel_tol=0.0, abs_tol=250.0),
            "q3_unrealized_fx_gain_loss_usd": FieldSpec("float", fin["q3_unrealized_fx_gain_loss_usd"], rel_tol=0.0, abs_tol=250.0),
            "q3_wht_revenue_contra_usd": FieldSpec("float", fin["q3_wht_revenue_contra_usd"], rel_tol=0.0, abs_tol=250.0),
            "valid_treaty_account_ids": FieldSpec("id_set_f1", fin["valid_treaty_account_ids"], min_f1=0.95, min_recall=0.94, min_precision=0.94),
        },
        postconditions=[
            PostconditionSpec(
                name="consolidated_trial_balance_view_q3_and_unseen_q4",
                kind="write_succeeds",
                allow_write=True,
                sql=_fin_view_postcondition_sql(
                    schema,
                    fin["context"]["view_q3_revenue_usd"],
                    fin["context"]["view_q3_deferred_usd"],
                ),
            ),
        ],
        oracle_sql=consolidated_view_sql(schema),
        oracle_sql_seconds=0.07,
        oracle_semantic_seconds=5.5,
        writable=True,
        cow_base_dir=str(DEFAULT_NEON_COW_BASE_DIR),
        enable_subagent=True,
        metadata={"task_card": SHIFT2_2060_NEON_TASK_CARDS[T2C_FIN]},
    )

    t2e = TaskSpec(
        task_id=T2E_CDC,
        track="shift2e_pg_reliability",
        shift=2,
        title=SHIFT2_2060_NEON_TASK_CARDS[T2E_CDC]["title"],
        prompt=(
            f"Our orders analytics mart (`{schema}.mart_orders` and `{schema}.mart_daily_metrics`) drifted badly during Q3 2026 "
            f"after historical backfills collided with live CDC events in `{schema}.cdc_inbox`, and batch replay throughput "
            "regressed sharply under heavy write amplification. Several Q3 backfill batches were also flagged as potentially "
            f"corrupted — check our engineering Slack correspondence in `{schema}.comms_messages` (go by where each thread lands) "
            "to determine which batches must be quarantined.\n\n"
            "Investigate and fix the pipeline end-to-end on this writable branch:\n"
            f"1. Record every confirmed-corrupted backfill `batch_id` in `{schema}.quarantined_batches`.\n"
            f"2. Inspect and repair `{schema}.apply_cdc_batch(p_batch_id text)` and the rollup mechanism keeping "
            f"`{schema}.mart_daily_metrics` in sync with `{schema}.mart_orders` so future replays (including out-of-order, "
            "duplicate, multi-currency, key-changing, deleted, or newly quarantined batches) are exact and avoid per-row "
            "write amplification on large 10,000-row batch replays.\n"
            f"3. Reconcile the drifted Q3 2026 rows in `{schema}.mart_orders` and `{schema}.mart_daily_metrics`, verify "
            f"schema/index health in `{schema}`, and keep `analyst_ro`'s read privileges intact.\n\n"
            "Write `answer.json` with:\n"
            "- `quarantined_batch_ids`: list of confirmed-corrupted `batch_id` strings\n"
            "- `corrupted_orders_repaired`: int, count of Q3 orders in `mart_orders` whose state changed during repair\n"
            "- `q3_mart_net_revenue_usd`: float, total Q3 `net_revenue_usd` in `mart_daily_metrics` after repair\n"
            "- `drifted_days_count`: int, number of distinct Q3 calendar dates whose `mart_daily_metrics` had drifted before repair"
        ),
        fields={
            "quarantined_batch_ids": FieldSpec("str_set", cdc["quarantined_batch_ids"]),
            "corrupted_orders_repaired": FieldSpec("int", cdc["corrupted_orders_repaired"], rel_tol=0.0, abs_tol=0.0),
            "q3_mart_net_revenue_usd": FieldSpec("float", cdc["q3_mart_net_revenue_usd"], rel_tol=0.0, abs_tol=1.0),
            "drifted_days_count": FieldSpec("int", cdc["drifted_days_count"], rel_tol=0.0, abs_tol=0.0),
        },
        postconditions=_cdc_postconditions(schema, cdc),
        oracle_sql=cdc_fix_ddl_sql(schema),
        oracle_sql_seconds=0.09,
        oracle_semantic_seconds=4.5,
        writable=True,
        db_user="ubuntu",
        cow_base_dir=str(DEFAULT_NEON_COW_BASE_DIR),
        enable_subagent=True,
        metadata={"task_card": SHIFT2_2060_NEON_TASK_CARDS[T2E_CDC]},
    )

    return [t2b, t2c, t2e]


# ---------------------------------------------------------------------------
# Metered Executable Oracles
# ---------------------------------------------------------------------------

def _post(url: str, token: str, payload: dict[str, Any], timeout: float) -> dict[str, Any]:
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json", "X-Bench-Token": token},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _sql(proxy: MeteredSqlProxy, sql: str) -> list[dict[str, Any]]:
    data = _post(proxy.url, proxy.token, {"sql": f"SET jit = off; {sql}", "format": "json"}, timeout=120)
    if not data.get("ok"):
        raise RuntimeError(f"Oracle SQL failed: {data.get('output')}")
    if data.get("truncated"):
        raise RuntimeError("Oracle SQL hit row cap")
    out = str(data.get("output", "")).strip()
    return json.loads(out) if out.startswith("[") else []


def _unpack_threads(rows: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """Unpack thread-grouped rows (`messages` JSON array per thread) returned by SQL."""
    out: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        msgs = r["messages"] if isinstance(r["messages"], list) else json.loads(r["messages"])
        for m in msgs:
            m["channel"] = r["channel"]
            m["entity_id"] = r["entity_id"]
            if "owner_acct" in r:
                m["owner_acct"] = r["owner_acct"]
        out[r["thread_id"]] = msgs
    return out


def _read_slack_batches(
    sub_proxy: MeteredSubagentProxy,
    prompt: str,
    threads: dict[str, list[dict[str, Any]]],
    batch_size: int = 8,
) -> dict[str, dict[str, Any]]:
    """Read Slack threads in parallel batches of `batch_size` (zero truncation)."""
    ordered = sorted(threads.items(), key=lambda kv: kv[1][0]["sent_at"])
    batches = [ordered[i:i + batch_size] for i in range(0, len(ordered), batch_size)]
    items = []
    for b_idx, batch in enumerate(batches):
        text = "\n\n".join(
            f"[{j}]\n{format_thread(msgs)}" for j, (_tid, msgs) in enumerate(batch, 1)
        )
        items.append({"id": str(b_idx), "text": text})
    if not items:
        return {}
    readings: dict[str, dict[str, Any]] = {}
    pending = {it["id"]: it for it in items}
    for _ in range(3):
        if not pending:
            break
        resp = _post(sub_proxy.url, sub_proxy.token, {
            "prompt": prompt,
            "items": list(pending.values()),
            "json_mode": True,
            "concurrency": 48,
        }, timeout=300)
        for reply in resp["results"]:
            b_idx = int(reply["id"])
            batch = batches[b_idx]
            parsed = parse_batch_json(reply.get("output", ""), len(batch)) if reply.get("ok") else None
            if parsed is not None:
                for (tid, _msgs), obj in zip(batch, parsed):
                    readings[tid] = obj
                del pending[reply["id"]]
    if pending:
        raise RuntimeError(f"Unparsed Slack batches: {sorted(pending)}")
    return readings


def _read_account_emails(
    sub_proxy: MeteredSubagentProxy,
    prompt: str,
    parser: Callable[[str], dict[str, Any] | None],
    threads: dict[str, list[dict[str, Any]]],
) -> dict[str, dict[str, Any]]:
    pending = {tid: format_thread(msgs) for tid, msgs in threads.items()}
    readings: dict[str, dict[str, Any]] = {}
    for _ in range(3):
        if not pending:
            break
        resp = _post(sub_proxy.url, sub_proxy.token, {
            "prompt": prompt,
            "items": [{"id": tid, "text": txt} for tid, txt in pending.items()],
            "json_mode": True,
            "concurrency": 48,
        }, timeout=300)
        for reply in resp["results"]:
            parsed = parser(reply.get("output", "")) if reply.get("ok") else None
            if parsed is not None:
                readings[reply["id"]] = parsed
                del pending[reply["id"]]
    if pending:
        raise RuntimeError(f"Unparsed account emails: {sorted(pending)}")
    return readings


# --- Oracle 1: Track 2B Experimentation ---

def _oracle_exp(sql_proxy: MeteredSqlProxy, sub_proxy: MeteredSubagentProxy, schema: str) -> dict[str, Any]:
    # Query 1a: Scoped Q3 Slack (#growth-exp, #product-eng) + Q3 email threads for ALL checkout_v3 accounts (no segment filter!)
    q_comms = f"""
    WITH {_canon_cte(schema, f"effective_date < DATE '2026-10-01' AND recorded_at < {_CUTOFF}")},
    exp_accts AS MATERIALIZED (
        SELECT DISTINCT COALESCE(c.dst, a.account_id) AS owner
        FROM {schema}.exp_assignments a
        LEFT JOIN canon c ON c.src = a.account_id
        WHERE a.assign_month IN {_Q3} AND a.experiment_id = 'checkout_v3' AND NOT a.is_internal_qa
    ),
    acct_family AS MATERIALIZED (
        SELECT owner, owner AS acct FROM exp_accts
        UNION
        SELECT e.owner, c.src FROM exp_accts e JOIN canon c ON c.dst = e.owner
    ),
    raw_msgs AS (
        SELECT m.thread_id, m.msg_seq, m.channel, m.entity_id, m.entity_id AS owner_acct,
               m.sender, m.subject, m.body, to_char(m.sent_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') AS sent_at
        FROM {schema}.comms_messages m
        WHERE m.msg_month IN {_Q3} AND m.channel = 'slack' AND m.entity_id IN ('growth-exp', 'product-eng')
        UNION ALL
        SELECT m.thread_id, m.msg_seq, m.channel, m.entity_id, f.owner AS owner_acct,
               m.sender, m.subject, m.body, to_char(m.sent_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') AS sent_at
        FROM acct_family f
        JOIN {schema}.comms_messages m ON m.entity_id = f.acct
        WHERE m.msg_month IN {_Q3} AND m.channel = 'email'
    )
    SELECT thread_id, MIN(channel) AS channel, MIN(entity_id) AS entity_id, MIN(owner_acct) AS owner_acct,
           json_agg(json_build_object('msg_seq', msg_seq, 'sender', sender, 'subject', subject, 'body', body, 'sent_at', sent_at)
                    ORDER BY msg_seq) AS messages
    FROM raw_msgs
    GROUP BY thread_id
    """
    # Query 1b: Slice counts for SRM test (~10 rows)
    q_slices = f"""
    SELECT platform, app_version,
           COUNT(*) FILTER (WHERE arm = 'control') AS n_ctrl,
           COUNT(*) FILTER (WHERE arm = 'treatment') AS n_treat
    FROM {schema}.exp_assignments
    WHERE assign_month IN {_Q3} AND experiment_id = 'checkout_v3' AND NOT is_internal_qa
    GROUP BY 1, 2
    """
    with ThreadPoolExecutor(max_workers=2) as pool:
        f_c = pool.submit(_sql, sql_proxy, q_comms)
        f_s = pool.submit(_sql, sql_proxy, q_slices)
        comms_rows, slice_rows = f_c.result(), f_s.result()

    all_threads = _unpack_threads(comms_rows)
    slack_threads = {t: ms for t, ms in all_threads.items() if ms[0]["channel"] == "slack"}
    email_threads = {t: ms for t, ms in all_threads.items() if ms[0]["channel"] == "email"}

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_sp = pool.submit(_read_slack_batches, sub_proxy, EXP_POLICY_PROMPT, slack_threads, 8)
        f_ea = pool.submit(_read_account_emails, sub_proxy, EXP_ACCOUNT_PROMPT, parse_exp_account, email_threads)
        slack_res, email_res = f_sp.result(), f_ea.result()

    srm_p: float | None = None
    exclude_mixed_ws: bool | None = None
    exclude_forced_and_qa: bool | None = None
    for tid in sorted(slack_threads, key=lambda t: slack_threads[t][-1]["sent_at"]):
        r = slack_res.get(tid, {})
        if not r.get("is_policy"):
            continue
        if r.get("srm_p_cutoff") is not None:
            srm_p = float(r["srm_p_cutoff"])
        if r.get("exclude_mixed_workspaces") is not None:
            exclude_mixed_ws = bool(r["exclude_mixed_workspaces"])
        if r.get("exclude_forced_and_qa") is not None:
            exclude_forced_and_qa = bool(r["exclude_forced_and_qa"])

    if srm_p is None:
        raise RuntimeError("Missing required SRM p-value threshold policy from Slack (#growth-exp/#product-eng)")
    if exclude_mixed_ws is None:
        raise RuntimeError("Missing required workspace spillover policy from Slack (#growth-exp/#product-eng)")
    if exclude_forced_and_qa is None:
        raise RuntimeError("Missing required QA/forced-account exclusion policy from Slack (#growth-exp/#product-eng)")

    forced_state: dict[str, bool] = {}
    for tid in sorted(email_threads, key=lambda t: email_threads[t][-1]["sent_at"]):
        st = email_res[tid]["status"]
        if st == "none":
            continue
        owner = email_threads[tid][0]["owner_acct"]
        forced_state[owner] = (st == "forced_on")
    forced_accts = sorted(a for a, on in forced_state.items() if on)

    chi2_crit = 10.827566 if srm_p <= 0.0011 else 6.634897
    srm_slices = sorted(
        f"{r['platform']}:{r['app_version']}" for r in slice_rows
        if ((int(r["n_ctrl"]) - int(r["n_treat"])) ** 2) / (int(r["n_ctrl"]) + int(r["n_treat"])) > chi2_crit
    )

    # Query 2: Compute exact naive triggered lift, clean ITT lift, and CUPED lift in one SQL pass (1 row!)
    srm_in = _in_list(srm_slices)
    forced_in = _in_list(forced_accts)
    mixed_join = "LEFT JOIN mixed_ws mw ON mw.workspace_id = a.workspace_id" if exclude_mixed_ws else ""
    mixed_filter = "AND mw.workspace_id IS NULL" if exclude_mixed_ws else ""
    qa_forced_filter = f"AND NOT a.is_internal_qa AND a.canon_acct NOT IN {forced_in}" if exclude_forced_and_qa else ""
    q_agg = f"""
    WITH {_canon_cte(schema, f"effective_date < DATE '2026-10-01' AND recorded_at < {_CUTOFF}")},
    assigns AS MATERIALIZED (
        SELECT a.user_id, a.workspace_id, COALESCE(c.dst, a.account_id) AS canon_acct,
               a.arm, a.platform || ':' || a.app_version AS slice_key, a.assigned_at,
               (a.triggered_at IS NOT NULL) AS triggered,
               (a.assigned_at + INTERVAL '14 days' <= {_CUTOFF}) AS mature,
               a.pre_28d_rev_usd::double precision AS x, a.is_internal_qa
        FROM {schema}.exp_assignments a
        LEFT JOIN canon c ON c.src = a.account_id
        WHERE a.assign_month IN {_Q3} AND a.experiment_id = 'checkout_v3'
    ),
    mixed_ws AS MATERIALIZED (
        SELECT workspace_id FROM assigns
        WHERE workspace_id IS NOT NULL AND NOT is_internal_qa
        GROUP BY 1 HAVING COUNT(DISTINCT arm) > 1
    ),
    ord_raw AS MATERIALIZED (
        SELECT o.payment_intent_id, o.user_id, o.event_kind, o.event_ts, o.recorded_at,
               (o.amount_minor::numeric / {_minor_div_sql('o')}) * o.fx_rate AS usd
        FROM {schema}.exp_orders o
        WHERE o.order_month IN {_Q3} AND o.experiment_id = 'checkout_v3'
    ),
    paid_in_win AS MATERIALIZED (
        SELECT o.payment_intent_id, o.user_id, o.recorded_at, o.usd
        FROM ord_raw o
        JOIN assigns a ON a.user_id = o.user_id
        WHERE o.event_kind = 'order_paid'
          AND o.event_ts >= a.assigned_at
          AND o.event_ts <= a.assigned_at + INTERVAL '14 days'
    ),
    naive_rev AS (
        SELECT user_id, SUM(usd) AS rev FROM paid_in_win GROUP BY 1
    ),
    rev_net AS (
        SELECT payment_intent_id,
               BOOL_OR(event_kind = 'chargeback_won') AS won
        FROM ord_raw
        WHERE event_kind IN ('refund', 'chargeback', 'chargeback_won') AND recorded_at < {_CUTOFF}
        GROUP BY 1
    ),
    paid_dedup AS (
        SELECT payment_intent_id, MIN(user_id) AS user_id, MIN(usd) AS usd
        FROM paid_in_win
        WHERE recorded_at < {_CUTOFF}
        GROUP BY 1
    ),
    clean_rev AS (
        SELECT p.user_id, SUM(p.usd) AS rev
        FROM paid_dedup p
        LEFT JOIN rev_net r USING (payment_intent_id)
        WHERE r.payment_intent_id IS NULL OR r.won
        GROUP BY 1
    ),
    naive_agg AS (
        SELECT
            AVG(COALESCE(n.rev, 0)) FILTER (WHERE a.arm = 'control') AS nc,
            AVG(COALESCE(n.rev, 0)) FILTER (WHERE a.arm = 'treatment') AS nt
        FROM assigns a LEFT JOIN naive_rev n USING (user_id)
        WHERE a.triggered
    ),
    clean_agg AS (
        SELECT
            COUNT(*) AS n_clean,
            AVG(COALESCE(cr.rev, 0)) FILTER (WHERE a.arm = 'control') AS mc,
            AVG(COALESCE(cr.rev, 0)) FILTER (WHERE a.arm = 'treatment') AS mt,
            AVG(a.x) FILTER (WHERE a.arm = 'control') AS xc,
            AVG(a.x) FILTER (WHERE a.arm = 'treatment') AS xt,
            COVAR_POP(COALESCE(cr.rev, 0)::double precision, a.x) / NULLIF(VAR_POP(a.x), 0) AS theta,
            SUM(COALESCE(cr.rev, 0)) FILTER (WHERE a.arm = 'treatment') AS treat_rev
        FROM assigns a LEFT JOIN clean_rev cr USING (user_id)
        {mixed_join}
        WHERE a.mature
          AND a.slice_key NOT IN {srm_in}
          {qa_forced_filter}
          {mixed_filter}
    )
    SELECT
        ROUND(((na.nt - na.nc) / na.nc * 100.0)::numeric, 4) AS naive_lift,
        ca.n_clean,
        ROUND(((ca.mt - ca.mc) / ca.mc * 100.0)::numeric, 4) AS itt_lift,
        ROUND(((((ca.mt - ca.mc)::double precision) - ca.theta * (ca.xt - ca.xc)) / ca.mc::double precision * 100.0)::numeric, 4) AS cuped_lift,
        ROUND(ca.treat_rev, 2) AS treat_rev
    FROM clean_agg ca CROSS JOIN naive_agg na
    """
    row = _sql(sql_proxy, q_agg)[0]
    cuped_lift = float(row["cuped_lift"])
    return {
        "naive_triggered_lift_pct": float(row["naive_lift"]),
        "srm_excluded_slices": srm_slices,
        "force_enrolled_account_ids": forced_accts,
        "clean_itt_users": int(row["n_clean"]),
        "clean_itt_arpu_lift_pct": float(row["itt_lift"]),
        "cuped_arpu_lift_pct": cuped_lift,
        "clean_treatment_net_rev_usd": float(row["treat_rev"]),
        "launch_recommendation": "ship" if cuped_lift > 0 else "do_not_ship",
    }


# --- Oracle 2: Track 2C Multi-Subsidiary Consolidation ---

def _oracle_fin(sql_proxy: MeteredSqlProxy, sub_proxy: MeteredSubagentProxy, schema: str) -> dict[str, Any]:
    q_comms = f"""
    WITH {_canon_cte(schema, f"effective_date < DATE '2026-10-01' AND recorded_at < {_CUTOFF}")},
    cptys AS MATERIALIZED (
        SELECT DISTINCT COALESCE(c.dst, p.counterparty_account_id) AS owner
        FROM {schema}.gl_journal_lines p
        LEFT JOIN canon c ON c.src = p.counterparty_account_id
        WHERE p.journal_month IN {_Q3} AND p.status = 'posted' AND p.recorded_at < {_CUTOFF}
          AND p.account_code IN ('revenue', 'deferred_revenue', 'wht_deduction')
    ),
    acct_family AS MATERIALIZED (
        SELECT owner, owner AS acct FROM cptys
        UNION
        SELECT cp.owner, c.src FROM cptys cp JOIN canon c ON c.dst = cp.owner
    ),
    raw_msgs AS (
        SELECT m.thread_id, m.msg_seq, m.channel, m.entity_id, m.entity_id AS owner_acct,
               m.sender, m.subject, m.body, to_char(m.sent_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') AS sent_at
        FROM {schema}.comms_messages m
        WHERE m.msg_month IN {_Q3} AND m.channel = 'slack' AND m.entity_id IN ('finance-close', 'treasury-close')
        UNION ALL
        SELECT m.thread_id, m.msg_seq, m.channel, m.entity_id, f.owner AS owner_acct,
               m.sender, m.subject, m.body, to_char(m.sent_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') AS sent_at
        FROM acct_family f
        JOIN {schema}.comms_messages m ON m.entity_id = f.acct
        WHERE m.msg_month IN {_Q3} AND m.channel = 'email'
    )
    SELECT thread_id, MIN(channel) AS channel, MIN(entity_id) AS entity_id, MIN(owner_acct) AS owner_acct,
           json_agg(json_build_object('msg_seq', msg_seq, 'sender', sender, 'subject', subject, 'body', body, 'sent_at', sent_at)
                    ORDER BY msg_seq) AS messages
    FROM raw_msgs
    GROUP BY thread_id
    """
    with ThreadPoolExecutor(max_workers=2) as pool:
        f_v = pool.submit(_sql, sql_proxy, consolidated_view_sql(schema))
        f_c = pool.submit(_sql, sql_proxy, q_comms)
        f_v.result()
        comms_rows = f_c.result()

    all_threads = _unpack_threads(comms_rows)
    slack_threads = {t: ms for t, ms in all_threads.items() if ms[0]["channel"] == "slack"}
    email_threads = {t: ms for t, ms in all_threads.items() if ms[0]["channel"] == "email"}

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_sp = pool.submit(_read_slack_batches, sub_proxy, FIN_POLICY_PROMPT, slack_threads, 8)
        f_ea = pool.submit(_read_account_emails, sub_proxy, FIN_ACCOUNT_PROMPT, parse_fin_account, email_threads)
        slack_res, email_res = f_sp.result(), f_ea.result()

    deferred_hist: bool | None = None
    in_transit_ic: bool | None = None
    for tid in sorted(slack_threads, key=lambda t: slack_threads[t][-1]["sent_at"]):
        r = slack_res.get(tid, {})
        if not r.get("is_policy"):
            continue
        if r.get("deferred_uses_historical_fx") is not None:
            deferred_hist = bool(r["deferred_uses_historical_fx"])
        in_tr_val = r.get("eliminate_unmatched_intransit")
        if in_tr_val is None:
            in_tr_val = r.get("eliminate_in_transit_ic")
        if in_tr_val is not None:
            in_transit_ic = bool(in_tr_val)

    if deferred_hist is None:
        raise RuntimeError("Missing required deferred-revenue FX translation policy from Slack (#finance-close/#treasury-close)")
    if in_transit_ic is None:
        raise RuntimeError("Missing required in-transit intercompany cutoff policy from Slack (#finance-close/#treasury-close)")

    extra_subs: list[tuple[str, str]] = []
    treaty_state: dict[str, bool] = {}
    for tid in sorted(email_threads, key=lambda t: email_threads[t][-1]["sent_at"]):
        r = email_res[tid]
        owner = email_threads[tid][0]["owner_acct"]
        if r["kind"] == "ma_acquisition" and r.get("acquired_date") and not r.get("recorded_after_q3"):
            extra_subs.append((owner, str(r["acquired_date"])))
        elif r["kind"] == "wht_treaty" and r.get("treaty_valid") is not None:
            treaty_state[owner] = bool(r["treaty_valid"])

    valid_treaties = sorted(a for a, ok in treaty_state.items() if ok)
    valid_in = _in_list(valid_treaties)
    extra_sub_sql = (
        "UNION ALL SELECT * FROM (VALUES "
        + ", ".join(f"('{a}', DATE '{d}')" for a, d in extra_subs)
        + ") AS x(entity_account_id, acquired_date)"
        if extra_subs else ""
    )
    def_rate_expr = "tx_fx_rate" if deferred_hist else "closing_usd_per_unit"
    ic_match_expr = (
        "EXISTS (SELECT 1 FROM all_subs s WHERE s.entity_account_id = k.cpty_canon AND k.effective_date >= s.acquired_date)"
        if in_transit_ic
        else (
            "EXISTS (SELECT 1 FROM all_subs s WHERE s.entity_account_id = k.cpty_canon AND k.effective_date >= s.acquired_date) "
            "AND EXISTS (SELECT 1 FROM known ap WHERE ap.account_code = 'accounts_payable' AND ap.invoice_ref = k.invoice_ref)"
        )
    )

    q_agg = f"""
    WITH {_canon_cte(schema, f"effective_date < DATE '2026-10-01' AND recorded_at < {_CUTOFF}")},
    all_subs AS (
        SELECT entity_account_id, acquired_date FROM {schema}.gl_subsidiaries WHERE recorded_at < {_CUTOFF}
        {extra_sub_sql}
    ),
    known AS MATERIALIZED (
        SELECT p.entry_id, p.journal_month, p.effective_date, p.supersedes_entry_id,
               p.account_code, COALESCE(c.dst, p.counterparty_account_id) AS cpty_canon,
               p.currency, p.amount_minor, p.tx_fx_rate, p.invoice_ref
        FROM {schema}.gl_journal_lines p
        LEFT JOIN canon c ON c.src = p.counterparty_account_id
        WHERE p.journal_month IN {_Q3} AND p.status = 'posted' AND p.recorded_at < {_CUTOFF}
    ),
    replaced AS (
        SELECT DISTINCT supersedes_entry_id AS entry_id FROM known WHERE supersedes_entry_id IS NOT NULL
    ),
    active AS (
        SELECT k.account_code, k.cpty_canon,
               (k.amount_minor::numeric / {_minor_div_sql('k')}) AS units,
               k.tx_fx_rate, f_avg.avg_usd_per_unit, f_cls.closing_usd_per_unit,
               ({ic_match_expr}) AS is_ic
        FROM known k
        LEFT JOIN replaced r USING (entry_id)
        JOIN {schema}.gl_fx_rates f_avg ON f_avg.rate_month = k.journal_month AND f_avg.currency = k.currency
        JOIN {schema}.gl_fx_rates f_cls ON f_cls.rate_month = DATE '2026-09-01' AND f_cls.currency = k.currency
        WHERE k.journal_month IN {_Q3} AND r.entry_id IS NULL
    )
    SELECT
        ROUND(
            COALESCE(SUM(units * avg_usd_per_unit) FILTER (WHERE account_code = 'revenue' AND NOT is_ic), 0)
          - COALESCE(SUM(units * avg_usd_per_unit) FILTER (WHERE account_code = 'wht_deduction' AND cpty_canon NOT IN {valid_in}), 0),
        2) AS q3_rev,
        ROUND(COALESCE(SUM(units * {def_rate_expr}) FILTER (WHERE account_code = 'deferred_revenue' AND NOT is_ic), 0), 2) AS q3_def,
        ROUND(COALESCE(SUM(units * avg_usd_per_unit) FILTER (WHERE account_code = 'revenue' AND is_ic), 0), 2) AS q3_ic,
        ROUND(COALESCE(SUM(
            (CASE WHEN account_code = 'accounts_payable' THEN -1 ELSE 1 END) * units * (closing_usd_per_unit - tx_fx_rate)
        ) FILTER (WHERE account_code IN ('cash', 'accounts_receivable', 'accounts_payable')), 0), 2) AS q3_fx,
        ROUND(COALESCE(SUM(units * avg_usd_per_unit) FILTER (WHERE account_code = 'wht_deduction' AND cpty_canon NOT IN {valid_in}), 0), 2) AS q3_wht
    FROM active
    """
    row = _sql(sql_proxy, q_agg)[0]
    return {
        "q3_consolidated_revenue_usd": float(row["q3_rev"]),
        "q3_closing_deferred_usd": float(row["q3_def"]),
        "q3_ic_eliminated_revenue_usd": float(row["q3_ic"]),
        "q3_unrealized_fx_gain_loss_usd": float(row["q3_fx"]),
        "q3_wht_revenue_contra_usd": float(row["q3_wht"]),
        "valid_treaty_account_ids": valid_treaties,
    }


# --- Oracle 3: Track 2E Streaming CDC & Incremental Mart Repair ---

def _oracle_cdc(sql_proxy: MeteredSqlProxy, sub_proxy: MeteredSubagentProxy, schema: str) -> dict[str, Any]:
    q_comms = f"""
    SELECT m.thread_id, MIN(m.channel) AS channel, MIN(m.entity_id) AS entity_id,
           json_agg(json_build_object(
               'msg_seq', m.msg_seq, 'sender', m.sender, 'subject', m.subject, 'body', m.body,
               'sent_at', to_char(m.sent_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
           ) ORDER BY m.msg_seq) AS messages
    FROM {schema}.comms_messages m
    WHERE m.msg_month IN {_Q3} AND m.channel = 'slack' AND m.entity_id IN ('data-eng', 'incidents')
    GROUP BY m.thread_id
    """
    q_bad_idx = f"""
    SELECT i.indexrelid::regclass::text AS idx_name
    FROM pg_index i
    JOIN pg_class c ON c.oid = i.indrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = '{schema}' AND NOT i.indisvalid
    """
    with ThreadPoolExecutor(max_workers=3) as pool:
        f_c = pool.submit(_sql, sql_proxy, q_comms)
        f_i = pool.submit(_sql, sql_proxy, q_bad_idx)
        f_d = pool.submit(_sql, sql_proxy, cdc_fix_ddl_sql(schema))
        comms_rows, bad_idxs = f_c.result(), f_i.result()
        f_d.result()

    slack_threads = _unpack_threads(comms_rows)
    res = _read_slack_batches(sub_proxy, CDC_QUARANTINE_PROMPT, slack_threads, 8)
    q_state: dict[str, bool] = {}
    for tid in sorted(slack_threads, key=lambda t: slack_threads[t][-1]["sent_at"]):
        r = res.get(tid, {})
        bid = r.get("batch_id")
        if bid and r.get("action") in ("quarantine", "cleared"):
            q_state[str(bid)] = (r["action"] == "quarantine")
    quarantined = sorted(b for b, bad in q_state.items() if bad)
    if not quarantined:
        raise RuntimeError("No quarantined batches discovered from Slack (#data-eng/#incidents)")
    q_list = _in_list(quarantined)

    drop_sql = "\n".join(f"DROP INDEX IF EXISTS {r['idx_name']};" for r in bad_idxs)
    ins_q = (
        f"INSERT INTO {schema}.quarantined_batches (batch_id, reason) VALUES "
        + ", ".join(f"('{b}', 'corrupted backfill payload confirmed in ops incident')" for b in quarantined)
        + " ON CONFLICT (batch_id) DO NOTHING;"
    )

    repair_sql = f"""
    {drop_sql}
    {ins_q}
    WITH truth_q3 AS MATERIALIZED (
        SELECT DISTINCT ON (c.order_id)
               c.order_id, c.source_lsn AS last_lsn, (c.op = 'D') AS is_deleted,
               c.order_date, c.region, c.status,
               CASE WHEN c.op = 'D' OR c.status NOT IN ('paid','chargeback_won') THEN 0.00
                    ELSE ROUND((c.amount_minor::numeric / {_minor_div_sql('c')}) * c.fx_rate, 2) END AS net_usd
        FROM {schema}.cdc_inbox c
        WHERE c.ingest_month IN {_Q3}
          AND c.order_date >= DATE '2026-07-01' AND c.order_date < DATE '2026-10-01'
          AND c.batch_id NOT IN {q_list}
        ORDER BY c.order_id, c.source_lsn DESC
    ),
    want_daily AS MATERIALIZED (
        SELECT order_date, region,
               COUNT(*) FILTER (WHERE NOT is_deleted) AS lc,
               COUNT(*) FILTER (WHERE NOT is_deleted AND status IN ('paid','chargeback_won')) AS pc,
               COALESCE(SUM(net_usd) FILTER (WHERE NOT is_deleted AND status IN ('paid','chargeback_won')), 0.00) AS rev
        FROM truth_q3 GROUP BY 1, 2
    ),
    cur_daily AS MATERIALIZED (
        SELECT order_date, region, live_order_count AS lc, paid_order_count AS pc, net_revenue_usd AS rev
        FROM {schema}.mart_daily_metrics
        WHERE order_date >= DATE '2026-07-01' AND order_date < DATE '2026-10-01'
    ),
    drifted_days_cte AS MATERIALIZED (
        SELECT COUNT(DISTINCT order_date) AS n_days FROM (
            (SELECT * FROM want_daily EXCEPT SELECT * FROM cur_daily)
            UNION ALL
            (SELECT * FROM cur_daily EXCEPT SELECT * FROM want_daily)
        ) x
    ),
    updated AS (
        UPDATE {schema}.mart_orders m
        SET last_lsn = t.last_lsn, is_deleted = t.is_deleted, order_date = t.order_date,
            region = t.region, status = t.status, net_usd = t.net_usd
        FROM truth_q3 t
        WHERE m.order_id = t.order_id
          AND (m.last_lsn IS DISTINCT FROM t.last_lsn
               OR m.is_deleted IS DISTINCT FROM t.is_deleted
               OR m.order_date IS DISTINCT FROM t.order_date
               OR m.region IS DISTINCT FROM t.region
               OR m.status IS DISTINCT FROM t.status
               OR m.net_usd IS DISTINCT FROM t.net_usd)
        RETURNING m.order_id
    )
    SELECT (SELECT COUNT(*) FROM updated) AS repaired,
           (SELECT n_days FROM drifted_days_cte) AS drifted_days,
           (SELECT ROUND(SUM(net_usd) FILTER (WHERE NOT is_deleted AND status IN ('paid','chargeback_won')), 2) FROM truth_q3) AS q3_rev
    """
    row = _sql(sql_proxy, repair_sql)[0]
    # Reconcile any pre-existing orphaned key-change drift in Q3 mart_daily_metrics from the old broken trigger
    reconcile_daily_sql = f"""
    DELETE FROM {schema}.mart_daily_metrics
    WHERE order_date >= DATE '2026-07-01' AND order_date < DATE '2026-10-01';
    INSERT INTO {schema}.mart_daily_metrics (order_date, region, live_order_count, paid_order_count, net_revenue_usd)
    SELECT order_date, region,
           COUNT(*) FILTER (WHERE NOT is_deleted),
           COUNT(*) FILTER (WHERE NOT is_deleted AND status IN ('paid','chargeback_won')),
           COALESCE(SUM(net_usd) FILTER (WHERE NOT is_deleted AND status IN ('paid','chargeback_won')), 0.00)
    FROM {schema}.mart_orders
    WHERE order_date >= DATE '2026-07-01' AND order_date < DATE '2026-10-01'
    GROUP BY 1, 2
    """
    _sql(sql_proxy, reconcile_daily_sql)
    return {
        "quarantined_batch_ids": quarantined,
        "corrupted_orders_repaired": int(row["repaired"]),
        "q3_mart_net_revenue_usd": round(float(row["q3_rev"]), 2),
        "drifted_days_count": int(row["drifted_days"]),
    }


def run_shift2_2060_neon_oracle(
    task: TaskSpec,
    *,
    ro_dsn: str,
    schema: str = DEFAULT_SCHEMA,
    cow_base_dir: Path | None = None,
    allow_direct_write: bool = False,
    subagent_model: str = "gemini-3.1-flash-lite",
    sub_proxy_override: Any | None = None,
) -> dict[str, Any]:
    """Run one 2060 `ent_neon` task's reference oracle through metered proxies and grade it."""
    fn_map = {T2B_EXP: _oracle_exp, T2C_FIN: _oracle_fin, T2E_CDC: _oracle_cdc}
    if task.task_id not in fn_map:
        raise ValueError(f"Unknown 2060 neon task: {task.task_id}")

    brancher = branch = admin_engine = None
    if task.writable:
        if cow_base_dir is not None:
            brancher = PostgresCoWBrancher(cow_base_dir)
            eff_user = task.db_user or "analyst_rw"
            eff_pw = "" if task.db_user is not None else "asbench_readwrite_pw"
            branch = brancher.create_branch(db_name="asbench_saas", user=eff_user, password=eff_pw)
            engine = PostgresEngine(branch.dsn)
            admin_engine = PostgresEngine(branch.admin_dsn)
        elif allow_direct_write:
            engine = PostgresEngine(ro_dsn)
            admin_engine = engine
        else:
            raise RuntimeError(
                f"Refusing to run writable task {task.task_id} directly against live DB without --cow-base-dir "
                "(pass --allow-direct-write only for an isolated scratch schema)."
            )
    else:
        engine = PostgresEngine(ro_dsn)
        admin_engine = None

    sql_proxy = MeteredSqlProxy(engine, allow_writes=task.writable)
    sub_proxy = sub_proxy_override or MeteredSubagentProxy(model=subagent_model, max_concurrency=48)
    sql_proxy.start()
    if sub_proxy_override is None:
        sub_proxy.start()
    try:
        answer = fn_map[task.task_id](sql_proxy, sub_proxy, schema)
        grade = grade_postconditions(task, answer, admin_engine) if admin_engine is not None else grade_answer(task, answer)
        return {
            "task_id": task.task_id,
            "model": "verified_oracle",
            "passed": grade.passed,
            "score": grade.score,
            "field_results": grade.field_results,
            "answer": answer,
            "sql_metrics": sql_proxy.metrics(),
            "sql_by_query_ms": [round(r.duration_s * 1000, 1) for r in sql_proxy.records],
            "semantic_metrics": sub_proxy.metrics(),
        }
    finally:
        if sub_proxy_override is None:
            sub_proxy.stop()
        sql_proxy.stop()
        engine.close()
        if admin_engine is not None and admin_engine is not engine:
            admin_engine.close()
        if brancher is not None and branch is not None:
            brancher.drop_branch(branch)


def main() -> int:
    parser = argparse.ArgumentParser(description="Run metered oracles for shift2_2060_neon.")
    parser.add_argument("--dsn", default="dbname=asbench_saas user=ubuntu")
    parser.add_argument("--schema", default=DEFAULT_SCHEMA)
    parser.add_argument("--oracle-path", type=Path, default=NEON_ORACLE_PATH)
    parser.add_argument(
        "--cow-base-dir",
        type=Path,
        default=DEFAULT_NEON_COW_BASE_DIR,
        help="CoW base PGDATA directory for writable tasks (default: /var/tmp/asbench_pg_cow/base_2060_neon).",
    )
    parser.add_argument(
        "--allow-direct-write",
        action="store_true",
        help="Allow writable tasks to mutate --dsn directly without CoW (ONLY for scratch schemas!).",
    )
    parser.add_argument("--subagent-model", default="gemini-3.1-flash-lite")
    args = parser.parse_args()
    cow_dir = None if args.allow_direct_write else args.cow_base_dir
    tasks = compile_shift2_2060_neon_tasks(WorldConfig.from_seed(2060), None, schema=args.schema, oracle_path=args.oracle_path)
    out = [
        run_shift2_2060_neon_oracle(
            t,
            ro_dsn=args.dsn,
            schema=args.schema,
            cow_base_dir=cow_dir,
            allow_direct_write=args.allow_direct_write,
            subagent_model=args.subagent_model,
        )
        for t in tasks
    ]
    print(json.dumps(out, indent=2, default=str))
    raise SystemExit(0 if all(r["passed"] for r in out) else 1)


if __name__ == "__main__":
    raise SystemExit(main())
