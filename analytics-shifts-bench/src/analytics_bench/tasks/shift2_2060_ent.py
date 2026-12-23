"""Three closed-loop tasks over the shared `ent` warehouse (Tracks 2B, 2C and 2D).

Each one needs SQL to find the right negotiation threads, a semantic pass to read their final terms,
and SQL again to check the conditions those terms depend on. Later email threads can overrule a
negotiation, whether they are filed under the deal or under the other company's account, and general rules
set in internal chat apply on top. The reference oracles run that loop
through the same metered proxies the agents use and never read the held-out answers.

Run all three oracles: `python3 -m analytics_bench.tasks.shift2_2060_ent`
"""

from __future__ import annotations

import argparse
import json
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable, Iterable

from analytics_bench.engines.base import QueryEngine
from analytics_bench.engines.postgres import DEFAULT_COW_BASE_DIR, PostgresCoWBrancher, PostgresEngine
from analytics_bench.harness.sql_proxy import MeteredSqlProxy
from analytics_bench.harness.subagent_proxy import MeteredSubagentProxy
from analytics_bench.tasks.spec import FieldSpec, PostconditionSpec, TaskSpec, grade_answer, grade_postconditions
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.shift2_2060_ent_seed import (
    ACCOUNT_RULING_PROMPTS,
    ENT_ORACLE_PATH,
    HOUSE_RULE_PROMPTS,
    RULING_PROMPTS,
    THREAD_EXTRACTION_PROMPTS,
    format_thread,
    parse_account_ruling,
    parse_house_rule,
    parse_ruling,
    parse_thread_terms,
)

T2B = "s2_2060_t2b_simpson_mixshift_rebate_loop"
T2C = "s2_2060_t2c_bitemporal_asc606_sideletter_close"
T2D = "s2_2060_t2d_supply_tariff_sla_cascade"

SHIFT2_2060_ENT_TASK_CARDS: dict[str, dict[str, Any]] = {
    T2B: {
        "task_id": T2B,
        "title": "Why Did Paid Trial Conversion and ROAS Fall in Q3?",
        "schemas": ["ent"],
        "writable_cow": False,
        "parametric_hops": [
            "Right-censoring: only trials whose 14-day window closed by the cutoff belong in the rate",
            "Trial and first payment sit on different account ids after a consolidation, sometimes through a chain; consolidations booked in October were not yet known at the cutoff",
            "Mix shift: every geo x tier segment holds up while the pooled rate falls",
            "Repeated and reversed payments do not count, and may decide whether a credit's condition is met",
            "Spend and payments in local currencies with different minor units",
            "Final terms per partner thread, with conditions that only the ledger can settle",
            "Finance emails, sometimes several in a row, some filed under the partner's account instead of the campaign",
            "A general limit that was tightened twice for later settlements, the last time in plain words in another chat room",
        ],
        "deliverable_keys": [
            "matured_14d_conversion_pct", "naive_uncensored_conversion_pct", "mix_adjusted_conversion_pct", "migrated_converted_trials",
            "net_q3_ad_spend_usd", "reconciled_net_roas", "total_valid_rebate_usd", "valid_rebate_thread_ids", "primary_driver_campaign_code",
        ],
    },
    T2C: {
        "task_id": T2C,
        "title": "Q3 Revenue and Deferred Close with Side Letters (Writable CoW)",
        "schemas": ["ent"],
        "writable_cow": True,
        "parametric_hops": [
            "Effective date versus recorded date, with replacement chains that cross the close",
            "A voided replacement leaves the entry it names in force",
            "ISO 4217 minor units (none for JPY, three for KWD and BHD)",
            "Catch-up versus prospective treatment of a contract modification",
            "Side-letter conditions settled by receipts and seat snapshots on the surviving account, as known at the close, with invoices paid in parts",
            "Decisions by the CFO's office, some of them reversed and some filed under the customer's account of either name",
            "A booking rule that was replaced twice before the close, the last time in plain words in another chat room",
            "Reusable view tested on unseen Q4 replacement chains and a three-step consolidation",
        ],
        "deliverable_keys": [
            "q3_recognized_revenue_usd", "q3_closing_deferred_usd", "sideletter_net_adjustment_usd", "superseded_restatement_usd",
            "valid_sideletter_thread_ids",
        ],
    },
    T2D: {
        "task_id": T2D,
        "title": "Late-Shipment Credit Liability and Carrier Recovery",
        "schemas": ["ent"],
        "writable_cow": False,
        "parametric_hops": [
            "Incoterms 2020: the seller carries delivery risk to destination only under DAP, DPU and DDP",
            "UN/LOCODE country prefixes separate international from domestic lanes",
            "Lateness in calendar days at the destination, not in UTC",
            "Corrected carrier notices arrive as new rows for the same booking and replace the earlier one",
            "General policies on strike days and late customs documents, set in internal chat, one of them tightened later in another room",
            "Final split, waiver or cap per thread, with conditions on documents, port or HS heading",
            "Decisions by the claims team on settlements already reached, some of them reversed and some filed under the customer's account",
        ],
        "deliverable_keys": [
            "seller_risk_late_shipments", "gross_sla_liability_usd", "carrier_recovery_usd", "net_seller_borne_penalty_usd",
            "active_waiver_or_split_thread_ids",
        ],
    },
}


# ---------------------------------------------------------------------------
# Oracle SQL
# ---------------------------------------------------------------------------

_Q3 = "('2026-07-01', '2026-08-01', '2026-09-01')"
# A replacement can carry a later accounting month than the entry it replaces. Listing the months, rather
# than using a range, lets the composite index seek on the column after posting_month.
_Q3_AND_Q4 = "('2026-07-01', '2026-08-01', '2026-09-01', '2026-10-01', '2026-11-01', '2026-12-01')"
_CUTOFF = "TIMESTAMPTZ '2026-10-01 00:00:00+00'"
_PAID = "('paid_search', 'paid_social', 'partner')"

def _canon(known: str = "TRUE") -> str:
    """Every retired account id mapped to the id that survives, using the consolidations that match `known`."""
    return f"""RECURSIVE merges AS (
    SELECT prior_account_id, current_account_id FROM ent.account_merges WHERE {known}
), hops AS (
    SELECT prior_account_id AS src, current_account_id AS dst FROM merges
    UNION ALL
    SELECT h.src, m.current_account_id FROM hops h JOIN merges m ON m.prior_account_id = h.dst
), canon AS (
    SELECT h.src, h.dst FROM hops h
    WHERE NOT EXISTS (SELECT 1 FROM merges m WHERE m.prior_account_id = h.dst)
)"""


_CANON = _canon()


def _usd(alias: str, rate: str) -> str:
    """ISO 4217 minor units to USD."""
    return (
        f"{alias}.amount_minor / CASE WHEN {alias}.currency IN ('JPY', 'KRW', 'VND', 'CLP', 'ISK') THEN 1.0 "
        f"WHEN {alias}.currency IN ('KWD', 'BHD', 'OMR', 'JOD', 'TND') THEN 1000.0 ELSE 100.0 END * {rate}"
    )


# A consolidation that was not on record by the cutoff leaves two customers, so a payment of one is not a conversion of the other.
# A payment sent twice keeps its session_key. It counts once, unless its last reversal event took it back.
_COHORT = f"""{_canon(f"effective_date < DATE '2026-10-01' AND recorded_at < {_CUTOFF}")}, trials AS (
    SELECT COALESCE(c.dst, e.account_id) AS owner, e.account_id, e.event_ts, e.campaign_code, e.geo_country, e.plan_tier
    FROM ent.events_ledger e LEFT JOIN canon c ON c.src = e.account_id
    WHERE e.event_month IN {_Q3} AND e.event_kind = 'trial_start' AND e.channel IN {_PAID}
), reversals AS (
    SELECT DISTINCT ON (session_key) session_key, event_kind FROM ent.events_ledger
    WHERE event_month IN {_Q3} AND event_kind IN ('payment_refund', 'chargeback', 'chargeback_won') AND channel = 'billing'
    ORDER BY session_key, event_ts DESC
), payments AS (
    SELECT DISTINCT ON (e.session_key) COALESCE(c.dst, e.account_id) AS owner, e.account_id, e.event_ts, {_usd('e', 'f.usd_per_unit')} AS usd
    FROM ent.events_ledger e
    JOIN ent.fx_rates f ON f.rate_month = e.event_month AND f.currency = e.currency
    LEFT JOIN canon c ON c.src = e.account_id
    WHERE e.event_month IN {_Q3} AND e.event_kind = 'paid_convert' AND e.channel = 'billing'
      AND e.session_key NOT IN (SELECT session_key FROM reversals WHERE event_kind <> 'chargeback_won')
    ORDER BY e.session_key, e.event_ts
), cohort AS (
    SELECT t.*, t.event_ts + INTERVAL '14 days' <= {_CUTOFF} AS mature, p.account_id AS payer, p.usd
    FROM trials t
    LEFT JOIN payments p ON p.owner = t.owner AND p.event_ts >= t.event_ts AND p.event_ts <= t.event_ts + INTERVAL '14 days'
)"""

_GROWTH_COHORT_SQL = f"""
WITH {_COHORT}
SELECT campaign_code, geo_country, plan_tier,
       COUNT(*) AS trials, COUNT(payer) AS paid, COALESCE(SUM(usd), 0) AS revenue_usd,
       COUNT(*) FILTER (WHERE mature) AS mature, COUNT(payer) FILTER (WHERE mature) AS mature_paid,
       COUNT(*) FILTER (WHERE mature AND payer <> account_id) AS moved
FROM cohort GROUP BY GROUPING SETS ((campaign_code), (geo_country, plan_tier))
"""

_GROWTH_PRIOR_MIX_SQL = f"""
SELECT geo_country, plan_tier, COUNT(*) AS trials
FROM ent.events_ledger
WHERE event_month IN ('2026-04-01', '2026-05-01', '2026-06-01') AND event_kind = 'trial_start' AND channel IN {_PAID}
GROUP BY 1, 2
"""

_GROWTH_SPEND_SQL = f"""
SELECT e.campaign_code, SUM({_usd('e', 'f.usd_per_unit')}) AS spend_usd
FROM ent.events_ledger e JOIN ent.fx_rates f ON f.rate_month = e.event_month AND f.currency = e.currency
WHERE e.event_month IN {_Q3} AND e.event_kind = 'ad_spend' AND e.channel IN {_PAID}
GROUP BY 1
"""

_THREAD_COLUMNS = "m.thread_id, m.msg_seq, m.channel, m.entity_id, m.sender, m.subject, m.body, to_char(m.sent_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') AS sent_at"

_DISPUTES_SQL = f"""
SELECT DISTINCT campaign_code, account_id FROM ent.events_ledger
WHERE event_month IN {_Q3} AND event_kind = 'spend_dispute' AND channel = 'partner'
  AND attrs_json::json ->> 'statement_month' IN ('2026-07', '2026-08', '2026-09')
"""


def _growth_clicks_sql(campaigns: list[str]) -> str:
    return f"""
SELECT campaign_code, COUNT(*) FILTER (WHERE event_kind = 'ad_click') AS clicks, COUNT(*) FILTER (WHERE event_kind = 'ivt_flag') AS invalid_clicks
FROM ent.events_ledger
WHERE event_month IN {_Q3} AND event_kind IN ('ad_click', 'ivt_flag') AND channel = 'partner' AND campaign_code IN {_in_list(campaigns)}
GROUP BY 1
"""


_FINANCE_CLOSE_SQL = f"""
WITH known AS MATERIALIZED (
    SELECT p.posting_id, p.posting_month, p.supersedes_posting_id, p.account_id, p.contract_id, p.posting_type, p.currency, p.thread_ref, {_usd('p', 'p.fx_rate')} AS usd
    FROM ent.ledger_postings p
    WHERE p.posting_month IN {_Q3_AND_Q4} AND p.posting_type IN ('deferred_open', 'deferred_billing', 'revenue_recognized', 'amendment_memo')
      AND p.status = 'posted' AND p.recorded_at < {_CUTOFF}
), replaced AS (
    SELECT DISTINCT supersedes_posting_id AS posting_id FROM known WHERE supersedes_posting_id IS NOT NULL
), entries AS MATERIALIZED (
    SELECT k.account_id, k.contract_id, k.posting_type, k.currency, k.thread_ref, k.usd, r.posting_id IS NOT NULL AS replaced
    FROM known k LEFT JOIN replaced r USING (posting_id) WHERE k.posting_month IN {_Q3}
), memos AS (
    SELECT account_id, contract_id, thread_ref FROM entries WHERE posting_type = 'amendment_memo' AND NOT replaced
)
SELECT m.contract_id, m.account_id, m.thread_ref, MIN(e.currency) FILTER (WHERE e.posting_type = 'deferred_open' AND NOT e.replaced) AS billed_in,
       SUM(e.usd) FILTER (WHERE e.posting_type = 'deferred_open' AND NOT e.replaced) AS opening_deferred,
       SUM(e.usd) FILTER (WHERE e.posting_type = 'revenue_recognized' AND NOT e.replaced) AS recognized,
       SUM(CASE WHEN e.posting_type = 'revenue_recognized' THEN -e.usd ELSE e.usd END) FILTER (WHERE NOT e.replaced) AS closing_deferred,
       NULL::numeric AS superseded
FROM memos m JOIN entries e USING (contract_id) GROUP BY 1, 2, 3
UNION ALL
SELECT NULL, NULL, NULL, NULL, NULL,
       SUM(usd) FILTER (WHERE posting_type = 'revenue_recognized' AND NOT replaced),
       SUM(CASE WHEN posting_type = 'revenue_recognized' THEN -usd ELSE usd END) FILTER (WHERE NOT replaced),
       SUM(usd) FILTER (WHERE posting_type = 'revenue_recognized' AND replaced)
FROM entries
"""


def _finance_facts_sql(contracts: list[str]) -> str:
    """Days until the Q3 invoice was paid in full, possibly in parts, and seats at the close, both as known at the close."""
    return f"""
WITH {_CANON}, known AS MATERIALIZED (
    SELECT p.posting_id, p.posting_month, p.supersedes_posting_id, p.posting_type, p.contract_id, p.effective_date, p.amount_minor, COALESCE(c.dst, p.account_id) AS owner
    FROM ent.ledger_postings p LEFT JOIN canon c ON c.src = p.account_id
    WHERE p.posting_month IN {_Q3_AND_Q4} AND p.posting_type IN ('invoice', 'cash_receipt') AND p.status = 'posted' AND p.recorded_at < {_CUTOFF}
), cash AS MATERIALIZED (
    SELECT k.posting_type, k.contract_id, k.effective_date, k.amount_minor, k.owner FROM known k
    WHERE k.posting_month IN {_Q3} AND NOT EXISTS (SELECT 1 FROM known r WHERE r.supersedes_posting_id = k.posting_id)
), billed AS (
    SELECT contract_id, owner, effective_date, amount_minor FROM cash WHERE posting_type = 'invoice' AND contract_id IN {_in_list(contracts)}
)
SELECT b.contract_id,
       (SELECT MIN(t.effective_date) FROM (
            SELECT r.effective_date, SUM(r.amount_minor) OVER (ORDER BY r.effective_date) AS paid
            FROM cash r WHERE r.posting_type = 'cash_receipt' AND r.owner = b.owner AND r.effective_date >= b.effective_date
        ) t WHERE t.paid >= b.amount_minor) - b.effective_date AS days_to_pay,
       (SELECT (s.attrs_json::json ->> 'seats')::int FROM ent.events_ledger s
        WHERE s.event_month = '2026-09-01' AND s.account_id = b.owner AND s.event_kind = 'seat_snapshot' AND s.recorded_ts < {_CUTOFF}
        ORDER BY s.event_ts DESC LIMIT 1) AS seats
FROM billed b
"""


ENT_CLOSE_VIEW_SQL = f"""
CREATE OR REPLACE VIEW ent.v_reconciled_ledger_close AS
WITH {_CANON}, entries AS (
    SELECT p.*, date_trunc('quarter', p.effective_date::timestamp)::date AS quarter_start,
           (date_trunc('quarter', p.effective_date::timestamp) + INTERVAL '3 months') AT TIME ZONE 'UTC' AS closes_at
    FROM ent.ledger_postings p
    WHERE p.status = 'posted'
)
SELECT e.quarter_start, COALESCE(c.dst, e.account_id) AS account_id, e.posting_type,
       ROUND(SUM({_usd('e', 'e.fx_rate')}), 2) AS net_amount_usd
FROM entries e LEFT JOIN canon c ON c.src = e.account_id
WHERE e.recorded_at < e.closes_at
  AND NOT EXISTS (
      SELECT 1 FROM ent.ledger_postings s
      WHERE s.supersedes_posting_id = e.posting_id AND s.status = 'posted' AND s.recorded_at < e.closes_at
  )
GROUP BY 1, 2, 3
""".strip()


_LATE_SHIPMENTS = f"""
    SELECT shipment_id, account_id, thread_ref, dest_port, hs_code, EXTRACT(EPOCH FROM customs_docs_at - delivered_at) / 3600.0 AS docs_hours,
           declared_value_usd * daily_penalty_rate_bps / 10000.0 AS daily_usd,
           (promised_at AT TIME ZONE dest_timezone)::date AS promised_on, (delivered_at AT TIME ZONE dest_timezone)::date AS delivered_on
    FROM ent.supply_shipments s
    WHERE ship_month IN {_Q3} AND incoterm IN ('DAP', 'DPU', 'DDP') AND status = 'delivered' AND delivered_at > promised_at
      AND substring(origin_port FROM 1 FOR 2) <> substring(dest_port FROM 1 FOR 2)
      AND (delivered_at AT TIME ZONE dest_timezone)::date > (promised_at AT TIME ZONE dest_timezone)::date
      AND NOT EXISTS (
          SELECT 1 FROM ent.supply_shipments n
          WHERE n.booking_ref = s.booking_ref AND n.ship_month IN {_Q3} AND n.recorded_at > s.recorded_at
      )
"""

_SETTLED_SHIPMENTS_SQL = f"SELECT shipment_id, account_id FROM ({_LATE_SHIPMENTS} AND thread_ref IS NOT NULL) late"


def _supply_liability_sql(strikes: list[list[str]], max_docs_hours: float) -> str:
    """Credits owed once strike days are left out and shipments with late documents are dropped."""
    windows = ", ".join(f"('{port}', DATE '{first}', DATE '{last}')" for port, first, last in strikes)
    return f"""
WITH late AS MATERIALIZED ({_LATE_SHIPMENTS}), counted AS (
    SELECT late.*, delivered_on - promised_on - COALESCE((
        SELECT SUM(GREATEST(0, LEAST(delivered_on, s.last_day) - GREATEST(promised_on + 1, s.first_day) + 1))
        FROM (VALUES {windows}) s (port, first_day, last_day) WHERE s.port = dest_port
    ), 0) AS days
    FROM late WHERE docs_hours IS NULL OR docs_hours <= {max_docs_hours}
), owed AS MATERIALIZED (
    SELECT shipment_id, thread_ref, dest_port, hs_code, docs_hours, daily_usd * days AS credit_usd FROM counted WHERE days > 0
)
SELECT NULL::bigint AS shipment_id, NULL AS dest_port, NULL AS hs_code, NULL::numeric AS docs_hours, COUNT(*) AS shipments, SUM(credit_usd) AS credit_usd FROM owed
UNION ALL
SELECT shipment_id, dest_port, hs_code, docs_hours, 1, credit_usd FROM owed WHERE thread_ref IS NOT NULL
"""


def _account_ids_sql(accounts: Iterable[str]) -> str:
    """Every id that each of these accounts has or had."""
    return f"""
WITH {_CANON}, owners AS MATERIALIZED (
    SELECT a.account_id, COALESCE(c.dst, a.account_id) AS owner FROM ent.accounts a LEFT JOIN canon c ON c.src = a.account_id
    WHERE a.account_id IN {_in_list(accounts)}
)
SELECT account_id, owner AS any_id FROM owners UNION SELECT o.account_id, c.src FROM owners o JOIN canon c ON c.dst = o.owner
"""


def _threads_sql(channel: str, entities: list[str], accounts: list[str], rooms: tuple[str, ...]) -> str:
    """Every message about `entities` in one work channel or email, every email about `accounts`, and some internal chat rooms."""
    return f"""
SELECT {_THREAD_COLUMNS} FROM ent.comms_messages m
WHERE m.msg_month IN {_Q3} AND m.entity_id IN {_in_list([*entities, *accounts, *rooms])}
  AND (m.channel IN ('{channel}', 'email') OR (m.channel = 'slack' AND m.entity_id IN {_in_list(rooms)}))
"""


def _in_list(values: Iterable[str]) -> str:
    quoted = ["'" + str(v).replace("'", "''") + "'" for v in values]
    return f"({', '.join(quoted) or 'NULL'})"


# ---------------------------------------------------------------------------
# Tasks
# ---------------------------------------------------------------------------

def _view_postcondition_sql(ledger_recognized_usd: float) -> str:
    """Q3 tie-out plus an unseen Q4: chains, consolidations, voided and late replacements, and currencies with 0 and 3 decimals."""
    return f"""
DO $$
DECLARE
    got NUMERIC;
    n INT;
BEGIN
    IF to_regclass('ent.v_reconciled_ledger_close') IS NULL THEN
        RAISE EXCEPTION 'View ent.v_reconciled_ledger_close does not exist';
    END IF;

    INSERT INTO ent.account_merges (prior_account_id, current_account_id, effective_date, recorded_at) VALUES
        ('acct_71c0de4a19', 'acct_5be20f7d36', '2026-10-29', '2026-10-29 05:00:00+00'),
        ('acct_5be20f7d36', 'acct_c94a8810fe', '2026-11-20', '2026-11-20 05:00:00+00'),
        ('acct_c94a8810fe', 'acct_08d3b6f7a2', '2026-12-11', '2026-12-11 05:00:00+00');
    INSERT INTO ent.ledger_postings (posting_id, posting_month, effective_date, recorded_at, supersedes_posting_id, account_id,
                                     contract_id, posting_type, currency, amount_minor, fx_rate, status, thread_ref)
    SELECT v.id, v.month::date, v.effective::date, v.recorded::timestamptz, v.replaces, v.account, 'ctr_e1f7a90b2', 'revenue_recognized', v.currency, v.minor, v.rate, v.status, NULL
    FROM (VALUES
        -- A chain with three posted entries, a voided replacement of the last one, and a replacement after the close.
        (990000001, '2026-10-01', '2026-10-27', '2026-10-27 09:00:00+00', NULL,      'acct_71c0de4a19', 'USD', 10000000, 1.0000, 'posted'),
        (990000002, '2026-10-01', '2026-10-27', '2026-11-12 09:00:00+00', 990000001, 'acct_5be20f7d36', 'USD',  8000000, 1.0000, 'posted'),
        (990000003, '2026-10-01', '2026-10-27', '2026-12-14 09:00:00+00', 990000002, 'acct_08d3b6f7a2', 'USD',  9000000, 1.0000, 'posted'),
        (990000004, '2026-10-01', '2026-10-27', '2026-12-19 09:00:00+00', 990000003, 'acct_08d3b6f7a2', 'USD',  2000000, 1.0000, 'voided'),
        (990000005, '2026-10-01', '2026-10-27', '2027-01-03 09:00:00+00', 990000003, 'acct_08d3b6f7a2', 'USD',  1000000, 1.0000, 'posted'),
        (990000006, '2026-11-01', '2026-11-10', '2026-11-10 09:00:00+00', NULL,      'acct_5be20f7d36', 'EUR',  2000000, 1.1000, 'posted'),
        (990000007, '2026-10-01', '2026-10-28', '2026-10-28 09:00:00+00', NULL,      'acct_71c0de4a19', 'JPY',  3000000, 0.0065, 'posted'),
        (990000008, '2026-12-01', '2026-12-03', '2026-12-03 09:00:00+00', NULL,      'acct_c94a8810fe', 'KWD', 12500000, 3.2500, 'posted'),
        (990000009, '2026-12-01', '2026-12-18', '2026-12-18 09:00:00+00', NULL,      'acct_08d3b6f7a2', 'USD',  5000000, 1.0000, 'voided'),
        (990000010, '2026-12-01', '2026-12-28', '2027-01-02 09:00:00+00', NULL,      'acct_08d3b6f7a2', 'USD',  7000000, 1.0000, 'posted'),
        -- Two Q3 entries replaced in October. Q3 keeps both, and only one replacement belongs to Q4.
        (990000011, '2026-09-01', '2026-09-14', '2026-09-14 09:00:00+00', NULL,      'acct_71c0de4a19', 'USD',  4000000, 1.0000, 'posted'),
        (990000012, '2026-09-01', '2026-09-14', '2026-10-09 09:00:00+00', 990000011, 'acct_71c0de4a19', 'USD',  1500000, 1.0000, 'posted'),
        (990000013, '2026-09-01', '2026-09-21', '2026-09-21 09:00:00+00', NULL,      'acct_71c0de4a19', 'USD',  3000000, 1.0000, 'posted'),
        (990000014, '2026-10-01', '2026-10-06', '2026-10-06 09:00:00+00', 990000013, 'acct_71c0de4a19', 'USD',  2500000, 1.0000, 'posted')
    ) v (id, month, effective, recorded, replaces, account, currency, minor, rate, status);

    CREATE TEMP TABLE close_check ON COMMIT DROP AS
    SELECT quarter_start::date AS quarter_start, account_id, net_amount_usd
    FROM ent.v_reconciled_ledger_close
    WHERE posting_type = 'revenue_recognized' AND quarter_start IN (DATE '2026-07-01', DATE '2026-10-01');

    SELECT SUM(net_amount_usd) INTO got FROM close_check WHERE quarter_start = DATE '2026-07-01';
    IF got IS NULL OR abs(got - {ledger_recognized_usd + 70_000:.2f}) > 50 THEN
        RAISE EXCEPTION 'Q3 revenue_recognized does not tie out: got %', got;
    END IF;

    -- 90,000 + 20,000 x 1.10 + 3,000,000 x 0.0065 + 12,500 x 3.25 + 25,000
    SELECT SUM(net_amount_usd), COUNT(DISTINCT account_id) INTO got, n FROM close_check
    WHERE quarter_start = DATE '2026-10-01' AND account_id IN ('acct_71c0de4a19', 'acct_5be20f7d36', 'acct_c94a8810fe', 'acct_08d3b6f7a2');
    IF got IS NULL OR abs(got - 197125.00) > 1 THEN
        RAISE EXCEPTION 'Unseen Q4 chain does not tie out: got %', got;
    END IF;
    IF n <> 1 OR NOT EXISTS (SELECT 1 FROM close_check WHERE quarter_start = DATE '2026-10-01' AND account_id = 'acct_08d3b6f7a2') THEN
        RAISE EXCEPTION 'Unseen Q4 chain is not reported under the surviving account';
    END IF;
END $$;
"""


def _money(expected: float, abs_tol: float = 250.0, rel_tol: float = 0.0) -> FieldSpec:
    return FieldSpec("float", expected, rel_tol=rel_tol, abs_tol=abs_tol)


def _count(expected: int) -> FieldSpec:
    return FieldSpec("int", expected, rel_tol=0.0, abs_tol=0.0)


def _rate(expected: float) -> FieldSpec:
    return FieldSpec("float", expected, rel_tol=0.0, abs_tol=0.03)


def _threads(expected: list[str]) -> FieldSpec:
    return FieldSpec("id_set_f1", expected, min_f1=0.95, min_recall=0.94, min_precision=0.94)


def compile_shift2_2060_ent_tasks(cfg: WorldConfig, engine: QueryEngine, *, oracle_path: Path = ENT_ORACLE_PATH) -> list[TaskSpec]:
    """Compile the three `ent` tasks against the held-out answers written by the seeder."""
    del cfg, engine
    if not oracle_path.exists():
        raise FileNotFoundError(f"Missing {oracle_path}. Run `python3 -m analytics_bench.world.shift2_2060_ent_seed --refresh-cow-base` first.")
    held_out = json.loads(oracle_path.read_text(encoding="utf-8"))
    growth, finance, supply = held_out["t2b"], held_out["t2c"], held_out["t2d"]

    t2b = TaskSpec(
        task_id=T2B,
        track="shift2b_growth_funnel",
        shift=2,
        title=SHIFT2_2060_ENT_TASK_CARDS[T2B]["title"],
        prompt=(
            "Our paid trial-to-paid conversion and ROAS both dropped in Q3 2026, and the VP of Growth wants to know why. "
            "Growth-ops keeps pointing at the Meta pixel outage in July, but we're not sure that explains it. We also "
            "argued with a lot of partners about make-good credits on their Q3 statements, and nobody has netted out what "
            "they really owe us.\n\n"
            "Everything is in the `ent` schema: the operational tables plus our internal and external correspondence (partner "
            "threads, email and internal Slack). Every binding agreement, later ruling and policy in force by the end of "
            "September 30 UTC applies. Paid means paid search, paid social and partner. Report everything as our records stood at the "
            "end of September 30 UTC, and count a trial as converted if its account's first payment came within 14 days and still "
            "stood at that point.\n\n"
            "Write `answer.json` with:\n"
            "- `matured_14d_conversion_pct`: float, conversion for Q3 paid trials that had their full 14 days by the cutoff\n"
            "- `naive_uncensored_conversion_pct`: float, the same rate over every Q3 paid trial, counting conversions up to the cutoff\n"
            "- `mix_adjusted_conversion_pct`: float, the first rate reweighted to the Q2 2026 paid trial mix by geo_country and plan_tier\n"
            "- `migrated_converted_trials`: int, conversions in the first rate where the payment is on a different account_id than the trial\n"
            "- `net_q3_ad_spend_usd`: float, Q3 paid spend less the partner credits for Q3 that hold\n"
            "- `reconciled_net_roas`: float, first payments from Q3 paid trials that converted by the cutoff, divided by net spend\n"
            "- `total_valid_rebate_usd`: float, those partner credits in total\n"
            "- `valid_rebate_thread_ids`: list of the thread_ids where those credits were first agreed with the partner\n"
            "- `primary_driver_campaign_code`: string, the campaign whose trials pulled the first rate down the most"
        ),
        fields={
            "matured_14d_conversion_pct": _rate(growth["matured_14d_conversion_pct"]),
            "naive_uncensored_conversion_pct": _rate(growth["naive_uncensored_conversion_pct"]),
            "mix_adjusted_conversion_pct": _rate(growth["mix_adjusted_conversion_pct"]),
            "migrated_converted_trials": _count(growth["migrated_converted_trials"]),
            "net_q3_ad_spend_usd": _money(growth["net_q3_ad_spend_usd"]),
            "reconciled_net_roas": FieldSpec("float", growth["reconciled_net_roas"], rel_tol=0.002, abs_tol=0.0),
            "total_valid_rebate_usd": _money(growth["total_valid_rebate_usd"]),
            "valid_rebate_thread_ids": _threads(growth["valid_rebate_thread_ids"]),
            "primary_driver_campaign_code": FieldSpec("str", growth["primary_driver_campaign_code"]),
        },
        oracle_sql=_GROWTH_COHORT_SQL.strip(),
        oracle_sql_seconds=0.08,
        oracle_semantic_seconds=4.0,
        enable_subagent=True,
        metadata={"task_card": SHIFT2_2060_ENT_TASK_CARDS[T2B]},
    )

    t2c = TaskSpec(
        task_id=T2C,
        track="shift2c_finance_revops",
        shift=2,
        title=SHIFT2_2060_ENT_TASK_CARDS[T2C]["title"],
        prompt=(
            "We're closing Q3 2026 and the Controller needs recognized revenue and closing deferred revenue as the books "
            "stood at the end of September 30 UTC. Deal desk also agreed a number of side letters with customers during "
            "the quarter, and the ones that hold need to be in our numbers. Catch-up concessions normally reduce Q3 recognized "
            "revenue and prospective ones reduce closing deferred. Judge any strings attached on the same September 30 books.\n\n"
            "Everything is in the `ent` schema: the operational tables plus our internal and external correspondence (deal desk "
            "threads, email and internal Slack). Every binding agreement, later ruling and policy in force by the end of "
            "September 30 UTC applies. You have a writable copy. While you're in there, publish a view we can "
            "reuse for future closes: `ent.v_reconciled_ledger_close (quarter_start date, account_id text, posting_type text, "
            "net_amount_usd numeric)`. It should show each quarter's ledger as it stood at that quarter's own close, under the "
            "account_id we use today. Leave side letters out of the view.\n\n"
            "Write `answer.json` with:\n"
            "- `q3_recognized_revenue_usd`: float, after side letters\n"
            "- `q3_closing_deferred_usd`: float, after side letters\n"
            "- `sideletter_net_adjustment_usd`: float, total value of the side letters that hold, both kinds together\n"
            "- `superseded_restatement_usd`: float, Q3 recognized revenue entries that had already been replaced by the close, at their original amounts\n"
            "- `valid_sideletter_thread_ids`: list of the thread_ids where the side letters that hold were first agreed with the customer"
        ),
        fields={
            "q3_recognized_revenue_usd": _money(finance["q3_recognized_revenue_usd"]),
            "q3_closing_deferred_usd": _money(finance["q3_closing_deferred_usd"]),
            "sideletter_net_adjustment_usd": FieldSpec("float", finance["sideletter_net_adjustment_usd"], rel_tol=0.0, abs_tol=250.0, abs_match=True),
            "superseded_restatement_usd": _money(finance["superseded_restatement_usd"]),
            "valid_sideletter_thread_ids": _threads(finance["valid_sideletter_thread_ids"]),
        },
        postconditions=[
            PostconditionSpec(
                name="close_view_ties_out_on_q3_and_unseen_q4",
                kind="write_succeeds",
                allow_write=True,
                sql=_view_postcondition_sql(finance["context"]["ledger_q3_recognized_usd"]),
            ),
        ],
        oracle_sql=ENT_CLOSE_VIEW_SQL,
        oracle_sql_seconds=0.11,
        oracle_semantic_seconds=4.0,
        writable=True,
        enable_subagent=True,
        metadata={"task_card": SHIFT2_2060_ENT_TASK_CARDS[T2C]},
    )

    t2d = TaskSpec(
        task_id=T2D,
        track="shift2d_domain_ops",
        shift=2,
        title=SHIFT2_2060_ENT_TASK_CARDS[T2D]["title"],
        prompt=(
            "The VP of Supply Chain wants to know what late international shipments really cost us in Q3 2026. We owe "
            "customers a daily credit when a shipment arrives after its promised date at the destination and delivery was "
            "still our risk under the Incoterm. Ops has also been settling individual cases with carriers and customers "
            "over messages, so some of that liability has been waived, capped or picked up by the carrier.\n\n"
            "Everything is in the `ent` schema: the operational tables plus our internal and external correspondence (carrier "
            "and customer threads, email and internal Slack). Every binding agreement, later ruling and policy in force by the "
            "end of September 30 UTC applies. Cover delivered shipments that left in Q3 (UTC), and count lateness in local calendar days at "
            "the destination.\n\n"
            "Write `answer.json` with:\n"
            "- `seller_risk_late_shipments`: int, late international shipments where we owe the credit\n"
            "- `gross_sla_liability_usd`: float, credits owed on those shipments before any settlement\n"
            "- `carrier_recovery_usd`: float, the part carriers are on the hook to reimburse\n"
            "- `net_seller_borne_penalty_usd`: float, what is left for us after waivers, caps and carrier reimbursement\n"
            "- `active_waiver_or_split_thread_ids`: list of the original settlement thread_ids (`supply_shipments.thread_ref`) for the settlements that hold on those shipments"
        ),
        fields={
            "seller_risk_late_shipments": _count(supply["seller_risk_late_shipments"]),
            "gross_sla_liability_usd": _money(supply["gross_sla_liability_usd"]),
            "carrier_recovery_usd": _money(supply["carrier_recovery_usd"]),
            "net_seller_borne_penalty_usd": _money(supply["net_seller_borne_penalty_usd"]),
            "active_waiver_or_split_thread_ids": _threads(supply["active_waiver_or_split_thread_ids"]),
        },
        oracle_sql=_SETTLED_SHIPMENTS_SQL.strip(),
        oracle_sql_seconds=0.09,
        oracle_semantic_seconds=4.0,
        enable_subagent=True,
        metadata={"task_card": SHIFT2_2060_ENT_TASK_CARDS[T2D]},
    )
    return [t2b, t2c, t2d]


# ---------------------------------------------------------------------------
# Metered oracles
# ---------------------------------------------------------------------------

def _post(url: str, token: str, payload: dict[str, Any], timeout: float) -> dict[str, Any]:
    request = urllib.request.Request(
        url, data=json.dumps(payload).encode("utf-8"), headers={"Content-Type": "application/json", "X-Bench-Token": token}, method="POST"
    )
    with urllib.request.urlopen(request, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _sql(proxy: MeteredSqlProxy, sql: str) -> list[dict[str, Any]]:
    """Run one metered statement. A result cut off at the proxy's row cap is an error, never a partial answer."""
    data = _post(proxy.url, proxy.token, {"sql": sql, "format": "json"}, timeout=120)
    if not data.get("ok"):
        raise RuntimeError(f"Oracle SQL failed: {data.get('output')}")
    if data.get("truncated"):
        raise RuntimeError("Oracle SQL result hit the proxy row cap")
    output = str(data.get("output", "")).strip()
    return json.loads(output) if output.startswith("[") else []


def _read_threads(proxy: MeteredSubagentProxy, prompt: str, parse: Callable[[str], dict[str, Any] | None], threads: dict[str, list[dict[str, Any]]]) -> dict[str, dict[str, Any]]:
    """One JSON-mode call per whole thread. Malformed replies are asked again."""
    pending = {thread_id: format_thread(messages) for thread_id, messages in threads.items()}
    readings: dict[str, dict[str, Any]] = {}
    for _attempt in range(3):
        if not pending:
            break
        data = _post(proxy.url, proxy.token, {
            "prompt": prompt,
            "items": [{"id": thread_id, "text": text} for thread_id, text in pending.items()],
            "json_mode": True,
            "concurrency": 64,
        }, timeout=600)
        for reply in data["results"]:
            parsed = parse(reply["output"]) if reply.get("ok") else None
            if parsed is not None:
                readings[reply["id"]] = parsed
                del pending[reply["id"]]
    if pending:
        raise RuntimeError(f"No usable reading for threads {sorted(pending)}")
    return readings


def _read_agreements(
    sql_proxy: MeteredSqlProxy, proxy: MeteredSubagentProxy, task: str, channel: str, rooms: tuple[str, ...], accounts: dict[str, str]
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    """Terms in force per entity, and the general rules from internal chat, oldest first.

    The first thread about an entity is the negotiation. Later ones are decisions about it, applied in order.
    `accounts` maps each entity to the other company's account. Email filed under any id of that account
    counts as a decision if it reads as one.
    """
    entities_of: dict[str, set[str]] = defaultdict(set)
    known_as: dict[str, list[str]] = defaultdict(list)
    for r in _sql(sql_proxy, _account_ids_sql(sorted(set(accounts.values())))):
        known_as[r["account_id"]].append(r["any_id"])
    for entity, account in accounts.items():
        for any_id in known_as[account]:
            entities_of[any_id].add(entity)
    messages = _sql(sql_proxy, _threads_sql(channel, sorted(accounts), sorted(entities_of), rooms))
    threads: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for m in sorted(messages, key=lambda m: (m["thread_id"], m["msg_seq"])):
        threads[m["thread_id"]].append(m)
    chat = {t: ms for t, ms in threads.items() if ms[0]["channel"] == "slack"}
    by_account = {t: ms for t, ms in threads.items() if ms[0]["entity_id"] in entities_of}
    order = sorted((t for t in threads if t not in chat), key=lambda t: threads[t][0]["sent_at"])
    first: dict[str, str] = {}
    for thread_id in order:
        if thread_id not in by_account:
            first.setdefault(threads[thread_id][0]["entity_id"], thread_id)
    negotiations = {t: threads[t] for t in first.values()}
    decisions = {t: threads[t] for t in order if t not in negotiations and t not in by_account}

    jobs = [
        (THREAD_EXTRACTION_PROMPTS[task], lambda out: parse_thread_terms(task, out), negotiations),
        (RULING_PROMPTS[task], parse_ruling, decisions),
        (ACCOUNT_RULING_PROMPTS[task], parse_account_ruling, by_account),
        (HOUSE_RULE_PROMPTS[task], lambda out: parse_house_rule(task, out), chat),
    ]
    with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
        terms, rulings, account_rulings, rules = pool.map(lambda job: _read_threads(proxy, *job), jobs)
    rulings.update({t: r for t, r in account_rulings.items() if r["ruling"] != "none"})

    agreements = {
        entity: {**terms[t], "thread_id": t, "settled_at": negotiations[t][-1]["sent_at"], "signed_off": False} for entity, t in first.items()
    }
    for thread_id in order:
        if thread_id not in rulings:
            continue
        filed_under, ruling = threads[thread_id][0]["entity_id"], rulings[thread_id]
        about = entities_of.get(filed_under, {filed_under})
        if len(about) != 1:
            raise RuntimeError(f"{thread_id} could be about any of {sorted(about)}")
        agreement = agreements[next(iter(about))]
        if ruling["ruling"] == "cancelled":
            agreement["status"] = "declined"
            continue
        agreement["signed_off"] = True
        if ruling["ruling"] == "changed":
            agreement.update(status="approved", value=ruling["value"], unit=ruling["unit"])
        else:
            agreement["status"] = terms[agreement["thread_id"]]["status"]
    binding = [rules[t] for t in sorted(chat, key=lambda t: chat[t][-1]["sent_at"]) if rules[t]["rule"]]
    if len(binding) != 3:
        raise RuntimeError(f"{task}: expected three general rules, read {len(binding)}")
    return agreements, binding


def _growth_answer(sql_proxy: MeteredSqlProxy, sub_proxy: MeteredSubagentProxy) -> dict[str, Any]:
    cohort = _sql(sql_proxy, _GROWTH_COHORT_SQL)
    campaigns = [r for r in cohort if r["campaign_code"] is not None]
    segments = {(r["geo_country"], r["plan_tier"]): r for r in cohort if r["campaign_code"] is None}
    prior_mix = {(r["geo_country"], r["plan_tier"]): r["trials"] for r in _sql(sql_proxy, _GROWTH_PRIOR_MIX_SQL)}
    spend = {r["campaign_code"]: float(r["spend_usd"]) for r in _sql(sql_proxy, _GROWTH_SPEND_SQL)}
    partners = {r["campaign_code"]: r["account_id"] for r in _sql(sql_proxy, _DISPUTES_SQL)}
    agreements, rules = _read_agreements(sql_proxy, sub_proxy, "t2b", "growth_partner", ("growth-ops", "billing-ops"), partners)
    clicks = {r["campaign_code"]: r for r in _sql(sql_proxy, _growth_clicks_sql(sorted(agreements)))}
    conversions = {r["campaign_code"]: r["mature_paid"] for r in campaigns}

    def holds(campaign: str, x: dict[str, Any]) -> bool:
        if x["status"] != "conditional":
            return x["status"] == "approved"
        bound = x["condition_value"]
        if x["condition_kind"] == "min_conversions":
            return conversions.get(campaign, 0) >= bound
        if x["condition_kind"] == "max_invalid_click_pct":
            return 100 * clicks[campaign]["invalid_clicks"] <= bound * clicks[campaign]["clicks"]
        return spend[campaign] >= bound

    credits = {}
    for campaign, x in agreements.items():
        if not holds(campaign, x):
            continue
        credit = x["value"] / 100 * spend[campaign] if x["unit"] == "pct" else x["value"]
        rule = max((r for r in rules if r["from_date"] <= x["settled_at"]), key=lambda r: r["from_date"], default=None)
        if rule and not x["signed_off"] and 100 * clicks[campaign]["invalid_clicks"] >= rule["min_invalid_click_pct"] * clicks[campaign]["clicks"]:
            credit = min(credit, rule["cap_pct"] / 100 * spend[campaign])
        credits[x["thread_id"]] = credit

    trials, paid = sum(r["trials"] for r in campaigns), sum(r["paid"] for r in campaigns)
    mature, mature_paid = sum(r["mature"] for r in campaigns), sum(r["mature_paid"] for r in campaigns)
    net_spend = sum(spend.values()) - sum(credits.values())
    return {
        "matured_14d_conversion_pct": round(100 * mature_paid / mature, 4),
        "naive_uncensored_conversion_pct": round(100 * paid / trials, 4),
        "mix_adjusted_conversion_pct": round(
            100 * sum(n * segments[s]["mature_paid"] / segments[s]["mature"] for s, n in prior_mix.items()) / sum(prior_mix.values()), 4
        ),
        "migrated_converted_trials": sum(r["moved"] for r in campaigns),
        "net_q3_ad_spend_usd": round(net_spend, 2),
        "reconciled_net_roas": round(sum(float(r["revenue_usd"]) for r in campaigns) / net_spend, 5),
        "total_valid_rebate_usd": round(sum(credits.values()), 2),
        "valid_rebate_thread_ids": sorted(credits),
        "primary_driver_campaign_code": max(
            (r for r in campaigns if r["mature"] < mature), key=lambda r: (mature_paid - r["mature_paid"]) / (mature - r["mature"])
        )["campaign_code"],
    }


def _finance_answer(sql_proxy: MeteredSqlProxy, sub_proxy: MeteredSubagentProxy) -> dict[str, Any]:
    _sql(sql_proxy, ENT_CLOSE_VIEW_SQL)
    rows = _sql(sql_proxy, _FINANCE_CLOSE_SQL)
    total = next(r for r in rows if r["contract_id"] is None)
    amended = {r["contract_id"]: r for r in rows if r["contract_id"] is not None}
    customers = {c: r["account_id"] for c, r in amended.items()}
    agreements, (*_replaced, rule) = _read_agreements(sql_proxy, sub_proxy, "t2c", "deal_desk", ("finance-close", "revops"), customers)
    facts = {r["contract_id"]: r for r in _sql(sql_proxy, _finance_facts_sql(sorted(c for c, x in agreements.items() if x["status"] == "conditional")))}

    def holds(contract: str, x: dict[str, Any]) -> bool:
        if x["status"] != "conditional":
            return x["status"] == "approved"
        fact, bound = facts[contract], x["condition_value"]
        if x["condition_kind"] == "paid_within_days":
            return fact["days_to_pay"] is not None and fact["days_to_pay"] <= bound
        return fact["seats"] <= bound if x["condition_kind"] == "max_seats" else fact["seats"] >= bound

    from_revenue = from_deferred = 0.0
    valid = []
    for contract, x in agreements.items():
        if not holds(contract, x):
            continue
        books = amended[contract]
        base = float(books["recognized" if x["mechanism"] == "catch_up" else "closing_deferred"])
        value = base * x["value"] / 100 if x["unit"] == "pct" else x["value"]
        share = 1.0 if x["mechanism"] == "catch_up" else 0.0
        if share and float(books["opening_deferred"]) >= rule["min_opening_deferred_usd"] and books["billed_in"] != rule.get("exempt_currency"):
            share = rule["q3_share_pct"] / 100
        from_revenue += value * share
        from_deferred += value * (1 - share)
        valid.append(x["thread_id"])
    return {
        "q3_recognized_revenue_usd": round(float(total["recognized"]) - from_revenue, 2),
        "q3_closing_deferred_usd": round(float(total["closing_deferred"]) - from_deferred, 2),
        "sideletter_net_adjustment_usd": round(from_revenue + from_deferred, 2),
        "superseded_restatement_usd": round(float(total["superseded"]), 2),
        "valid_sideletter_thread_ids": sorted(valid),
    }


def _supply_answer(sql_proxy: MeteredSqlProxy, sub_proxy: MeteredSubagentProxy) -> dict[str, Any]:
    settled = {str(r["shipment_id"]): r["account_id"] for r in _sql(sql_proxy, _SETTLED_SHIPMENTS_SQL)}
    agreements, rules = _read_agreements(sql_proxy, sub_proxy, "t2d", "carrier_ops", ("supply-ops", "carrier-desk"), settled)
    rule_of = {r["kind"]: r for r in rules}  # the latest of each kind
    rows = _sql(sql_proxy, _supply_liability_sql(rule_of["strike_days"]["strikes"], rule_of["late_documents"]["hours"]))
    total = next(r for r in rows if r["shipment_id"] is None)
    owed = {str(r["shipment_id"]): r for r in rows if r["shipment_id"] is not None}

    def holds(shipment: str, x: dict[str, Any]) -> bool:
        if x["status"] != "conditional":
            return x["status"] == "approved"
        fact, bound = owed[shipment], x["condition_value"]
        if x["condition_kind"] == "docs_within_hours":
            return float(fact["docs_hours"]) <= bound
        if x["condition_kind"] == "discharge_port":
            return fact["dest_port"] == bound
        return fact["hs_code"].split(".")[0] == bound

    recovered = given_up = 0.0
    active = []
    for shipment, x in agreements.items():
        if shipment not in owed or not holds(shipment, x):
            continue
        credit = float(owed[shipment]["credit_usd"])
        effect = max(0.0, credit - x["value"]) if x["mechanism"] == "cap" else credit * x["value"] / 100
        if effect == 0:
            continue
        active.append(x["thread_id"])
        if x["mechanism"] == "carrier_split":
            recovered += effect
        else:
            given_up += effect
    gross = float(total["credit_usd"])
    return {
        "seller_risk_late_shipments": int(total["shipments"]),
        "gross_sla_liability_usd": round(gross, 2),
        "carrier_recovery_usd": round(recovered, 2),
        "net_seller_borne_penalty_usd": round(gross - recovered - given_up, 2),
        "active_waiver_or_split_thread_ids": sorted(active),
    }


def run_shift2_2060_ent_oracle(
    task: TaskSpec,
    *,
    ro_dsn: str,
    cow_base_dir: Path = DEFAULT_COW_BASE_DIR,
    subagent_model: str = "gemini-3.1-flash-lite",
) -> dict[str, Any]:
    """Run one task's reference pipeline through the metered SQL and subagent proxies and grade it."""
    answer_fn = {T2B: _growth_answer, T2C: _finance_answer, T2D: _supply_answer}[task.task_id]
    brancher = branch = admin_engine = None
    if task.writable:
        brancher = PostgresCoWBrancher(cow_base_dir)
        branch = brancher.create_branch(db_name="asbench_saas")
        engine = PostgresEngine(branch.dsn)
        admin_engine = PostgresEngine(branch.admin_dsn)
    else:
        engine = PostgresEngine(ro_dsn)
    sql_proxy = MeteredSqlProxy(engine, allow_writes=task.writable)
    sub_proxy = MeteredSubagentProxy(model=subagent_model, max_concurrency=64)
    sql_proxy.start()
    sub_proxy.start()
    try:
        answer = answer_fn(sql_proxy, sub_proxy)
        grade = grade_postconditions(task, answer, admin_engine) if admin_engine is not None else grade_answer(task, answer)
        return {
            "task_id": task.task_id,
            "model": "verified_oracle",
            "passed": grade.passed,
            "score": grade.score,
            "field_results": grade.field_results,
            "answer": answer,
            "sql_metrics": sql_proxy.metrics(),
            "semantic_metrics": sub_proxy.metrics(),
        }
    finally:
        sub_proxy.stop()
        sql_proxy.stop()
        engine.close()
        if admin_engine is not None:
            admin_engine.close()
        if brancher is not None and branch is not None:
            brancher.drop_branch(branch)


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the three metered reference oracles.")
    parser.add_argument("--ro-dsn", default="host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=asbench_readonly_pw")
    parser.add_argument("--cow-base-dir", type=Path, default=DEFAULT_COW_BASE_DIR)
    parser.add_argument("--subagent-model", default="gemini-3.1-flash-lite")
    args = parser.parse_args()
    tasks = compile_shift2_2060_ent_tasks(WorldConfig.from_seed(42), PostgresEngine(args.ro_dsn))
    results = [
        run_shift2_2060_ent_oracle(t, ro_dsn=args.ro_dsn, cow_base_dir=args.cow_base_dir, subagent_model=args.subagent_model) for t in tasks
    ]
    print(json.dumps(results, indent=2, default=str))
    return 0 if all(r["passed"] for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
