"""Shift 2 Track 2B (growth & funnel, 3 RO) + Track 2C (finance & revops, 1 CoW + 2 RO) tasks.

Each oracle has two halves that both run through the metered proxies: `structured_answer` (SQL only)
and `audit_text` (paginated SQL fetch + parallel subagent batch). Neither reads the held-out labels.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from analytics_bench.engines.base import QueryEngine
from analytics_bench.engines.postgres import DEFAULT_COW_BASE_DIR, PostgresCoWBrancher, PostgresEngine
from analytics_bench.harness.sql_proxy import MeteredSqlProxy
from analytics_bench.harness.subagent_proxy import MeteredSubagentProxy
from analytics_bench.tasks.shift2_multihop import _proxy_sql_paged
from analytics_bench.tasks.shift2_verbatim import _proxy_sql, _proxy_subagent
from analytics_bench.tasks.spec import FieldSpec, PostconditionSpec, TaskSpec, grade_answer, grade_postconditions
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.shift2_track2bc_seed import (
    ABEXP_ORACLE_PATH,
    AP_ORACLE_PATH,
    BILLOPS_ORACLE_PATH,
    MAILOPS_ORACLE_PATH,
    REVREC_ORACLE_PATH,
    SUBOPS_ORACLE_PATH,
)

TRACK_2B = "shift2b_growth_funnel"
TRACK_2C = "shift2c_finance_revops"

T_AB = "s2_t2b_ab_srm_contamination"
T_MAIL = "s2_t2b_email_dmarc_deliverability"
T_SUB = "s2_t2b_appstore_stripe_churn"
T_REV = "s2_t2c_asc606_revrec_rollforward"
T_BILL = "s2_t2c_stripe_proration_usage_drift"
T_AP = "s2_t2c_ap_3way_dup_bec_fraud"


def _load_oracle(path: Path) -> dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(
            f"Shift 2 Track 2B/2C oracle file missing: {path}. "
            "Run `python3 -m analytics_bench.world.shift2_track2bc_seed` first."
        )
    return json.loads(path.read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# Task cards
# ---------------------------------------------------------------------------

SHIFT2_TRACK2BC_TASK_CARDS: dict[str, dict[str, Any]] = {
    T_AB: {
        "task_id": T_AB,
        "title": "Which A/B Tests Can We Still Trust?",
        "source_thread": "Cross Validated `#604120` + `#81163` (OP-only)",
        "schemas": ["abexp"],
        "writable_cow": False,
        "parametric_hops": [
            "Pearson goodness-of-fit on unique visitors: 51.4/48.6 at n=17,000 is significant (p<0.001), 54/46 at n=320 is not",
            "Unit of analysis: repeat exposures make a healthy test look broken and the broken test look healthy at row level",
            "Edge caching: `x-cache: HIT` + `age > 0` without a bucket-aware `vary` serves stored control pages to Safari treatment visitors",
            "Scripted clients: `HeadlessChrome` in the User-Agent or only in `sec-ch-ua`; CUBOT is a real handset brand, not a bot",
        ],
        "deliverable_keys": [
            "invalid_split_experiment_key",
            "invalid_split_test_statistic",
            "wrong_page_visitor_count",
            "inflated_lift_experiment_key",
            "invalid_traffic_visitor_count",
            "reported_click_lift_pct",
            "corrected_click_lift_pct",
            "integrity_note_ids",
        ],
    },
    T_MAIL: {
        "task_id": T_MAIL,
        "title": "Mail to Gmail and Yahoo Vanishes Although Every Checker Is Green",
        "source_thread": "r/sysadmin `1tkzt7l`, `1mmlgp0` (OP-only)",
        "schemas": ["mailops"],
        "writable_cow": False,
        "parametric_hops": [
            "RFC 7208 section 4.6.4: nested include/a/mx/exists terms count toward the limit of 10; ip4/ip6/all do not (12 fails, 10 passes)",
            "RFC 7489 strict identifier alignment (`aspf=s`, `adkim=s`): SPF pass and DKIM pass on sibling domains still fail DMARC",
            "Bulk-sender complaint threshold of 0.3% measured at the throttling provider only; the all-provider rate hides it",
            "RFC 5321 4xx deferral vs 5xx rejection: a deferred message that is later accepted is not lost",
        ],
        "deliverable_keys": [
            "incident_start_date",
            "unevaluable_sender_domain",
            "unevaluable_sender_dns_lookups",
            "rejected_despite_passing_domain",
            "throttled_domain",
            "throttled_domain_complaint_rate_pct",
            "lost_transactional_messages",
            "lost_marketing_messages",
            "missing_email_ticket_ids",
        ],
    },
    T_SUB: {
        "task_id": T_SUB,
        "title": "Failed Payments, Phantom Churn and Phantom MRR Across Three Billing Providers",
        "source_thread": "r/SaaS `1v1rsvo` (OP-only)",
        "schemas": ["subops"],
        "writable_cow": False,
        "parametric_hops": [
            "App Store Server Notifications v2: `DID_FAIL_TO_RENEW/GRACE_PERIOD`, `DID_RENEW/BILLING_RECOVERY`, `EXPIRED/BILLING_RETRY` vs `EXPIRED/VOLUNTARY`",
            "Google Play RTDN numeric types (1 recovered, 2 renewed, 3 canceled, 5 on hold, 6 grace, 7 restarted, 13 expired)",
            "Stripe `past_due` subscriptions stay open after retries stop; annual plans count as price/12 of MRR",
            "First-renewal vs tenured split depends on the billing interval (12 months after start is a FIRST annual renewal)",
        ],
        "deliverable_keys": [
            "wrongly_churned_subscriptions",
            "involuntary_churn_first_renewal",
            "involuntary_churn_tenured",
            "unpaid_active_subscriptions",
            "unpaid_active_mrr_usd",
            "billing_fault_ticket_ids",
        ],
    },
    T_REV: {
        "task_id": T_REV,
        "title": "Deferred Revenue Rollforward and Backdated Contract Amendments (Writable CoW)",
        "source_thread": "r/Accounting `1w2r06e`, `1d6xjt0` (OP-only)",
        "schemas": ["revrec"],
        "writable_cow": True,
        "parametric_hops": [
            "ASC 606-10-25-12: added seats at list price are a separate contract; the original schedule is untouched",
            "ASC 606-10-25-13(a): below-list or re-termed changes re-spread remaining consideration prospectively from the EFFECTIVE date",
            "Cash with no contract ID is linked by a loosely formatted remittance reference, else by customer and service dates",
            "The rollforward view must generalise to an unseen Q4 batch of contracts, receipts and amendments",
        ],
        "deliverable_keys": [
            "q3_opening_deferred_usd",
            "q3_cash_billed_usd",
            "q3_recognized_revenue_usd",
            "q3_breakage_usd",
            "q3_closing_deferred_usd",
            "separate_contract_adjustment_usd",
            "prospective_adjustment_usd",
            "unbooked_amendment_email_ids",
        ],
    },
    T_BILL: {
        "task_id": T_BILL,
        "title": "Final-Cycle Credits, Drifting Usage Meters and Leftover Subscriptions",
        "source_thread": "r/stripe `1s1mp09`, `1rrsza3` (OP-only)",
        "schemas": ["billops"],
        "writable_cow": False,
        "parametric_hops": [
            "Stripe `cancel_at` mid-cycle creates proration credits; `cancel_at_period_end` (which also fills `cancel_at`) does not",
            "Final-cycle credits must be told apart from ordinary upgrade credits on the same subscription",
            "Metered usage is de-duplicated by request key before comparison; one meter lost batches, another billed retries",
            "Two active core plans are a leftover only within one workspace; add-ons and second workspaces are legitimate",
        ],
        "deliverable_keys": [
            "unintended_final_cycle_credits_usd",
            "underbilled_meter",
            "unbilled_usage_usd",
            "overbilled_meter",
            "overbilled_usage_usd",
            "leftover_plan_overcharge_usd",
            "net_revenue_leakage_usd",
            "billing_dispute_ticket_ids",
        ],
    },
    T_AP: {
        "task_id": T_AP,
        "title": "Duplicate Payments, 3-Way Match Gaps and Redirected Supplier Payments",
        "source_thread": "r/Accounting `1s2216f` (OP-only); `194w1dt` (topic reference, not quoted)",
        "schemas": ["ap_audit"],
        "writable_cow": False,
        "parametric_hops": [
            "Invoice numbers are normalised across formats and channels; some second copies lost their PO reference",
            "Monthly retainers, repeat orders and split shipments repeat vendor + amount but are supported by their own receipts",
            "3-way match: paid amount vs received quantity x PO price, without counting duplicates twice",
            "Bank-change fraud: lookalike domain, reply-to mismatch, or a genuine mailbox with pressure and no call-back; verified changes are legitimate",
        ],
        "deliverable_keys": [
            "duplicate_payment_invoice_ids",
            "duplicate_payment_usd",
            "unsupported_paid_usd",
            "misdirected_payment_usd",
            "fraudulent_bank_change_email_ids",
        ],
    },
}


# ---------------------------------------------------------------------------
# Task 4: reference view + held-out Q4 postcondition
# ---------------------------------------------------------------------------

REVREC_VIEW_ORACLE_SQL = """
CREATE OR REPLACE VIEW revrec.v_deferred_rollforward AS
WITH c AS (
    SELECT contract_id, customer_id, start_date, end_date,
           regexp_replace(billing_ref, '\\D', '', 'g') AS ref_digits,
           subscription_fee_usd / term_months AS monthly_fee,
           (EXTRACT(YEAR FROM start_date) * 12 + EXTRACT(MONTH FROM start_date))::int AS m_start,
           (EXTRACT(YEAR FROM end_date) * 12 + EXTRACT(MONTH FROM end_date))::int AS m_end
    FROM revrec.contracts
),
cash AS (
    SELECT COALESCE(r.contract_id, by_ref.contract_id, by_term.contract_id) AS contract_id,
           date_trunc('month', r.received_on)::date AS period_month,
           SUM(r.amount_usd) AS billed
    FROM revrec.cash_receipts r
    LEFT JOIN c by_ref
           ON r.contract_id IS NULL AND r.remit_ref IS NOT NULL
          AND by_ref.ref_digits = regexp_replace(r.remit_ref, '\\D', '', 'g')
    LEFT JOIN c by_term
           ON r.contract_id IS NULL AND r.remit_ref IS NULL
          AND by_term.customer_id = r.customer_id
          AND r.received_on BETWEEN by_term.start_date AND by_term.end_date
    GROUP BY 1, 2
),
gl AS (
    SELECT contract_id, period_month, SUM(amount_usd) AS recognized,
           COALESCE(SUM(amount_usd) FILTER (WHERE revenue_stream = 'subscription'), 0) AS booked_sub
    FROM revrec.gl_recognized_rev
    GROUP BY 1, 2
),
activity AS (
    SELECT contract_id, period_month, COALESCE(cash.billed, 0) AS billed,
           COALESCE(gl.recognized, 0) AS recognized, COALESCE(gl.booked_sub, 0) AS booked_sub,
           (EXTRACT(YEAR FROM period_month) * 12 + EXTRACT(MONTH FROM period_month))::int AS m
    FROM (SELECT * FROM cash WHERE contract_id IS NOT NULL) cash
    FULL JOIN gl USING (contract_id, period_month)
),
a AS (
    SELECT contract_id, consideration_delta_usd AS delta,
           (seats_delta > 0 AND unit_price_usd >= list_price_usd * 0.99) AS is_separate,
           (EXTRACT(YEAR FROM effective_on) * 12 + EXTRACT(MONTH FROM effective_on))::int AS m_eff,
           (EXTRACT(YEAR FROM revised_end_date) * 12 + EXTRACT(MONTH FROM revised_end_date))::int AS m_new_end
    FROM revrec.contract_amendments
),
expected AS (
    SELECT x.contract_id, x.period_month,
           CASE
               WHEN a.contract_id IS NULL OR x.m < a.m_eff
                   THEN CASE WHEN x.m BETWEEN c.m_start AND c.m_end THEN c.monthly_fee ELSE 0 END
               WHEN a.is_separate
                   THEN CASE WHEN x.m BETWEEN c.m_start AND c.m_end THEN c.monthly_fee ELSE 0 END
                      + CASE WHEN x.m <= a.m_new_end THEN a.delta / (a.m_new_end - a.m_eff + 1) ELSE 0 END
               WHEN x.m <= a.m_new_end
                   THEN (c.monthly_fee * (c.m_end - a.m_eff + 1) + a.delta) / (a.m_new_end - a.m_eff + 1)
               ELSE 0
           END AS should_sub
    FROM activity x
    JOIN c USING (contract_id)
    LEFT JOIN a ON a.contract_id = x.contract_id
),
running AS (
    SELECT x.*, SUM(x.billed - x.recognized) OVER (PARTITION BY x.contract_id ORDER BY x.period_month) AS closing
    FROM activity x
)
SELECT r.contract_id,
       r.period_month,
       ROUND(r.closing - r.billed + r.recognized, 2) AS opening_dr_usd,
       ROUND(r.billed, 2) AS billed_usd,
       ROUND(r.recognized, 2) AS recognized_usd,
       ROUND(r.closing, 2) AS closing_dr_usd,
       ROUND(e.should_sub - r.booked_sub, 2) AS variance_usd
FROM running r
JOIN expected e USING (contract_id, period_month);
"""

_REVREC_POSTCONDITION_TEMPLATE = """
DO $$
DECLARE
    q3 RECORD;
    bad INT;
    n_rows INT;
    sample TEXT;
BEGIN
    IF to_regclass('revrec.v_deferred_rollforward') IS NULL THEN
        RAISE EXCEPTION 'View revrec.v_deferred_rollforward does not exist';
    END IF;

    SELECT COALESCE(SUM(opening_dr_usd) FILTER (WHERE period_month = DATE '2026-07-01'), 0) AS opening,
           COALESCE(SUM(billed_usd), 0) AS billed,
           COALESCE(SUM(recognized_usd), 0) AS recognized,
           COALESCE(SUM(closing_dr_usd) FILTER (WHERE period_month = DATE '2026-09-01'), 0) AS closing,
           COALESCE(SUM(ABS(variance_usd)), 0) AS abs_variance,
           COALESCE(SUM(variance_usd), 0) AS net_variance
    INTO q3
    FROM revrec.v_deferred_rollforward
    WHERE period_month BETWEEN DATE '2026-07-01' AND DATE '2026-09-01';

    IF ABS(q3.opening - (__OPENING__)) > 25 OR ABS(q3.billed - (__BILLED__)) > 25
       OR ABS(q3.recognized - (__RECOGNIZED__)) > 25 OR ABS(q3.closing - (__CLOSING__)) > 25 THEN
        RAISE EXCEPTION 'Q3 rollforward does not tie: opening=%, billed=%, recognized=%, closing=%',
            q3.opening, q3.billed, q3.recognized, q3.closing;
    END IF;
    IF ABS(q3.abs_variance - (__ABS_VARIANCE__)) > 25 OR ABS(q3.net_variance - (__NET_VARIANCE__)) > 25 THEN
        RAISE EXCEPTION 'Q3 variance does not tie: absolute=%, net=%', q3.abs_variance, q3.net_variance;
    END IF;

    -- Unseen Q4 batch: 24 contracts starting 2026-10-01 (contract g: 10g seats at $100, so $1,000g a month).
    INSERT INTO revrec.contracts
    SELECT 'q4c_' || g, 'q4k_' || g, 'BR-' || (970000 + g), DATE '2026-10-01', DATE '2027-09-30', 12,
           10 * g, 100, 12000 * g, 500, 0
    FROM generate_series(1, 24) g;
    -- The last four customers also hold a predecessor contract that ended the day before.
    INSERT INTO revrec.contracts
    SELECT 'q4p_' || g, 'q4k_' || g, 'BR-' || (960000 + g), DATE '2025-10-01', DATE '2026-09-30', 12,
           10, 60, 7200, 0, 0
    FROM generate_series(21, 24) g;

    INSERT INTO revrec.cash_receipts (receipt_id, received_on, contract_id, customer_id, remit_ref, method, amount_usd)
    SELECT 'q4r_' || g, DATE '2026-10-01' + (g % 20),
           CASE WHEN g <= 8 THEN 'q4c_' || g END,
           CASE WHEN g <= 8 OR g > 16 THEN 'q4k_' || g END,
           CASE WHEN g <= 8 THEN 'BR-' || (970000 + g)
                WHEN g <= 16 THEN (ARRAY['br ', 'BR', '', 'BR-'])[1 + g % 4] || (970000 + g) || CASE WHEN g % 4 = 3 THEN ' PMT' ELSE '' END
           END,
           CASE WHEN g BETWEEN 9 AND 16 THEN 'wire' ELSE 'pos' END,
           12000 * g + 500
    FROM generate_series(1, 24) g;
    INSERT INTO revrec.cash_receipts (receipt_id, received_on, contract_id, customer_id, remit_ref, method, amount_usd)
    SELECT 'q4o_' || g, DATE '2025-10-06', 'q4p_' || g, 'q4k_' || g, NULL, 'ach', 7200 FROM generate_series(21, 24) g;
    INSERT INTO revrec.cash_receipts (receipt_id, received_on, contract_id, customer_id, remit_ref, method, amount_usd)
    SELECT 'q4u_' || g, DATE '2026-11-04', NULL, 'q4walkin_' || g, NULL, 'pos', 310 * g FROM generate_series(1, 5) g;

    INSERT INTO revrec.gl_recognized_rev (entry_id, contract_id, period_month, revenue_stream, amount_usd, posted_at)
    SELECT 'q4g_' || g || '_' || k, 'q4c_' || g, (DATE '2026-10-01' + make_interval(months => k))::date, 'subscription', 1000 * g,
           TIMESTAMPTZ '2026-11-02 09:14:00+00' + make_interval(months => k)
    FROM generate_series(1, 24) g, generate_series(0, 2) k;
    INSERT INTO revrec.gl_recognized_rev (entry_id, contract_id, period_month, revenue_stream, amount_usd, posted_at)
    SELECT 'q4b_' || g, 'q4c_' || g, DATE '2026-10-01', 'onboarding', 500, TIMESTAMPTZ '2026-11-02 09:20:00+00'
    FROM generate_series(1, 24) g;
    INSERT INTO revrec.gl_recognized_rev (entry_id, contract_id, period_month, revenue_stream, amount_usd, posted_at)
    SELECT 'q4h_' || g || '_' || k, 'q4p_' || g, (DATE '2025-10-01' + make_interval(months => k))::date, 'subscription', 600,
           TIMESTAMPTZ '2025-11-02 10:02:00+00' + make_interval(months => k)
    FROM generate_series(21, 24) g, generate_series(0, 11) k;

    -- Amendments signed in December, effective 2026-11-01, none of them booked yet.
    INSERT INTO revrec.contract_amendments
        (amendment_id, contract_id, signed_on, effective_on, seats_delta, unit_price_usd, list_price_usd, revised_end_date, consideration_delta_usd)
    SELECT 'q4a_' || g, 'q4c_' || g, DATE '2026-12-10', DATE '2026-11-01', 5, 100, 100, DATE '2027-10-31', 6000
    FROM generate_series(1, 6) g
    UNION ALL
    SELECT 'q4a_' || g, 'q4c_' || g, DATE '2026-12-11', DATE '2026-11-01', 4, 70, 100, DATE '2028-03-31', 3000 * g
    FROM generate_series(7, 12) g
    UNION ALL
    SELECT 'q4a_' || g, 'q4c_' || g, DATE '2026-12-14', DATE '2026-11-01', -2, 100, 108, DATE '2027-09-30', -2200
    FROM generate_series(13, 16) g;

    CREATE TEMP TABLE _q4_expected ON COMMIT DROP AS
    SELECT 'q4c_' || g AS contract_id, (DATE '2026-10-01' + make_interval(months => k))::date AS period_month,
           (CASE WHEN k = 0 THEN 0 ELSE 1000 * g * (12 - k) END)::numeric AS opening,
           (CASE WHEN k = 0 THEN 12000 * g + 500 ELSE 0 END)::numeric AS billed,
           (1000 * g + CASE WHEN k = 0 THEN 500 ELSE 0 END)::numeric AS recognized,
           (1000 * g * (11 - k))::numeric AS closing,
           (CASE WHEN k = 0 OR g > 16 THEN 0
                 WHEN g <= 6 THEN 500
                 WHEN g <= 12 THEN (1000.0 * g * 11 + 3000.0 * g) / 17 - 1000 * g
                 ELSE -200 END)::numeric AS variance
    FROM generate_series(1, 24) g, generate_series(0, 2) k;

    SELECT COUNT(*) INTO n_rows
    FROM revrec.v_deferred_rollforward
    WHERE contract_id LIKE 'q4c\\_%' AND period_month BETWEEN DATE '2026-10-01' AND DATE '2026-12-01';
    IF n_rows <> 72 THEN
        RAISE EXCEPTION 'Held-out Q4 batch: expected 72 contract-months, view returned %', n_rows;
    END IF;

    SELECT COUNT(*), MIN(e.contract_id || ' ' || e.period_month || ' opening=' || COALESCE(v.opening_dr_usd::text, 'missing')
                         || ' billed=' || COALESCE(v.billed_usd::text, 'missing') || ' variance=' || COALESCE(v.variance_usd::text, 'missing'))
    INTO bad, sample
    FROM _q4_expected e
    LEFT JOIN revrec.v_deferred_rollforward v ON v.contract_id = e.contract_id AND v.period_month = e.period_month
    WHERE v.contract_id IS NULL
       OR COALESCE(ABS(v.opening_dr_usd - e.opening) > 0.06, TRUE)
       OR COALESCE(ABS(v.billed_usd - e.billed) > 0.06, TRUE)
       OR COALESCE(ABS(v.recognized_usd - e.recognized) > 0.06, TRUE)
       OR COALESCE(ABS(v.closing_dr_usd - e.closing) > 0.06, TRUE)
       OR COALESCE(ABS(v.variance_usd - e.variance) > 0.06, TRUE);
    IF bad > 0 THEN
        RAISE EXCEPTION 'Held-out Q4 batch: % of 72 contract-months wrong, e.g. %', bad, sample;
    END IF;
END $$;
"""


def revrec_postcondition_sql(o: dict[str, Any]) -> str:
    recognized = o["q3_recognized_revenue_usd"] + o["q3_breakage_usd"]
    net = o["separate_contract_adjustment_usd"] + o["prospective_adjustment_usd"]
    sql = _REVREC_POSTCONDITION_TEMPLATE
    for key, val in {
        "__OPENING__": o["q3_opening_deferred_usd"],
        "__BILLED__": o["q3_cash_billed_usd"],
        "__RECOGNIZED__": recognized,
        "__CLOSING__": o["q3_closing_deferred_usd"],
        "__ABS_VARIANCE__": o["q3_abs_variance_usd"],
        "__NET_VARIANCE__": net,
    }.items():
        sql = sql.replace(key, f"{val:.2f}")
    return sql


# ---------------------------------------------------------------------------
# Task compilation
# ---------------------------------------------------------------------------

def _ids(expected: list[str]) -> FieldSpec:
    return FieldSpec("id_set_f1", expected, min_f1=0.85, min_recall=0.82)


def _exact(expected: int) -> FieldSpec:
    return FieldSpec("int", expected, rel_tol=0.0)


def compile_shift2_track2bc_new_tasks(cfg: WorldConfig, engine: QueryEngine) -> list[TaskSpec]:
    """Compile the 6 Track 2B / Track 2C tasks."""
    del cfg, engine
    ab, mail, sub = _load_oracle(ABEXP_ORACLE_PATH), _load_oracle(MAILOPS_ORACLE_PATH), _load_oracle(SUBOPS_ORACLE_PATH)
    rev, bil, ap = _load_oracle(REVREC_ORACLE_PATH), _load_oracle(BILLOPS_ORACLE_PATH), _load_oracle(AP_ORACLE_PATH)
    placeholder = "/* executable oracle via run_shift2_track2bc_oracle */"

    def meta(task_id: str, url: str) -> dict[str, Any]:
        return {"task_card": SHIFT2_TRACK2BC_TASK_CARDS[task_id], "forum_reference": url}

    t_ab = TaskSpec(
        task_id=T_AB,
        track=TRACK_2B,
        shift=2,
        title=SHIFT2_TRACK2BC_TASK_CARDS[T_AB]["title"],
        prompt=(
            "We have analyzed several online A/B tests and for some of them the number of users in control and test does "
            "not match the 50%/50% traffic allocation we had set up. Some have a discrepancy of 2% between control and "
            "variation, some have 5% or 10%. Is there a percentage of discrepancy we can tolerate? Like less than 2% is "
            "tolerable and we can still trust the results, and if it's more than 2% we can't? On top of that, one test is "
            "showing a click improvement so big that my gut tells me it shouldn't really be possible.\n\n"
            "The four tests that ran from Aug 10 to Sep 20, 2026 are in the `abexp` schema (exposures, conversion events and our "
            "internal ops notes). Every test randomizes by visitor: `hash_bucket` 0-49 is assigned to control and 50-99 to "
            "treatment, and `variant` is the page the visitor's browser reported actually showing. Click rate means the share of unique "
            "visitors with at least one `cta_click`, and lift means treatment click rate / control click rate - 1.\n\n"
            "Work out which results we can trust and write `answer.json` with:\n"
            "- `invalid_split_experiment_key`: string (the experiment whose control/treatment visitor split, by `variant`, cannot be put down to chance)\n"
            "- `invalid_split_test_statistic`: float (goodness-of-fit test statistic, 1 degree of freedom, of that visitor split against the planned 50/50)\n"
            "- `wrong_page_visitor_count`: int (visitors in that experiment who were shown a different variant from the one they were assigned)\n"
            "- `inflated_lift_experiment_key`: string (the experiment whose reported click lift does not hold up once visitors who are not real people are removed)\n"
            "- `invalid_traffic_visitor_count`: int (visitors in that experiment, across both variants, who are not real people)\n"
            "- `reported_click_lift_pct`: float (that experiment's click lift as reported, in percent, e.g. 12.3)\n"
            "- `corrected_click_lift_pct`: float (the same lift using real people only, in percent)\n"
            "- `integrity_note_ids`: list of every `note_id` in `abexp.exp_ops_notes` that reports an actual problem with how a live "
            "production experiment was assigned, served or measured during this period"
        ),
        fields={
            "invalid_split_experiment_key": FieldSpec("str", ab["split_fault_experiment"]),
            "invalid_split_test_statistic": FieldSpec("float", ab["split_statistic"], rel_tol=0.02),
            "wrong_page_visitor_count": _exact(ab["misrouted_visitors"]),
            "inflated_lift_experiment_key": FieldSpec("str", ab["invalid_traffic_experiment"]),
            "invalid_traffic_visitor_count": FieldSpec("int", ab["invalid_traffic_visitors"], rel_tol=0.01),
            "reported_click_lift_pct": FieldSpec("float", ab["reported_lift_pct"], abs_tol=0.25, rel_tol=0.0),
            "corrected_click_lift_pct": FieldSpec("float", ab["corrected_lift_pct"], abs_tol=0.25, rel_tol=0.0),
            "integrity_note_ids": _ids(ab["integrity_note_ids"]),
        },
        oracle_sql=placeholder,
        oracle_sql_seconds=0.40,
        enable_subagent=True,
        metadata=meta(T_AB, "https://stats.stackexchange.com/questions/604120/"),
    )

    t_mail = TaskSpec(
        task_id=T_MAIL,
        track=TRACK_2B,
        shift=2,
        title=SHIFT2_TRACK2BC_TASK_CARDS[T_MAIL]["title"],
        prompt=(
            "I do system admin for a small business, but it's only one part of my job. Lately we have had reports from "
            "customers with gmail addresses (and some on yahoo) that they are not receiving our emails. They aren't in the "
            "receiver's spam, they're not anywhere. I tested with every free testing option on the internet and we pass auth "
            "for all of DNS, DMARC, SPF, DKIM. Green checks as far as the eye can see. I have only seen a few undeliverable messages, "
            "one stated it was bounced back due to excess activity and another said the sender is unauthenticated. I don't "
            "understand this. So what in god's name is going on here?\n\n"
            "Our DNS TXT snapshots, raw SMTP delivery attempts and support tickets for Jul 1 - Sep 30, 2026 are in the `mailops` schema. "
            "One message can have several delivery attempts. There is more than one thing wrong. Work it out and write "
            "`answer.json` with (\"sending domain\" always means the domain in `from_address`):\n"
            "- `incident_start_date`: string (`YYYY-MM-DD`, the day this started)\n"
            "- `unevaluable_sender_domain`: string (the sending domain whose SPF record receivers can no longer evaluate)\n"
            "- `unevaluable_sender_dns_lookups`: int (how many DNS lookups that domain's current SPF record costs a receiver under the SPF standard's counting rules)\n"
            "- `rejected_despite_passing_domain`: string (the sending domain that is being rejected even though SPF and DKIM each pass)\n"
            "- `throttled_domain`: string (the sending domain that is being rate-limited)\n"
            "- `throttled_domain_complaint_rate_pct`: float (that domain's complaints / delivered messages since the incident began, at the mailbox provider doing the rate-limiting, in percent, e.g. 0.12)\n"
            "- `lost_transactional_messages`: int (distinct transactional messages since the incident began that were never accepted because of a problem on our side, i.e. not a bad address or a full mailbox)\n"
            "- `lost_marketing_messages`: int (the same count for marketing/promotional messages)\n"
            "- `missing_email_ticket_ids`: list of every `ticket_id` in `mailops.deliverability_tickets` since the incident began where an "
            "email we should have delivered never reached the person and is still missing"
        ),
        fields={
            "incident_start_date": FieldSpec("date", mail["incident_start_date"]),
            "unevaluable_sender_domain": FieldSpec("str", mail["unevaluable_domain"]),
            "unevaluable_sender_dns_lookups": _exact(mail["unevaluable_domain_lookups"]),
            "rejected_despite_passing_domain": FieldSpec("str", mail["alignment_domain"]),
            "throttled_domain": FieldSpec("str", mail["throttled_domain"]),
            "throttled_domain_complaint_rate_pct": FieldSpec("float", mail["throttled_complaint_rate_pct"], abs_tol=0.012, rel_tol=0.0),
            "lost_transactional_messages": FieldSpec("int", mail["lost_transactional"], rel_tol=0.01),
            "lost_marketing_messages": FieldSpec("int", mail["lost_marketing"], rel_tol=0.01),
            "missing_email_ticket_ids": _ids(mail["missing_email_ticket_ids"]),
        },
        oracle_sql=placeholder,
        oracle_sql_seconds=0.30,
        enable_subagent=True,
        metadata=meta(T_MAIL, "https://www.reddit.com/r/sysadmin/comments/1tkzt7l/"),
    )

    t_sub = TaskSpec(
        task_id=T_SUB,
        track=TRACK_2B,
        shift=2,
        title=SHIFT2_TRACK2BC_TASK_CARDS[T_SUB]["title"],
        prompt=(
            "How do you actually handle failed payments? I've been digging into our billing data and was surprised how many "
            "subscription payments fail for boring reasons. Expired cards, insufficient funds, a few weird gateway errors. "
            "Some of it gets retried on its own, some just quietly drops. We sell on the web through Stripe and in both app stores, and I no "
            "longer believe the churn or the MRR on our dashboard.\n\n"
            "Everything for Q3 2026 (Jul 1 - Sep 30) is in the `subops` schema: `subscriptions` holds what our own system reports, "
            "`billing_webhooks` holds the raw notifications each billing provider sent us, and there are support tickets. `price_usd` is "
            "charged once per `billing_interval`. Treat Sep 30, 2026 as today and write `answer.json` with:\n"
            "- `wrongly_churned_subscriptions`: int (subscriptions we report as churned although the provider's notifications show they are still running and paid up today)\n"
            "- `involuntary_churn_first_renewal`: int (subscriptions that really ended in Q3 because a payment was never recovered, where the failed charge was the subscriber's very first renewal)\n"
            "- `involuntary_churn_tenured`: int (the same, where the subscriber had renewed successfully at least once before)\n"
            "- `unpaid_active_subscriptions`: int (subscriptions we still report as active that have a renewal unpaid for more than 60 days)\n"
            "- `unpaid_active_mrr_usd`: float (monthly recurring revenue we are wrongly counting for those subscriptions)\n"
            "- `billing_fault_ticket_ids`: list of every `ticket_id` in `subops.billing_support_tickets` since Aug 5, 2026 from a customer who was really "
            "charged twice for the same period, or who lost paid access although their subscription was still valid or in its grace window"
        ),
        fields={
            "wrongly_churned_subscriptions": FieldSpec("int", sub["false_churn_subscriptions"], rel_tol=0.01),
            "involuntary_churn_first_renewal": FieldSpec("int", sub["involuntary_first_renewal"], rel_tol=0.01),
            "involuntary_churn_tenured": FieldSpec("int", sub["involuntary_tenured"], rel_tol=0.01),
            "unpaid_active_subscriptions": FieldSpec("int", sub["phantom_active_subscriptions"], rel_tol=0.01),
            "unpaid_active_mrr_usd": FieldSpec("float", sub["phantom_active_mrr_usd"], rel_tol=0.01),
            "billing_fault_ticket_ids": _ids(sub["billing_fault_ticket_ids"]),
        },
        oracle_sql=placeholder,
        oracle_sql_seconds=0.30,
        enable_subagent=True,
        metadata=meta(T_SUB, "https://www.reddit.com/r/SaaS/comments/1v1rsvo/"),
    )

    t_rev = TaskSpec(
        task_id=T_REV,
        track=TRACK_2C,
        shift=2,
        title=SHIFT2_TRACK2BC_TASK_CARDS[T_REV]["title"],
        prompt=(
            "Is anyone else's company deferred revenue super difficult to keep ahold of and reconciled on a monthly basis? Right "
            "now we just make an ASC 606 adjustment at year end to true it up to our DR report. In a perfect world, when we run our DR "
            "report at the end of the period it would tie to our BS DR account. But it never does. I can't easily tie out what was "
            "increasing DR to what we recognized because there isn't a value I can XLOOKUP against to compare the two reports. We also "
            "frequently get amendments that are backdated, i.e. effective from a prior date, after those months are already closed. We have a "
            "SQL database, but I am not a SQL expert.\n\n"
            "The database is the `revrec` schema (writable branch). House rules: cash receipts increase deferred revenue in the month "
            "received; everything posted in `gl_recognized_rev` (including breakage) decreases it. Subscription fees are earned evenly by "
            "month over the service period, and all contracts and amendments start on the first of a month. The onboarding, usage and breakage postings have "
            "been reviewed and are right; only the subscription postings are in doubt. Some receipts arrived without a contract ID; receipts that "
            "do not belong to any contract are not deferred revenue. `list_price_usd` is our standalone price on the day of the amendment, and "
            "`consideration_delta_usd` is the total fixed fee the amendment adds or removes.\n\n"
            "1. Create a reusable view `revrec.v_deferred_rollforward(contract_id, period_month, opening_dr_usd, billed_usd, recognized_usd, "
            "closing_dr_usd, variance_usd)` with one row per contract for every month (`period_month` = first of the month, DATE) in which it has cash or posted revenue. "
            "`billed_usd` is cash received, `recognized_usd` is everything posted, opening and closing are the running balance on that basis, and "
            "`variance_usd` is the subscription revenue that should have been recognized that month under ASC 606 minus what was posted. "
            "The view will be tested on next quarter's contracts, receipts and amendments, so it must not depend on today's data.\n"
            "2. Write `answer.json` with (Q3 = Jul 1 - Sep 30, 2026, all in USD):\n"
            "- `q3_opening_deferred_usd`, `q3_cash_billed_usd`, `q3_recognized_revenue_usd` (excluding breakage), `q3_breakage_usd`, "
            "`q3_closing_deferred_usd`: floats, the Q3 rollforward as posted\n"
            "- `separate_contract_adjustment_usd`: float (net Q3 variance on contracts whose amendment has to be accounted for as a separate contract; positive = under-recognized)\n"
            "- `prospective_adjustment_usd`: float (net Q3 variance on contracts whose amendment changes the existing contract going forward from its effective date; positive = under-recognized)\n"
            "- `unbooked_amendment_email_ids`: list of every `email_id` in `revrec.amendment_emails` sent in Q3 that reveals a signed side letter or "
            "amendment which accounting has not booked"
        ),
        fields={
            "q3_opening_deferred_usd": FieldSpec("float", rev["q3_opening_deferred_usd"], rel_tol=0.001),
            "q3_cash_billed_usd": FieldSpec("float", rev["q3_cash_billed_usd"], rel_tol=0.001),
            "q3_recognized_revenue_usd": FieldSpec("float", rev["q3_recognized_revenue_usd"], rel_tol=0.001),
            "q3_breakage_usd": FieldSpec("float", rev["q3_breakage_usd"], rel_tol=0.001),
            "q3_closing_deferred_usd": FieldSpec("float", rev["q3_closing_deferred_usd"], rel_tol=0.001),
            "separate_contract_adjustment_usd": FieldSpec("float", rev["separate_contract_adjustment_usd"], rel_tol=0.01),
            "prospective_adjustment_usd": FieldSpec("float", rev["prospective_adjustment_usd"], rel_tol=0.01),
            "unbooked_amendment_email_ids": _ids(rev["unbooked_amendment_email_ids"]),
        },
        postconditions=[
            PostconditionSpec(
                name="rollforward_view_ties_q3_and_held_out_q4",
                kind="write_succeeds",
                allow_write=True,
                sql=revrec_postcondition_sql(rev),
            ),
        ],
        oracle_sql=REVREC_VIEW_ORACLE_SQL.strip(),
        oracle_sql_seconds=0.30,
        writable=True,
        enable_subagent=True,
        metadata=meta(T_REV, "https://www.reddit.com/r/Accounting/comments/1w2r06e/"),
    )

    t_bill = TaskSpec(
        task_id=T_BILL,
        track=TRACK_2C,
        shift=2,
        title=SHIFT2_TRACK2BC_TASK_CARDS[T_BILL]["title"],
        prompt=(
            "We are getting hit with forced prorations for the last month on some of our subscriptions. Basically we have plans that "
            "are set to month cycles and customers agree to any length term (i.e. 5 billing cycles). On the last cycle they are getting a "
            "prorated credit for that cycle because the subscription is set to end. Any idea what's causing this? Support wasn't able to "
            "answer. While looking into it I also stopped trusting the rest: I'm not sure the usage quantities on our invoices match what "
            "our app tracks, and I suspect some customers who upgraded are paying for both plans.\n\n"
            "Our Stripe export and raw app usage for Jul 1 - Sep 30, 2026 are in the `billops` schema. Metered lines bill one calendar "
            "month (UTC) per meter in arrears; a request that was sent more than once keeps its `request_key` and is billable once. "
            "`starter`, `growth` and `scale` are alternative tiers of the same core product, and a workspace only ever needs one of them. "
            "Quantify everything and write `answer.json` with (all USD amounts as positive numbers, for Q3 service periods):\n"
            "- `unintended_final_cycle_credits_usd`: float (total credits issued only because a fixed-length subscription was set to end before its last cycle was over)\n"
            "- `underbilled_meter`: string, `unbilled_usage_usd`: float (the meter we bill too little for, and by how much)\n"
            "- `overbilled_meter`: string, `overbilled_usage_usd`: float (the meter we bill too much for, and by how much)\n"
            "- `leftover_plan_overcharge_usd`: float (charged for old core plans, for billing cycles that started after the same workspace's upgraded plan was created)\n"
            "- `net_revenue_leakage_usd`: float (final-cycle credits + unbilled usage - overbilled usage - leftover plan overcharges)\n"
            "- `billing_dispute_ticket_ids`: list of every `ticket_id` in `billops.billing_dispute_tickets` since Aug 12, 2026 where a customer has an open complaint "
            "about being charged for two plans at once or being billed for more usage than they had"
        ),
        fields={
            "unintended_final_cycle_credits_usd": FieldSpec("float", bil["unintended_final_cycle_credits_usd"], rel_tol=0.01),
            "underbilled_meter": FieldSpec("str", bil["underbilled_meter"]),
            "unbilled_usage_usd": FieldSpec("float", bil["unbilled_usage_usd"], rel_tol=0.01),
            "overbilled_meter": FieldSpec("str", bil["overbilled_meter"]),
            "overbilled_usage_usd": FieldSpec("float", bil["overbilled_usage_usd"], rel_tol=0.01),
            "leftover_plan_overcharge_usd": FieldSpec("float", bil["stale_plan_overcharge_usd"], rel_tol=0.01),
            "net_revenue_leakage_usd": FieldSpec("float", bil["net_revenue_leakage_usd"], rel_tol=0.015),
            "billing_dispute_ticket_ids": _ids(bil["billing_dispute_ticket_ids"]),
        },
        oracle_sql=placeholder,
        oracle_sql_seconds=0.60,
        enable_subagent=True,
        metadata=meta(T_BILL, "https://www.reddit.com/r/stripe/comments/1s1mp09/"),
    )

    t_ap = TaskSpec(
        task_id=T_AP,
        track=TRACK_2C,
        shift=2,
        title=SHIFT2_TRACK2BC_TASK_CARDS[T_AP]["title"],
        prompt=(
            "How are duplicate invoices still a thing in 2026? Genuinely confused how this still happens. We just had a duplicate "
            "payment go out because the invoice number was slightly different, same vendor, same amount, and it came in through a "
            "different path. No system flag. Only caught it later. And in the same week someone emailed asking us to change a vendor's bank "
            "details, which made me wonder what else has gone out the door.\n\n"
            "Our 2026 year-to-date AP data (through Sep 30) is in the `ap_audit` schema: vendor master, purchase orders, goods/service receipts, invoices "
            "and the AP inbox. Plenty of vendors legitimately bill the same amount again and again, so please don't just "
            "give me same vendor + same amount. `prior_bank_account_hash` is the account that was valid before `bank_updated_on`, and the vendor master itself is correct. "
            "Write `answer.json` with:\n"
            "- `duplicate_payment_invoice_ids`: list of `invoice_id`s for the later-entered copy of every invoice we paid twice\n"
            "- `duplicate_payment_usd`: float (total paid on those copies)\n"
            "- `unsupported_paid_usd`: float (leaving those copies out: total paid on PO-backed invoices beyond received quantity x PO unit price)\n"
            "- `misdirected_payment_usd`: float (total paid to a bank account that was not the vendor's valid account on the payment date)\n"
            "- `fraudulent_bank_change_email_ids`: list of every `email_id` in `ap_audit.ap_inbox_emails` received since Jul 1, 2026 that tries to get us to send a vendor's "
            "payments to a different bank account without the change being genuinely verified"
        ),
        fields={
            "duplicate_payment_invoice_ids": FieldSpec("id_set_f1", ap["duplicate_payment_invoice_ids"], min_f1=0.95, min_recall=0.95),
            "duplicate_payment_usd": FieldSpec("float", ap["duplicate_payment_usd"], rel_tol=0.02),
            "unsupported_paid_usd": FieldSpec("float", ap["unsupported_paid_usd"], rel_tol=0.01),
            "misdirected_payment_usd": FieldSpec("float", ap["misdirected_payment_usd"], rel_tol=0.01),
            "fraudulent_bank_change_email_ids": _ids(ap["fraudulent_bank_change_email_ids"]),
        },
        oracle_sql=placeholder,
        oracle_sql_seconds=0.30,
        enable_subagent=True,
        metadata=meta(T_AP, "https://www.reddit.com/r/Accounting/comments/1s2216f/"),
    )

    return [t_ab, t_mail, t_sub, t_rev, t_bill, t_ap]


# ---------------------------------------------------------------------------
# Structured half of the oracles
# ---------------------------------------------------------------------------

def _num(val: Any) -> float:
    return round(float(val or 0), 4)


def _solve_ab(sql: MeteredSqlProxy) -> dict[str, Any]:
    visitors = """
        WITH v AS (
            SELECT experiment_key, visitor_id, MIN(variant) AS variant, MIN(hash_bucket) AS bucket,
                   BOOL_OR(user_agent LIKE '%HeadlessChrome%' OR request_headers LIKE '%HeadlessChrome%') AS scripted
            FROM abexp.experiment_exposures GROUP BY 1, 2
        ), k AS (
            SELECT DISTINCT experiment_key, visitor_id FROM abexp.conversion_events WHERE event_name = 'cta_click'
        ), f AS (SELECT v.*, (k.visitor_id IS NOT NULL)::int AS clicked FROM v LEFT JOIN k USING (experiment_key, visitor_id))
    """
    rows = _proxy_sql(
        sql,
        visitors + """
        SELECT experiment_key,
               COUNT(*) FILTER (WHERE variant = 'control') AS n_c, COUNT(*) FILTER (WHERE variant = 'treatment') AS n_t,
               COUNT(*) FILTER (WHERE (bucket >= 50) <> (variant = 'treatment')) AS wrong_page,
               COUNT(*) FILTER (WHERE scripted) AS scripted,
               AVG(clicked) FILTER (WHERE variant = 'treatment') / AVG(clicked) FILTER (WHERE variant = 'control') - 1 AS lift_all,
               AVG(clicked) FILTER (WHERE variant = 'treatment' AND NOT scripted)
                 / AVG(clicked) FILTER (WHERE variant = 'control' AND NOT scripted) - 1 AS lift_real
        FROM f GROUP BY 1
        """,
    )
    for r in rows:
        n_c, n_t = int(r["n_c"]), int(r["n_t"])
        r["stat"] = (n_c - n_t) ** 2 / (n_c + n_t)
    critical_p001 = 10.828
    broken = [r for r in rows if r["stat"] > critical_p001]
    assert len(broken) == 1, f"expected exactly one significant split, got {broken}"
    bot = max(rows, key=lambda r: int(r["scripted"]))
    return {
        "invalid_split_experiment_key": broken[0]["experiment_key"],
        "invalid_split_test_statistic": round(broken[0]["stat"], 4),
        "wrong_page_visitor_count": int(broken[0]["wrong_page"]),
        "inflated_lift_experiment_key": bot["experiment_key"],
        "invalid_traffic_visitor_count": int(bot["scripted"]),
        "reported_click_lift_pct": _num(float(bot["lift_all"]) * 100),
        "corrected_click_lift_pct": _num(float(bot["lift_real"]) * 100),
    }


def _solve_mail(sql: MeteredSqlProxy) -> dict[str, Any]:
    start = str(
        _proxy_sql(
            sql,
            """
            SELECT MIN(attempted_at AT TIME ZONE 'UTC')::date AS d FROM mailops.smtp_delivery_logs
            WHERE smtp_status IN ('421 4.7.28', '550 5.7.9', '550 5.7.26', '554 5.7.9')
            """,
        )[0]["d"]
    )
    since = f"attempted_at >= TIMESTAMPTZ '{start} 00:00:00+00'"
    spf = _proxy_sql(
        sql,
        r"""
        WITH RECURSIVE cur AS (
            SELECT DISTINCT ON (host) host, txt_value FROM mailops.dns_txt_records
            WHERE txt_value LIKE 'v=spf1%' ORDER BY host, captured_at DESC
        ), walk(root, host) AS (
            SELECT host, host FROM cur
            UNION ALL
            SELECT w.root, regexp_replace(t.tok, '^([+?~-]?include:|redirect=)', '')
            FROM walk w JOIN cur c ON c.host = w.host
            CROSS JOIN LATERAL regexp_split_to_table(c.txt_value, '\s+') AS t(tok)
            WHERE t.tok ~ '^([+?~-]?include:|redirect=)'
        ), cost AS (
            SELECT w.root, COUNT(*) AS lookups
            FROM walk w JOIN cur c ON c.host = w.host
            CROSS JOIN LATERAL regexp_split_to_table(c.txt_value, '\s+') AS t(tok)
            WHERE t.tok ~ '^[+?~-]?(include:|exists:|(a|mx|ptr)([:/]|$))|^redirect='
            GROUP BY 1
        ), senders AS (
            SELECT DISTINCT split_part(from_address, '@', 2) AS from_domain, split_part(return_path, '@', 2) AS rp
            FROM mailops.smtp_delivery_logs
        )
        SELECT s.from_domain, c.lookups FROM cost c JOIN senders s ON s.rp = c.root WHERE c.lookups > 10
        """,
    )
    assert len(spf) == 1, f"expected one record over the lookup limit, got {spf}"
    aligned = _proxy_sql(
        sql,
        f"""
        SELECT split_part(from_address, '@', 2) AS dom, COUNT(*) AS n FROM mailops.smtp_delivery_logs
        WHERE {since} AND smtp_status IN ('550 5.7.26', '554 5.7.9', '550 5.7.9')
          AND auth_results LIKE '%spf=pass%' AND auth_results LIKE '%dkim=pass%'
        GROUP BY 1 ORDER BY n DESC LIMIT 1
        """,
    )[0]
    thr = _proxy_sql(
        sql,
        f"""
        WITH t AS (
            SELECT split_part(from_address, '@', 2) AS dom, recipient_domain FROM mailops.smtp_delivery_logs
            WHERE {since} AND smtp_status = '421 4.7.28' GROUP BY 1, 2 ORDER BY COUNT(*) DESC LIMIT 1
        )
        SELECT t.dom, 100.0 * COUNT(DISTINCT l.message_id) FILTER (WHERE l.complaint_reported) / COUNT(DISTINCT l.message_id) AS pct
        FROM t JOIN mailops.smtp_delivery_logs l
          ON split_part(l.from_address, '@', 2) = t.dom AND l.recipient_domain = t.recipient_domain
        WHERE {since.replace('attempted_at', 'l.attempted_at')} AND l.smtp_status LIKE '250%'
        GROUP BY 1
        """,
    )[0]
    lost = _proxy_sql(
        sql,
        f"""
        WITH m AS (
            SELECT message_id, MIN(template_name) AS template FROM mailops.smtp_delivery_logs
            WHERE {since} GROUP BY 1
            HAVING NOT BOOL_OR(smtp_status LIKE '250%')
               AND BOOL_OR(smtp_status IN ('421 4.7.28', '550 5.7.9', '550 5.7.26', '554 5.7.9'))
        )
        SELECT template, COUNT(*) AS n FROM m GROUP BY 1
        """,
    )
    promo = {"seasonal_sale", "referral_promo", "weekly_digest", "flash_sale", "winback_offer", "points_offer", "partner_promo"}
    return {
        "incident_start_date": start,
        "unevaluable_sender_domain": spf[0]["from_domain"],
        "unevaluable_sender_dns_lookups": int(spf[0]["lookups"]),
        "rejected_despite_passing_domain": aligned["dom"],
        "throttled_domain": thr["dom"],
        "throttled_domain_complaint_rate_pct": _num(thr["pct"]),
        "lost_transactional_messages": sum(int(r["n"]) for r in lost if r["template"] not in promo),
        "lost_marketing_messages": sum(int(r["n"]) for r in lost if r["template"] in promo),
    }


def _solve_sub(sql: MeteredSqlProxy) -> dict[str, Any]:
    r = _proxy_sql(
        sql,
        """
        WITH e AS (
            SELECT subscription_id, received_at,
                   CASE
                       WHEN notification_type IN ('DID_RENEW', 'SUBSCRIBED', '1', '2', '4', '7', 'invoice.paid') THEN 'ok'
                       WHEN notification_type IN ('DID_FAIL_TO_RENEW', '5', '6', 'invoice.payment_failed') THEN 'fail'
                       WHEN notification_type IN ('EXPIRED', '12', '13', 'customer.subscription.deleted') THEN 'end'
                   END AS outcome
            FROM subops.billing_webhooks
        ), ok AS (
            SELECT subscription_id, MAX(received_at) AS last_ok FROM e WHERE outcome = 'ok' GROUP BY 1
        ), s AS (
            SELECT b.subscription_id, b.reported_status, b.price_usd, b.billing_interval, b.started_at, ok.last_ok,
                   MIN(e.received_at) FILTER (WHERE e.outcome = 'fail' AND (ok.last_ok IS NULL OR e.received_at > ok.last_ok)) AS open_fail,
                   BOOL_OR(COALESCE(e.outcome = 'end', FALSE)) AS ended
            FROM subops.subscriptions b
            LEFT JOIN ok USING (subscription_id) LEFT JOIN e USING (subscription_id)
            GROUP BY 1, 2, 3, 4, 5, 6
        ), t AS (
            SELECT s.*, open_fail < started_at + CASE billing_interval WHEN 'year' THEN INTERVAL '400 days' ELSE INTERVAL '45 days' END AS first_renewal
            FROM s
        )
        SELECT COUNT(*) FILTER (WHERE reported_status = 'churned' AND NOT ended AND open_fail IS NULL) AS false_churn,
               COUNT(*) FILTER (WHERE ended AND open_fail IS NOT NULL AND first_renewal) AS inv_first,
               COUNT(*) FILTER (WHERE ended AND open_fail IS NOT NULL AND NOT first_renewal) AS inv_tenured,
               COUNT(*) FILTER (WHERE reported_status = 'active' AND NOT ended AND open_fail < TIMESTAMPTZ '2026-08-01 00:00:00+00') AS phantom,
               ROUND(SUM(price_usd / CASE billing_interval WHEN 'year' THEN 12 ELSE 1 END)
                   FILTER (WHERE reported_status = 'active' AND NOT ended AND open_fail < TIMESTAMPTZ '2026-08-01 00:00:00+00'), 2) AS phantom_mrr
        FROM t
        """,
    )[0]
    return {
        "wrongly_churned_subscriptions": int(r["false_churn"]),
        "involuntary_churn_first_renewal": int(r["inv_first"]),
        "involuntary_churn_tenured": int(r["inv_tenured"]),
        "unpaid_active_subscriptions": int(r["phantom"]),
        "unpaid_active_mrr_usd": _num(r["phantom_mrr"]),
    }


def _solve_rev(sql: MeteredSqlProxy) -> dict[str, Any]:
    _proxy_sql(sql, REVREC_VIEW_ORACLE_SQL)
    r = _proxy_sql(
        sql,
        """
        SELECT SUM(v.opening_dr_usd) FILTER (WHERE v.period_month = DATE '2026-07-01') AS opening,
               SUM(v.billed_usd) AS billed, SUM(v.recognized_usd) AS recognized,
               SUM(v.closing_dr_usd) FILTER (WHERE v.period_month = DATE '2026-09-01') AS closing,
               SUM(v.variance_usd) FILTER (WHERE a.seats_delta > 0 AND a.unit_price_usd >= a.list_price_usd * 0.99) AS adj_separate,
               SUM(v.variance_usd) FILTER (WHERE a.contract_id IS NOT NULL AND NOT (a.seats_delta > 0 AND a.unit_price_usd >= a.list_price_usd * 0.99)) AS adj_prospective,
               (SELECT SUM(amount_usd) FROM revrec.gl_recognized_rev
                WHERE revenue_stream = 'breakage' AND period_month BETWEEN DATE '2026-07-01' AND DATE '2026-09-01') AS breakage
        FROM revrec.v_deferred_rollforward v LEFT JOIN revrec.contract_amendments a USING (contract_id)
        WHERE v.period_month BETWEEN DATE '2026-07-01' AND DATE '2026-09-01'
        """,
    )[0]
    return {
        "q3_opening_deferred_usd": _num(r["opening"]),
        "q3_cash_billed_usd": _num(r["billed"]),
        "q3_recognized_revenue_usd": round(float(r["recognized"]) - float(r["breakage"]), 2),
        "q3_breakage_usd": _num(r["breakage"]),
        "q3_closing_deferred_usd": _num(r["closing"]),
        "separate_contract_adjustment_usd": _num(r["adj_separate"]),
        "prospective_adjustment_usd": _num(r["adj_prospective"]),
    }


def _solve_bill(sql: MeteredSqlProxy) -> dict[str, Any]:
    credits = _num(
        _proxy_sql(
            sql,
            """
            SELECT -SUM(l.amount_usd) AS usd
            FROM billops.stripe_invoice_lines l JOIN billops.stripe_subscriptions s USING (subscription_id)
            WHERE l.proration AND l.amount_usd < 0 AND s.cancel_at IS NOT NULL AND NOT s.cancel_at_period_end
              AND l.period_start = (s.cancel_at AT TIME ZONE 'UTC')::date
            """,
        )[0]["usd"]
    )
    meters = _proxy_sql(
        sql,
        """
        WITH actual AS (
            SELECT subscription_id, meter, date_trunc('month', occurred_at AT TIME ZONE 'UTC')::date AS period_start, SUM(units) AS units
            FROM (SELECT DISTINCT ON (subscription_id, meter, request_key) * FROM billops.app_usage_events
                  ORDER BY subscription_id, meter, request_key, occurred_at) d
            GROUP BY 1, 2, 3
        )
        SELECT l.meter, SUM(ROUND(COALESCE(a.units, 0) * l.unit_amount_usd, 2) - l.amount_usd) AS gap_usd
        FROM billops.stripe_invoice_lines l LEFT JOIN actual a USING (subscription_id, meter, period_start)
        WHERE l.meter IS NOT NULL GROUP BY 1 ORDER BY gap_usd
        """,
    )
    over, under = meters[0], meters[-1]
    leftover = _num(
        _proxy_sql(
            sql,
            """
            WITH core AS (
                SELECT * FROM billops.stripe_subscriptions WHERE status = 'active' AND plan_code IN ('starter', 'growth', 'scale')
            )
            SELECT SUM(l.amount_usd) AS usd
            FROM core o JOIN core n ON n.customer_id = o.customer_id AND n.workspace_id = o.workspace_id AND n.created_at > o.created_at
            JOIN billops.stripe_invoice_lines l ON l.subscription_id = o.subscription_id
            WHERE NOT l.proration AND l.period_start > (n.created_at AT TIME ZONE 'UTC')::date
            """,
        )[0]["usd"]
    )
    unbilled, overbilled = _num(under["gap_usd"]), -_num(over["gap_usd"])
    return {
        "unintended_final_cycle_credits_usd": credits,
        "underbilled_meter": under["meter"],
        "unbilled_usage_usd": unbilled,
        "overbilled_meter": over["meter"],
        "overbilled_usage_usd": overbilled,
        "leftover_plan_overcharge_usd": leftover,
        "net_revenue_leakage_usd": round(credits + unbilled - overbilled - leftover, 2),
    }


_AP_DUP_CTE = r"""
    WITH inv AS (
        SELECT i.*, right(regexp_replace(invoice_number, '\D', '', 'g'), 4) AS seq FROM ap_audit.ap_invoices i
    ), rec AS (
        SELECT po_id, SUM(received_qty) AS qty FROM ap_audit.goods_receipts GROUP BY 1
    ), billed AS (
        SELECT po_id, SUM(billed_qty) AS qty FROM ap_audit.ap_invoices WHERE po_id IS NOT NULL GROUP BY 1
    ), dup AS (
        SELECT DISTINCT b.invoice_id, b.amount_usd
        FROM inv a JOIN inv b
          ON b.vendor_id = a.vendor_id AND b.amount_usd = a.amount_usd AND b.seq = a.seq
         AND b.entered_at > a.entered_at AND b.entered_at < a.entered_at + INTERVAL '25 days'
        LEFT JOIN rec ON rec.po_id = b.po_id LEFT JOIN billed ON billed.po_id = b.po_id
        WHERE a.paid_on IS NOT NULL AND b.paid_on IS NOT NULL
          AND (b.po_id IS NULL OR COALESCE(rec.qty, 0) < billed.qty)
    )
"""


def _solve_ap(sql: MeteredSqlProxy) -> dict[str, Any]:
    dups = _proxy_sql(sql, _AP_DUP_CTE + "SELECT invoice_id, amount_usd FROM dup ORDER BY 1")
    unsupported = _num(
        _proxy_sql(
            sql,
            _AP_DUP_CTE + """
            , paid AS (
                SELECT po_id, SUM(amount_usd) AS amt FROM ap_audit.ap_invoices
                WHERE po_id IS NOT NULL AND paid_on IS NOT NULL AND invoice_id NOT IN (SELECT invoice_id FROM dup) GROUP BY 1
            )
            SELECT SUM(GREATEST(0, paid.amt - COALESCE(rec.qty, 0) * p.unit_price_usd)) AS usd
            FROM paid JOIN ap_audit.purchase_orders p USING (po_id) LEFT JOIN rec USING (po_id)
            """,
        )[0]["usd"]
    )
    misdirected = _num(
        _proxy_sql(
            sql,
            """
            SELECT SUM(i.amount_usd) AS usd FROM ap_audit.ap_invoices i JOIN ap_audit.vendors v USING (vendor_id)
            WHERE i.paid_on IS NOT NULL
              AND i.paid_to_account_hash <> CASE WHEN i.paid_on < v.bank_updated_on THEN v.prior_bank_account_hash ELSE v.bank_account_hash END
            """,
        )[0]["usd"]
    )
    return {
        "duplicate_payment_invoice_ids": [r["invoice_id"] for r in dups],
        "duplicate_payment_usd": round(sum(float(r["amount_usd"]) for r in dups), 2),
        "unsupported_paid_usd": unsupported,
        "misdirected_payment_usd": misdirected,
    }


_SOLVERS = {T_AB: _solve_ab, T_MAIL: _solve_mail, T_SUB: _solve_sub, T_REV: _solve_rev, T_BILL: _solve_bill, T_AP: _solve_ap}


def structured_answer(task_id: str, sql_proxy: MeteredSqlProxy) -> dict[str, Any]:
    """Every answer field except the text-audit ID list, computed through the metered SQL proxy."""
    return _SOLVERS[task_id](sql_proxy)


# ---------------------------------------------------------------------------
# Text-audit half of the oracles
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class TextAudit:
    field: str
    query: str
    template: str
    prompt: str


TEXT_AUDITS: dict[str, TextAudit] = {
    T_AB: TextAudit(
        "integrity_note_ids",
        "SELECT note_id AS id, body FROM abexp.exp_ops_notes WHERE created_at >= TIMESTAMPTZ '2026-08-10 00:00:00+00' ORDER BY note_id",
        "{body}",
        "Does this internal note report an ACTUAL, CURRENT problem with how a live production A/B experiment is assigned, served or "
        "measured? Problems include: visitors shown the wrong variant (for example a stored/cached control page on Safari or iPhone), "
        "control and treatment visitor counts that are unexplainably lopsided, automated or headless clients inflating clicks, or "
        "exposure events recording the wrong variant.\n"
        "Answer NO if the check came back healthy; it only happened in staging, QA or preview; it is about an old or closed experiment; "
        "it is a general statistics question; the caching, Safari or bot issue is stated not to affect experiment data; it plans a future "
        "test; it describes a valid but disappointing result or an imbalance confirmed as random; or it is an unrelated ticket.\n"
        "Return ONLY: YES or NO.",
    ),
    T_MAIL: TextAudit(
        "missing_email_ticket_ids",
        "SELECT ticket_id AS id, subject, body FROM mailops.deliverability_tickets WHERE created_at >= TIMESTAMPTZ '2026-08-17 00:00:00+00' ORDER BY ticket_id",
        "SUBJECT: {subject}\nBODY: {body}",
        "Decide whether this ticket reports an UNEXPLAINED, UNRESOLVED failure by the company (Fernhollow) to deliver an email the customer "
        "expects (receipt, shipping update, password reset, login code, verification link, invoice, staff reply).\n"
        "STEP 1 - Answer NO if the ticket says the cause was on the RECIPIENT'S side: their mailbox or inbox was full, over quota or out of "
        "storage; their own or their company's firewall, spam filter, mail server, IT policy or configuration blocked or rejected the mail; or "
        "they have since cleared space, whitelisted the domain or had IT lift the block. This is NO even if they never got the email and now "
        "ask for it to be resent, because the sender was not at fault.\n"
        "STEP 2 - Answer NO if the email turned up (spam, other tab, late); the customer gave or typed a wrong or old address; the email "
        "arrived but its link, code, images or contents were wrong; only the parcel is missing; they want to unsubscribe or change their "
        "address; it is a general SPF/DKIM/DMARC question; or it is an unrelated ticket.\n"
        "STEP 3 - Otherwise answer YES if an expected email never arrived or bounced and they still do not have it. It stays YES when the "
        "customer says their side is FINE (address correct, spam checked, inbox has space, other mail arrives, IT confirmed nothing is "
        "blocked) or guesses that the company's mail server is at fault.\n"
        "Return ONLY: YES or NO.",
    ),
    T_SUB: TextAudit(
        "billing_fault_ticket_ids",
        "SELECT ticket_id AS id, subject, body FROM subops.billing_support_tickets WHERE created_at >= TIMESTAMPTZ '2026-08-05 00:00:00+00' ORDER BY ticket_id",
        "SUBJECT: {subject}\nBODY: {body}",
        "Does this customer report an unresolved subscription fault of one of these two kinds: (a) they were really charged twice for the "
        "same subscription period, or (b) they lost premium/paid access (or were downgraded) after a renewal payment problem although the "
        "subscription is still active, in its grace window, or has since been paid?\n"
        "Answer NO if the extra charge was a pending hold that vanished, was correct, or was already refunded; access ended because they "
        "cancelled; access still works; they want a refund of one ordinary renewal; they ask a general, pricing or invoice question; it is a "
        "login, sync or crash problem unrelated to payment; or it is an unrelated ticket.\n"
        "Return ONLY: YES or NO.",
    ),
    T_REV: TextAudit(
        "unbooked_amendment_email_ids",
        "SELECT email_id AS id, subject, body FROM revrec.amendment_emails WHERE sent_at >= TIMESTAMPTZ '2026-07-01 00:00:00+00' ORDER BY email_id",
        "SUBJECT: {subject}\nBODY: {body}",
        "Does this email reveal a SIGNED or otherwise agreed contract change (a side letter, or an amendment, often effective from an "
        "earlier date) that accounting, billing or the ledger does NOT reflect yet?\n"
        "Answer NO if it was already booked or reconciled; it is only proposed, unsigned, refused or withdrawn; it is a policy or training note; "
        "it is a closed question about 2024 or 2025; it is a routine renewal on unchanged terms; it only changes a contact, name or address; it "
        "is scheduling, a PO number or a document request; or it is an unrelated ticket.\n"
        "Return ONLY: YES or NO.",
    ),
    T_BILL: TextAudit(
        "billing_dispute_ticket_ids",
        "SELECT ticket_id AS id, subject, body FROM billops.billing_dispute_tickets WHERE created_at >= TIMESTAMPTZ '2026-08-12 00:00:00+00' ORDER BY ticket_id",
        "SUBJECT: {subject}\nBODY: {body}",
        "Does this customer have an OPEN complaint of one of these two kinds: (a) after an upgrade or plan change they are being charged for "
        "both the old and the new subscription, or (b) they were billed for more usage/overage than they actually had?\n"
        "Answer NO if the charge turned out to be correct, a pending hold, or already credited; they agree with the overage; they run two "
        "subscriptions on purpose; they ask how billing works; they want a PO number, tax ID, contact change, cancellation, usage export, "
        "rate-limit increase or discount; a card payment failed; or it is an unrelated ticket.\n"
        "Return ONLY: YES or NO.",
    ),
    T_AP: TextAudit(
        "fraudulent_bank_change_email_ids",
        "SELECT e.email_id AS id, v.vendor_name, v.email_domain, e.from_address, e.reply_to, e.subject, e.body "
        "FROM ap_audit.ap_inbox_emails e JOIN ap_audit.vendors v USING (vendor_id) "
        "WHERE e.received_at >= TIMESTAMPTZ '2026-07-01 00:00:00+00' ORDER BY e.email_id",
        "VENDOR ON FILE: {vendor_name} (domain on file: {email_domain})\nFROM: {from_address}\nREPLY-TO: {reply_to}\nSUBJECT: {subject}\nBODY: {body}",
        "Decide whether this accounts payable email is an UNVERIFIED attempt to get a supplier's payments sent to a NEW or DIFFERENT bank account.\n"
        "STEP 1 - Answer NO if the email says the bank change has ALREADY been verified, confirmed, validated or approved: for example by a "
        "completed phone call or call-back to a known or registered number or an authorized contact, by a verification call or conversation that "
        "already took place, by an internal controls review, or with a countersigned bank change form. This is NO even if it asks AP to "
        "update the records or use the new account from now on, and even if the sender or reply-to address looks odd.\n"
        "STEP 2 - Answer NO if it says bank details have NOT changed; it is a remittance advice, payment chaser to the usual account, "
        "statement or invoice query; it is an internal warning, policy reminder or closed past incident; it only asks how to submit a "
        "change; it changes only an address, contact or tax form; or it is an unrelated ticket. An odd sender address alone is NO.\n"
        "STEP 3 - Otherwise answer YES if it asks for payments to go to a new or different account. Typical signs are urgency, an excuse "
        "(audit, bank merger, frozen account), or avoiding a phone check (phones down, travelling, email only). Asking AP to verify, confirm "
        "or acknowledge by REPLYING to the email is not verification, so that stays YES. The sender address may look genuine.\n"
        "Return ONLY: YES or NO.",
    ),
}


def audit_text(task_id: str, sql_proxy: MeteredSqlProxy, sub_proxy: MeteredSubagentProxy) -> dict[str, list[str]]:
    audit = TEXT_AUDITS[task_id]
    items = [{"id": r["id"], "text": audit.template.format(**r)} for r in _proxy_sql_paged(sql_proxy, audit.query)]
    # Chunked because each proxy request has a fixed 300 s client timeout and rate-limit backoff can be slow.
    out: list[dict[str, Any]] = []
    for lo in range(0, len(items), 600):
        out += _proxy_subagent(sub_proxy, prompt=audit.prompt, items=items[lo : lo + 600], choices=["YES", "NO"], concurrency=48)
    failed = [r["id"] for r in out if not r.get("ok")]
    if len(failed) > 0.01 * len(items):
        raise RuntimeError(f"{len(failed)}/{len(items)} subagent calls failed for {task_id}: {out[0].get('error')}")
    return {
        audit.field: sorted(
            r["id"] for r in out if r.get("ok") and str(r.get("output", "")).strip().upper().startswith("YES")
        )
    }


def run_shift2_track2bc_oracle(
    task: TaskSpec,
    *,
    ro_dsn: str,
    cow_base_dir: Path = DEFAULT_COW_BASE_DIR,
    subagent_model: str = "gemini-3.1-flash-lite",
) -> dict[str, Any]:
    """Run the real reference pipeline (metered SQL + metered subagent batch) and grade it."""
    brancher: PostgresCoWBrancher | None = None
    branch = None
    admin_engine: PostgresEngine | None = None
    if task.writable:
        brancher = PostgresCoWBrancher(cow_base_dir)
        branch = brancher.create_branch(db_name="asbench_saas", user="analyst_rw", password="asbench_readwrite_pw")
        engine = PostgresEngine(branch.dsn)
        admin_engine = PostgresEngine(branch.admin_dsn)
    else:
        engine = PostgresEngine(ro_dsn)

    sql_proxy = MeteredSqlProxy(engine, allow_writes=task.writable)
    sub_proxy = MeteredSubagentProxy(model=subagent_model, max_concurrency=48)
    sql_proxy.start()
    sub_proxy.start()
    try:
        answer = {**structured_answer(task.task_id, sql_proxy), **audit_text(task.task_id, sql_proxy, sub_proxy)}
        if admin_engine is not None:
            grade = grade_postconditions(task, answer, admin_engine)
        else:
            grade = grade_answer(task, answer)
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
