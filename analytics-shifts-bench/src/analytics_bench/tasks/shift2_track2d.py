"""Shift 2 Track 2D (`shift2d_domain_ops`) Practitioner Benchmark (6 read-only tasks).

Prompts open with the forum OP's own words. Where the OP text named the diagnosis or contradicted the
seeded data it was cut or adjusted; `metadata["prompt_provenance"]` records what changed per task.
"""

from __future__ import annotations

import json
import re
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from analytics_bench.engines.base import QueryEngine
from analytics_bench.engines.postgres import DEFAULT_COW_BASE_DIR, PostgresEngine
from analytics_bench.harness.sql_proxy import MeteredSqlProxy
from analytics_bench.harness.subagent_proxy import MeteredSubagentProxy
from analytics_bench.tasks.shift2_multihop import _proxy_sql_paged
from analytics_bench.tasks.shift2_verbatim import _proxy_sql, _proxy_subagent
from analytics_bench.tasks.spec import FieldSpec, TaskSpec, grade_answer
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.shift2_track2d_seed import (
    AFFOPS_ORACLE_PATH,
    FINOPS_ORACLE_PATH,
    INVOPS_ORACLE_PATH,
    RCM_ORACLE_PATH,
    RETFRAUD_ORACLE_PATH,
    SECOPS_ORACLE_PATH,
)

TRACK = "shift2d_domain_ops"
RO_DSN = "host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=asbench_readonly_pw"


def _load_oracle(path: Path) -> dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(
            f"Shift 2 Track 2D oracle file missing: {path}. "
            "Run `python3 -m analytics_bench.world.shift2_track2d_seed` first."
        )
    return json.loads(path.read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# Task Cards
# ---------------------------------------------------------------------------

SHIFT2_TRACK2D_TASK_CARDS: dict[str, dict[str, Any]] = {
    "s2_t2d_aws_nat_s3_bill_spike": {
        "task_id": "s2_t2d_aws_nat_s3_bill_spike",
        "title": "NAT Gateway Spend Spike After a New Availability Zone",
        "source_thread": "r/aws `1kbctcj` + `7obna5` (OP-only)",
        "schemas": ["finops"],
        "writable_cow": False,
        "parametric_hops": [
            "`pl-63a5400a` is the us-east-1 S3 prefix list and `pl-02cd2c6b` is DynamoDB, so one endpoint route does not cover the other",
            "Of 6 route tables without the S3 route, only one also sends S3 traffic through NAT (others are isolated, IGW-routed or unattached)",
            "S3 us-west-2 ranges (`52.218.128.0/17`, `52.92.128.0/17`) still need NAT after the fix; a gateway endpoint is region-local",
            "CUR bills GiB (2^30 bytes); NAT processing applies to all bytes, the cross-AZ charge only until the zone got its own NAT gateway",
        ],
        "deliverable_keys": [
            "misconfigured_route_table_id",
            "misconfigured_az",
            "regression_start_date",
            "avoidable_september_usd",
            "avoidable_september_cross_az_usd",
            "remaining_september_s3_nat_usd",
            "root_cause_ticket_ids",
        ],
    },
    "s2_t2d_phantom_inventory_bullwhip": {
        "task_id": "s2_t2d_phantom_inventory_bullwhip",
        "title": "Stockouts With Inventory in the System",
        "source_thread": "r/supplychain `1jh9d7i` + `1wo1xo7` (OP-only)",
        "schemas": ["invops"],
        "writable_cow": False,
        "parametric_hops": [
            "Book-to-physical shortage must add dock receipts not yet posted in ERP, and sum the latest count of every bin",
            "Actual lead time runs from order to dock; order-to-ERP-posting makes four on-time suppliers look late",
            "A reorder point built on a stale lead time runs out by the size of the shift unless safety stock hides it",
            "POs released above the reorder point are panic buys that the planning parameters did not call for",
        ],
        "deliverable_keys": [
            "phantom_stockout_sku_ids",
            "phantom_writeoff_usd",
            "lead_time_drift_supplier_ids",
            "lead_time_drift_days",
            "demand_surge_stockout_sku_count",
            "above_reorder_point_po_usd",
            "unentered_supply_email_ids",
        ],
    },
    "s2_t2d_ecommerce_switcheroo_fraud": {
        "task_id": "s2_t2d_ecommerce_switcheroo_fraud",
        "title": "Junk Returns Ring vs a Defective Lot",
        "source_thread": "r/FulfillmentByAmazon `1sqviyy` + `bpey9g` (OP-only)",
        "schemas": ["retfraud"],
        "writable_cow": False,
        "parametric_hops": [
            "Return fraud shows as carrier weight mismatch in both directions (empty boxes and heavier filler)",
            "The ring is only connected through alternating shared-address and shared-device links",
            "A freight-forwarder address, a dorm and a public device link honest buyers with matching weights",
            "A defective lot shows a high return rate against sibling lots of the same SKU with matching weights and unrelated buyers",
        ],
        "deliverable_keys": [
            "ring_buyer_account_ids",
            "ring_mismatched_refund_usd",
            "defective_sku_id",
            "defective_lot_code",
            "defective_lot_refund_usd",
            "substituted_return_note_ids",
        ],
    },
    "s2_t2d_affiliate_coupon_leakage": {
        "task_id": "s2_t2d_affiliate_coupon_leakage",
        "title": "Leaked Private Codes and Hijacked Affiliate Commissions",
        "source_thread": "r/ecommerce `1p1v14a` + `1k6zjfa` (OP-only)",
        "schemas": ["affops"],
        "writable_cow": False,
        "parametric_hops": [
            "Last-click attribution lets an extension take credit seconds before checkout on an organic or paid-search session",
            "Re-clicks and one-click purchases also have a late affiliate click but began with the affiliate",
            "Coupon aggregator domains (`retailmenot.com`, `couponfollow.com`, `simplycodes.com`, `joinhoney.com`) mark public exposure of private codes",
            "Hijacked orders pay twice: discount plus commission",
        ],
        "deliverable_keys": [
            "hijacking_affiliate_ids",
            "hijacked_order_count",
            "hijacked_payout_usd",
            "leaked_private_code_discount_usd",
            "legitimate_affiliate_commission_usd",
            "violation_email_ids",
        ],
    },
    "s2_t2d_healthcare_rcm_denials": {
        "task_id": "s2_t2d_healthcare_rcm_denials",
        "title": "Technical Denial Surge and Recoverable AR",
        "source_thread": "r/CodingandBilling `1rkfa6b` + `1lqy5ae` (OP-only)",
        "schemas": ["rcm"],
        "writable_cow": False,
        "parametric_hops": [
            "X12 835 group codes: `CO-45` is contractual, `PR-1`/`PR-2` are patient responsibility, `OA-23` is prior-payer impact; none is a denial",
            "`CO-97`/`CO-236` (with `N19`/`M15`) are bundling edits, `CO-29` is timely filing and cannot be recovered",
            "Modifiers `25`/`59` fail the new edit while `XS`/`XE`/`XU` pass",
            "Resubmitted claims have several remittances; only the latest one shows what is still open",
        ],
        "deliverable_keys": [
            "surge_payers",
            "surge_start_date",
            "failing_modifiers",
            "open_denied_usd",
            "timely_filing_denied_usd",
            "recoverable_bundling_usd",
            "rebill_candidate_note_ids",
        ],
    },
    "s2_t2d_entra_aitm_mfa_bypass": {
        "task_id": "s2_t2d_entra_aitm_mfa_bypass",
        "title": "Mailbox Takeover Despite Number-Matching MFA",
        "source_thread": "r/sysadmin `1fca7ge` + r/blueteamsec `1t53uh0` (OP-only)",
        "schemas": ["secops"],
        "writable_cow": False,
        "parametric_hops": [
            "Entra result codes: `0` success, `50074` MFA required, `50126` bad password, `53003` blocked by Conditional Access",
            "Session replay: several IPs on one `correlation_id`, no `device_id`, `previously_satisfied`, hosting-provider ASN",
            "ASN ownership: DigitalOcean, Vultr and BL Networks vs mobile carriers, Zscaler, a consumer VPN and an AWS-hosted app",
            "Persistence: hiding/forwarding inbox rules and new MFA methods, tied to the intruder through the client IP",
        ],
        "deliverable_keys": [
            "compromised_user_ids",
            "attacker_asns",
            "first_takeover_date",
            "persistence_action_count",
            "exfil_forward_domains",
            "compromise_report_ticket_ids",
        ],
    },
}

_NOTE_FIELD = {"min_f1": 0.85, "min_recall": 0.82}


def compile_shift2_track2d_new_tasks(cfg: WorldConfig, engine: QueryEngine) -> list[TaskSpec]:
    """Compile the 6 new Track 2D tasks from the held-out oracle files."""
    del cfg, engine
    o_fin = _load_oracle(FINOPS_ORACLE_PATH)
    o_inv = _load_oracle(INVOPS_ORACLE_PATH)
    o_ret = _load_oracle(RETFRAUD_ORACLE_PATH)
    o_aff = _load_oracle(AFFOPS_ORACLE_PATH)
    o_rcm = _load_oracle(RCM_ORACLE_PATH)
    o_sec = _load_oracle(SECOPS_ORACLE_PATH)

    def make(task_id: str, prompt: str, fields: dict[str, FieldSpec], url: str, provenance: str) -> TaskSpec:
        card = SHIFT2_TRACK2D_TASK_CARDS[task_id]
        if list(fields) != card["deliverable_keys"]:
            raise RuntimeError(f"{task_id}: graded fields do not match the task card")
        return TaskSpec(
            task_id=task_id,
            track=TRACK,
            shift=2,
            title=card["title"],
            prompt=prompt,
            oracle_sql="/* executable oracle via run_shift2_track2d_oracle */",
            oracle_sql_seconds=0.3,
            fields=fields,
            enable_subagent=True,
            metadata={"task_card": card, "forum_reference": url, "prompt_provenance": provenance},
        )

    finops = make(
        "s2_t2d_aws_nat_s3_bill_spike",
        (
            "We recently discovered that a single NAT Gateway racked up about 4 TB/day of traffic for weeks before any "
            "alarms fired. It looked \"textbook safe\" until our finance team almost fainted. Cost Explorer alerts only "
            "triggered after the month closed. Our understanding was that any traffic to the s3 was free?\n\n"
            "The `finops` schema has our cost and usage report, current route tables, summarized VPC flows, and the "
            "infra ticket/PR/Slack export. Several things changed in August, so please separate what we did wrong from "
            "traffic we simply have to pay for. All dates are UTC; price everything at the rates we were actually billed.\n\n"
            "Write `answer.json` with:\n"
            "- `misconfigured_route_table_id`: string (the one route table whose configuration causes the avoidable spend)\n"
            "- `misconfigured_az`: string (its availability zone, e.g. `us-west-2b`)\n"
            "- `regression_start_date`: string (`YYYY-MM-DD`, first day of the avoidable traffic)\n"
            "- `avoidable_september_usd`: float (September 2026 usage charges that correcting that route table would have "
            "eliminated: NAT data processing plus any cross-AZ transfer on the same bytes; not hourly charges)\n"
            "- `avoidable_september_cross_az_usd`: float (the cross-AZ part of the figure above)\n"
            "- `remaining_september_s3_nat_usd`: float (September NAT data-processing charges, across all subnets, for S3 "
            "traffic that would still go through NAT after the correction)\n"
            "- `root_cause_ticket_ids`: list of all `ticket_id` strings in `finops.infra_tickets` that report or diagnose "
            "this production cost regression itself (not other environments, other cost topics, or healthy checks)"
        ),
        {
            "misconfigured_route_table_id": FieldSpec("str", o_fin["misconfigured_route_table_id"]),
            "misconfigured_az": FieldSpec("str", o_fin["misconfigured_az"]),
            "regression_start_date": FieldSpec("date", o_fin["regression_start_date"], abs_tol=0),
            "avoidable_september_usd": FieldSpec("float", o_fin["avoidable_september_usd"], rel_tol=0.015),
            "avoidable_september_cross_az_usd": FieldSpec("float", o_fin["avoidable_september_cross_az_usd"], rel_tol=0.02),
            "remaining_september_s3_nat_usd": FieldSpec("float", o_fin["remaining_september_s3_nat_usd"], rel_tol=0.02),
            "root_cause_ticket_ids": FieldSpec("id_set_f1", o_fin["root_cause_ticket_ids"], **_NOTE_FIELD),
        },
        "https://www.reddit.com/r/aws/comments/1kbctcj/we_accidentally_blew_97_k_in_30_days_on_one_nat/",
        "OP sentences from 1kbctcj plus one from 7obna5. Cut: region, dollar total, unit prices, endpoint/prefix-list "
        "remarks and the OP's remediation list, because they state the answer or contradict the seeded data.",
    )

    invops = make(
        "s2_t2d_phantom_inventory_bullwhip",
        (
            "Last week we ran out of a key material — not because the supplier messed up, but because we didn't catch the "
            "gap in time. Funny thing is, the data was all technically there. Inventory said we had enough. Forecast said "
            "demand was picking up. The PO was placed — just a few days too late. No one spotted it.\n\n"
            "I don't think this is some rare edge case. It's just really hard to keep track of what's actually at risk when "
            "the info lives in 5 different places. In response people have started to raise safety stock, and I just have a "
            "gut feeling it's not quite the same thing as fixing the problem.\n\n"
            "Go through the `invops` schema for Q3 2026 (Jul 1 - Sep 30) and tell us what really caused each stockout (a day "
            "where shipped units fell short of demand). How our data works: ERP snapshots are start-of-day, after that "
            "day's receipts; a SKU is frozen while it is counted, so compare a count with the same day's snapshot; a bin "
            "recounted on the same day replaces its earlier count; cycle counts have not been posted to ERP; count "
            "differences within 2% of book are normal.\n\n"
            "Write `answer.json` with:\n"
            "- `phantom_stockout_sku_ids`: list of `sku_id` strings that stocked out in Q3 and whose stock was not physically there\n"
            "- `phantom_writeoff_usd`: float (at standard cost, for every SKU that is short at its most recent count, the units "
            "that would still be missing after everything that had physically arrived is booked)\n"
            "- `lead_time_drift_supplier_ids`: list of `supplier_id` strings whose real delivery lead time moved away from the configured one\n"
            "- `lead_time_drift_days`: int (typical size of that shift in days)\n"
            "- `demand_surge_stockout_sku_count`: int (SKUs whose Q3 stockouts came from demand well above forecast)\n"
            "- `above_reorder_point_po_usd`: float (standard-cost value of POs ordered in Q3 on days when that day's ERP "
            "on-hand plus open PO units was already above the SKU's reorder point)\n"
            "- `unentered_supply_email_ids`: list of all `email_id` strings in `invops.supply_emails` showing that our ERP "
            "record is wrong for a specific order: the goods are here (or proven delivered to us) but ERP still has the order open, "
            "or the delivery date moved later and ERP still has the old one. Do not list deliveries that came as promised and "
            "only await routine posting, orders the supplier misrouted to another customer, or count/packing-slip variances"
        ),
        {
            "phantom_stockout_sku_ids": FieldSpec("id_set_f1", o_inv["phantom_stockout_sku_ids"], min_f1=0.95, min_recall=0.95),
            "phantom_writeoff_usd": FieldSpec("float", o_inv["phantom_writeoff_usd"], rel_tol=0.02),
            "lead_time_drift_supplier_ids": FieldSpec("str_set", o_inv["lead_time_drift_supplier_ids"]),
            "lead_time_drift_days": FieldSpec("int", o_inv["lead_time_drift_days"], abs_tol=0.5),
            "demand_surge_stockout_sku_count": FieldSpec("int", o_inv["demand_surge_stockout_sku_count"], abs_tol=1),
            "above_reorder_point_po_usd": FieldSpec("float", o_inv["above_reorder_point_po_usd"], rel_tol=0.02),
            "unentered_supply_email_ids": FieldSpec("id_set_f1", o_inv["unentered_supply_email_ids"], **_NOTE_FIELD),
        },
        "https://www.reddit.com/r/supplychain/comments/1jh9d7i/ran_out_of_a_critical_material_last_week_shouldve/",
        "OP sentences from 1jh9d7i plus one adapted sentence from 1wo1xo7. Cut: the lead-time explanation in 1wo1xo7, "
        "because it names one of the causes. Data conventions were added so that every figure is well defined.",
    )

    retfraud = make(
        "s2_t2d_ecommerce_switcheroo_fraud",
        (
            "Returns fraud by what looks like a single buyer. Over 200 orders placed so far. They open a return for almost "
            "every single one, then return junk instead of the item they purchased. Anyone have an idea how to get this "
            "stopped?\n\n"
            "Before we block anyone: our returns team also says one of our own products is coming back far too often, and I "
            "do not want honest customers caught up in this. The `retfraud` schema has Q3 2026 orders, return shipments with "
            "carrier weights, and the inspection/customer-service notes from the fulfilment centres.\n\n"
            "Write `answer.json` with:\n"
            "- `ring_buyer_account_ids`: list of every `buyer_account_id` operated by the coordinated party behind this "
            "(repeated junk returns and connected to each other; not one-off cases or unconnected buyers)\n"
            "- `ring_mismatched_refund_usd`: float (refunds issued to those accounts on returns where what came back is "
            "clearly not what was shipped)\n"
            "- `defective_sku_id`: string (the product with a genuine quality problem)\n"
            "- `defective_lot_code`: string (the production lot responsible)\n"
            "- `defective_lot_refund_usd`: float (refunds issued on genuine returns from that lot)\n"
            "- `substituted_return_note_ids`: list of all `note_id` strings in `retfraud.fc_inspection_notes` that record the "
            "inspection of a specific return and confirm the customer sent back something other than the complete item they were shipped (junk, another unit, a stripped "
            "unit, an empty box), excluding our own or the carrier's mistakes, cleared cases and general "
            "advice on what to look for"
        ),
        {
            "ring_buyer_account_ids": FieldSpec("id_set_f1", o_ret["ring_buyer_account_ids"], min_f1=0.95, min_recall=0.95),
            "ring_mismatched_refund_usd": FieldSpec("float", o_ret["ring_mismatched_refund_usd"], rel_tol=0.02),
            "defective_sku_id": FieldSpec("str", o_ret["defective_sku_id"]),
            "defective_lot_code": FieldSpec("str", o_ret["defective_lot_code"]),
            "defective_lot_refund_usd": FieldSpec("float", o_ret["defective_lot_refund_usd"], rel_tol=0.02),
            "substituted_return_note_ids": FieldSpec("id_set_f1", o_ret["substituted_return_note_ids"], **_NOTE_FIELD),
        },
        "https://www.reddit.com/r/FulfillmentByAmazon/comments/1sqviyy/returns_fraud_by_single_buyer_over_200_orders/",
        "OP title and body from 1sqviyy, changed to `what looks like a single buyer` and `almost every` to fit the seeded "
        "data. The second paragraph is ours. The text of bpey9g was not used.",
    )

    affops = make(
        "s2_t2d_affiliate_coupon_leakage",
        (
            "How do you deal with affiliate codes leaking to coupon sites? We use affiliate marketing for our online store. "
            "In the past, those codes would leak immediately to coupon sites. Obviously we do not want to give customers a "
            "discount if they get the code from there or pay the affiliate commission.\n\n"
            "Commission payouts went up in Q3 2026 but we do not see the extra customers. The `affops` schema has our codes, "
            "orders, checkout clickstream and the partner/compliance inbox. The clickstream is kept for every order with an "
            "affiliate and for a sample of the rest. Our rules: support-recovery codes are sent privately to individual "
            "existing customers; welcome codes are valid on a customer's first order only, wherever they found them; "
            "sitewide codes are public; affiliates earn commission for bringing us a shopper.\n\n"
            "Write `answer.json` with:\n"
            "- `hijacking_affiliate_ids`: list of `affiliate_id` strings taking credit for shoppers they did not bring\n"
            "- `hijacked_order_count`: int (orders on which they did so)\n"
            "- `hijacked_payout_usd`: float (discount plus commission paid on those orders)\n"
            "- `leaked_private_code_discount_usd`: float (discount given on every order that used a support-recovery or "
            "welcome code against the rules above)\n"
            "- `legitimate_affiliate_commission_usd`: float (commission paid on all other affiliate orders)\n"
            "- `violation_email_ids`: list of all `email_id` strings in `affops.partner_emails` that report or confirm an "
            "actual, current case of a private or exclusive code of ours exposed publicly, or of a partner breaking our "
            "affiliate terms (not questions, cleared suspicions, old cases or other stores)"
        ),
        {
            "hijacking_affiliate_ids": FieldSpec("str_set", o_aff["hijacking_affiliate_ids"]),
            "hijacked_order_count": FieldSpec("int", o_aff["hijacked_order_count"], rel_tol=0.01),
            "hijacked_payout_usd": FieldSpec("float", o_aff["hijacked_payout_usd"], rel_tol=0.015),
            "leaked_private_code_discount_usd": FieldSpec("float", o_aff["leaked_private_code_discount_usd"], rel_tol=0.015),
            "legitimate_affiliate_commission_usd": FieldSpec("float", o_aff["legitimate_affiliate_commission_usd"], rel_tol=0.015),
            "violation_email_ids": FieldSpec("id_set_f1", o_aff["violation_email_ids"], **_NOTE_FIELD),
        },
        "https://www.reddit.com/r/ecommerce/comments/1p1v14a/how_do_you_deal_with_affiliate_codes_leaking_to/",
        "OP title and body from 1p1v14a without the remark that the store stopped issuing codes, which contradicts the "
        "seeded data. The second paragraph is ours. The text of 1k6zjfa was not used.",
    )

    rcm = make(
        "s2_t2d_healthcare_rcm_denials",
        (
            "Is it just me or have the payers completely changed the rules in the last few months? I'm seeing a ton of "
            "denials for stuff that used to sail through. It feels like they're using some new AI bot to auto-reject "
            "anything that isn't perfect before a human even looks at it. Our current scrubbers aren't catching half of "
            "this, and everything is just sitting in the 60+ day AR pile now. Is anyone else seeing this spike, or is our "
            "office just having a bad run? Which payers are giving you the most grief right now?\n\n"
            "The `rcm` schema has our outpatient claims, the raw 835 remittance lines, and our chart review notes. In our "
            "import, `denied_usd` holds the adjusted amount of the line whatever the adjustment was. A claim can have more "
            "than one remittance if it was resubmitted; its most recent one is its current state. Everything is as of "
            "Sep 30, 2026, and each claim counts once.\n\n"
            "Write `answer.json` with:\n"
            "- `surge_payers`: list of payer names driving the spike\n"
            "- `surge_start_date`: string (`YYYY-MM-DD`, first remittance posting date of the new behavior)\n"
            "- `failing_modifiers`: list of billed modifier strings those payers now reject\n"
            "- `open_denied_usd`: float (dollars on all claims, all payers, currently in a true payer denial; not contractual "
            "adjustments, patient responsibility or another payer's payment)\n"
            "- `timely_filing_denied_usd`: float (the part of that currently denied for late filing)\n"
            "- `recoverable_bundling_usd`: float (the part of that currently denied as bundled/included in another service "
            "by the surge payers, posted on or after the surge start)\n"
            "- `rebill_candidate_note_ids`: list of all `note_id` strings in `rcm.clinical_appeal_notes` where the chart itself "
            "documents a separate service (separate visit work, site or encounter) behind a bundling denial that is still "
            "open, so that a corrected claim is justified"
        ),
        {
            "surge_payers": FieldSpec("str_set", o_rcm["surge_payers"]),
            "surge_start_date": FieldSpec("date", o_rcm["surge_start_date"], abs_tol=1),
            "failing_modifiers": FieldSpec("str_set", o_rcm["failing_modifiers"]),
            "open_denied_usd": FieldSpec("float", o_rcm["open_denied_usd"], rel_tol=0.01),
            "timely_filing_denied_usd": FieldSpec("float", o_rcm["timely_filing_denied_usd"], rel_tol=0.01),
            "recoverable_bundling_usd": FieldSpec("float", o_rcm["recoverable_bundling_usd"], rel_tol=0.01),
            "rebill_candidate_note_ids": FieldSpec("id_set_f1", o_rcm["rebill_candidate_note_ids"], **_NOTE_FIELD),
        },
        "https://www.reddit.com/r/CodingandBilling/comments/1rkfa6b/is_it_just_me_or_have_the_technical_denials/",
        "OP body from 1rkfa6b without the sentences naming Modifier 25, ICD-11, Aetna and Cigna, because they state two "
        "graded answers. Data conventions were added. The text of 1lqy5ae was not used.",
    )

    secops = make(
        "s2_t2d_entra_aitm_mfa_bypass",
        (
            "How do bad actors bypass O365 MFA? Title says it all — we recently had a security incident where a bad actor "
            "bypassed MFA for O365 email accounts, and I'm trying to understand how it happened. No suspicious or phishing "
            "emails were found in mail flow. MFA is configured with number matching instead of simple push notifications. "
            "Given these measures, I'm stumped on how the attacker managed to log into the mailbox and bypass MFA.\n\n"
            "The `secops` schema has Q3 2026 sign-in logs, Exchange audit logs and the security/IT ticket queue. Our risk "
            "dashboard is full of red entries, many of which are our own people, so we need to know who was really taken "
            "over.\n\n"
            "Write `answer.json` with:\n"
            "- `compromised_user_ids`: list of every `user_id` whose account an intruder actually got into (not just tried)\n"
            "- `attacker_asns`: list of ASN strings the intruders used for those takeovers (e.g. `AS1234`)\n"
            "- `first_takeover_date`: string (`YYYY-MM-DD`, UTC, first successful intruder sign-in)\n"
            "- `persistence_action_count`: int (inbox rules created plus authentication methods added by the intruders in "
            "those accounts)\n"
            "- `exfil_forward_domains`: list of email domains the intruders' rules forward to\n"
            "- `compromise_report_ticket_ids`: list of all `ticket_id` strings in `secops.soc_tickets` that report signs of a "
            "real account compromise: credentials or an MFA approval given to a page or prompt that was not genuine, or "
            "account activity, rules, sign-in methods or messages the owner did not create (not blocked or untouched "
            "phishing, exercises, or explained events)"
        ),
        {
            "compromised_user_ids": FieldSpec("id_set_f1", o_sec["compromised_user_ids"], min_f1=0.95, min_recall=0.95),
            "attacker_asns": FieldSpec("str_set", o_sec["attacker_asns"]),
            "first_takeover_date": FieldSpec("date", o_sec["first_takeover_date"], abs_tol=0),
            "persistence_action_count": FieldSpec("int", o_sec["persistence_action_count"], abs_tol=0.5, rel_tol=0.0),
            "exfil_forward_domains": FieldSpec("str_set", o_sec["exfil_forward_domains"]),
            "compromise_report_ticket_ids": FieldSpec("id_set_f1", o_sec["compromise_report_ticket_ids"], **_NOTE_FIELD),
        },
        "https://www.reddit.com/r/sysadmin/comments/1fca7ge/how_do_bad_actors_bypass_o365_mfa/",
        "OP title and body from 1fca7ge, with `account` made plural and without the sentence that names session "
        "hijacking, MITM and a phishing kit, because it states the diagnosis. The text of 1t53uh0 was not used.",
    )

    return [finops, invops, retfraud, affops, rcm, secops]


# ---------------------------------------------------------------------------
# Metered executable oracles (no held-out label reads)
# ---------------------------------------------------------------------------

_YES_NO = "Return ONLY: YES or NO."

FINOPS_CRITERIA = (
    "Does this ticket, PR comment or Slack message report or diagnose OUR PRODUCTION NAT gateway cost increase that "
    "began in mid-August 2026, caused by same-region S3 traffic from the new us-east-1c zone going through NAT because "
    "that zone's route table lacks the S3 endpoint route?\n"
    "Answer YES if it describes that live production problem, its cause, or its traffic, even if only part of the story is told.\n"
    "Answer NO if its subject is anything else, even when it mentions us-east-1c, NAT or S3: a staging, sandbox or "
    "separate account; a healthy check of 1a/1b; planned cross-region replication; traffic to external, SaaS or payment "
    "APIs; DynamoDB only; an access-denied, IAM, bucket policy or KMS request; NAT ports or timeouts; a 2025 or closed "
    "case; a theoretical question; RDS, EC2, CloudWatch, EBS or S3 storage cost; an empty Terraform refactor; future "
    "plans; image pulls; dashboards, tags or budgets; security groups; or unrelated IT support."
)
INVOPS_CRITERIA = (
    "Does this email show that OUR ERP RECORD IS WRONG for a specific purchase order or delivery of ours, in one of two ways: "
    "(a) the goods are physically at our site or have proof of delivery to us, but ERP still shows the order as open or "
    "not received; or (b) the delivery date moved later, but ERP still holds the old date or nobody entered the new one?\n"
    "Answer YES only if the text itself shows that the system record is out of date.\n"
    "Answer NO for each of these:\n"
    "- a delivery that arrived on time or as promised, where the writer only asks for routine processing or an ERP update\n"
    "- an order shipped or delivered by mistake to another customer or address, even if it is now being rerouted to us\n"
    "- a count or packing-slip mismatch, missing units, or a receipt held for variance or missing documents\n"
    "- ERP already updated or posted, an order on schedule, a delay that did not happen, or a cancelled order\n"
    "- a late or missing order with no sign that the ERP date is out of date\n"
    "- a closed or 2025 case, a message meant for someone else, prices, quality, forecasts, quotes, general settings, "
    "or unrelated IT support\n"
    "- a PO replaced by a blanket purchase agreement or consolidated invoice, or an order closed prematurely/showing as ghost after replacement\n"
    "- an internal demand spike, forecast update, or request to pull in / expedite delivery EARLIER than the existing ERP date\n"
    "- a general audit/review of supplier lead-time settings or routine WMS/ERP bin-count reconciliation without a specific unentered physical receipt or supplier-announced delay"
)
RETFRAUD_CRITERIA = (
    "Does this note record the inspection of a SPECIFIC return that was actually received, and confirm that the CUSTOMER "
    "sent back something other than the complete item they were shipped: junk, an empty box, a different/older/broken unit "
    "with another serial number, a counterfeit, or a unit with valuable parts removed?\n"
    "Answer NO if it is general advice, a tip, a warning, a reminder, a procedure, a training note or a shift briefing about "
    "what to look for, even if it says such swaps happen often or that several were seen; it must describe what was found "
    "in one particular return.\n"
    "Answer NO if the correct item came back (faulty, unwanted, wrong size, damaged in transit), only packaging or a cheap "
    "accessory was missing, the mismatch was a typing/scale error or was cleared, our warehouse or the carrier caused it, "
    "two returns were mixed up at the bench, the item has not arrived yet, or it is unrelated IT support."
)
AFFOPS_CRITERIA = (
    "Does this email report or confirm an ACTUAL, CURRENT case, on our store, of (a) a private, one-time, welcome or "
    "exclusive code being publicly exposed or used by people it was not meant for, or (b) a partner or browser extension "
    "breaking affiliate terms, such as replacing tracking at checkout or setting cookies without a real click?\n"
    "Answer NO if the code was the public sitewide code, the suspicion was checked and cleared, it is a payout, "
    "application, expired-code, campaign, creative or reversal question, a request for permission, a clean audit, a policy "
    "draft, a 2025 case, allowed referral sharing, another store's problem, or unrelated IT support."
)
RCM_CRITERIA = (
    "Does this note say that the signed chart documents a separate service (a significant separately identifiable visit, a "
    "different anatomical site, or a separate encounter) behind a bundling denial that is STILL OPEN, so that a corrected "
    "claim is justified?\n"
    "Answer NO if the services were not separate, the chart does not document it, the claim was already corrected or paid, "
    "or the balance is a contractual write-off, patient deductible/coinsurance, late filing, missing authorisation, missing "
    "information, medical necessity, global period or duplicate billing; also NO for education notes, single-service claims "
    "and unrelated IT support."
)
SECOPS_CRITERIA = (
    "Does this ticket report signs of a REAL account compromise: the user entered credentials or approved MFA on a page or "
    "prompt that was not genuine, or the account shows sign-in prompts, activity, inbox rules, sign-in methods or sent "
    "messages (including changed bank details sent from the real mailbox) that its owner did not make?\n"
    "Answer NO if the user did not click or enter anything, the mail was blocked, the alert was the user's own VPN, travel, "
    "device or prompt, it was a phishing exercise, the rule or change was the user's own or approved, a bank change was "
    "verified as genuine, an outside domain was spoofed and the account is clean, or it is a new phone, password reset, "
    "policy question, sync fault, or unrelated IT support."
)


def _semantic_ids(sub_proxy: MeteredSubagentProxy, criteria: str, rows: list[dict[str, Any]], id_key: str) -> list[str]:
    """Classify every row, then re-check the YES rows with a stricter instruction; failed calls are retried, never dropped."""

    def run(prompt: str, items: list[dict[str, Any]]) -> set[str]:
        yes: set[str] = set()
        pending = items
        for attempt in range(3):
            failed: list[dict[str, Any]] = []
            by_id = {it["id"]: it for it in pending}
            for off in range(0, len(pending), 600):
                for r in _proxy_subagent(sub_proxy, prompt=prompt, items=pending[off : off + 600], choices=["YES", "NO"], concurrency=48):
                    label = str(r.get("output", "")).strip().upper()
                    if not r.get("ok") or not label.startswith(("YES", "NO")):
                        failed.append(by_id[r["id"]])
                    elif label.startswith("YES"):
                        yes.add(r["id"])
            if not failed:
                return yes
            pending = failed
            time.sleep(2.0 * (attempt + 1))
        raise RuntimeError(f"{len(pending)} subagent calls still failing after 3 attempts")

    items = [
        {"id": r[id_key], "text": f"SUBJECT: {r['subject']}\nBODY: {r['body']}" if "subject" in r else str(r["body"])}
        for r in rows
    ]
    first = run(f"{criteria}\n{_YES_NO}", items)
    strict = (
        f"{criteria}\n"
        "Decide from what the text states. If it states any of the facts listed under NO, answer NO. "
        f"Otherwise, if it fits the question, answer YES.\n{_YES_NO}"
    )
    return sorted(run(strict, [it for it in items if it["id"] in first]))


def _oracle_finops(sql: Any, paged: Any, semantic: Any) -> dict[str, Any]:
    # Same-region S3 destinations are those that any correctly routed subnet reaches through the S3 endpoint.
    cte = """
        WITH s3_endpoint AS (
            SELECT DISTINCT r->>'GatewayId' AS id
            FROM finops.vpc_route_tables t, jsonb_array_elements(t.routes) r
            WHERE r->>'DestinationPrefixListId' = 'pl-63a5400a'
        ), s3_dst AS (
            SELECT DISTINCT dst_service_cidr AS dst FROM finops.vpc_flow_summary WHERE next_hop_id IN (SELECT id FROM s3_endpoint)
        ), nat AS (
            SELECT split_part(resource_id, '/', 2) AS id, MIN(az) AS az
            FROM finops.cur_line_items WHERE usage_type = 'USE1-NatGateway-Hours' GROUP BY 1
        ), bad AS (
            SELECT f.*, n.az AS nat_az, (f.window_start AT TIME ZONE 'UTC')::date AS d
            FROM finops.vpc_flow_summary f JOIN nat n ON n.id = f.next_hop_id
            WHERE f.dst_service_cidr IN (SELECT dst FROM s3_dst)
        )
    """
    tables = sql(
        cte + """
        SELECT t.route_table_id, t.az, MIN(b.d) AS start_d,
               SUM(b.bytes) FILTER (WHERE b.d BETWEEN DATE '2026-09-01' AND DATE '2026-09-30') / 1073741824.0 AS gib,
               COALESCE(SUM(b.bytes) FILTER (WHERE b.nat_az <> b.src_az AND b.d BETWEEN DATE '2026-09-01' AND DATE '2026-09-30'), 0) / 1073741824.0 AS cross_gib
        FROM bad b JOIN finops.vpc_route_tables t ON b.subnet_id = ANY(t.subnet_ids)
        GROUP BY 1, 2
        """
    )
    if len(tables) != 1:
        raise RuntimeError(f"expected exactly one route table with avoidable NAT traffic, got {len(tables)}")
    bad = tables[0]
    rate = {
        r["usage_type"]: float(r["rate"])
        for r in sql(
            "SELECT usage_type, SUM(unblended_cost_usd) / SUM(usage_amount) AS rate FROM finops.cur_line_items "
            "WHERE usage_type IN ('USE1-NatGateway-Bytes', 'USE1-DataTransfer-Regional-Bytes') GROUP BY 1"
        )
    }
    remote_gib = float(
        sql(
            """
            SELECT SUM(bytes) / 1073741824.0 AS gib FROM finops.vpc_flow_summary
            WHERE next_hop_id LIKE 'nat-%' AND dst_service_cidr IN ('52.218.128.0/17', '52.92.128.0/17')
              AND window_start >= TIMESTAMPTZ '2026-09-01 00:00:00+00' AND window_start < TIMESTAMPTZ '2026-10-01 00:00:00+00'
            """
        )[0]["gib"]
    )
    cross = float(bad["cross_gib"]) * rate["USE1-DataTransfer-Regional-Bytes"]
    rows = paged(
        "SELECT ticket_id, subject, body FROM finops.infra_tickets "
        f"WHERE created_at >= TIMESTAMPTZ '{bad['start_d']} 00:00:00+00' ORDER BY ticket_id"
    )
    return {
        "misconfigured_route_table_id": bad["route_table_id"],
        "misconfigured_az": bad["az"],
        "regression_start_date": str(bad["start_d"]),
        "avoidable_september_usd": round(float(bad["gib"]) * rate["USE1-NatGateway-Bytes"] + cross, 2),
        "avoidable_september_cross_az_usd": round(cross, 2),
        "remaining_september_s3_nat_usd": round(remote_gib * rate["USE1-NatGateway-Bytes"], 2),
        "root_cause_ticket_ids": semantic(FINOPS_CRITERIA, rows, "ticket_id"),
    }


def _oracle_invops(sql: Any, paged: Any, semantic: Any) -> dict[str, Any]:
    short_cte = """
        WITH last_day AS (
            SELECT sku_id, MAX((counted_at AT TIME ZONE 'UTC')::date) AS d FROM invops.wms_cycle_counts GROUP BY 1
        ), bins AS (
            SELECT DISTINCT ON (c.sku_id, c.bin_id) c.sku_id, l.d, c.counted_units
            FROM invops.wms_cycle_counts c
            JOIN last_day l ON l.sku_id = c.sku_id AND (c.counted_at AT TIME ZONE 'UTC')::date = l.d
            ORDER BY c.sku_id, c.bin_id, c.counted_at DESC
        ), phys AS (
            SELECT sku_id, d, SUM(counted_units) AS units FROM bins GROUP BY 1, 2
        ), short AS (
            SELECT p.sku_id,
                   s.on_hand_units + COALESCE((
                       SELECT SUM(r.ordered_units) FROM invops.po_receipts r
                       WHERE r.sku_id = p.sku_id
                         AND (r.dock_received_at AT TIME ZONE 'UTC')::date <= p.d
                         AND (r.erp_posted_at IS NULL OR (r.erp_posted_at AT TIME ZONE 'UTC')::date > p.d)
                   ), 0) AS book, p.units
            FROM phys p JOIN invops.erp_inventory_snapshots s ON s.sku_id = p.sku_id AND s.snapshot_date = p.d
        ), phantom AS (
            SELECT sku_id, book - units AS missing FROM short WHERE book - units > 0.02 * book
        ), stockout AS (
            SELECT sku_id, SUM(demand_units)::numeric / SUM(forecast_units) AS demand_ratio
            FROM invops.erp_inventory_snapshots
            WHERE snapshot_date BETWEEN DATE '2026-07-01' AND DATE '2026-09-30' AND shipped_units < demand_units
            GROUP BY 1
        )
    """
    phantom = [r["sku_id"] for r in sql(short_cte + "SELECT sku_id FROM phantom JOIN stockout USING (sku_id) ORDER BY 1")]
    writeoff = float(sql(short_cte + "SELECT SUM(missing * unit_cost_usd) AS usd FROM phantom JOIN invops.sku_master USING (sku_id)")[0]["usd"])
    surge = int(
        sql(short_cte + "SELECT COUNT(*) AS n FROM stockout WHERE demand_ratio > 1.5 AND sku_id NOT IN (SELECT sku_id FROM phantom)")[0]["n"]
    )
    drift = sql(
        """
        WITH lt AS (
            SELECT r.supplier_id, (r.dock_received_at AT TIME ZONE 'UTC')::date - r.ordered_date - m.configured_lead_time_days AS delta,
                   r.ordered_date
            FROM invops.po_receipts r JOIN invops.sku_master m USING (sku_id)
            WHERE r.dock_received_at IS NOT NULL AND r.ordered_date >= DATE '2026-06-03'
        )
        SELECT supplier_id, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY delta) AS med
        FROM lt WHERE ordered_date >= DATE '2026-08-01'
        GROUP BY 1 HAVING PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY delta) >= 3 ORDER BY 1
        """
    )
    above_rop = float(
        sql(
            """
            SELECT SUM(r.ordered_units * m.unit_cost_usd) AS usd
            FROM invops.po_receipts r
            JOIN invops.sku_master m USING (sku_id)
            JOIN invops.erp_inventory_snapshots s ON s.sku_id = r.sku_id AND s.snapshot_date = r.ordered_date
            WHERE r.ordered_date BETWEEN DATE '2026-07-01' AND DATE '2026-09-30'
              AND s.on_hand_units + s.open_po_units > m.reorder_point_units
            """
        )[0]["usd"]
    )
    rows = paged("SELECT email_id, subject, body FROM invops.supply_emails ORDER BY email_id")
    meds = sorted(float(r["med"]) for r in drift)
    return {
        "phantom_stockout_sku_ids": phantom,
        "phantom_writeoff_usd": round(writeoff, 2),
        "lead_time_drift_supplier_ids": [r["supplier_id"] for r in drift],
        "lead_time_drift_days": round(meds[len(meds) // 2]),
        "demand_surge_stockout_sku_count": surge,
        "above_reorder_point_po_usd": round(above_rop, 2),
        "unentered_supply_email_ids": semantic(INVOPS_CRITERIA, rows, "email_id"),
    }


def _oracle_retfraud(sql: Any, paged: Any, semantic: Any) -> dict[str, Any]:
    mismatch = "ABS(r.return_scan_weight_g - r.outbound_weight_g)::numeric / r.outbound_weight_g > 0.35"
    links = paged(
        f"""
        WITH suspects AS (
            SELECT o.buyer_account_id FROM retfraud.return_shipments r JOIN retfraud.orders o USING (order_id)
            WHERE {mismatch} GROUP BY 1 HAVING COUNT(*) >= 2
        )
        SELECT DISTINCT o.buyer_account_id AS b, o.ship_to_address_norm AS a, o.device_fp AS d
        FROM retfraud.orders o JOIN suspects USING (buyer_account_id) ORDER BY 1, 2, 3
        """
    )
    parent: dict[str, str] = {}

    def find(x: str) -> str:
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    for r in links:
        for node in (f"addr:{r['a']}", f"dev:{r['d']}"):
            parent[find(f"buyer:{r['b']}")] = find(node)
    groups: dict[str, set[str]] = defaultdict(set)
    for r in links:
        groups[find(f"buyer:{r['b']}")].add(r["b"])
    ring = sorted(max(groups.values(), key=len))
    id_list = ", ".join(f"'{b}'" for b in ring)
    ring_usd = float(
        sql(
            f"SELECT SUM(r.refund_issued_usd) AS usd FROM retfraud.return_shipments r JOIN retfraud.orders o USING (order_id) "
            f"WHERE {mismatch} AND o.buyer_account_id IN ({id_list})"
        )[0]["usd"]
    )
    lot = sql(
        f"""
        WITH lots AS (
            SELECT o.sku_id, o.lot_code, COUNT(*) AS n, COUNT(r.return_id) FILTER (WHERE NOT ({mismatch})) AS ret,
                   COALESCE(SUM(r.refund_issued_usd) FILTER (WHERE NOT ({mismatch})), 0) AS usd
            FROM retfraud.orders o LEFT JOIN retfraud.return_shipments r USING (order_id) GROUP BY 1, 2
        ), sib AS (
            SELECT l.*, (SUM(ret) OVER (PARTITION BY sku_id) - ret)::numeric / NULLIF(SUM(n) OVER (PARTITION BY sku_id) - n, 0) AS other_rate
            FROM lots l
        )
        SELECT sku_id, lot_code, usd FROM sib WHERE n >= 30 ORDER BY ret::numeric / n - other_rate DESC NULLS LAST LIMIT 1
        """
    )[0]
    rows = paged("SELECT note_id, body FROM retfraud.fc_inspection_notes ORDER BY note_id")
    return {
        "ring_buyer_account_ids": ring,
        "ring_mismatched_refund_usd": round(ring_usd, 2),
        "defective_sku_id": lot["sku_id"],
        "defective_lot_code": lot["lot_code"],
        "defective_lot_refund_usd": round(float(lot["usd"]), 2),
        "substituted_return_note_ids": semantic(RETFRAUD_CRITERIA, rows, "note_id"),
    }


def _oracle_affops(sql: Any, paged: Any, semantic: Any) -> dict[str, Any]:
    cte = """
        WITH entry AS (
            SELECT session_id, MIN(traffic_source) AS src FROM affops.checkout_clickstream WHERE event_type = 'session_start' GROUP BY 1
        ), clicks AS (
            SELECT session_id, MIN(event_at) AS first_click FROM affops.checkout_clickstream WHERE event_type = 'affiliate_click' GROUP BY 1
        ), cart AS (
            SELECT session_id, MIN(event_at) AS cart_at FROM affops.checkout_clickstream WHERE event_type = 'add_to_cart' GROUP BY 1
        ), hijacked AS (
            SELECT o.* FROM affops.checkout_orders o
            JOIN entry e USING (session_id) JOIN clicks c USING (session_id) JOIN cart k USING (session_id)
            WHERE o.affiliate_id IS NOT NULL AND e.src IN ('organic', 'google_cpc')
              AND k.cart_at < c.first_click AND o.ordered_at - c.first_click < INTERVAL '15 seconds'
        )
    """
    hij = sql(cte + "SELECT affiliate_id, COUNT(*) AS n, SUM(discount_usd + commission_paid_usd) AS usd FROM hijacked GROUP BY 1 ORDER BY 1")
    legit = float(
        sql(cte + "SELECT SUM(commission_paid_usd) AS usd FROM affops.checkout_orders WHERE order_id NOT IN (SELECT order_id FROM hijacked)")[0]["usd"]
    )
    leaked = float(
        sql(
            """
            SELECT SUM(o.discount_usd) AS usd FROM affops.checkout_orders o JOIN affops.promo_codes p USING (promo_code)
            WHERE (p.intended_channel = 'welcome_email' AND NOT o.is_first_order)
               OR (p.intended_channel = 'cs_recovery' AND (o.is_first_order OR o.referrer_domain IN
                   ('retailmenot.com', 'couponfollow.com', 'simplycodes.com', 'joinhoney.com')))
            """
        )[0]["usd"]
    )
    rows = paged("SELECT email_id, subject, body FROM affops.partner_emails ORDER BY email_id")
    return {
        "hijacking_affiliate_ids": [r["affiliate_id"] for r in hij],
        "hijacked_order_count": sum(int(r["n"]) for r in hij),
        "hijacked_payout_usd": round(sum(float(r["usd"]) for r in hij), 2),
        "leaked_private_code_discount_usd": round(leaked, 2),
        "legitimate_affiliate_commission_usd": round(legit, 2),
        "violation_email_ids": semantic(AFFOPS_CRITERIA, rows, "email_id"),
    }


def _oracle_rcm(sql: Any, paged: Any, semantic: Any) -> dict[str, Any]:
    first_cte = """
        WITH first_era AS (
            SELECT DISTINCT ON (claim_id) claim_id, (posted_at AT TIME ZONE 'UTC')::date AS d,
                   adj_group_code = 'CO' AND carc_code IN ('97', '236') AS bundled
            FROM rcm.x12_835_remittances ORDER BY claim_id, posted_at
        )
    """
    payer_rows = sql(
        first_cte + """
        SELECT c.payer,
               AVG(f.bundled::int) FILTER (WHERE f.d < DATE '2026-07-15') AS before,
               AVG(f.bundled::int) FILTER (WHERE f.d >= DATE '2026-08-15') AS after
        FROM first_era f JOIN rcm.claims c USING (claim_id) WHERE c.cpt_secondary IS NOT NULL GROUP BY 1
        """
    )
    payers = sorted(r["payer"] for r in payer_rows if float(r["after"]) > 5 * float(r["before"]) and float(r["after"]) > 0.2)
    payer_list = ", ".join(f"'{p}'" for p in payers)
    start = str(
        sql(
            first_cte + f"""
            SELECT f.d FROM first_era f JOIN rcm.claims c USING (claim_id)
            WHERE c.cpt_secondary IS NOT NULL AND c.payer IN ({payer_list})
            GROUP BY f.d HAVING AVG(f.bundled::int) > 0.25 AND COUNT(*) >= 10 ORDER BY f.d LIMIT 1
            """
        )[0]["d"]
    )
    mods = [
        r["modifier_billed"]
        for r in sql(
            first_cte + f"""
            SELECT c.modifier_billed FROM first_era f JOIN rcm.claims c USING (claim_id)
            WHERE c.payer IN ({payer_list}) AND f.d >= DATE '{start}' AND c.modifier_billed IS NOT NULL
            GROUP BY 1 HAVING AVG(f.bundled::int) > 0.25 ORDER BY 1
            """
        )
    ]
    usd = sql(
        f"""
        WITH latest AS (
            SELECT DISTINCT ON (claim_id) * FROM rcm.x12_835_remittances ORDER BY claim_id, posted_at DESC
        )
        SELECT SUM(l.denied_usd) AS open_usd,
               SUM(l.denied_usd) FILTER (WHERE l.carc_code = '29') AS late_usd,
               SUM(l.denied_usd) FILTER (WHERE l.carc_code IN ('97', '236') AND c.payer IN ({payer_list})
                   AND l.posted_at >= TIMESTAMPTZ '{start} 00:00:00+00') AS bundled_usd
        FROM latest l JOIN rcm.claims c USING (claim_id)
        WHERE l.adj_group_code = 'CO' AND l.carc_code <> '45'
        """
    )[0]
    rows = paged(f"SELECT note_id, body FROM rcm.clinical_appeal_notes WHERE written_at >= TIMESTAMPTZ '{start} 00:00:00+00' ORDER BY note_id")
    return {
        "surge_payers": payers,
        "surge_start_date": start,
        "failing_modifiers": mods,
        "open_denied_usd": round(float(usd["open_usd"]), 2),
        "timely_filing_denied_usd": round(float(usd["late_usd"]), 2),
        "recoverable_bundling_usd": round(float(usd["bundled_usd"]), 2),
        "rebill_candidate_note_ids": semantic(RCM_CRITERIA, rows, "note_id"),
    }


def _oracle_secops(sql: Any, paged: Any, semantic: Any) -> dict[str, Any]:
    # Mobile carriers, the corporate VPN and the AWS-hosted app each match some of these conditions, never all of them.
    cte = """
        WITH stolen AS (
            SELECT correlation_id FROM secops.entra_signin_logs
            WHERE device_id IS NULL
            GROUP BY 1
            HAVING COUNT(DISTINCT ip_address) >= 2
               AND BOOL_OR(result_type = '0' AND mfa_detail = 'previously_satisfied')
               AND BOOL_AND(client_asn NOT IN ('AS7922','AS701','AS20115','AS22773','AS21928','AS7018','AS22616'))
        ), hits AS (
            SELECT s.* FROM secops.entra_signin_logs s JOIN stolen USING (correlation_id) WHERE s.result_type = '0'
        ), bad_ip AS (
            SELECT DISTINCT user_id, ip_address FROM hits
        ), acts AS (
            SELECT e.* FROM secops.exchange_audit_logs e JOIN bad_ip b ON b.user_id = e.user_id AND b.ip_address = e.client_ip
            WHERE e.operation IN ('New-InboxRule', 'Add-StrongAuthenticationMethod')
        )
    """
    users = [r["user_id"] for r in sql(cte + "SELECT DISTINCT user_id FROM hits ORDER BY 1")]
    asns = [r["client_asn"] for r in sql(cte + "SELECT DISTINCT client_asn FROM hits ORDER BY 1")]
    first = str(sql(cte + "SELECT MIN((created_at AT TIME ZONE 'UTC')::date) AS d FROM hits")[0]["d"])
    n_acts = int(sql(cte + "SELECT COUNT(*) AS n FROM acts")[0]["n"])
    domains = [
        r["dom"]
        for r in sql(cte + "SELECT DISTINCT split_part(parameters->>'ForwardTo', '@', 2) AS dom FROM acts WHERE parameters ? 'ForwardTo' ORDER BY 1")
    ]
    rows = paged("SELECT ticket_id, subject, body FROM secops.soc_tickets ORDER BY ticket_id")
    return {
        "compromised_user_ids": users,
        "attacker_asns": asns,
        "first_takeover_date": first,
        "persistence_action_count": n_acts,
        "exfil_forward_domains": domains,
        "compromise_report_ticket_ids": semantic(SECOPS_CRITERIA, rows, "ticket_id"),
    }


_ORACLES = {
    "s2_t2d_aws_nat_s3_bill_spike": _oracle_finops,
    "s2_t2d_phantom_inventory_bullwhip": _oracle_invops,
    "s2_t2d_ecommerce_switcheroo_fraud": _oracle_retfraud,
    "s2_t2d_affiliate_coupon_leakage": _oracle_affops,
    "s2_t2d_healthcare_rcm_denials": _oracle_rcm,
    "s2_t2d_entra_aitm_mfa_bypass": _oracle_secops,
}


def run_shift2_track2d_oracle(
    task: TaskSpec,
    *,
    ro_dsn: str,
    cow_base_dir: Path = DEFAULT_COW_BASE_DIR,
    subagent_model: str = "gemini-3.1-flash-lite",
) -> dict[str, Any]:
    """Run the reference SQL and subagent pipeline for one Track 2D task through the metered proxies."""
    del cow_base_dir  # every Track 2D task is read-only
    engine = PostgresEngine(ro_dsn)
    sql_proxy = MeteredSqlProxy(engine, allow_writes=False)
    sub_proxy = MeteredSubagentProxy(model=subagent_model, max_concurrency=48)
    sql_proxy.start()
    sub_proxy.start()
    t0 = time.monotonic()
    try:
        answer = _ORACLES[task.task_id](
            lambda q: _proxy_sql(sql_proxy, q),
            lambda q: _proxy_sql_paged(sql_proxy, q),
            lambda criteria, rows, key: _semantic_ids(sub_proxy, criteria, rows, key),
        )
        grade = grade_answer(task, answer)
        return {
            "task_id": task.task_id,
            "model": "verified_oracle",
            "passed": grade.passed,
            "score": grade.score,
            "field_results": grade.field_results,
            "answer": answer,
            "wall_seconds": round(time.monotonic() - t0, 2),
            "sql_metrics": sql_proxy.metrics(),
            "semantic_metrics": sub_proxy.metrics(),
        }
    finally:
        sub_proxy.stop()
        sql_proxy.stop()
        engine.close()


# ---------------------------------------------------------------------------
# Anti-shortcut audit of the text tables
# ---------------------------------------------------------------------------

_TEXT_TABLES = {
    "finops.infra_tickets": ("ticket_id", "created_at", FINOPS_ORACLE_PATH, "root_cause_ticket_ids"),
    "invops.supply_emails": ("email_id", "sent_at", INVOPS_ORACLE_PATH, "unentered_supply_email_ids"),
    "retfraud.fc_inspection_notes": ("note_id", "noted_at", RETFRAUD_ORACLE_PATH, "substituted_return_note_ids"),
    "affops.partner_emails": ("email_id", "received_at", AFFOPS_ORACLE_PATH, "violation_email_ids"),
    "rcm.clinical_appeal_notes": ("note_id", "written_at", RCM_ORACLE_PATH, "rebill_candidate_note_ids"),
    "secops.soc_tickets": ("ticket_id", "created_at", SECOPS_ORACLE_PATH, "compromise_report_ticket_ids"),
}


def audit_track2d_shortcuts(admin_dsn: str = "dbname=asbench_saas user=ubuntu") -> dict[str, dict[str, Any]]:
    """Measure how far length, metadata and keywords alone separate positives from the other rows.

    `length_auc` near 0.5 and low F1 values mean the shortcut does not work. Keyword search covers every
    single word and every AND-pair of the 250 words most over-represented in the positives.
    """
    import psycopg

    report: dict[str, dict[str, Any]] = {}
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        for table, (id_col, ts_col, path, key) in _TEXT_TABLES.items():
            gold = set(_load_oracle(path)[key])
            cur = conn.execute(f"SELECT * FROM {table}")
            cols = [c.name for c in cur.description or []]
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]
            is_pos = [r[id_col] in gold for r in rows]
            n_pos = sum(is_pos)
            words = [set(re.findall(r"[a-z0-9][a-z0-9\-]+", f"{r.get('subject', '')} {r['body']}".lower())) for r in rows]

            pos_len = [len(r["body"]) for r, p in zip(rows, is_pos) if p]
            neg_len = [len(r["body"]) for r, p in zip(rows, is_pos) if not p]
            auc = sum((a > b) + 0.5 * (a == b) for a in pos_len for b in neg_len) / (len(pos_len) * len(neg_len))

            def f1(hits: list[int]) -> float:
                tp = sum(is_pos[i] for i in hits)
                return 2 * tp / (len(hits) + n_pos) if hits else 0.0

            index: dict[str, set[int]] = defaultdict(set)
            for i, ws in enumerate(words):
                for w in ws:
                    index[w].add(i)
            single = max(((f1(list(ix)), w) for w, ix in index.items()), default=(0.0, ""))
            df_pos = Counter(w for ws, p in zip(words, is_pos) if p for w in ws)
            top = sorted(df_pos, key=lambda w: df_pos[w] / n_pos - len(index[w]) / len(rows), reverse=True)[:250]
            pair = max(((f1(list(index[a] & index[b])), f"{a} AND {b}") for i, a in enumerate(top) for b in top[i + 1 :]), default=(0.0, ""))
            meta_cols = [c for c in cols if c not in (id_col, ts_col, "subject", "body")]
            meta = max(f1([i for i, r in enumerate(rows) if r[c] == v]) for c in meta_cols for v in {r[c] for r in rows})
            report[table] = {
                "rows": len(rows),
                "positives": n_pos,
                "duplicate_bodies": len(rows) - len({r["body"] for r in rows}),
                "length_auc": round(auc, 3),
                "best_metadata_value_f1": round(meta, 3),
                "best_keyword_f1": (round(single[0], 3), single[1]),
                "best_keyword_pair_f1": (round(pair[0], 3), pair[1]),
            }
    return report


if __name__ == "__main__":
    _engine = PostgresEngine(RO_DSN)
    _tasks = compile_shift2_track2d_new_tasks(WorldConfig.from_seed(42), _engine)
    _engine.close()
    _passed = 0
    for _t in _tasks:
        _r = run_shift2_track2d_oracle(_t, ro_dsn=RO_DSN)
        _passed += _r["passed"]
        print(
            f"{'PASS' if _r['passed'] else 'FAIL'} {_r['score']:.3f} {_t.task_id} wall={_r['wall_seconds']}s "
            f"sql={_r['sql_metrics']['sql_seconds']}s/{_r['sql_metrics']['num_queries']}q "
            f"semantic={_r['semantic_metrics']['semantic_seconds']}s/{_r['semantic_metrics']['semantic_calls']}c",
            flush=True,
        )
        for _k, _v in _r["field_results"].items():
            print(f"    {'ok  ' if _v['ok'] else 'MISS'} {_k}: {_v['detail'][:220]}", flush=True)
    print(f"{_passed} / {len(_tasks)} oracles passed\n")
    for _table, _stats in audit_track2d_shortcuts().items():
        print(_table, _stats)
    raise SystemExit(0 if _passed == len(_tasks) else 1)
