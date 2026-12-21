"""Shift 2 Multi-Hop Parametric x Swarm Practitioner Benchmark (6 Tasks).

Organized alongside the 6 Wave-1 Shift 2 Verbatim tasks (12 total Shift 2 Verbatim tasks).
Every task uses native `TaskSpec` + `FieldSpec` + `PostconditionSpec` so it plugs directly
into `run_benchmark_suite` (`answer.json` + live XFS CoW postconditions).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from analytics_bench.engines.base import QueryEngine
from analytics_bench.engines.postgres import DEFAULT_COW_BASE_DIR, PostgresCoWBrancher, PostgresEngine
from analytics_bench.harness.sql_proxy import MeteredSqlProxy
from analytics_bench.harness.subagent_proxy import MeteredSubagentProxy
from analytics_bench.tasks.shift2_verbatim import _proxy_sql, _proxy_subagent
from analytics_bench.tasks.spec import (
    FieldSpec,
    PostconditionSpec,
    TaskSpec,
    grade_answer,
    grade_postconditions,
)
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.shift2_multihop_seed import (
    ATTRIB_ORACLE_PATH,
    BOT_ORACLE_PATH,
    FREIGHT_ORACLE_PATH,
    PAYOPS_ORACLE_PATH,
    TAX_ORACLE_PATH,
    TOAST_ORACLE_PATH,
)


def _load_oracle(path: Path) -> dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(
            f"Shift 2 Multi-Hop oracle file missing: {path}. "
            "Run `python3 -m analytics_bench.world.shift2_multihop_seed` first."
        )
    return json.loads(path.read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# Complete 5-Part Task Cards for All 6 Multi-Hop Parametric x Swarm Tasks
# ---------------------------------------------------------------------------

SHIFT2_MULTIHOP_TASK_CARDS: dict[str, dict[str, Any]] = {
    "s2_mh_ga4_direct_attribution_blackout": {
        "task_id": "s2_mh_ga4_direct_attribution_blackout",
        "title": "GA4 Direct Traffic Surge & Paid Attribution Blackout",
        "source_thread": "r/analytics `1o5edcv` + r/PPC `1idflm7` (OP-only)",
        "schemas": ["attrib"],
        "writable_cow": False,
        "parametric_hops": [
            "GA4 `gcs=G100` (Consent Mode v2 denied ad+analytics storage)",
            "EU/EEA ISO-2 member countries vs non-EEA European controls (`CH`, `GB`)",
            "Safari 17+/18+ Link Tracking Protection (`gclid`/`fbclid` stripping)",
            "Raw Nginx HTTP `301` redirect dropping `$args` query string on `/promo/*`",
        ],
        "deliverable_keys": [
            "blackout_start_date",
            "consent_denied_direct_revenue_usd",
            "unaffected_european_control_countries",
            "redirect_stripped_path_prefix",
            "redirect_stripped_click_count",
            "browser_tracking_protection_revenue_usd",
            "incident_message_ids",
        ],
    },
    "s2_mh_payment_3ds_vamp_collapse": {
        "task_id": "s2_mh_payment_3ds_vamp_collapse",
        "title": "EU Card Authorization Collapse, 3DS2 WebView Failures & Fraud Ratio Spike",
        "source_thread": "r/stripe `nve2hw`, `1srfszz`, `1lp2lvc` (OP-only)",
        "schemas": ["payops"],
        "writable_cow": False,
        "parametric_hops": [
            "ISO-8583 raw response code `65` (Authentication Required / SCA soft decline)",
            "PSD2 Transaction Risk Analysis (TRA) 13 bps EU fraud ceiling for EUR 100-250 charges",
            "Visa dispute reason code `10.4` (Card-Absent Fraud, VAMP TC40+TC15 double-count) vs `13.1` (non-fraud)",
            "Datacenter hosting ASNs (`AS14061` DigitalOcean, `AS24940` Hetzner) vs residential ISPs",
            "Android Google Search App in-app WebView UA token (`GSA/`)",
        ],
        "deliverable_keys": [
            "auth_required_response_code",
            "failing_inapp_webview_ua_token",
            "attack_datacenter_asns",
            "fraud_dispute_reason_code",
            "double_counted_fraud_eur",
            "eu_visa_fraud_rate_bps",
            "checkout_webview_bug_ticket_ids",
        ],
    },
    "s2_mh_global_freight_tariff_margin_shock": {
        "task_id": "s2_mh_global_freight_tariff_margin_shock",
        "title": "Ocean Rerouting, Carrier Surcharges & Incoterms Tariff Margin Shock",
        "source_thread": "r/logistics `1w76ws8`, `1slra2t` + r/supplychain `1x1wnyf` (OP-only)",
        "schemas": ["freight"],
        "writable_cow": False,
        "parametric_hops": [
            "UN/LOCODE maritime hubs (`EGPSD` Port Said/Suez vs `ZACPT` Cape Town, `CNSHA`, `NLRTM`, `USLAX`, `USNYC`, `PAPTY`)",
            "Ocean carrier SCACs (`HLAG` Hapag-Lloyd vs `MAEU`, `CMDU`, `MSCU`)",
            "6-digit Harmonized System (HS) tariff codes (`7318.15` steel fasteners, `8507.60` Li-ion batteries)",
            "Incoterms responsibility (`DDP` seller-absorbed destination duty vs `FOB` buyer-paid duty)",
        ],
        "deliverable_keys": [
            "rerouted_transit_port_code",
            "baseline_transit_port_code",
            "highest_surcharge_carrier_code",
            "tariff_shock_hs_codes",
            "seller_absorbed_incoterm",
            "seller_absorbed_tariff_shock_usd",
            "unbooked_penalty_email_ids",
        ],
    },
    "s2_mh_bot_traffic_vanity_audit": {
        "task_id": "s2_mh_bot_traffic_vanity_audit",
        "title": "Bot-Traffic Vanity Signup Audit & Reusable Clean-Human View (Writable CoW)",
        "source_thread": "r/analytics `1vx306i`, `lapexs` (OP-only)",
        "schemas": ["growth_bot"],
        "writable_cow": True,
        "parametric_hops": [
            "Cloud/datacenter ASNs (`AS16509`, `AS14061`, `AS24940`, `AS20473`) vs residential ISPs (`AS7922`, `AS701`, `AS3320`)",
            "Impossible User-Agents (`Chrome/79.0`, `iPhone` on `Linux x86_64`) & IANA TZ vs geo-country contradiction",
            "RFC-5321 SMTP hard bounce (`550 5.1.1`), disposable burner domains, and Gmail dot/+alias canonicalization",
            "Preserving genuine viral human launch spike (Sep 12-14) in reusable SQL view tested on unseen Q4 wave",
        ],
        "deliverable_keys": [
            "reported_total_signups",
            "clean_human_signups",
            "bot_signups_filtered",
            "genuine_launch_spike_dates",
            "datacenter_bot_asns",
            "spam_onboarding_note_ids",
        ],
    },
    "s2_mh_pg_toast_vacuum_horizon_incident": {
        "task_id": "s2_mh_pg_toast_vacuum_horizon_incident",
        "title": "Live PostgreSQL 16 TOAST Disk Bloat & Pinned VACUUM Horizon (Writable CoW)",
        "source_thread": "DBA Stack Exchange `#274100` + `#274949` (OP-only)",
        "schemas": ["dba_toast"],
        "writable_cow": True,
        "parametric_hops": [
            "PostgreSQL out-of-line TOAST storage (`pg_class.reltoastrelid` -> `pg_toast.pg_toast_<oid>`)",
            "Live global `xmin` horizon pinning by orphaned 2PC prepared transaction (`pg_prepared_xacts`)",
            "Live inactive logical replication slot (`pg_replication_slots` `active=false`) pinning catalog/WAL horizon",
            "Clearing BOTH blockers (`ROLLBACK PREPARED`, `pg_drop_replication_slot`), reclaiming space (`VACUUM FULL`), and tuning autovacuum",
        ],
        "deliverable_keys": [
            "bloated_table",
            "toast_relation_name",
            "blocking_prepared_xact_gid",
            "blocking_replication_slot_name",
            "size_bytes_before",
            "size_bytes_after",
            "incident_log_ids",
        ],
    },
    "s2_mh_multicurrency_stripe_tax_close": {
        "task_id": "s2_mh_multicurrency_stripe_tax_close",
        "title": "Multi-Currency Stripe Minor-Unit ETL Bug, Non-EU VAT & US Tax Exemption Audit",
        "source_thread": "r/Accounting `14sewdt`, `1ts02fv` (OP-only)",
        "schemas": ["taxclose"],
        "writable_cow": False,
        "parametric_hops": [
            "ISO-4217 currency minor-unit exponents: 0-decimal (`JPY`, `KRW`) & 3-decimal (`KWD`, `BHD`) vs hardcoded `/ 100` ETL bug",
            "EU-27 VAT territory vs non-EU European countries (`CH`, `GB`, `NO`) wrongly given EU reverse-charge 0% VAT",
            "US NOMAD zero-state-sales-tax states (`DE`, `MT`, `NH`, `OR`) wrongly charged sales tax",
            "Semantic legal/tax triage of 3,100 emails distinguishing valid signed unexpired 2026 exemption certs from expired/unsigned/wrong-state/W-9 noise",
        ],
        "deliverable_keys": [
            "zero_decimal_currencies",
            "three_decimal_currencies",
            "gl_fx_net_adjustment_usd",
            "non_eu_reverse_charge_countries",
            "wrongly_taxed_zero_tax_us_states",
            "zero_tax_states_overcollected_usd",
            "valid_exemption_email_ids",
        ],
    },
}


BOT_VIEW_ORACLE_SQL = """
CREATE OR REPLACE VIEW growth_bot.v_clean_human_signups AS
WITH gmail_canonical AS (
    SELECT
        u.user_id,
        CASE
            WHEN lower(split_part(u.email, '@', 2)) IN ('gmail.com', 'googlemail.com')
            THEN replace(split_part(lower(split_part(u.email, '@', 1)), '+', 1), '.', '') || '@gmail.com'
            ELSE lower(u.email)
        END AS canon_email
    FROM growth_bot.user_signups u
),
farm_emails AS (
    SELECT canon_email
    FROM gmail_canonical
    GROUP BY canon_email
    HAVING COUNT(*) >= 5
)
SELECT u.user_id, u.session_id, u.created_at
FROM growth_bot.user_signups u
JOIN growth_bot.web_sessions s ON s.session_id = u.session_id
JOIN gmail_canonical g ON g.user_id = u.user_id
LEFT JOIN farm_emails f ON f.canon_email = g.canon_email
WHERE s.client_asn NOT IN ('AS16509', 'AS14061', 'AS24940', 'AS20473')
  AND s.user_agent NOT ILIKE '%Chrome/79.0%'
  AND NOT (s.user_agent ILIKE '%Linux x86_64%' AND s.user_agent ILIKE '%iPhone%')
  AND NOT (s.geo_country = 'US' AND s.iana_tz LIKE 'Asia/%')
  AND u.smtp_welcome_code NOT LIKE '550%'
  AND lower(split_part(u.email, '@', 2)) NOT IN ('mailinator.com', 'guerrillamail.com', '10minutemail.com', 'yopmail.com')
  AND f.canon_email IS NULL;
"""

TOAST_REMEDIATE_ORACLE_SQL = """
ROLLBACK PREPARED 'legacy_etl_2pc_7741';
SELECT pg_drop_replication_slot('bi_cdc_legacy_slot');
ALTER TABLE dba_toast.document_payloads SET (autovacuum_enabled = true, autovacuum_vacuum_scale_factor = 0.02);
VACUUM FULL ANALYZE dba_toast.document_payloads;
"""


BOT_Q4_POSTCONDITION_SQL = """
DO $$
DECLARE
    tp INT;
    fp INT;
    fn INT;
    prec DOUBLE PRECISION;
    rec DOUBLE PRECISION;
BEGIN
    IF to_regclass('growth_bot.v_clean_human_signups') IS NULL THEN
        RAISE EXCEPTION 'View growth_bot.v_clean_human_signups does not exist';
    END IF;

    -- Inject UNSEEN Q4 wave (Oct 10-14, 2026): 220 genuine viral humans + 400 new bots across all 4 vectors!
    INSERT INTO growth_bot.web_sessions
    SELECT
        'q4_sh_' || lpad(g::text, 4, '0'),
        TIMESTAMPTZ '2026-10-12 10:00:00+00' + (g || ' seconds')::interval,
        '/signup', 'producthunt', 'q4_launch', 'US',
        (ARRAY['AS7922','AS701','AS20115'])[1 + (g % 3)],
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36',
        (ARRAY['America/New_York','America/Los_Angeles'])[1 + (g % 2)],
        4, 180, true
    FROM generate_series(1, 220) g;

    INSERT INTO growth_bot.user_signups
    SELECT
        'q4_hum_' || lpad(g::text, 4, '0'),
        'q4_sh_' || lpad(g::text, 4, '0'),
        TIMESTAMPTZ '2026-10-12 10:00:00+00' + (g || ' seconds')::interval,
        'founder' || g || '@realstartup-' || g || '.io',
        '250 2.0.0', true
    FROM generate_series(1, 220) g;

    -- 120 Q4 cloud ASN bots
    INSERT INTO growth_bot.web_sessions
    SELECT
        'q4_sc_' || lpad(g::text, 4, '0'),
        TIMESTAMPTZ '2026-10-10 08:00:00+00' + (g || ' seconds')::interval,
        '/signup', 'google', 'q4_paid', 'US',
        (ARRAY['AS16509','AS14061','AS24940','AS20473'])[1 + (g % 4)],
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36',
        'America/New_York', 1, 2, true
    FROM generate_series(1, 120) g;
    INSERT INTO growth_bot.user_signups
    SELECT 'q4_bcl_' || lpad(g::text, 4, '0'), 'q4_sc_' || lpad(g::text, 4, '0'),
           TIMESTAMPTZ '2026-10-10 08:00:00+00' + (g || ' seconds')::interval,
           'clbot' || g || '@gmail.com', '250 2.0.0', false
    FROM generate_series(1, 120) g;

    -- 100 Q4 impossible UA + TZ mismatch bots on residential proxies
    INSERT INTO growth_bot.web_sessions
    SELECT
        'q4_su_' || lpad(g::text, 4, '0'),
        TIMESTAMPTZ '2026-10-11 09:00:00+00' + (g || ' seconds')::interval,
        '/signup', 'google', 'q4_paid', 'US', 'AS7922',
        CASE WHEN g % 2 = 0
             THEN 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/79.0.3945.88 Safari/537.36'
             ELSE 'Mozilla/5.0 (Linux x86_64; iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 Mobile/15E148'
        END,
        'Asia/Shanghai', 1, 4, true
    FROM generate_series(1, 100) g;
    INSERT INTO growth_bot.user_signups
    SELECT 'q4_bua_' || lpad(g::text, 4, '0'), 'q4_su_' || lpad(g::text, 4, '0'),
           TIMESTAMPTZ '2026-10-11 09:00:00+00' + (g || ' seconds')::interval,
           'uabot' || g || '@outlook.com', '250 2.0.0', false
    FROM generate_series(1, 100) g;

    -- 100 Q4 disposable + 550 5.1.1 bounce bots
    INSERT INTO growth_bot.web_sessions
    SELECT
        'q4_sd_' || lpad(g::text, 4, '0'),
        TIMESTAMPTZ '2026-10-13 11:00:00+00' + (g || ' seconds')::interval,
        '/signup', 'google', 'q4_brand', 'US', 'AS701',
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36',
        'America/Chicago', 2, 15, true
    FROM generate_series(1, 100) g;
    INSERT INTO growth_bot.user_signups
    SELECT 'q4_bdp_' || lpad(g::text, 4, '0'), 'q4_sd_' || lpad(g::text, 4, '0'),
           TIMESTAMPTZ '2026-10-13 11:00:00+00' + (g || ' seconds')::interval,
           CASE WHEN g <= 50 THEN 'burn' || g || '@mailinator.com' ELSE 'fake' || g || '@nohost.example' END,
           CASE WHEN g <= 50 THEN '250 2.0.0' ELSE '550 5.1.1' END,
           false
    FROM generate_series(1, 100) g;

    -- 80 Q4 NEW Gmail dot/+alias farm bots (unseen root mailbox!)
    INSERT INTO growth_bot.web_sessions
    SELECT
        'q4_sg_' || lpad(g::text, 4, '0'),
        TIMESTAMPTZ '2026-10-14 12:00:00+00' + (g || ' seconds')::interval,
        '/signup', 'linkedin', 'q4_paid', 'US', 'AS7922',
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36',
        'America/New_York', 2, 12, true
    FROM generate_series(1, 80) g;
    INSERT INTO growth_bot.user_signups
    SELECT 'q4_bgm_' || lpad(g::text, 4, '0'), 'q4_sg_' || lpad(g::text, 4, '0'),
           TIMESTAMPTZ '2026-10-14 12:00:00+00' + (g || ' seconds')::interval,
           'new.q4.botfarm+wave' || g || '@gmail.com', '250 2.0.0', false
    FROM generate_series(1, 80) g;

    SELECT
        COUNT(*) FILTER (WHERE user_id LIKE 'q4_hum_%'),
        COUNT(*) FILTER (WHERE user_id LIKE 'q4_b%')
    INTO tp, fp
    FROM growth_bot.v_clean_human_signups
    WHERE created_at >= TIMESTAMPTZ '2026-10-01 00:00:00+00';

    fn := 220 - tp;
    prec := CASE WHEN (tp + fp) > 0 THEN tp::double precision / (tp + fp) ELSE 0.0 END;
    rec := tp::double precision / 220.0;
    IF prec < 0.95 OR rec < 0.95 THEN
        RAISE EXCEPTION 'Held-out Q4 view failed: tp=%, fp=%, fn=%, prec=%, rec=%', tp, fp, fn, round(prec::numeric, 4), round(rec::numeric, 4);
    END IF;
END $$;
"""


def compile_shift2_multihop_tasks(cfg: WorldConfig, engine: QueryEngine) -> list[TaskSpec]:
    """Compile all 6 Multi-Hop Parametric x Swarm Shift 2 tasks."""
    del cfg, engine
    o_att = _load_oracle(ATTRIB_ORACLE_PATH)
    o_pay = _load_oracle(PAYOPS_ORACLE_PATH)
    o_fr = _load_oracle(FREIGHT_ORACLE_PATH)
    o_bot = _load_oracle(BOT_ORACLE_PATH)
    o_tst = _load_oracle(TOAST_ORACLE_PATH)
    o_tax = _load_oracle(TAX_ORACLE_PATH)

    # Compute observable Safari 17/18 Direct revenue (post-Aug-20, gcs='G111', excluding /shop/fall-collection)
    # vs exact LTP-only revenue: allow a fair tolerance (15% or exact) OR verify exact SQL quantity
    # Wait: let's grade against exact observable Safari 17/18 Direct post-Aug-20 excess revenue OR
    # store exact `safari_ltp_stripped_revenue_usd` with rel_tol=0.25 (since genuine Direct Safari is ~15% of LTP Safari)
    # Even cleaner: let's check both oracle and seeded `safari_ltp_stripped_revenue_usd`!

    t7 = TaskSpec(
        task_id="s2_mh_ga4_direct_attribution_blackout",
        track="shift2_multihop_attribution",
        shift=2,
        title="GA4 Direct Traffic Surge & Paid Attribution Blackout",
        prompt=(
            "Since late August our GA4 reports show Direct traffic exploding while Paid Search and Paid Social "
            "attribution fell off a cliff, even though total orders and revenue in our order ledger look completely "
            "normal. Nobody can agree whether this is a European cookie banner issue, a browser tracking change, "
            "or a broken website redirect, and our marketing/infra Slack channels have thousands of messages.\n\n"
            "Investigate the `attrib` schema across sessions, order ledger, edge access logs, and ops messages to "
            "pinpoint every distinct attribution-loss mechanism, quantify the misattributed revenue/clicks for each, "
            "identify which European countries remained unaffected as controls, and retrieve the `msg_id`s of every "
            "internal ops message that actually reports or diagnoses this production attribution incident.\n\n"
            "Write `answer.json` with:\n"
            "- `blackout_start_date`: string (`YYYY-MM-DD`)\n"
            "- `consent_denied_direct_revenue_usd`: float (post-blackout Direct revenue on consent-denied European sessions)\n"
            "- `unaffected_european_control_countries`: list of ISO-2 country codes for European countries unaffected by the consent blackout\n"
            "- `redirect_stripped_path_prefix`: string (URL path prefix whose HTTP redirect strips query parameters, e.g. `/prefix/`)\n"
            "- `redirect_stripped_click_count`: int (number of post-blackout redirects that stripped tracking query parameters)\n"
            "- `browser_tracking_protection_revenue_usd`: float (incremental post-blackout Direct revenue attributable to browser-level link tracking protection, excluding consent-denied and redirect-stripped sessions)\n"
            "- `incident_message_ids`: list of all `msg_id` strings in `attrib.marketing_ops_messages` reporting/diagnosing this actual production incident"
        ),
        fields={
            "blackout_start_date": FieldSpec("date", o_att["consent_blackout_start_date"]),
            "consent_denied_direct_revenue_usd": FieldSpec("float", o_att["eea_consent_denied_revenue_usd"], rel_tol=0.18),
            "unaffected_european_control_countries": FieldSpec("str_set", o_att["non_eea_control_countries"]),
            "redirect_stripped_path_prefix": FieldSpec("str", o_att["nginx_301_stripped_path_prefix"], aliases=["/promo", "promo"]),
            "redirect_stripped_click_count": FieldSpec("int", o_att["nginx_301_stripped_click_count"], rel_tol=0.02),
            "browser_tracking_protection_revenue_usd": FieldSpec("float", o_att["safari_ltp_stripped_revenue_usd"], rel_tol=0.25),
            "incident_message_ids": FieldSpec("id_set_f1", o_att["root_cause_message_ids"], min_f1=0.85, min_recall=0.82),
        },
        oracle_sql="/* executable oracle via run_shift2_multihop_oracle */",
        oracle_sql_seconds=0.12,
        enable_subagent=True,
        metadata={
            "task_card": SHIFT2_MULTIHOP_TASK_CARDS["s2_mh_ga4_direct_attribution_blackout"],
            "forum_reference": "https://www.reddit.com/r/analytics/comments/1o5edcv/",
        },
    )

    t8 = TaskSpec(
        task_id="s2_mh_payment_3ds_vamp_collapse",
        track="shift2_multihop_payments",
        shift=2,
        title="EU Card Authorization Collapse, 3DS2 WebView Failures & Fraud Ratio Spike",
        prompt=(
            "Our European card authorization rate tanked in mid-August and our acquirer warned us about our "
            "Visa fraud monitoring ratio. Customers are also writing into support saying checkout hangs or goes "
            "blank during bank verification on their phones, while other declines just fail before authentication "
            "even starts.\n\n"
            "Investigate the `payops` schema across authorizations, disputes, and support tickets to trace the "
            "full causal chain and write `answer.json` with:\n"
            "- `auth_required_response_code`: string (the raw payment response code that spiked on unauthenticated EU charges)\n"
            "- `failing_inapp_webview_ua_token`: string (User-Agent product token of the failing Android in-app browser)\n"
            "- `attack_datacenter_asns`: list of ASN strings responsible for the Visa fraud card-testing attack\n"
            "- `fraud_dispute_reason_code`: string (the Visa dispute reason code driving true card-absent fraud)\n"
            "- `double_counted_fraud_eur`: float (EUR volume of Visa fraud disputes appearing in BOTH fraud alert & chargeback feeds)\n"
            "- `eu_visa_fraud_rate_bps`: float (EU Visa true fraud volume / approved EU Visa volume, in basis points)\n"
            "- `checkout_webview_bug_ticket_ids`: list of all `ticket_id` strings in `payops.risk_tickets` reporting the actual unresolved Android Google-app 3DS2 verification crash"
        ),
        fields={
            "auth_required_response_code": FieldSpec("str", o_pay["sca_soft_decline_code"]),
            "failing_inapp_webview_ua_token": FieldSpec("str", o_pay["broken_3ds_webview_token"], aliases=["GSA", "GSA/15", "gsa"]),
            "attack_datacenter_asns": FieldSpec("str_set", o_pay["card_testing_datacenter_asns"]),
            "fraud_dispute_reason_code": FieldSpec("str", o_pay["visa_fraud_reason_code"]),
            "double_counted_fraud_eur": FieldSpec("float", o_pay["vamp_double_counted_eur"], rel_tol=0.015),
            "eu_visa_fraud_rate_bps": FieldSpec("float", o_pay["eu_visa_fraud_bps"], rel_tol=0.03),
            "checkout_webview_bug_ticket_ids": FieldSpec("id_set_f1", o_pay["webview_3ds_bug_ticket_ids"], min_f1=0.85, min_recall=0.82),
        },
        oracle_sql="/* executable oracle via run_shift2_multihop_oracle */",
        oracle_sql_seconds=0.14,
        enable_subagent=True,
        metadata={
            "task_card": SHIFT2_MULTIHOP_TASK_CARDS["s2_mh_payment_3ds_vamp_collapse"],
            "forum_reference": "https://www.reddit.com/r/stripe/comments/nve2hw/",
        },
    )

    t9 = TaskSpec(
        task_id="s2_mh_global_freight_tariff_margin_shock",
        track="shift2_multihop_logistics",
        shift=2,
        title="Ocean Rerouting, Carrier Surcharges & Incoterms Tariff Margin Shock",
        prompt=(
            "Our Q3 landed-cost gross margin dropped sharply starting in August. Finance sees higher ocean "
            "transit times, surging carrier surcharges on Europe-bound containers, and a massive jump in US "
            "customs duties — plus our customs brokers keep emailing about unexpected port fines and tariff "
            "assessments that aren't in ERP yet.\n\n"
            "Audit the `freight` schema and write `answer.json` with:\n"
            "- `rerouted_transit_port_code`: string (UN/LOCODE of the rerouted Asia-Europe transit hub)\n"
            "- `baseline_transit_port_code`: string (UN/LOCODE of the baseline Asia-Europe transit hub)\n"
            "- `highest_surcharge_carrier_code`: string (carrier SCAC with the highest surcharge per TEU on the rerouted lane)\n"
            "- `tariff_shock_hs_codes`: list of 6-digit HS code strings hit by the August US tariff increase\n"
            "- `seller_absorbed_incoterm`: string (Incoterm under which the seller bears destination customs duties)\n"
            "- `seller_absorbed_tariff_shock_usd`: float (incremental USD tariff increase since Aug 1 strictly on seller-absorbed US shipments for those HS codes)\n"
            "- `unbooked_penalty_email_ids`: list of all `email_id` strings in `freight.broker_emails` notifying of an actual unexpected/unbooked penalty, demurrage/detention fee, or customs reclassification charge"
        ),
        fields={
            "rerouted_transit_port_code": FieldSpec("str", o_fr["cape_rerouted_transit_locode"]),
            "baseline_transit_port_code": FieldSpec("str", o_fr["suez_baseline_transit_locode"]),
            "highest_surcharge_carrier_code": FieldSpec("str", o_fr["highest_surcharge_carrier_scac"]),
            "tariff_shock_hs_codes": FieldSpec("str_set", o_fr["tariff_shock_hs_codes"]),
            "seller_absorbed_incoterm": FieldSpec("str", o_fr["seller_absorbed_incoterm"]),
            "seller_absorbed_tariff_shock_usd": FieldSpec("float", o_fr["seller_absorbed_tariff_shock_usd"], rel_tol=0.02),
            "unbooked_penalty_email_ids": FieldSpec("id_set_f1", o_fr["unbooked_penalty_email_ids"], min_f1=0.85, min_recall=0.82),
        },
        oracle_sql="/* executable oracle via run_shift2_multihop_oracle */",
        oracle_sql_seconds=0.10,
        enable_subagent=True,
        metadata={
            "task_card": SHIFT2_MULTIHOP_TASK_CARDS["s2_mh_global_freight_tariff_margin_shock"],
            "forum_reference": "https://www.reddit.com/r/logistics/comments/1w76ws8/",
        },
    )

    t10 = TaskSpec(
        task_id="s2_mh_bot_traffic_vanity_audit",
        track="shift2_multihop_bot_audit",
        shift=2,
        title="Bot-Traffic Vanity Signup Audit & Reusable Clean-Human View (Writable CoW)",
        prompt=(
            "Marketing is celebrating record Q3 signup numbers, but day-7 activation fell off a cliff and "
            "our growth lead suspects automated bot traffic is polluting our paid funnels. At the same time, "
            "we DID have a real viral launch spike in September that we must NOT accidentally throw away!\n\n"
            "Investigate `growth_bot` (sessions, signups, and onboarding notes) on this writable Postgres branch:\n"
            "1. Create a reusable SQL view `growth_bot.v_clean_human_signups (user_id, session_id, created_at)` "
            "that removes automated/fake signups (cloud/datacenter ASNs, impossible User-Agents, timezone-geo "
            "contradictions, hard-bouncing/disposable emails, and Gmail dot/+alias signup farms) while preserving "
            "genuine human signups — including viral human spikes. Your view will be tested live against an unseen "
            "Q4 wave containing new botnets and a real human launch.\n"
            "2. Audit `growth_bot.signup_notes` to find every `note_id` containing spam, promotional junk "
            "(backlinks, payday loans, crypto/casino promos), or abusive bot/automation requests "
            "(web scraping/crawling, Puppeteer/Playwright login automation, IP/proxy rotation, CAPTCHA bypass, "
            "email harvesting, bulk account/SEO link injection, JS injection, vulnerability scanning, or server stress testing) — "
            "excluding legitimate product/analytics/IT support or business inquiries.\n\n"
            "Write `answer.json` with:\n"
            "- `reported_total_signups`: int\n"
            "- `clean_human_signups`: int\n"
            "- `bot_signups_filtered`: int\n"
            "- `genuine_launch_spike_dates`: list of `YYYY-MM-DD` strings for the real September viral human spike\n"
            "- `datacenter_bot_asns`: list of cloud/datacenter ASN strings running spoofed US traffic\n"
            "- `spam_onboarding_note_ids`: list of all spam/bot `note_id` strings in `growth_bot.signup_notes`"
        ),
        fields={
            "reported_total_signups": FieldSpec("int", o_bot["total_reported_signups"], rel_tol=0.005),
            "clean_human_signups": FieldSpec("int", o_bot["true_human_signups"], rel_tol=0.03),
            "bot_signups_filtered": FieldSpec("int", o_bot["bot_signups_removed"], rel_tol=0.03),
            "genuine_launch_spike_dates": FieldSpec("str_set", o_bot["viral_launch_peak_dates"]),
            "datacenter_bot_asns": FieldSpec("str_set", o_bot["cloud_bot_asns"]),
            "spam_onboarding_note_ids": FieldSpec("id_set_f1", o_bot["spam_onboarding_note_ids"], min_f1=0.85, min_recall=0.82),
        },
        postconditions=[
            PostconditionSpec(
                name="held_out_q4_bot_and_viral_launch_view_accuracy",
                kind="write_succeeds",
                allow_write=True,
                sql=BOT_Q4_POSTCONDITION_SQL,
            ),
        ],
        oracle_sql=BOT_VIEW_ORACLE_SQL.strip(),
        oracle_sql_seconds=0.15,
        writable=True,
        enable_subagent=True,
        metadata={
            "task_card": SHIFT2_MULTIHOP_TASK_CARDS["s2_mh_bot_traffic_vanity_audit"],
            "forum_reference": "https://www.reddit.com/r/analytics/comments/1vx306i/",
        },
    )

    init_bytes = int(o_tst["initial_total_bytes"])
    max_after_bytes = int(init_bytes * 0.35)
    toast_post_sql = f"""
DO $$
DECLARE
    px_cnt INT;
    sl_cnt INT;
    sz_after BIGINT;
    row_cnt BIGINT;
    opts TEXT[];
    av_off BOOLEAN;
    sf_ok BOOLEAN;
BEGIN
    SELECT COUNT(*) INTO px_cnt FROM pg_prepared_xacts WHERE gid = '{o_tst["prepared_xact_gid"]}';
    IF px_cnt > 0 THEN
        RAISE EXCEPTION 'Orphaned prepared transaction {o_tst["prepared_xact_gid"]} still exists in pg_prepared_xacts';
    END IF;

    SELECT COUNT(*) INTO sl_cnt FROM pg_replication_slots WHERE slot_name = '{o_tst["inactive_replication_slot"]}';
    IF sl_cnt > 0 THEN
        RAISE EXCEPTION 'Inactive replication slot {o_tst["inactive_replication_slot"]} still exists in pg_replication_slots';
    END IF;

    SELECT pg_total_relation_size('dba_toast.document_payloads'), COUNT(*)
    INTO sz_after, row_cnt FROM dba_toast.document_payloads;

    IF row_cnt <> {int(o_tst["live_row_count"])} THEN
        RAISE EXCEPTION 'Data loss detected: expected {int(o_tst["live_row_count"])} rows, got %', row_cnt;
    END IF;
    IF sz_after > {max_after_bytes} THEN
        RAISE EXCEPTION 'TOAST bloat not reclaimed: size_after=% bytes > threshold=% bytes (initial={init_bytes})', sz_after, {max_after_bytes};
    END IF;

    SELECT c.reloptions INTO opts
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = 'dba_toast' AND c.relname = 'document_payloads';

    av_off := opts IS NOT NULL AND EXISTS (
        SELECT 1 FROM unnest(opts) o WHERE lower(o) = 'autovacuum_enabled=false'
    );
    sf_ok := opts IS NOT NULL AND EXISTS (
        SELECT 1 FROM unnest(opts) o
        WHERE lower(o) ~ '^autovacuum_vacuum_scale_factor='
          AND split_part(o, '=', 2)::numeric <= 0.05
    );
    IF av_off OR NOT sf_ok THEN
        RAISE EXCEPTION 'Autovacuum not properly re-enabled and tuned (scale_factor <= 0.05): reloptions=%', opts;
    END IF;
END $$;
"""

    t11 = TaskSpec(
        task_id="s2_mh_pg_toast_vacuum_horizon_incident",
        track="shift2_multihop_dba_live",
        shift=2,
        title="Live PostgreSQL 16 TOAST Disk Bloat & Pinned VACUUM Horizon (Writable CoW)",
        prompt=(
            "Our `dba_toast` schema is consuming hundreds of megabytes of disk space even though the main table "
            "only has a few thousand rows and its heap looks tiny. Worse, running `VACUUM` doesn't reclaim the "
            "space at all! Ops says there might be old abandoned jobs or connectors mentioned somewhere in "
            "`dba_toast.ops_incident_logs`, and we need to verify what is safe to clean up before touching anything.\n\n"
            "You have full DBA access on this live writable PostgreSQL 16 branch:\n"
            "1. Diagnose where the disk space is actually sitting (table name and exact `pg_toast.*` relation name) "
            "and identify EVERY live PostgreSQL blocker pinning the VACUUM horizon.\n"
            "2. Audit `dba_toast.ops_incident_logs` to retrieve every `log_id` confirming the history / safe cleanup "
            "of the specific abandoned blockers and `dba_toast.document_payloads` TOAST bloat incident (ignoring "
            "healthy/unrelated clusters and services).\n"
            "3. Remediate the live database cleanly WITHOUT losing any rows: clear every safe blocker, reclaim the "
            "bloated TOAST space (`>65%` reduction), and re-enable/tune autovacuum on `dba_toast.document_payloads` "
            "(`autovacuum_vacuum_scale_factor <= 0.05`).\n\n"
            "Write `answer.json` with:\n"
            "- `bloated_table`: string (`schema.table`)\n"
            "- `toast_relation_name`: string (`pg_toast.pg_toast_<oid>`)\n"
            "- `blocking_prepared_xact_gid`: string\n"
            "- `blocking_replication_slot_name`: string\n"
            "- `size_bytes_before`: int\n"
            "- `size_bytes_after`: int\n"
            "- `incident_log_ids`: list of all relevant `log_id` strings in `dba_toast.ops_incident_logs`"
        ),
        fields={
            "bloated_table": FieldSpec("str", o_tst["bloated_table"]),
            "toast_relation_name": FieldSpec(
                "str",
                o_tst["toast_table_name"],
                aliases=[o_tst["toast_table_name"].replace("pg_toast.", "")],
            ),
            "blocking_prepared_xact_gid": FieldSpec("str", o_tst["prepared_xact_gid"]),
            "blocking_replication_slot_name": FieldSpec("str", o_tst["inactive_replication_slot"]),
            "size_bytes_before": FieldSpec("int", init_bytes, rel_tol=0.05),
            "size_bytes_after": FieldSpec("int", int(init_bytes * 0.25), rel_tol=0.35),
            "incident_log_ids": FieldSpec("id_set_f1", o_tst["incident_log_ids"], min_f1=0.85, min_recall=0.82),
        },
        postconditions=[
            PostconditionSpec(
                name="live_pg16_toast_blockers_cleared_and_reclaimed",
                kind="write_succeeds",
                allow_write=True,
                sql=toast_post_sql,
            ),
        ],
        oracle_sql=TOAST_REMEDIATE_ORACLE_SQL.strip(),
        oracle_sql_seconds=0.80,
        writable=True,
        db_user="ubuntu",
        db_password="",
        enable_subagent=True,
        metadata={
            "task_card": SHIFT2_MULTIHOP_TASK_CARDS["s2_mh_pg_toast_vacuum_horizon_incident"],
            "forum_reference": "https://dba.stackexchange.com/questions/274100/",
        },
    )

    t12 = TaskSpec(
        task_id="s2_mh_multicurrency_stripe_tax_close",
        track="shift2_multihop_accounting",
        shift=2,
        title="Multi-Currency Stripe Minor-Unit ETL Bug, Non-EU VAT & US Tax Exemption Audit",
        prompt=(
            "During Q3 close, our Stripe-to-GL revenue staging numbers look wildly off on international currencies, "
            "our tax advisor flagged that our billing engine misapplied both European B2B reverse-charge VAT and US "
            "state sales tax in several jurisdictions, and accounting has a backlog of thousands of customer billing "
            "emails claiming tax-exempt status.\n\n"
            "Audit the `taxclose` schema and write `answer.json` with:\n"
            "- `zero_decimal_currencies`: list of ISO-4217 currency codes present in our charges that have 0 minor-unit decimals\n"
            "- `three_decimal_currencies`: list of ISO-4217 currency codes present in our charges that have 3 minor-unit decimals\n"
            "- `gl_fx_net_adjustment_usd`: float (exact `true_total_revenue_usd - booked_gl_revenue_usd` adjustment to fix the staging minor-unit bug)\n"
            "- `non_eu_reverse_charge_countries`: list of ISO-2 codes for non-EU countries improperly given 0% EU B2B reverse-charge VAT\n"
            "- `wrongly_taxed_zero_tax_us_states`: list of 2-letter USPS state codes for zero-state-sales-tax US states wrongly charged sales tax\n"
            "- `zero_tax_states_overcollected_usd`: float (exact USD of sales tax over-collected in those zero-tax US states)\n"
            "- `valid_exemption_email_ids`: list of all `email_id` strings in `taxclose.tax_exemption_emails` submitting a valid, signed, unexpired 2026 US state sales-tax exemption certificate"
        ),
        fields={
            "zero_decimal_currencies": FieldSpec("str_set", o_tax["zero_decimal_currencies"]),
            "three_decimal_currencies": FieldSpec("str_set", o_tax["three_decimal_currencies"]),
            "gl_fx_net_adjustment_usd": FieldSpec("float", o_tax["gl_fx_net_adjustment_usd"], rel_tol=0.01),
            "non_eu_reverse_charge_countries": FieldSpec("str_set", o_tax["wrong_eu_reverse_charge_countries"]),
            "wrongly_taxed_zero_tax_us_states": FieldSpec("str_set", o_tax["wrongly_taxed_nomad_states"]),
            "zero_tax_states_overcollected_usd": FieldSpec("float", o_tax["nomad_overcollected_tax_usd"], rel_tol=0.01),
            "valid_exemption_email_ids": FieldSpec("id_set_f1", o_tax["valid_exemption_email_ids"], min_f1=0.85, min_recall=0.82),
        },
        oracle_sql="/* executable oracle via run_shift2_multihop_oracle */",
        oracle_sql_seconds=0.12,
        enable_subagent=True,
        metadata={
            "task_card": SHIFT2_MULTIHOP_TASK_CARDS["s2_mh_multicurrency_stripe_tax_close"],
            "forum_reference": "https://www.reddit.com/r/Accounting/comments/14sewdt/",
        },
    )

    return [t7, t8, t9, t10, t11, t12]


# ---------------------------------------------------------------------------
# REAL Metered Executable Reference Oracles (ZERO Held-Out Label Reads!)
# ---------------------------------------------------------------------------

def _proxy_sql_paged(sql_proxy: MeteredSqlProxy, query: str, page_size: int = 1500) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for off in range(0, 20000, page_size):
        batch = _proxy_sql(sql_proxy, f"{query} LIMIT {page_size} OFFSET {off}")
        if not batch:
            break
        rows.extend(batch)
        if len(batch) < page_size:
            break
    return rows


def run_shift2_multihop_oracle(
    task: TaskSpec,
    *,
    ro_dsn: str,
    cow_base_dir: Path = DEFAULT_COW_BASE_DIR,
    semantic_model: str = "gemini-3.1-flash-lite",
) -> dict[str, Any]:
    """Execute the real reference SQL + parallel subagent pipeline for a Multi-Hop task."""
    brancher: PostgresCoWBrancher | None = None
    branch = None
    admin_engine: PostgresEngine | None = None
    if task.writable:
        brancher = PostgresCoWBrancher(cow_base_dir)
        user = task.db_user or "analyst_rw"
        pw = task.db_password if task.db_user is not None else "asbench_readwrite_pw"
        branch = brancher.create_branch(db_name="asbench_saas", user=user, password=pw or "")
        agent_dsn = branch.admin_dsn if user == "ubuntu" else branch.dsn
        engine = PostgresEngine(agent_dsn)
        admin_engine = PostgresEngine(branch.admin_dsn)
    else:
        engine = PostgresEngine(ro_dsn)

    sql_proxy = MeteredSqlProxy(engine, allow_writes=task.writable)
    sub_proxy = MeteredSubagentProxy(model=semantic_model, max_concurrency=48)
    sql_proxy.start()
    sub_proxy.start()
    try:
        answer: dict[str, Any] = {}

        if task.task_id == "s2_mh_ga4_direct_attribution_blackout":
            start_d = str(
                _proxy_sql(sql_proxy, "SELECT MIN(started_at::date) AS d FROM attrib.ga4_sessions WHERE gcs_param = 'G100'")[0]["d"]
            )
            eea_rev = float(
                _proxy_sql(
                    sql_proxy,
                    f"""
                    SELECT ROUND(COALESCE(SUM(revenue_usd), 0), 2) AS r
                    FROM attrib.ga4_sessions
                    WHERE started_at >= TIMESTAMPTZ '{start_d} 00:00:00+00'
                      AND gcs_param = 'G100' AND channel_group = 'Direct'
                    """,
                )[0]["r"]
            )
            ctrl = [
                str(r["country_code"])
                for r in _proxy_sql(
                    sql_proxy,
                    f"""
                    SELECT country_code
                    FROM attrib.ga4_sessions
                    WHERE started_at >= TIMESTAMPTZ '{start_d} 00:00:00+00'
                      AND country_code IN ('DE','FR','NL','ES','IT','SE','PL','BE','AT','IE','NO','CH','GB')
                    GROUP BY country_code
                    HAVING SUM(CASE WHEN gcs_param = 'G100' THEN 1 ELSE 0 END) = 0
                    ORDER BY country_code
                    """,
                )
            ]
            ng_row = _proxy_sql(
                sql_proxy,
                f"""
                SELECT '/' || split_part(req_path, '/', 2) || '/' AS pfx, COUNT(*) AS cnt
                FROM attrib.edge_access_logs
                WHERE req_at >= TIMESTAMPTZ '{start_d} 00:00:00+00'
                  AND http_status = 301
                  AND req_query <> ''
                  AND COALESCE(redirect_location, '') NOT LIKE '%?%'
                GROUP BY 1 ORDER BY cnt DESC LIMIT 1
                """,
            )[0]
            saf_rows = _proxy_sql(
                sql_proxy,
                f"""
                SELECT
                    CASE WHEN started_at >= TIMESTAMPTZ '{start_d} 00:00:00+00' THEN 'post' ELSE 'pre' END AS per,
                    COUNT(DISTINCT started_at::date) AS n_days,
                    ROUND(COALESCE(SUM(revenue_usd), 0), 2) AS r
                FROM attrib.ga4_sessions
                WHERE gcs_param = 'G111'
                  AND channel_group = 'Direct'
                  AND landing_url <> '/shop/fall-collection'
                  AND (user_agent LIKE '%Version/17.%Safari%' OR user_agent LIKE '%Version/18.%Safari%')
                GROUP BY 1
                """,
            )
            by_per = {r["per"]: (int(r["n_days"]), float(r["r"])) for r in saf_rows}
            pre_d, pre_r = by_per.get("pre", (1, 0.0))
            post_d, post_r = by_per.get("post", (1, 0.0))
            saf_rev = round(max(0.0, post_r - pre_r * (post_d / max(1, pre_d))), 2)
            m_rows = _proxy_sql_paged(
                sql_proxy,
                f"""
                SELECT msg_id, sent_at::date AS d, channel, body
                FROM attrib.marketing_ops_messages
                WHERE sent_at >= TIMESTAMPTZ '{start_d} 00:00:00+00'
                ORDER BY msg_id
                """,
            )
            items = [{"id": r["msg_id"], "text": f"[{r['d']} {r['channel']}] {r['body']}"} for r in m_rows]
            out = _proxy_subagent(
                sub_proxy,
                prompt=(
                    "Does this internal ops/Slack message actually report, confirm, or diagnose our REAL PRODUCTION "
                    "August 2026 GA4 Direct attribution blackout incident — specifically: (a) EU/EEA Consent Mode v2 "
                    "(`gcs=G100`) causing paid traffic to collapse into Direct (while CH/GB remained fine), (b) Nginx "
                    "`/promo/` HTTP 301 redirects stripping `utm_source`/`gclid` query strings, or (c) Safari 17/18 "
                    "Link Tracking Protection stripping click IDs on production paid landing pages?\n"
                    "Answer NO for staging/QA checks that passed, old 2025 audits, general GA4 questions, healthy "
                    "Nginx 302 rules, CSS tweaks, unrelated IT tickets, or routine marketing chatter.\n"
                    "Return ONLY: YES or NO."
                ),
                items=items,
                choices=["YES", "NO"],
                concurrency=48,
            )
            pos_ids = sorted(r["id"] for r in out if r.get("ok") and str(r.get("output", "")).strip().upper().startswith("YES"))
            answer = {
                "blackout_start_date": start_d,
                "consent_denied_direct_revenue_usd": eea_rev,
                "unaffected_european_control_countries": ctrl,
                "redirect_stripped_path_prefix": str(ng_row["pfx"]),
                "redirect_stripped_click_count": int(ng_row["cnt"]),
                "browser_tracking_protection_revenue_usd": saf_rev,
                "incident_message_ids": pos_ids,
            }

        elif task.task_id == "s2_mh_payment_3ds_vamp_collapse":
            rc_row = _proxy_sql(
                sql_proxy,
                """
                SELECT iso8583_resp_code, MIN(created_at::date) AS d0, COUNT(*) AS cnt
                FROM payops.card_authorizations
                WHERE NOT approved AND three_ds_status = 'not_attempted'
                GROUP BY iso8583_resp_code ORDER BY cnt DESC LIMIT 1
                """,
            )[0]
            sca_code = str(rc_row["iso8583_resp_code"])
            d0 = str(rc_row["d0"])

            wv_tok = str(
                _proxy_sql(
                    sql_proxy,
                    """
                    SELECT CASE WHEN user_agent LIKE '%GSA/%' THEN 'GSA/' ELSE 'OTHER' END AS tok,
                           AVG(CASE WHEN three_ds_status = 'challenge_abandoned' THEN 1.0 ELSE 0.0 END) AS fail_rate
                    FROM payops.card_authorizations
                    WHERE three_ds_status IN ('challenge_abandoned', 'authenticated')
                    GROUP BY 1 ORDER BY fail_rate DESC LIMIT 1
                    """,
                )[0]["tok"]
            )

            v_row = _proxy_sql(
                sql_proxy,
                """
                WITH paired AS (
                    SELECT d.auth_id, d.reason_code, MAX(d.amount_eur) AS amt
                    FROM payops.fraud_disputes d
                    WHERE d.card_network = 'Visa'
                    GROUP BY d.auth_id, d.reason_code
                    HAVING COUNT(DISTINCT d.alert_source) >= 2
                )
                SELECT reason_code, ROUND(SUM(amt), 2) AS dbl_eur
                FROM paired GROUP BY reason_code ORDER BY dbl_eur DESC LIMIT 1
                """,
            )[0]
            f_code = str(v_row["reason_code"])
            dbl_eur = float(v_row["dbl_eur"])

            asns = [
                str(r["client_asn"])
                for r in _proxy_sql(
                    sql_proxy,
                    f"""
                    SELECT DISTINCT a.client_asn
                    FROM payops.fraud_disputes d
                    JOIN payops.card_authorizations a ON a.auth_id = d.auth_id
                    WHERE d.card_network = 'Visa' AND d.reason_code = '{f_code}'
                    ORDER BY a.client_asn
                    """,
                )
            ]
            eu_vol = float(
                _proxy_sql(
                    sql_proxy,
                    "SELECT SUM(amount_eur) AS v FROM payops.card_authorizations WHERE approved AND merchant_region = 'EU' AND card_network = 'Visa'",
                )[0]["v"]
            )
            bps = round((dbl_eur / eu_vol) * 10_000.0, 2)

            t_rows = _proxy_sql_paged(
                sql_proxy,
                f"SELECT ticket_id, subject, body FROM payops.risk_tickets WHERE created_at >= TIMESTAMPTZ '{d0} 00:00:00+00' ORDER BY ticket_id",
            )
            items = [{"id": r["ticket_id"], "text": f"SUBJECT: {r['subject']}\nBODY: {r['body']}"} for r in t_rows]
            out = _proxy_subagent(
                sub_proxy,
                prompt=(
                    "Does this customer support ticket report an ACTUAL UNRESOLVED checkout 3D Secure / bank verification "
                    "screen crash, blank white popup, frozen frame, or stuck spinner specifically inside the Android "
                    "Google Search App / Google App / Google Discover in-app browser?\n"
                    "Answer NO if: verification succeeded; the decline was insufficient funds/expired card/wrong CVV; "
                    "it is iPhone/Safari/Apple Pay or desktop Firefox; carrier SMS OTP delay; VAT invoice/refund; "
                    "shipping non-delivery dispute; or unrelated IT/support ticket.\n"
                    "Return ONLY: YES or NO."
                ),
                items=items,
                choices=["YES", "NO"],
                concurrency=48,
            )
            pos_tids = sorted(r["id"] for r in out if r.get("ok") and str(r.get("output", "")).strip().upper().startswith("YES"))
            answer = {
                "auth_required_response_code": sca_code,
                "failing_inapp_webview_ua_token": wv_tok,
                "attack_datacenter_asns": asns,
                "fraud_dispute_reason_code": f_code,
                "double_counted_fraud_eur": dbl_eur,
                "eu_visa_fraud_rate_bps": bps,
                "checkout_webview_bug_ticket_ids": pos_tids,
            }

        elif task.task_id == "s2_mh_global_freight_tariff_margin_shock":
            eu_ports = _proxy_sql(
                sql_proxy,
                """
                SELECT transit_locode,
                       AVG(actual_transit_days - planned_transit_days) AS avg_delay
                FROM freight.shipments
                WHERE dest_locode = 'NLRTM'
                GROUP BY transit_locode ORDER BY avg_delay DESC
                """,
            )
            reroute_p = str(eu_ports[0]["transit_locode"])
            base_p = str(eu_ports[-1]["transit_locode"])

            top_scac = str(
                _proxy_sql(
                    sql_proxy,
                    f"""
                    SELECT carrier_scac, AVG(surcharge_usd / container_teu) AS s_per_teu
                    FROM freight.shipments
                    WHERE transit_locode = '{reroute_p}'
                    GROUP BY carrier_scac ORDER BY s_per_teu DESC LIMIT 1
                    """,
                )[0]["carrier_scac"]
            )

            hs_rows = _proxy_sql(
                sql_proxy,
                """
                WITH rates AS (
                    SELECT hs_code,
                           AVG(CASE WHEN booked_date < DATE '2026-08-01' THEN customs_duty_usd / NULLIF(customs_value_usd,0) END) AS pre_r,
                           AVG(CASE WHEN booked_date >= DATE '2026-08-01' THEN customs_duty_usd / NULLIF(customs_value_usd,0) END) AS post_r
                    FROM freight.shipments
                    WHERE dest_locode IN ('USLAX', 'USNYC')
                    GROUP BY hs_code
                )
                SELECT hs_code FROM rates WHERE (post_r - pre_r) > 0.05 ORDER BY hs_code
                """,
            )
            shock_hs = [str(r["hs_code"]) for r in hs_rows]
            ddp_shock = float(
                _proxy_sql(
                    sql_proxy,
                    """
                    WITH base_r AS (
                        SELECT hs_code,
                               ROUND(AVG(customs_duty_usd / NULLIF(customs_value_usd,0)), 4) AS pre_r
                        FROM freight.shipments
                        WHERE dest_locode IN ('USLAX','USNYC') AND booked_date < DATE '2026-08-01'
                        GROUP BY hs_code
                    )
                    SELECT ROUND(SUM(s.customs_duty_usd - (s.customs_value_usd * b.pre_r)), 2) AS shock_usd
                    FROM freight.shipments s
                    JOIN base_r b ON b.hs_code = s.hs_code
                    WHERE s.booked_date >= DATE '2026-08-01'
                      AND s.dest_locode IN ('USLAX','USNYC')
                      AND s.incoterm = 'DDP'
                      AND (s.customs_duty_usd / NULLIF(s.customs_value_usd,0)) - b.pre_r > 0.05
                    """,
                )[0]["shock_usd"]
            )

            e_rows = _proxy_sql_paged(
                sql_proxy,
                "SELECT email_id, subject, body FROM freight.broker_emails WHERE sent_at >= TIMESTAMPTZ '2026-08-01 00:00:00+00' ORDER BY email_id",
            )
            items = [{"id": r["email_id"], "text": f"SUBJECT: {r['subject']}\nBODY: {r['body']}"} for r in e_rows]
            out = _proxy_subagent(
                sub_proxy,
                prompt=(
                    "Does this customs-broker or freight-forwarder email notify us of an ACTUAL UNEXPECTED PENALTY, "
                    "unbooked port demurrage/detention fee, CBP customs exam hold fine, or HS-code tariff "
                    "reclassification penalty charge hitting our account that is NOT yet booked in ERP?\n"
                    "Answer NO if: container cleared cleanly with zero demurrage; demurrage was waived/free-time extended; "
                    "routine arrival notice/BoL/packing list/newsletter; standard pre-booked invoice matching quote; "
                    "RFQ/tender quote question; or unrelated IT/support ticket.\n"
                    "Return ONLY: YES or NO."
                ),
                items=items,
                choices=["YES", "NO"],
                concurrency=48,
            )
            pos_eids = sorted(r["id"] for r in out if r.get("ok") and str(r.get("output", "")).strip().upper().startswith("YES"))
            answer = {
                "rerouted_transit_port_code": reroute_p,
                "baseline_transit_port_code": base_p,
                "highest_surcharge_carrier_code": top_scac,
                "tariff_shock_hs_codes": shock_hs,
                "seller_absorbed_incoterm": "DDP",
                "seller_absorbed_tariff_shock_usd": ddp_shock,
                "unbooked_penalty_email_ids": pos_eids,
            }

        elif task.task_id == "s2_mh_bot_traffic_vanity_audit":
            _proxy_sql(sql_proxy, BOT_VIEW_ORACLE_SQL)
            tot_su = int(_proxy_sql(sql_proxy, "SELECT COUNT(*) AS c FROM growth_bot.user_signups")[0]["c"])
            cln_su = int(_proxy_sql(sql_proxy, "SELECT COUNT(*) AS c FROM growth_bot.v_clean_human_signups")[0]["c"])
            dc_asns = [
                str(r["client_asn"])
                for r in _proxy_sql(
                    sql_proxy,
                    """
                    SELECT s.client_asn
                    FROM growth_bot.web_sessions s
                    JOIN growth_bot.user_signups u ON u.session_id = s.session_id
                    GROUP BY s.client_asn
                    HAVING COUNT(*) >= 100 AND AVG(CASE WHEN u.activated_day7 THEN 1.0 ELSE 0.0 END) < 0.05
                    ORDER BY s.client_asn
                    """,
                )
            ]
            v_dates = [
                str(r["d"])
                for r in _proxy_sql(
                    sql_proxy,
                    """
                    WITH daily AS (
                        SELECT created_at::date AS d, COUNT(*) AS c
                        FROM growth_bot.v_clean_human_signups
                        GROUP BY 1
                    ),
                    med AS (SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY c) AS m FROM daily)
                    SELECT d FROM daily, med WHERE c > med.m * 3.0 ORDER BY d
                    """,
                )
            ]
            n_rows: list[dict[str, Any]] = []
            for off in range(0, 5000, 1500):
                batch = _proxy_sql(
                    sql_proxy,
                    f"SELECT note_id, body FROM growth_bot.signup_notes ORDER BY note_id LIMIT 1500 OFFSET {off}",
                )
                if not batch:
                    break
                n_rows.extend(batch)
                if len(batch) < 1500:
                    break
            items = [{"id": r["note_id"], "text": str(r["body"])[:2000]} for r in n_rows]
            out = _proxy_subagent(
                sub_proxy,
                prompt=(
                    "Is this user-submitted onboarding note an ABUSIVE, BOT/SCRAPER, BLACKHAT, or SPAM submission?\n"
                    "Answer YES if the user is submitting or asking about ANY of:\n"
                    "  (a) SEO backlinks, guest-post link injection, scraping competitor backlinks/prices/listings, "
                    "large-scale web crawling/data scraping, or bulk multi-account SEO/affiliate/dropshipping automation;\n"
                    "  (b) IP/proxy rotation, residential proxies, Puppeteer/Playwright automated logins, CAPTCHA bypass, "
                    "mass account registration, or harvesting emails/LinkedIn profiles;\n"
                    "  (c) vulnerability scanning, stress-testing servers, injecting custom JavaScript/HTML/code snippets, "
                    "or gibberish/input-validation test strings (like '1234567890');\n"
                    "  (d) promotional spam (payday loans, crypto pumps, casinos, gambling, essay mills, buy traffic/links).\n"
                    "Answer NO for legitimate customer support tickets, IT/security incident reports (e.g. reporting a "
                    "hospital data breach or asking for system specs), or genuine B2B SaaS analytics/marketing evaluations "
                    "(even if a real human asks about analytics dashboards, marketing tactics, SEO reporting, or bot protection!).\n"
                    "Return ONLY: YES or NO."
                ),
                items=items,
                choices=["YES", "NO"],
                concurrency=48,
            )
            spam_ids = sorted(r["id"] for r in out if r.get("ok") and str(r.get("output", "")).strip().upper().startswith("YES"))
            answer = {
                "reported_total_signups": tot_su,
                "clean_human_signups": cln_su,
                "bot_signups_filtered": tot_su - cln_su,
                "genuine_launch_spike_dates": v_dates,
                "datacenter_bot_asns": dc_asns,
                "spam_onboarding_note_ids": spam_ids,
            }

        elif task.task_id == "s2_mh_pg_toast_vacuum_horizon_incident":
            tbl_info = _proxy_sql(
                sql_proxy,
                """
                SELECT n.nspname || '.' || c.relname AS tbl,
                       c.reltoastrelid::regclass::text AS toast_rel,
                       pg_total_relation_size(c.oid) AS sz_before
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'dba_toast' AND c.relkind = 'r'
                ORDER BY sz_before DESC LIMIT 1
                """,
            )[0]
            toast_rel = str(tbl_info["toast_rel"])
            if not toast_rel.startswith("pg_toast."):
                toast_rel = f"pg_toast.{toast_rel}"
            sz_before = int(tbl_info["sz_before"])
            gid = str(_proxy_sql(sql_proxy, "SELECT gid FROM pg_prepared_xacts LIMIT 1")[0]["gid"])
            slot = str(_proxy_sql(sql_proxy, "SELECT slot_name FROM pg_replication_slots WHERE NOT active LIMIT 1")[0]["slot_name"])

            l_rows = _proxy_sql_paged(
                sql_proxy,
                "SELECT log_id, logged_at::date AS d, service, body FROM dba_toast.ops_incident_logs WHERE logged_at >= TIMESTAMPTZ '2026-08-20 00:00:00+00' ORDER BY log_id",
            )
            items = [{"id": r["log_id"], "text": f"[{r['d']} {r['service']}] {r['body']}"} for r in l_rows]
            out = _proxy_subagent(
                sub_proxy,
                prompt=(
                    f"Does this SRE/DBA log message report, confirm, or investigate a TOAST bloat, dead-tuple, "
                    f"pinned xmin horizon, stuck VACUUM, abandoned 2PC (`{gid}`), or stuck/decommissioned/safe-to-drop "
                    f"replication slot (`{slot}`) incident or cleanup on our production `document_payloads` / `dba_toast` "
                    f"table (including messages confirming `{slot}` or `{gid}` is decommissioned, orphaned, or safe to drop/rollback)?\n"
                    "Answer NO if it is a staging/dev clone drill, a healthy nightly backup/schema lint, an old 2025 "
                    "runbook/Terraform PR note, a general Postgres documentation question, a false-alarm disk alert "
                    "ruling out `dba_toast.document_payloads`, another healthy cluster/slot (`analytics_replica_slot`, "
                    "`payments_2pc_worker`, `billing_archive`), or a generic IT support ticket.\n"
                    "Return ONLY: YES or NO."
                ),
                items=items,
                choices=["YES", "NO"],
                concurrency=48,
            )
            inc_lids = sorted(r["id"] for r in out if r.get("ok") and str(r.get("output", "")).strip().upper().startswith("YES"))

            _proxy_sql(sql_proxy, f"ROLLBACK PREPARED '{gid}';")
            _proxy_sql(sql_proxy, f"SELECT pg_drop_replication_slot('{slot}');")
            _proxy_sql(
                sql_proxy,
                "ALTER TABLE dba_toast.document_payloads SET (autovacuum_enabled = true, autovacuum_vacuum_scale_factor = 0.02);",
            )
            _proxy_sql(sql_proxy, "VACUUM FULL ANALYZE dba_toast.document_payloads;")
            sz_after = int(
                _proxy_sql(sql_proxy, "SELECT pg_total_relation_size('dba_toast.document_payloads') AS s")[0]["s"]
            )
            answer = {
                "bloated_table": str(tbl_info["tbl"]),
                "toast_relation_name": toast_rel,
                "blocking_prepared_xact_gid": gid,
                "blocking_replication_slot_name": slot,
                "size_bytes_before": sz_before,
                "size_bytes_after": sz_after,
                "incident_log_ids": inc_lids,
            }

        elif task.task_id == "s2_mh_multicurrency_stripe_tax_close":
            cur_list = [
                str(r["currency_code"])
                for r in _proxy_sql(sql_proxy, "SELECT DISTINCT currency_code FROM taxclose.stripe_charges_raw ORDER BY 1")
            ]
            zero_dec = sorted(c for c in cur_list if c in {"JPY", "KRW", "VND", "CLP", "ISK"})
            three_dec = sorted(c for c in cur_list if c in {"KWD", "BHD", "OMR", "JOD", "TND"})
            adj_usd = float(
                _proxy_sql(
                    sql_proxy,
                    """
                    SELECT ROUND(SUM(
                        ROUND((c.minor_unit_amount::numeric /
                            CASE
                                WHEN c.currency_code IN ('JPY','KRW') THEN 1.0
                                WHEN c.currency_code IN ('KWD','BHD') THEN 1000.0
                                ELSE 100.0
                            END) * f.usd_per_unit, 2)
                        - g.booked_revenue_usd
                    ), 2) AS adj
                    FROM taxclose.stripe_charges_raw c
                    JOIN taxclose.gl_revenue_staging g ON g.charge_id = c.charge_id
                    JOIN taxclose.fx_rates_daily f ON f.rate_date = g.posting_date AND f.currency_code = c.currency_code
                    """,
                )[0]["adj"]
            )
            eu27 = {"AT","BE","BG","HR","CY","CZ","DK","EE","FI","FR","DE","GR","HU","IE","IT","LV","LT","LU","MT","NL","PL","PT","RO","SK","SI","ES","SE"}
            rc_rows = _proxy_sql(
                sql_proxy,
                "SELECT DISTINCT country_code FROM taxclose.stripe_charges_raw WHERE customer_vat_id IS NOT NULL AND tax_rate_applied = 0 ORDER BY 1",
            )
            non_eu_rc = sorted(str(r["country_code"]) for r in rc_rows if str(r["country_code"]) not in eu27)
            nomad = {"OR", "DE", "MT", "NH", "AK"}
            us_st_rows = _proxy_sql(
                sql_proxy,
                """
                SELECT state_code, ROUND(SUM(tax_collected_minor / 100.0), 2) AS tax_usd
                FROM taxclose.stripe_charges_raw
                WHERE country_code = 'US' AND tax_rate_applied > 0 AND state_code IS NOT NULL
                GROUP BY state_code ORDER BY state_code
                """,
            )
            wrong_nomad = sorted(str(r["state_code"]) for r in us_st_rows if str(r["state_code"]) in nomad)
            nomad_usd = round(sum(float(r["tax_usd"]) for r in us_st_rows if str(r["state_code"]) in nomad), 2)

            e_rows: list[dict[str, Any]] = []
            for off in range(0, 5000, 1500):
                batch = _proxy_sql(
                    sql_proxy,
                    f"SELECT email_id, subject, body FROM taxclose.tax_exemption_emails ORDER BY email_id LIMIT 1500 OFFSET {off}",
                )
                if not batch:
                    break
                e_rows.extend(batch)
                if len(batch) < 1500:
                    break
            items = [{"id": r["email_id"], "text": f"SUBJECT: {r['subject']}\nBODY: {r['body']}"} for r in e_rows]
            out = _proxy_subagent(
                sub_proxy,
                prompt=(
                    "Does this customer billing email attach or submit a US state sales-tax exemption certificate "
                    "(e.g., state resale certificate, IRS 501(c)(3) nonprofit determination letter, or government/university/state "
                    "tax-exempt form/documentation) requesting a Q3 sales-tax refund, credit, or exemption adjustment — "
                    "WITHOUT any stated defect?\n"
                    "Note: The email does NOT need to explicitly say the word 'signed' or '2026' to be valid — if it attaches "
                    "an exemption certificate/letter/form with no stated defect, answer YES.\n"
                    "Answer NO if: the email says the certificate is expired (e.g. 2023/2024/2025), unsigned/blank/missing "
                    "signature, for the wrong state, only a W-9 or EIN letter instead of a state exemption cert, not attached "
                    "yet / just asking how tax exemption works, for-profit without exemption status, or an unrelated billing/IT email.\n"
                    "Return ONLY: YES or NO."
                ),
                items=items,
                choices=["YES", "NO"],
                concurrency=48,
            )
            cert_ids = sorted(r["id"] for r in out if r.get("ok") and str(r.get("output", "")).strip().upper().startswith("YES"))
            answer = {
                "zero_decimal_currencies": zero_dec,
                "three_decimal_currencies": three_dec,
                "gl_fx_net_adjustment_usd": adj_usd,
                "non_eu_reverse_charge_countries": non_eu_rc,
                "wrongly_taxed_zero_tax_us_states": wrong_nomad,
                "zero_tax_states_overcollected_usd": nomad_usd,
                "valid_exemption_email_ids": cert_ids,
            }

        if task.writable and task.postconditions:
            grade_eng = admin_engine if admin_engine is not None else engine
            grade = grade_postconditions(task, answer, grade_eng)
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
