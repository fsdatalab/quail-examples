"""Seedable WorldConfig governing all planted phenomena in the warehouse."""

from __future__ import annotations

import datetime as dt
import random
from dataclasses import asdict, dataclass
from typing import Any


OBJECTION_THEMES = [
    (
        "sso_audit_compliance",
        "SSO & Audit Log Compliance",
        [
            "Honestly the analysts loved the demo, but our InfoSec lead just vetoed procurement because Okta SAML single sign-on and immutable audit log exports aren't included on this tier.",
            "Our CISO won't sign off without SCIM provisioning, enterprise SAML role-mapping, and seven-year SOC2 audit trail retention out of the box.",
            "I want to move forward, truly, but compliance blocked the vendor intake form over missing SAML SSO enforcement and tamper-proof audit logs.",
            "Legal and InfoSec put a hard stop on the contract — corporate policy mandates Okta SSO integration and automated compliance audit logging for every vendor touching customer data.",
            "The POC results were strong, yet security engineering rejected the architecture review because we can't get granular RBAC audit trails and SAML federation today.",
            "Our enterprise architecture board won't approve go-live until SOC2 Type II audit log streaming and Okta SCIM directory sync are generally available.",
            "We got through technical validation fine, then security ops flagged the gap on Okta SAML login policies and central SIEM audit log forwarding.",
            "Compliance told us any new BI tool has to enforce SAML single sign-on across all workspaces and retain immutable admin audit logs — we can't get an exception.",
            "Our VP of Security just came back from review: without SCIM deprovisioning and SOC2 audit log exports to Splunk, procurement can't issue a PO.",
            "Everyone on analytics voted yes, but internal audit held the deal because SAML SSO and tamper-evident audit trails are non-negotiable for our regulated business.",
        ],
    ),
    (
        "pricing_predictability",
        "Pricing Predictability",
        [
            "Finance pushed back hard on variable consumption overages — our CFO needs a fixed annual ceiling and we couldn't get comfortable with uncapped usage tiers.",
            "Our CFO is worried that seat-plus-compute metering will cause nasty bill spikes every quarter-end close when the whole org hits dashboards.",
            "Procurement bounced the commercial quote because metered overage fees make next year's budget forecasting way too unpredictable.",
            "Our VP of Finance specifically asked for a flat-rate multi-year commit with zero elastic usage surcharges, and walked away once the overage schedule stayed in.",
            "Commercial review stalled over quarterly spend variance; FP&A only approves fixed-fee SaaS agreements without variable compute surcharges.",
            "Our controller flagged the consumption-based pricing table as an unacceptable budget risk and instructed us to go with a flat-fee alternative.",
            "The technical side was solid, honestly, but our finance committee won't sign a contract where bursty query metering can blow past our annual software budget.",
            "CFO looked at the overage rates and said we'd end up paying twice the quote during peak reporting weeks — we need flat-rate predictability.",
            "Procurement came back and said variable consumption metering failed commercial approval; they want a capped flat-fee license with zero overage exposure.",
            "Our FP&A director killed the business case because elastic surcharges and usage-based overages can't be locked into our fixed operating budget.",
        ],
    ),
    (
        "warehouse_connector_gap",
        "Warehouse Connector Gap",
        [
            "Core financial reporting still sits on legacy SAP BW, and without a native zero-copy connector we'd have to build brittle custom extracts ourselves.",
            "Platform engineering made bi-directional Apache Iceberg write-back a hard requirement before approving any production rollout.",
            "Our principal data architect paused the evaluation because native Oracle Exadata CDC ingestion and Teradata federation aren't in your connector catalog yet.",
            "Analytics engineering relies heavily on direct ClickHouse pushdown and zero-copy Delta Lake sharing, which aren't on your near-term connector roadmap.",
            "Technical evaluation ended once the team realized there's no native Snowflake Iceberg catalog integration or direct SAP HANA connector available.",
            "Our infra group disqualified the platform over missing native SAP HANA federation and lack of direct BigLake external table drivers.",
            "Everything looked promising until our data platform lead tested connectivity — we need native ClickHouse pushdown and Apache Iceberg catalog sync out of the box.",
            "Half our ERP metrics live in Oracle Exadata and SAP BW; without supported native connectors, our platform team won't maintain custom glue scripts.",
            "Our lead data engineer flagged that missing native Snowflake Iceberg write support and lack of SAP HANA federation are dealbreakers for our architecture.",
            "We standardized on Apache Iceberg and ClickHouse last year, so the lack of native connectors for both forced us to pass for now.",
        ],
    ),
    (
        "migration_bandwidth",
        "Migration Bandwidth",
        [
            "Our VP of Engineering was blunt: we have zero engineering bandwidth to re-platform existing pipelines before next fiscal year.",
            "I still love the product, but my two data engineers are buried in an ERP cutover through Q1 and literally cannot staff a migration right now.",
            "Our Head of Data put the whole project on ice because a hiring freeze left us with zero headcount to port hundreds of legacy DAGs.",
            "Director of Analytics postponed the rollout — the team is completely underwater with a cloud region move and has no spare cycles to migrate models.",
            "Engineering leadership cited severe staffing constraints: nobody on the data team has sprint capacity to re-implement our existing workflows this half.",
            "Our sponsor paused the initiative until Q2 at earliest because all platform engineers got reassigned to a core product launch.",
            "Truthfully it's not a product issue at all — we just don't have the headcount or engineering bandwidth to migrate 400 production jobs right now.",
            "My manager pulled the plug on Q3 onboarding because every analyst and engineer is locked onto a compliance deadline with zero spare cycles.",
            "Between the hiring freeze and two engineers going on leave, we simply cannot allocate sprint capacity to a warehouse migration this quarter.",
            "Our CTO loves the roadmap, but told us to hold off until next year because the data team is fully reassigned and has no bandwidth to migrate.",
        ],
    ),
    (
        "competitor_incumbent",
        "Competitor Incumbent Lock-in",
        [
            "We're locked into a multi-year renewal with our incumbent vendor through next spring with steep early-termination penalties we can't justify.",
            "Procurement won't let us dual-run two analytics vendors while our existing three-year enterprise agreement with the incumbent is still active.",
            "Our exec sponsor just realized legal auto-renewed with our current incumbent last quarter, so we can't rip-and-replace until the contract expires.",
            "Strategic sourcing blocked switching because our incumbent bundled deep multi-product discounts tied to a two-year exclusivity clause.",
            "Switching costs are just too high while we're mid-term on an enterprise license agreement with our entrenched vendor — let's revisit at renewal.",
            "A board-level directive froze new vendor onboarding until our legacy three-year incumbent contract hits its opt-out window next year.",
            "Legal reviewed our incumbent master agreement and confirmed the early-termination fee wipes out the first two years of savings.",
            "Our CIO said we can't justify paying for a dual-run alongside our entrenched incumbent when we still have 18 months left on that contract.",
            "Incumbent sales came in at the eleventh hour with an aggressive bundle discount tied to exclusivity, and procurement opted to stay put for now.",
            "We want to revisit before next year's renewal, but right now our multi-year incumbent contract makes switching a non-starter with sourcing.",
        ],
    ),
]


@dataclass
class WorldConfig:
    """All parameters defining a deterministic synthetic enterprise warehouse."""

    seed: int = 42
    db_name: str = "asbench_saas"
    oltp_template_db: str = "asbench_oltp_tpl"
    # Scale controls (tuned for ~2-10ms rollup vs ~1.5-3.5s naive full scan on 4 vCPUs)
    n_accounts: int = 30_000
    n_leads: int = 240_000
    n_subscriptions: int = 45_000
    events_per_month: int = 900_000  # 12 months -> ~10.9M rows in prod.fct_product_events
    raw_web_events: int = 2_400_000  # noisy unindexed table in raw.web_events_v1
    oltp_events_per_month: int = 100_000  # ~1.2M-row template DB for realistic write/index costs & fast cloning

    # Planted Shift 1B: SCD Type 2 mid-year segment upgrades
    scd2_ent_upgrade_date: str = "2026-04-15"
    scd2_mm_upgrade_date: str = "2026-06-01"

    # Planted Shift 1B: Lead score threshold metric break (inspired by Analytics After AGI post)
    metric_break_date: str = "2026-08-12"
    old_enterprise_score_threshold: int = 70
    new_enterprise_score_threshold: int = 80

    # Planted Shift 1A: Duplicate event ingestion incident in prod.fct_product_events
    dup_window_start: str = "2026-08-06"
    dup_window_end: str = "2026-08-19"
    dup_event_pct: float = 0.22

    # Planted Shift 1B/2B: Localized checkout funnel bug (NOT documented in context layer!)
    bug_start_date: str = "2026-09-05"
    bug_region: str = "EU"
    bug_browser: str = "Safari"
    bug_drop_multiplier: float = 0.22  # ~78% drop in trial->paid conversion

    # Planted Shift 1B/2B: Simpson's paradox in Q3 vs Q2 trial->paid conversion
    # Every segment improves in Q3, while SMB promo volume surge pulls headline DOWN.
    simpson_smb_q3_multiplier: float = 2.9

    # Planted Shift 1B: #1 enterprise lost-deal objection in gtm.call_transcripts
    top_objection_key: str = "sso_audit_compliance"
    top_objection_label: str = "SSO & Audit Log Compliance"

    # Planted Shift 2B: SDK p95 latency regression inside payload_json in Sep 2026
    latency_bug_start_date: str = "2026-09-11"
    latency_bug_sdk: str = "py-2.5"
    latency_bug_spike_ms: int = 1650

    # Planted Shift 1A: Currency FX rates for prod.fct_invoices
    eur_to_usd: float = 1.10
    gbp_to_usd: float = 1.28

    @classmethod
    def from_seed(cls, seed: int = 42, *, fast_scale: bool = False) -> "WorldConfig":
        rng = random.Random(seed)
        if seed == 42:
            cfg = cls(seed=seed)
        else:
            break_day = rng.randint(5, 22)
            dup_start = rng.randint(2, 14)
            bug_day = rng.randint(3, 14)
            old_t = rng.choice([65, 70, 72])
            new_t = old_t + rng.choice([10, 12])
            bug_region = rng.choice(["EU", "APAC", "NA"])
            bug_browser = rng.choice(["Safari", "Firefox", "Edge"])
            top_obj = rng.choice(OBJECTION_THEMES[:3])
            cfg = cls(
                seed=seed,
                metric_break_date=f"2026-08-{break_day:02d}",
                old_enterprise_score_threshold=old_t,
                new_enterprise_score_threshold=new_t,
                dup_window_start=f"2026-08-{dup_start:02d}",
                dup_window_end=f"2026-08-{dup_start + 13:02d}",
                bug_start_date=f"2026-09-{bug_day:02d}",
                bug_region=bug_region,
                bug_browser=bug_browser,
                top_objection_key=top_obj[0],
                top_objection_label=top_obj[1],
            )
        if fast_scale:
            cfg.n_accounts = 10_000
            cfg.n_leads = 80_000
            cfg.n_subscriptions = 15_000
            cfg.events_per_month = 120_000
            cfg.raw_web_events = 400_000
        return cfg

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @property
    def metric_break_dt(self) -> dt.date:
        return dt.date.fromisoformat(self.metric_break_date)

    @property
    def bug_start_dt(self) -> dt.date:
        return dt.date.fromisoformat(self.bug_start_date)
