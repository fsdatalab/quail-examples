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
            "Security review halted procurement: their InfoSec lead requires Okta SAML single sign-on and immutable audit log exports before approving any production deployment.",
            "CISO sign-off failed because SCIM provisioning, enterprise SAML role-mapping, and SOC2 audit trail retention are unavailable on the quoted tier.",
            "Technical champion wanted to move forward, but their compliance officer blocked the rollout due to missing SAML SSO enforcement and tamper-proof audit logs.",
            "Legal and InfoSec put the deal on hold — mandatory corporate policy requires Okta SSO integration and automated compliance audit logging for all SaaS vendors.",
            "Prospect confirmed strong analyst fit during the POC, yet security engineering rejected the contract over the lack of granular RBAC audit trails and SAML federation.",
            "Enterprise architecture team declined to proceed until SOC2 Type II audit log streaming and Okta SCIM directory sync are generally available.",
        ],
    ),
    (
        "pricing_predictability",
        "Pricing Predictability",
        [
            "Finance pushed back hard on variable consumption overages and requested a fixed annual ceiling we could not offer.",
            "CFO expressed concern that seat-plus-compute metering could trigger unexpected bill spikes at quarter-end close.",
            "Procurement rejected the commercial quote because metered overage fees make annual budget forecasting too unpredictable.",
            "VP of Finance asked for a flat-rate multi-year commit without elastic usage surcharges and walked away when overage tiers remained.",
            "Commercial review stalled over unpredictable quarterly spend; their FP&A team only approves fixed-fee contracts with zero variable surcharges.",
            "Controller flagged our consumption-based pricing schedule as a budget risk and chose a flat-fee alternative instead.",
        ],
    ),
    (
        "warehouse_connector_gap",
        "Warehouse Connector Gap",
        [
            "Data platform team runs core reporting on legacy SAP BW and noted no native zero-copy connector is supported today.",
            "Platform engineering required bi-directional Apache Iceberg write-back before committing to a production rollout.",
            "Principal data architect paused the evaluation because native Oracle Exadata CDC ingestion and Teradata federation are missing from our connector catalog.",
            "Analytics engineering needs direct ClickHouse pushdown and zero-copy Delta Lake sharing, which are not on our near-term connector roadmap.",
            "Technical evaluation ended after the team discovered we lack a native NetSuite-to-warehouse sync connector and direct Snowflake Iceberg catalog integration.",
            "Their infrastructure group disqualified us over missing native SAP HANA federation and lack of direct BigLake external table drivers.",
        ],
    ),
    (
        "migration_bandwidth",
        "Migration Bandwidth",
        [
            "VP of Engineering said the team has zero engineering bandwidth to re-platform existing pipelines before next fiscal year.",
            "Champion still likes the platform, but their two data engineers are fully booked on an ERP cutover and cannot staff a migration right now.",
            "Head of Data deferred the project indefinitely because a hiring freeze left no headcount to port hundreds of legacy DAGs.",
            "Director of Analytics postponed evaluation — the team is underwater with a cloud region move and has no spare cycles to migrate models.",
            "Engineering leadership cited severe staffing constraints: nobody on the data team can dedicate sprint capacity to re-implement existing workflows.",
            "Project sponsor paused the initiative until Q2 at earliest because all platform engineers were reassigned to a core product launch.",
        ],
    ),
    (
        "competitor_incumbent",
        "Competitor Incumbent Lock-in",
        [
            "Account is locked into a multi-year renewal with their incumbent vendor through next spring with steep early-termination penalties.",
            "Procurement declined to dual-run two analytics vendors while their existing three-year enterprise agreement remains active.",
            "Executive sponsor confirmed they auto-renewed with their current incumbent last quarter and cannot rip-and-replace until the contract expires.",
            "Strategic sourcing blocked switching because their incumbent bundled deep multi-product discounts tied to a two-year exclusivity clause.",
            "Buyer noted high switching costs under an active enterprise license agreement with their entrenched vendor and will revisit at renewal.",
            "Board-level directive froze new vendor onboarding until their legacy three-year incumbent contract reaches its opt-out window.",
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
