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
            "Buyer security team blocked procurement because granular SAML SSO and immutable audit logs are missing on the base tier.",
            "CISO review flagged missing SOC2 audit-log export and Okta SCIM provisioning as a hard blocker.",
            "Prospect loved the product demo but stalled in infosec due to lack of enterprise SSO role-mapping and audit trails.",
        ],
    ),
    (
        "pricing_predictability",
        "Pricing Predictability",
        [
            "Finance pushed back on usage-based overage pricing and asked for a fixed annual cap.",
            "CFO concerned that seat-plus-compute billing could spike unexpectedly during quarter-end.",
        ],
    ),
    (
        "warehouse_connector_gap",
        "Warehouse Connector Gap",
        [
            "Data team relies on legacy SAP BW and noted no native zero-copy connector exists yet.",
            "Engineering wanted bi-directional Iceberg write-back before committing to a full migration.",
        ],
    ),
    (
        "migration_bandwidth",
        "Migration Bandwidth",
        [
            "VP of Engineering said team has zero bandwidth to migrate existing pipelines before Q1.",
            "Champion wants to proceed but their two data engineers are tied up on a billing rewrite.",
        ],
    ),
    (
        "competitor_incumbent",
        "Competitor Incumbent Lock-in",
        [
            "Still locked into a multi-year renewal with incumbent vendor through next spring.",
            "Procurement declined to dual-run two analytics vendors while existing contract is active.",
        ],
    ),
]


@dataclass
class WorldConfig:
    """All parameters defining a deterministic synthetic enterprise warehouse."""

    seed: int = 42
    db_name: str = "asbench_saas"
    # Scale controls (default tuned for ~10-25ms indexed/rollup vs ~1.5-4s full scan on 4 vCPUs)
    n_accounts: int = 30_000
    n_leads: int = 240_000
    n_subscriptions: int = 45_000
    events_per_month: int = 450_000  # 12 months -> ~5.4M rows in prod.fct_product_events
    raw_web_events: int = 1_800_000  # noisy unindexed table in raw.web_events_v1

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
