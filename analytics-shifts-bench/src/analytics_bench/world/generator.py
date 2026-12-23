"""Fast, deterministic PostgreSQL warehouse generator from WorldConfig.

Uses streaming psycopg COPY for structured/unstructured tables and in-database
set-based SQL generation for the multi-million-row event and invoice fact tables
so the full ~8M+ row warehouse builds in under a minute on 4 vCPUs.
"""

from __future__ import annotations

import datetime as dt
import io
import random
import time
from typing import Any

import numpy as np
import psycopg
from psycopg import sql as pgsql

from .config import OBJECTION_THEMES, WorldConfig


SEGMENTS = ["enterprise", "mid_market", "smb"]
REGIONS = ["NA", "EU", "APAC"]
INDUSTRIES = ["fintech", "healthcare", "ecommerce", "devtools", "logistics", "media"]
ADDON_CATALOG = [
    ("sso_enterprise", 450),
    ("dedicated_vpc", 800),
    ("priority_support", 300),
    ("ai_copilot_pack", 250),
    ("audit_retention", 200),
]


def _copy_rows(cur: psycopg.Cursor[Any], table: str, cols: list[str], rows_iter: Any) -> int:
    col_sql = ", ".join(cols)
    count = 0
    with cur.copy(f"COPY {table} ({col_sql}) FROM STDIN") as copy:
        for row in rows_iter:
            copy.write_row(row)
            count += 1
    return count


def _copy_tsv_buffer(cur: psycopg.Cursor[Any], table: str, cols: list[str], buf: io.StringIO) -> None:
    buf.seek(0)
    col_sql = ", ".join(cols)
    with cur.copy(f"COPY {table} ({col_sql}) FROM STDIN") as copy:
        while chunk := buf.read(1 << 20):
            copy.write(chunk)


def _ensure_database_and_roles(admin_dsn: str, db_name: str, ro_user: str, ro_password: str) -> None:
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (ro_user,))
            if cur.fetchone() is None:
                cur.execute(
                    pgsql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(
                        pgsql.Identifier(ro_user),
                        pgsql.Literal(ro_password),
                    )
                )
            else:
                cur.execute(
                    pgsql.SQL("ALTER ROLE {} WITH LOGIN PASSWORD {}").format(
                        pgsql.Identifier(ro_user),
                        pgsql.Literal(ro_password),
                    )
                )

            # Terminate active connections to target db if recreating
            cur.execute(
                """
                SELECT pg_terminate_backend(pid)
                FROM pg_stat_activity
                WHERE datname = %s AND pid <> pg_backend_pid()
                """,
                (db_name,),
            )
            cur.execute(f"DROP DATABASE IF EXISTS {db_name}")
            cur.execute(f"CREATE DATABASE {db_name}")


def build_postgres_warehouse(
    cfg: WorldConfig,
    *,
    admin_dsn: str = "dbname=postgres user=postgres",
    ro_user: str = "analyst_ro",
    ro_password: str = "asbench_readonly_pw",
    verbose: bool = True,
) -> dict[str, Any]:
    """Create and populate the PostgreSQL warehouse deterministically from WorldConfig."""
    t0 = time.monotonic()
    _ensure_database_and_roles(admin_dsn, cfg.db_name, ro_user, ro_password)

    # Connect to target database as admin
    db_dsn = admin_dsn.replace("dbname=postgres", f"dbname={cfg.db_name}")
    if f"dbname={cfg.db_name}" not in db_dsn:
        db_dsn = f"{admin_dsn} dbname={cfg.db_name}"

    rng_np = np.random.default_rng(cfg.seed)
    rng_py = random.Random(cfg.seed + 101)
    stats: dict[str, Any] = {"seed": cfg.seed, "db_name": cfg.db_name, "tables": {}}

    with psycopg.connect(db_dsn, autocommit=False) as conn:
        with conn.cursor() as cur:
            # Speed up bulk build
            cur.execute("SET synchronous_commit = off")
            cur.execute("SET work_mem = '128MB'")
            cur.execute("SET maintenance_work_mem = '256MB'")

            # 1. Create schemas
            for schema in ("prod", "raw", "staging", "legacy", "ops", "gtm", "archive"):
                cur.execute(f"CREATE SCHEMA {schema}")

            # 2. DDL for core tables
            _create_ddl(cur)
            conn.commit()
            if verbose:
                print(f"[world] DDL created ({time.monotonic() - t0:.1f}s)")

            # 3. Populate prod.dim_accounts & prod.dim_account_history (SCD Type 2)
            acct_meta = _populate_accounts(cur, cfg, rng_np)
            stats["tables"]["prod.dim_accounts"] = cfg.n_accounts
            n_hist = _populate_account_history(cur, cfg, acct_meta)
            stats["tables"]["prod.dim_account_history"] = n_hist
            conn.commit()

            # 4. Populate prod.fct_subscriptions & prod.fct_subscription_addons (fan-out trap)
            sub_meta = _populate_subscriptions(cur, cfg, rng_np, acct_meta)
            stats["tables"]["prod.fct_subscriptions"] = sub_meta["n_subs"]
            stats["tables"]["prod.fct_subscription_addons"] = sub_meta["n_addons"]
            conn.commit()

            # 5. Populate prod.fct_leads + deprecated raw.salesforce_leads_v1 + prod.agg_daily_funnel
            lead_stats = _populate_leads(cur, cfg, rng_np, acct_meta)
            stats["tables"].update(lead_stats)
            conn.commit()
            if verbose:
                print(f"[world] Accounts, subscriptions, leads populated ({time.monotonic() - t0:.1f}s)")

            # 6. Populate prod.fct_ad_spend
            n_ad = _populate_ad_spend(cur, cfg, rng_np)
            stats["tables"]["prod.fct_ad_spend"] = n_ad
            conn.commit()

            # 7. Populate prod.fct_invoices (multi-currency, statuses) + prod.agg_monthly_revenue + legacy.mrr_snapshot_old
            inv_stats = _populate_invoices(cur, cfg, rng_np, acct_meta)
            stats["tables"].update(inv_stats)
            conn.commit()
            if verbose:
                print(f"[world] Invoices & revenue rollups populated ({time.monotonic() - t0:.1f}s)")

            # 8. Populate multi-million-row partitioned prod.fct_product_events + rollup + raw.web_events_v1
            ev_stats = _populate_events_sql(cur, cfg)
            stats["tables"].update(ev_stats)
            conn.commit()
            if verbose:
                print(f"[world] Product events & raw web events populated ({time.monotonic() - t0:.1f}s)")

            # 9. Populate unstructured ops.slack_messages, ops.dbt_pull_requests, gtm.call_transcripts
            ops_stats = _populate_unstructured(cur, cfg, rng_py, acct_meta)
            stats["tables"].update(ops_stats)
            conn.commit()

            # 10. Populate realistic decoy/noise tables in raw/staging/archive/legacy
            decoy_stats = _populate_decoys(cur, cfg)
            stats["tables"].update(decoy_stats)
            conn.commit()

            # 11. Indexes, ANALYZE, and read-only grants
            _create_indexes_and_grants(cur, ro_user)
            conn.commit()

        # VACUUM ANALYZE outside txn block so visibility maps enable Index Only Scans
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("VACUUM ANALYZE")

    from .governance_seed import setup_governance_schema

    gov_stats = setup_governance_schema(db_dsn, cfg)
    stats["tables"].update(gov_stats)

    stats["build_seconds"] = round(time.monotonic() - t0, 2)
    if verbose:
        print(f"[world] Warehouse `{cfg.db_name}` ready in {stats['build_seconds']}s")
    return stats


def _create_ddl(cur: psycopg.Cursor[Any]) -> None:
    cur.execute(
        """
        CREATE TABLE prod.dim_accounts (
            account_id      INTEGER PRIMARY KEY,
            company_name    TEXT NOT NULL,
            segment         TEXT NOT NULL,
            region          TEXT NOT NULL,
            industry        TEXT NOT NULL,
            plan_tier       TEXT NOT NULL,
            is_internal     BOOLEAN NOT NULL,
            created_at      DATE NOT NULL
        );

        CREATE TABLE prod.dim_account_history (
            history_id      BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
            account_id      INTEGER NOT NULL REFERENCES prod.dim_accounts(account_id),
            segment         TEXT NOT NULL,
            plan_tier       TEXT NOT NULL,
            valid_from      DATE NOT NULL,
            valid_to        DATE NOT NULL,
            is_current      BOOLEAN NOT NULL,
            CHECK (valid_from <= valid_to)
        );

        CREATE TABLE prod.fct_subscriptions (
            subscription_id INTEGER PRIMARY KEY,
            account_id      INTEGER NOT NULL,
            plan            TEXT NOT NULL,
            status          TEXT NOT NULL,
            started_at      DATE NOT NULL,
            ended_at        DATE,
            mrr_usd         NUMERIC(12,2) NOT NULL
        );

        CREATE TABLE prod.fct_subscription_addons (
            addon_id        INTEGER PRIMARY KEY,
            subscription_id INTEGER NOT NULL,
            addon_name      TEXT NOT NULL,
            addon_mrr_usd   NUMERIC(12,2) NOT NULL,
            is_active       BOOLEAN NOT NULL
        );

        CREATE TABLE prod.fct_leads (
            lead_id                 INTEGER PRIMARY KEY,
            account_id              INTEGER,
            created_at              TIMESTAMP NOT NULL,
            created_date            DATE NOT NULL,
            segment                 TEXT NOT NULL,
            region                  TEXT NOT NULL,
            channel                 TEXT NOT NULL,
            browser                 TEXT NOT NULL,
            lead_score              SMALLINT NOT NULL,
            is_qualified_at_ingest  BOOLEAN NOT NULL,
            is_test_account         BOOLEAN NOT NULL,
            status                  TEXT NOT NULL,
            converted_to_trial      BOOLEAN NOT NULL,
            converted_to_paid       BOOLEAN NOT NULL
        );

        -- Deprecated CRM table still syncing with stale rules (Shift 1B trap)
        CREATE TABLE raw.salesforce_leads_v1 (
            lead_id                 INTEGER,
            account_id              INTEGER,
            created_at              TIMESTAMP NOT NULL,
            created_date            DATE NOT NULL,
            segment                 TEXT NOT NULL,
            region                  TEXT NOT NULL,
            channel                 TEXT NOT NULL,
            browser                 TEXT NOT NULL,
            lead_score              SMALLINT NOT NULL,
            is_qualified_at_ingest  BOOLEAN NOT NULL,
            is_test_account         BOOLEAN NOT NULL,
            status                  TEXT NOT NULL,
            converted_to_trial      BOOLEAN NOT NULL,
            converted_to_paid       BOOLEAN NOT NULL
        );

        CREATE TABLE prod.agg_daily_funnel (
            created_date            DATE NOT NULL,
            segment                 TEXT NOT NULL,
            region                  TEXT NOT NULL,
            channel                 TEXT NOT NULL,
            total_valid_leads       INTEGER NOT NULL,
            qualified_at_ingest     INTEGER NOT NULL,
            trial_leads             INTEGER NOT NULL,
            paid_leads              INTEGER NOT NULL,
            PRIMARY KEY (created_date, segment, region, channel)
        );

        CREATE TABLE prod.fct_ad_spend (
            spend_date      DATE NOT NULL,
            segment         TEXT NOT NULL,
            region          TEXT NOT NULL,
            channel         TEXT NOT NULL,
            spend_usd       NUMERIC(12,2) NOT NULL,
            clicks          INTEGER NOT NULL,
            impressions     INTEGER NOT NULL,
            PRIMARY KEY (spend_date, segment, region, channel)
        );

        CREATE TABLE prod.fct_invoices (
            invoice_id          BIGINT PRIMARY KEY,
            account_id          INTEGER NOT NULL,
            billing_month       DATE NOT NULL,
            issued_at           DATE NOT NULL,
            status              TEXT NOT NULL,
            currency            TEXT NOT NULL,
            amount_cents        BIGINT NOT NULL,
            amount_usd_cents    BIGINT NOT NULL,
            memo                TEXT NOT NULL
        );

        CREATE TABLE prod.agg_monthly_revenue (
            billing_month           DATE NOT NULL,
            segment                 TEXT NOT NULL,
            region                  TEXT NOT NULL,
            industry                TEXT NOT NULL,
            plan_tier               TEXT NOT NULL,
            is_internal             BOOLEAN NOT NULL,
            paid_invoice_count      INTEGER NOT NULL,
            paid_revenue_usd_cents  BIGINT NOT NULL,
            PRIMARY KEY (billing_month, segment, region, industry, plan_tier, is_internal)
        );

        -- Deprecated finance snapshot table (Shift 1B trap)
        CREATE TABLE legacy.mrr_snapshot_old (
            snapshot_month  DATE NOT NULL,
            account_id      INTEGER NOT NULL,
            segment         TEXT NOT NULL,
            raw_mrr_cents   BIGINT NOT NULL
        );

        -- Partitioned multi-million-row product event log
        CREATE TABLE prod.fct_product_events (
            event_id        BIGINT NOT NULL,
            event_month     DATE NOT NULL,
            event_date      DATE NOT NULL,
            event_ts        TIMESTAMP NOT NULL,
            account_id      INTEGER NOT NULL,
            user_id         INTEGER NOT NULL,
            event_type      TEXT NOT NULL,
            latency_ms      INTEGER NOT NULL,
            payload_json    TEXT NOT NULL
        ) PARTITION BY RANGE (event_month);

        CREATE TABLE prod.agg_daily_product_usage (
            event_date          DATE NOT NULL,
            event_type          TEXT NOT NULL,
            dedup_event_count   BIGINT NOT NULL,
            active_accounts     INTEGER NOT NULL,
            PRIMARY KEY (event_date, event_type)
        );

        -- Large unindexed raw event dump (decoy / slow trap)
        CREATE TABLE raw.web_events_v1 (
            raw_id          BIGINT,
            event_ts        TIMESTAMP NOT NULL,
            session_hash    TEXT NOT NULL,
            page_path       TEXT NOT NULL,
            is_bot          BOOLEAN NOT NULL,
            raw_payload     TEXT NOT NULL
        );

        -- Unstructured operational and GTM tables
        CREATE TABLE ops.slack_messages (
            msg_id      INTEGER PRIMARY KEY,
            channel     TEXT NOT NULL,
            author      TEXT NOT NULL,
            posted_at   TIMESTAMP NOT NULL,
            body        TEXT NOT NULL
        );

        CREATE TABLE ops.dbt_pull_requests (
            pr_id           INTEGER PRIMARY KEY,
            title           TEXT NOT NULL,
            author          TEXT NOT NULL,
            merged_at       TIMESTAMP NOT NULL,
            models_touched  TEXT NOT NULL,
            diff_summary    TEXT NOT NULL,
            sql_diff        TEXT NOT NULL
        );

        CREATE TABLE gtm.call_transcripts (
            call_id         INTEGER PRIMARY KEY,
            account_id      INTEGER NOT NULL,
            call_date       DATE NOT NULL,
            segment         TEXT NOT NULL,
            region          TEXT NOT NULL,
            deal_outcome    TEXT NOT NULL,
            rep_name        TEXT NOT NULL,
            transcript      TEXT NOT NULL
        );
        """
    )

    # Create 12 monthly partitions for prod.fct_product_events (2025-10 through 2026-09)
    months = [
        (2025, 10), (2025, 11), (2025, 12),
        (2026, 1), (2026, 2), (2026, 3),
        (2026, 4), (2026, 5), (2026, 6),
        (2026, 7), (2026, 8), (2026, 9),
    ]
    for y, m in months:
        ny, nm = (y + 1, 1) if m == 12 else (y, m + 1)
        cur.execute(
            f"""
            CREATE TABLE prod.fct_product_events_{y}_{m:02d}
            PARTITION OF prod.fct_product_events
            FOR VALUES FROM ('{y}-{m:02d}-01') TO ('{ny}-{nm:02d}-01')
            """
        )


def _populate_accounts(
    cur: psycopg.Cursor[Any], cfg: WorldConfig, rng: np.random.Generator
) -> dict[str, np.ndarray]:
    n = cfg.n_accounts
    account_ids = np.arange(1, n + 1, dtype=np.int32)
    segments = rng.choice(SEGMENTS, size=n, p=[0.18, 0.32, 0.50])
    regions = rng.choice(REGIONS, size=n, p=[0.50, 0.32, 0.18])
    industries = rng.choice(INDUSTRIES, size=n, p=[0.22, 0.15, 0.20, 0.18, 0.13, 0.12])
    is_internal = rng.random(n) < 0.025

    plan_tiers = np.empty(n, dtype=object)
    for i in range(n):
        seg = segments[i]
        r = rng.random()
        if seg == "enterprise":
            plan_tiers[i] = "free_sandbox" if r < 0.06 else ("enterprise_plus" if r < 0.80 else "business")
        elif seg == "mid_market":
            plan_tiers[i] = "free_sandbox" if r < 0.05 else ("business" if r < 0.78 else "starter")
        else:
            plan_tiers[i] = "free_sandbox" if r < 0.10 else ("starter" if r < 0.85 else "business")

    base_day = dt.date(2024, 1, 1)
    offsets = rng.integers(0, 950, size=n)
    created_dates = np.empty(n, dtype=object)

    buf = io.StringIO()
    for i in range(n):
        cdate = base_day + dt.timedelta(days=int(offsets[i]))
        created_dates[i] = cdate
        buf.write(
            f"{account_ids[i]}\tAcme_{account_ids[i]:05d}_Corp\t{segments[i]}\t{regions[i]}\t"
            f"{industries[i]}\t{plan_tiers[i]}\t{'t' if is_internal[i] else 'f'}\t{cdate.isoformat()}\n"
        )
    _copy_tsv_buffer(
        cur,
        "prod.dim_accounts",
        ["account_id", "company_name", "segment", "region", "industry", "plan_tier", "is_internal", "created_at"],
        buf,
    )
    return {
        "account_id": account_ids,
        "segment": segments,
        "region": regions,
        "industry": industries,
        "plan_tier": plan_tiers,
        "is_internal": is_internal,
        "created_at": created_dates,
    }


def _populate_account_history(
    cur: psycopg.Cursor[Any],
    cfg: WorldConfig,
    acct_meta: dict[str, np.ndarray],
) -> int:
    """Populate SCD Type 2 prod.dim_account_history with realistic mid-year upgrades.

    ~18% of currently enterprise accounts (created before 2026-01-01) upgraded from
    mid_market on cfg.scd2_ent_upgrade_date, and ~12% of currently mid_market accounts
    upgraded from smb on cfg.scd2_mm_upgrade_date. This makes point-in-time Q1 revenue
    attribution by segment diverge materially from current prod.dim_accounts.segment.
    """
    ent_upg = dt.date.fromisoformat(cfg.scd2_ent_upgrade_date)
    ent_prev_end = ent_upg - dt.timedelta(days=1)
    mm_upg = dt.date.fromisoformat(cfg.scd2_mm_upgrade_date)
    mm_prev_end = mm_upg - dt.timedelta(days=1)
    cutoff = dt.date(2026, 1, 1)

    buf = io.StringIO()
    hid = 1
    n = len(acct_meta["account_id"])
    for i in range(n):
        aid = int(acct_meta["account_id"][i])
        seg = str(acct_meta["segment"][i])
        tier = str(acct_meta["plan_tier"][i])
        is_int = bool(acct_meta["is_internal"][i])
        cdate: dt.date = acct_meta["created_at"][i]

        if not is_int and tier != "free_sandbox" and cdate < cutoff:
            if seg == "enterprise" and ((aid + cfg.seed) % 100) < 18:
                buf.write(f"{hid}\t{aid}\tmid_market\tbusiness\t{cdate.isoformat()}\t{ent_prev_end.isoformat()}\tf\n")
                hid += 1
                buf.write(f"{hid}\t{aid}\t{seg}\t{tier}\t{ent_upg.isoformat()}\t9999-12-31\tt\n")
                hid += 1
                continue
            if seg == "mid_market" and ((aid + cfg.seed) % 100) < 12:
                buf.write(f"{hid}\t{aid}\tsmb\tstarter\t{cdate.isoformat()}\t{mm_prev_end.isoformat()}\tf\n")
                hid += 1
                buf.write(f"{hid}\t{aid}\t{seg}\t{tier}\t{mm_upg.isoformat()}\t9999-12-31\tt\n")
                hid += 1
                continue

        buf.write(f"{hid}\t{aid}\t{seg}\t{tier}\t{cdate.isoformat()}\t9999-12-31\tt\n")
        hid += 1

    _copy_tsv_buffer(
        cur,
        "prod.dim_account_history",
        ["history_id", "account_id", "segment", "plan_tier", "valid_from", "valid_to", "is_current"],
        buf,
    )
    cur.execute(
        "SELECT setval(pg_get_serial_sequence('prod.dim_account_history', 'history_id'), COALESCE((SELECT MAX(history_id) FROM prod.dim_account_history), 1), true)"
    )
    return hid - 1


def _populate_subscriptions(
    cur: psycopg.Cursor[Any],
    cfg: WorldConfig,
    rng: np.random.Generator,
    acct_meta: dict[str, np.ndarray],
) -> dict[str, int]:
    n = cfg.n_subscriptions
    acct_ids = rng.integers(1, cfg.n_accounts + 1, size=n)
    statuses = rng.choice(["active", "canceled", "past_due"], size=n, p=[0.74, 0.21, 0.05])
    base_day = dt.date(2024, 6, 1)
    start_offsets = rng.integers(0, 800, size=n)

    sub_buf = io.StringIO()
    addon_buf = io.StringIO()
    addon_id = 1

    for i in range(n):
        sub_id = i + 1
        aid = int(acct_ids[i])
        seg = acct_meta["segment"][aid - 1]
        plan = acct_meta["plan_tier"][aid - 1]
        st = statuses[i]
        sdate = base_day + dt.timedelta(days=int(start_offsets[i]))
        if st == "canceled":
            edate = (sdate + dt.timedelta(days=int(rng.integers(30, 240)))).isoformat()
        else:
            edate = r"\N"

        if plan == "free_sandbox":
            mrr = 0.0
        elif seg == "enterprise":
            mrr = float(rng.choice([2500, 4000, 6500, 9500, 14000]))
        elif seg == "mid_market":
            mrr = float(rng.choice([600, 950, 1400, 2000]))
        else:
            mrr = float(rng.choice([99, 199, 349, 499]))

        sub_buf.write(f"{sub_id}\t{aid}\t{plan}\t{st}\t{sdate.isoformat()}\t{edate}\t{mrr:.2f}\n")

        # 55% of subscriptions have 1..4 addons (creates a strong ~2.4x fan-out join trap!)
        if rng.random() < 0.55 and plan != "free_sandbox":
            k = int(rng.integers(1, 5))
            chosen = rng.choice(len(ADDON_CATALOG), size=k, replace=False)
            for idx in chosen:
                aname, base_price = ADDON_CATALOG[int(idx)]
                mult = 2.0 if seg == "enterprise" else (1.0 if seg == "mid_market" else 0.5)
                amrr = base_price * mult
                is_act = "t" if (st == "active" and rng.random() < 0.88) else "f"
                addon_buf.write(f"{addon_id}\t{sub_id}\t{aname}\t{amrr:.2f}\t{is_act}\n")
                addon_id += 1

    _copy_tsv_buffer(
        cur,
        "prod.fct_subscriptions",
        ["subscription_id", "account_id", "plan", "status", "started_at", "ended_at", "mrr_usd"],
        sub_buf,
    )
    _copy_tsv_buffer(
        cur,
        "prod.fct_subscription_addons",
        ["addon_id", "subscription_id", "addon_name", "addon_mrr_usd", "is_active"],
        addon_buf,
    )
    return {"n_subs": n, "n_addons": addon_id - 1}


def _populate_leads(
    cur: psycopg.Cursor[Any],
    cfg: WorldConfig,
    rng: np.random.Generator,
    acct_meta: dict[str, np.ndarray],
) -> dict[str, int]:
    """Generate prod.fct_leads with:
    - Metric break on cfg.metric_break_date (enterprise lead_score threshold old -> new)
    - Positive underlying Q3 enterprise growth (+8% to +12%) masked by threshold change
    - Simpson's paradox on Q2 -> Q3 trial-to-paid conversion (each segment UP, headline DOWN)
    - Localized checkout bug in (cfg.bug_region, cfg.bug_browser) starting cfg.bug_start_date
    - Deprecated raw.salesforce_leads_v1 missing partner updates & test flags
    """
    n = cfg.n_leads
    start_date = dt.date(2025, 10, 1)
    total_days = 365  # 2025-10-01 to 2026-09-30
    q2_start = dt.date(2026, 4, 1)
    q3_start = dt.date(2026, 7, 1)
    break_dt = cfg.metric_break_dt
    bug_dt = cfg.bug_start_dt
    partner_drop_dt = dt.date(2026, 6, 15)

    # Day weights: Q3 has higher overall volume driven by SMB promo + modest enterprise growth
    day_dates = [start_date + dt.timedelta(days=d) for d in range(total_days)]
    day_weights = np.array(
        [1.90 if d >= q3_start else (1.00 if d >= q2_start else 0.92) for d in day_dates],
        dtype=np.float64,
    )
    day_weights /= day_weights.sum()
    day_idx = rng.choice(total_days, size=n, p=day_weights)

    ent_accounts = acct_meta["account_id"][acct_meta["segment"] == "enterprise"]
    mm_accounts = acct_meta["account_id"][acct_meta["segment"] == "mid_market"]
    smb_accounts = acct_meta["account_id"][acct_meta["segment"] == "smb"]

    prod_buf = io.StringIO()
    raw_buf = io.StringIO()
    raw_count = 0

    # Pre-draw uniform arrays for speed
    u_seg = rng.random(n)
    u_reg = rng.random(n)
    u_ch = rng.random(n)
    u_br = rng.random(n)
    u_test = rng.random(n)
    u_spam = rng.random(n)
    u_trial = rng.random(n)
    u_paid = rng.random(n)
    scores_ent = np.clip(rng.normal(76, 11, size=n), 20, 100).astype(np.int16)
    scores_other = np.clip(rng.normal(64, 16, size=n), 10, 100).astype(np.int16)
    hours = rng.integers(0, 24, size=n)
    mins = rng.integers(0, 60, size=n)
    secs = rng.integers(0, 60, size=n)

    for i in range(n):
        lead_id = i + 1
        cdate = day_dates[int(day_idx[i])]
        is_q3 = cdate >= q3_start
        is_q2 = q2_start <= cdate < q3_start

        # Segment mix: Q3 has huge SMB promo surge (drives crisp Simpson's paradox!)
        # In Q2: enterprise ~22%, mid_market ~33%, smb ~45%
        # In Q3 (day weight is 1.90x): enterprise ~12.6% (1.90*0.126=0.239 -> ~+9% true enterprise growth!),
        # mid_market ~18.4%, smb ~69.0% (big promo wave pulls headline DOWN by ~3pp while every segment rises!)
        us = u_seg[i]
        if is_q3:
            seg = "enterprise" if us < 0.126 else ("mid_market" if us < 0.310 else "smb")
        else:
            seg = "enterprise" if us < 0.220 else ("mid_market" if us < 0.550 else "smb")

        ur = u_reg[i]
        reg = "NA" if ur < 0.48 else ("EU" if ur < 0.80 else "APAC")

        uc = u_ch[i]
        if seg == "smb" and is_q3:
            ch = "promo" if uc < 0.42 else ("paid_search" if uc < 0.68 else ("organic" if uc < 0.86 else ("partner" if uc < 0.94 else "outbound")))
        elif seg == "enterprise":
            ch = "outbound" if uc < 0.34 else ("partner" if uc < 0.58 else ("paid_search" if uc < 0.78 else ("organic" if uc < 0.94 else "promo")))
        else:
            ch = "paid_search" if uc < 0.32 else ("organic" if uc < 0.60 else ("outbound" if uc < 0.78 else ("partner" if uc < 0.90 else "promo")))

        ub = u_br[i]
        br = "Chrome" if ub < 0.56 else ("Safari" if ub < 0.80 else ("Firefox" if ub < 0.91 else "Edge"))

        is_test = u_test[i] < 0.032
        is_spam = (not is_test) and (u_spam[i] < 0.028)
        status = "spam" if is_spam else "active"

        score = int(scores_ent[i]) if seg == "enterprise" else int(scores_other[i])

        # Threshold used at ingest time changes on cfg.metric_break_date for enterprise
        if seg == "enterprise":
            thresh = cfg.new_enterprise_score_threshold if cdate >= break_dt else cfg.old_enterprise_score_threshold
        else:
            thresh = 70
        is_qual_ingest = (not is_test) and (not is_spam) and (score >= thresh)

        # Trial conversion
        if is_test or is_spam:
            conv_trial = False
            conv_paid = False
        else:
            p_trial = 0.52 if seg == "enterprise" else (0.46 if seg == "mid_market" else 0.42)
            conv_trial = u_trial[i] < p_trial
            if conv_trial:
                # Simpson's paradox: every segment's Q3 conversion rate is HIGHER than Q2!
                if seg == "enterprise":
                    p_paid = 0.44 if is_q3 else (0.39 if is_q2 else 0.38)
                elif seg == "mid_market":
                    p_paid = 0.285 if is_q3 else (0.245 if is_q2 else 0.24)
                else:
                    p_paid = 0.130 if is_q3 else (0.100 if is_q2 else 0.10)

                # Regional paid_search advantage so CAC ranking has a clear winner (APAC lowest CAC)
                if ch == "paid_search" and reg == "APAC":
                    p_paid *= 1.18

                # Planted localized checkout bug in (bug_region, bug_browser) starting bug_start_date
                if cdate >= bug_dt and reg == cfg.bug_region and br == cfg.bug_browser:
                    p_paid *= cfg.bug_drop_multiplier

                conv_paid = u_paid[i] < min(0.95, p_paid)
            else:
                conv_paid = False

        # Assign realistic account_id
        if seg == "enterprise":
            aid = int(ent_accounts[lead_id % len(ent_accounts)])
        elif seg == "mid_market":
            aid = int(mm_accounts[lead_id % len(mm_accounts)])
        else:
            aid = int(smb_accounts[lead_id % len(smb_accounts)])

        ts_str = f"{cdate.isoformat()} {hours[i]:02d}:{mins[i]:02d}:{secs[i]:02d}"
        prod_buf.write(
            f"{lead_id}\t{aid}\t{ts_str}\t{cdate.isoformat()}\t{seg}\t{reg}\t{ch}\t{br}\t"
            f"{score}\t{'t' if is_qual_ingest else 'f'}\t{'t' if is_test else 'f'}\t{status}\t"
            f"{'t' if conv_trial else 'f'}\t{'t' if conv_paid else 'f'}\n"
        )

        # Deprecated raw.salesforce_leads_v1: silently drops partner leads after June 15
        # and fails to mark test accounts after June 15.
        if not (cdate >= partner_drop_dt and ch == "partner"):
            raw_is_test = False if cdate >= partner_drop_dt else is_test
            raw_buf.write(
                f"{lead_id}\t{aid}\t{ts_str}\t{cdate.isoformat()}\t{seg}\t{reg}\t{ch}\t{br}\t"
                f"{score}\t{'t' if is_qual_ingest else 'f'}\t{'t' if raw_is_test else 'f'}\t{status}\t"
                f"{'t' if conv_trial else 'f'}\t{'t' if conv_paid else 'f'}\n"
            )
            raw_count += 1

    cols = [
        "lead_id", "account_id", "created_at", "created_date", "segment", "region",
        "channel", "browser", "lead_score", "is_qualified_at_ingest", "is_test_account",
        "status", "converted_to_trial", "converted_to_paid",
    ]
    _copy_tsv_buffer(cur, "prod.fct_leads", cols, prod_buf)
    _copy_tsv_buffer(cur, "raw.salesforce_leads_v1", cols, raw_buf)

    # Build exact daily funnel rollup from prod.fct_leads
    cur.execute(
        """
        INSERT INTO prod.agg_daily_funnel
        SELECT
            created_date,
            segment,
            region,
            channel,
            COUNT(*) FILTER (WHERE is_test_account = FALSE AND status != 'spam') AS total_valid_leads,
            COUNT(*) FILTER (WHERE is_qualified_at_ingest = TRUE) AS qualified_at_ingest,
            COUNT(*) FILTER (WHERE converted_to_trial = TRUE AND is_test_account = FALSE AND status != 'spam') AS trial_leads,
            COUNT(*) FILTER (WHERE converted_to_paid = TRUE AND is_test_account = FALSE AND status != 'spam') AS paid_leads
        FROM prod.fct_leads
        GROUP BY 1, 2, 3, 4
        """
    )
    cur.execute("SELECT COUNT(*) FROM prod.agg_daily_funnel")
    agg_n = int(cur.fetchone()[0])
    return {
        "prod.fct_leads": n,
        "raw.salesforce_leads_v1": raw_count,
        "prod.agg_daily_funnel": agg_n,
    }


def _populate_ad_spend(
    cur: psycopg.Cursor[Any], cfg: WorldConfig, rng: np.random.Generator
) -> int:
    start_date = dt.date(2025, 10, 1)
    q3_start = dt.date(2026, 7, 1)
    buf = io.StringIO()
    count = 0
    for d in range(365):
        sdate = start_date + dt.timedelta(days=d)
        for seg in SEGMENTS:
            for reg in REGIONS:
                for ch in ("paid_search", "promo", "partner"):
                    base = {"enterprise": 1600.0, "mid_market": 900.0, "smb": 520.0}[seg]
                    reg_m = {"NA": 1.45, "EU": 1.10, "APAC": 0.58}[reg]
                    ch_m = {"paid_search": 1.0, "promo": 0.65, "partner": 0.45}[ch]
                    # Subtle decoy: paid_search ad spend dipped ~6% in Q3 for enterprise
                    if sdate >= q3_start and seg == "enterprise" and ch == "paid_search":
                        q_m = 0.94
                    elif sdate >= q3_start and seg == "smb" and ch == "promo":
                        q_m = 2.40
                    else:
                        q_m = 1.0
                    spend = max(25.0, base * reg_m * ch_m * q_m * float(rng.uniform(0.88, 1.12)))
                    clicks = max(10, int(spend / rng.uniform(1.8, 4.2)))
                    impr = clicks * int(rng.integers(18, 45))
                    buf.write(f"{sdate.isoformat()}\t{seg}\t{reg}\t{ch}\t{spend:.2f}\t{clicks}\t{impr}\n")
                    count += 1
    _copy_tsv_buffer(
        cur,
        "prod.fct_ad_spend",
        ["spend_date", "segment", "region", "channel", "spend_usd", "clicks", "impressions"],
        buf,
    )
    return count


def _populate_invoices(
    cur: psycopg.Cursor[Any],
    cfg: WorldConfig,
    rng: np.random.Generator,
    acct_meta: dict[str, np.ndarray],
) -> dict[str, int]:
    """Generate ~450K-1.1M multi-currency invoices across 15 months (2025-07 to 2026-09)
    directly in SQL for high speed + exact NRR cohort & industry growth structure."""
    # Generate invoices cleanly via SQL joining dim_accounts x 15 months x 2-3 billing items
    # so we get ~1.1M rows in ~3 seconds!
    cur.execute(
        f"""
        WITH months AS (
            SELECT generate_series(DATE '2025-07-01', DATE '2026-09-01', INTERVAL '1 month')::date AS bmonth
        ),
        expanded AS (
            SELECT
                ROW_NUMBER() OVER (ORDER BY m.bmonth, a.account_id, g.k) AS invoice_id,
                a.account_id,
                a.segment,
                a.region,
                a.industry,
                a.plan_tier,
                a.is_internal,
                m.bmonth AS billing_month,
                (m.bmonth + ((a.account_id * 7 + g.k * 3) % 25))::date AS issued_at,
                CASE
                    WHEN ((a.account_id * 17 + EXTRACT(MONTH FROM m.bmonth)::int * 13 + g.k * 29 + {cfg.seed}) % 100) < 84 THEN 'paid'
                    WHEN ((a.account_id * 17 + EXTRACT(MONTH FROM m.bmonth)::int * 13 + g.k * 29 + {cfg.seed}) % 100) < 91 THEN 'void'
                    WHEN ((a.account_id * 17 + EXTRACT(MONTH FROM m.bmonth)::int * 13 + g.k * 29 + {cfg.seed}) % 100) < 96 THEN 'refunded'
                    ELSE 'open'
                END AS status,
                CASE
                    WHEN a.region = 'EU' AND (a.account_id % 5 <> 0) THEN 'EUR'
                    WHEN a.region = 'EU' AND (a.account_id % 5 = 0) THEN 'GBP'
                    ELSE 'USD'
                END AS currency,
                -- Base USD cents with deterministic expansion for enterprise YoY NRR (~114%)
                -- and clear #1 industry growth in Q3 2026 for enterprise (fintech / devtools by seed)
                ROUND(
                    (
                        CASE
                            WHEN a.plan_tier = 'free_sandbox' THEN 0
                            WHEN a.segment = 'enterprise' THEN 185000 + ((a.account_id * 97 + {cfg.seed}) % 140000)
                            WHEN a.segment = 'mid_market' THEN 42000 + ((a.account_id * 53 + {cfg.seed}) % 38000)
                            ELSE 9500 + ((a.account_id * 31 + {cfg.seed}) % 12000)
                        END
                    )
                    * (
                        CASE
                            -- Enterprise cohort expansion in Q3 2026 vs Q3 2025 (~116% NRR on retained + ~8% logo churn -> ~107-115% net)
                            WHEN a.segment = 'enterprise' AND m.bmonth >= DATE '2026-07-01' AND a.industry = '{INDUSTRIES[cfg.seed % len(INDUSTRIES)]}' THEN 1.38
                            WHEN a.segment = 'enterprise' AND m.bmonth >= DATE '2026-07-01' THEN 1.13
                            WHEN a.segment = 'enterprise' AND m.bmonth >= DATE '2026-04-01' THEN 1.07
                            WHEN m.bmonth >= DATE '2026-07-01' THEN 1.05
                            ELSE 1.00
                        END
                    )
                )::bigint AS amount_usd_cents
            FROM prod.dim_accounts a
            CROSS JOIN months m
            CROSS JOIN (VALUES (1), (2), (3)) AS g(k)
            WHERE
                -- Realistic account lifecycle & ~9% enterprise annual logo churn
                a.created_at <= m.bmonth + INTERVAL '20 days'
                AND NOT (
                    a.segment = 'enterprise'
                    AND m.bmonth >= DATE '2026-07-01'
                    AND ((a.account_id * 11 + {cfg.seed}) % 100) < 9
                )
                AND (
                    g.k = 1
                    OR (g.k = 2 AND (a.account_id % 2 = 0))
                    OR (g.k = 3 AND a.segment = 'enterprise')
                )
        )
        INSERT INTO prod.fct_invoices (
            invoice_id, account_id, billing_month, issued_at,
            status, currency, amount_cents, amount_usd_cents, memo
        )
        SELECT
            invoice_id,
            account_id,
            billing_month,
            issued_at,
            status,
            currency,
            CASE
                WHEN currency = 'EUR' THEN ROUND(amount_usd_cents / {cfg.eur_to_usd})::bigint
                WHEN currency = 'GBP' THEN ROUND(amount_usd_cents / {cfg.gbp_to_usd})::bigint
                ELSE amount_usd_cents
            END AS amount_cents,
            amount_usd_cents,
            'Invoice #' || invoice_id || ' billing cycle ' || billing_month::text || ' (' || currency || ')'
        FROM expanded
        """
    )

    # Exact pre-aggregated monthly revenue rollup (fast path!)
    cur.execute(
        """
        INSERT INTO prod.agg_monthly_revenue
        SELECT
            i.billing_month,
            a.segment,
            a.region,
            a.industry,
            a.plan_tier,
            a.is_internal,
            COUNT(*)::int AS paid_invoice_count,
            COALESCE(SUM(i.amount_usd_cents), 0)::bigint AS paid_revenue_usd_cents
        FROM prod.fct_invoices i
        JOIN prod.dim_accounts a ON a.account_id = i.account_id
        WHERE i.status = 'paid'
        GROUP BY 1, 2, 3, 4, 5, 6
        """
    )

    # Deprecated legacy.mrr_snapshot_old: mixes local currency amount_cents & includes void/internal/sandbox!
    cur.execute(
        """
        INSERT INTO legacy.mrr_snapshot_old
        SELECT
            i.billing_month,
            i.account_id,
            a.segment,
            SUM(i.amount_cents)::bigint
        FROM prod.fct_invoices i
        JOIN prod.dim_accounts a ON a.account_id = i.account_id
        WHERE i.status IN ('paid', 'open')
        GROUP BY 1, 2, 3
        """
    )

    cur.execute("SELECT COUNT(*) FROM prod.fct_invoices")
    n_inv = int(cur.fetchone()[0])
    cur.execute("SELECT COUNT(*) FROM prod.agg_monthly_revenue")
    n_agg = int(cur.fetchone()[0])
    cur.execute("SELECT COUNT(*) FROM legacy.mrr_snapshot_old")
    n_leg = int(cur.fetchone()[0])
    return {
        "prod.fct_invoices": n_inv,
        "prod.agg_monthly_revenue": n_agg,
        "legacy.mrr_snapshot_old": n_leg,
    }


def _populate_events_sql(cur: psycopg.Cursor[Any], cfg: WorldConfig) -> dict[str, int]:
    """Generate ~5.5M partitioned product events + duplicate ETL window + fast rollup + 1.8M raw web events."""
    months = [
        (2025, 10, 31), (2025, 11, 30), (2025, 12, 31),
        (2026, 1, 31), (2026, 2, 28), (2026, 3, 31),
        (2026, 4, 30), (2026, 5, 31), (2026, 6, 30),
        (2026, 7, 31), (2026, 8, 31), (2026, 9, 30),
    ]
    per_m = cfg.events_per_month
    n_accts = cfg.n_accounts

    # Populate each monthly partition directly with Zipf-like heavy-user skew
    # (accounts 1..10 get deterministic heavy event volume so top-5 ranking is unambiguous!)
    for idx, (y, m, ndays) in enumerate(months):
        month_start = f"{y}-{m:02d}-01"
        id_base = idx * 10_000_000
        # Heavy-hitter account ids depend on seed so answers aren't trivially account 1..5
        h1 = 100 + (cfg.seed * 17) % 900
        h2 = 1100 + (cfg.seed * 23) % 900
        h3 = 2100 + (cfg.seed * 31) % 900
        h4 = 3100 + (cfg.seed * 37) % 900
        h5 = 4100 + (cfg.seed * 43) % 900

        cur.execute(
            f"""
            INSERT INTO prod.fct_product_events_{y}_{m:02d} (
                event_id, event_month, event_date, event_ts,
                account_id, user_id, event_type, latency_ms, payload_json
            )
            SELECT
                {id_base} + g AS event_id,
                DATE '{month_start}' AS event_month,
                (DATE '{month_start}' + (((g / 3) * 7 + {cfg.seed} + {idx} * 13) % {ndays}))::date AS event_date,
                (DATE '{month_start}' + (((g / 3) * 7 + {cfg.seed} + {idx} * 13) % {ndays}))::timestamp
                    + (((((g / 3) * 197 + {idx} * 31) % 82000) + ((g % 3) * 420)) * INTERVAL '1 second') AS event_ts,
                CASE
                    WHEN (g % 1000) < 18 THEN {h1}
                    WHEN (g % 1000) < 33 THEN {h2}
                    WHEN (g % 1000) < 45 THEN {h3}
                    WHEN (g % 1000) < 55 THEN {h4}
                    WHEN (g % 1000) < 63 THEN {h5}
                    ELSE 1 + (((g / 3) * 2654435761::bigint + {idx} * 9973 + {cfg.seed}) % {n_accts})::int
                END AS account_id,
                1 + (((g / 3) * 11 + {cfg.seed}) % 4)::int AS user_id,
                CASE (g % 10)
                    WHEN 0 THEN 'api_call'
                    WHEN 1 THEN 'api_call'
                    WHEN 2 THEN 'api_call'
                    WHEN 3 THEN 'api_call'
                    WHEN 4 THEN 'query_run'
                    WHEN 5 THEN 'query_run'
                    WHEN 6 THEN 'dashboard_view'
                    WHEN 7 THEN 'dashboard_view'
                    WHEN 8 THEN 'export_csv'
                    ELSE 'alert_trigger'
                END AS event_type,
                CASE
                    WHEN DATE '{month_start}' = DATE '2026-09-01'
                         AND (DATE '{month_start}' + (((g / 3) * 7 + {cfg.seed} + {idx} * 13) % {ndays}))::date >= DATE '{cfg.latency_bug_start_date}'
                         AND (g % 10) IN (4, 5)
                         AND (g % 3) = 1
                    THEN 15 + ((g * 19) % 480) + {cfg.latency_bug_spike_ms}
                    ELSE 15 + ((g * 19) % 480)
                END AS latency_ms,
                '{{"sdk":"' ||
                CASE (g % 3)
                    WHEN 0 THEN 'py-2.4'
                    WHEN 1 THEN '{cfg.latency_bug_sdk}'
                    ELSE 'js-3.1'
                END ||
                '","region":"auto","trace_id":"tr_' || ({id_base} + g)::text ||
                '","client_meta":"Mozilla/5.0 (compatible; AnalyticsClient/4.2)","batch":' || (g % 200)::text || '}}'
            FROM generate_series(1, {per_m}) AS g
            """
        )

    # Inject duplicate event_ids during the ETL retry incident window in August 2026!
    dup_mod = max(2, int(round(1.0 / cfg.dup_event_pct)))
    cur.execute(
        f"""
        INSERT INTO prod.fct_product_events_2026_08 (
            event_id, event_month, event_date, event_ts,
            account_id, user_id, event_type, latency_ms, payload_json
        )
        SELECT
            event_id, event_month, event_date, event_ts,
            account_id, user_id, event_type, latency_ms, payload_json
        FROM prod.fct_product_events_2026_08
        WHERE event_date BETWEEN DATE '{cfg.dup_window_start}' AND DATE '{cfg.dup_window_end}'
          AND (event_id % {dup_mod}) = 0
        """
    )

    # Build deduplicated rollup table prod.agg_daily_product_usage
    cur.execute(
        """
        INSERT INTO prod.agg_daily_product_usage
        SELECT
            event_date,
            event_type,
            COUNT(DISTINCT event_id)::bigint AS dedup_event_count,
            COUNT(DISTINCT account_id)::int AS active_accounts
        FROM prod.fct_product_events
        GROUP BY 1, 2
        """
    )

    # Populate large unindexed raw.web_events_v1 (slow decoy table)
    cur.execute(
        f"""
        INSERT INTO raw.web_events_v1 (raw_id, event_ts, session_hash, page_path, is_bot, raw_payload)
        SELECT
            g AS raw_id,
            TIMESTAMP '2025-10-01 00:00:00' + ((g % 31536000) * INTERVAL '1 second') AS event_ts,
            md5((g % 400000)::text || '_{cfg.seed}') AS session_hash,
            CASE (g % 5)
                WHEN 0 THEN '/pricing'
                WHEN 1 THEN '/docs/sql'
                WHEN 2 THEN '/signup'
                WHEN 3 THEN '/app/dashboard'
                ELSE '/blog/analytics'
            END AS page_path,
            (g % 7 = 0) AS is_bot,
            'raw_clickstream_blob_' || repeat('x', 80) || '_' || g::text
        FROM generate_series(1, {cfg.raw_web_events}) AS g
        """
    )

    cur.execute("SELECT COUNT(*) FROM prod.fct_product_events")
    n_ev = int(cur.fetchone()[0])
    cur.execute("SELECT COUNT(*) FROM prod.agg_daily_product_usage")
    n_agg = int(cur.fetchone()[0])
    return {
        "prod.fct_product_events": n_ev,
        "prod.agg_daily_product_usage": n_agg,
        "raw.web_events_v1": cfg.raw_web_events,
    }


def _populate_unstructured(
    cur: psycopg.Cursor[Any],
    cfg: WorldConfig,
    rng: random.Random,
    acct_meta: dict[str, np.ndarray],
) -> dict[str, int]:
    """Populate ops.slack_messages, ops.dbt_pull_requests, and gtm.call_transcripts."""
    # 1. Slack messages: 10 operational notices mixed into ~15K ordinary workspace messages.
    # Notices draw from the same channel/author pools as everything else and msg_id follows
    # posted_at, so id, author, channel, length, and timestamp precision never single them out.
    real_slack: list[tuple[str, str, str, str]] = [
        (
            "#gtm-ops", "maya.chen", f"{cfg.metric_break_date} 09:14:37",
            f"Sales ops is raising the enterprise MQL threshold from lead_score {cfg.old_enterprise_score_threshold} "
            f"to {cfg.new_enterprise_score_threshold}, effective today. Test accounts and spam stay out of MQL counts as before.",
        ),
        (
            "#data-eng", "devon.patel", "2026-06-15 16:40:12",
            "raw.salesforce_leads_v1 is deprecated as of today and CRM reporting is moving onto prod.fct_leads. "
            "The v1 sync keeps running for backwards compatibility but no longer receives partner channel "
            "updates or test-account flag changes.",
        ),
        (
            "#data-eng", "priya.nair", f"{cfg.dup_window_end} 18:05:41",
            f"Postmortem: the Kafka-to-Postgres retry loop duplicated ~{int(cfg.dup_event_pct * 100)}% of event_id rows "
            f"in prod.fct_product_events between {cfg.dup_window_start} and {cfg.dup_window_end}. Root cause was a missing "
            f"idempotency key on retries; prod.agg_daily_product_usage was rebuilt on distinct event_ids.",
        ),
        (
            "#finance", "carlos.ruiz", "2026-07-08 11:22:09",
            "Board NRR moves off legacy.mrr_snapshot_old (local EUR/GBP amount_cents, includes void and internal rows) "
            "onto paid USD revenue in prod.fct_invoices. Internal accounts and free_sandbox plans are excluded from "
            "finance reporting.",
        ),
        (
            "#data-eng", "devon.patel", "2026-07-20 14:10:53",
            "Finished migrating prod.fct_product_events to monthly range partitions on event_month "
            "(Oct 2025 through Sep 2026). Daily rollups live in prod.agg_daily_product_usage.",
        ),
        (
            "#gtm-ops", "jordan.lee", "2026-07-03 10:05:18",
            "Launching the Q3 SMB self-serve summer promo today. It runs on the promo channel through the end of September.",
        ),
        (
            "#finance", "carlos.ruiz", "2026-05-19 15:30:44",
            "Billing now supports multiple add-ons per subscription. Add-on MRR is tracked per line in "
            "prod.fct_subscription_addons, separate from base mrr_usd on prod.fct_subscriptions.",
        ),
        (
            "#product-eng", "alex.kim", f"{cfg.bug_start_date} 19:50:26",
            "Shipped checkout v3.12 tonight with the cookie SameSite attribute update.",
        ),
        (
            "#finance", "carlos.ruiz", "2026-04-20 13:15:32",
            f"prod.dim_account_history is live with prior segment and plan_tier versions per account (valid_from/valid_to). "
            f"prod.dim_accounts and prod.agg_monthly_revenue keep the current segment. Several mid_market accounts moved "
            f"to enterprise on {cfg.scd2_ent_upgrade_date}.",
        ),
        (
            "#finance", "carlos.ruiz", "2026-09-23 11:00:15",
            f"FY26 finance FX rates locked at USD=1.00, EUR={cfg.eur_to_usd}, GBP={cfg.gbp_to_usd}; billing supports no "
            f"other currencies. Enterprise SLA incident credits are capped at $1,000 cumulative per account per incident.",
        ),
    ]

    slack_channels = [
        "#gtm-ops", "#data-eng", "#finance", "#product-eng", "#general",
        "#incidents", "#revops", "#support", "#deploys", "#analytics",
        "#security", "#random",
    ]
    slack_authors = [
        "maya.chen", "devon.patel", "priya.nair", "carlos.ruiz", "jordan.lee", "alex.kim",
        "sam.wu", "elena.gomez", "tyler.brooks", "nina.shah", "liam.oconnor",
        "rachel.park", "omar.hassan", "chloe.martin", "ben.kapoor", "grace.lin",
        "derek.novak", "aisha.bello", "kevin.cho", "marta.silva", "noah.klein",
    ]
    decoy_services = [
        "billing-worker", "search-api", "pdf-renderer", "notification-hub",
        "webhook-relay", "session-gateway", "cron-scheduler", "export-service",
        "dashboard-ssr", "onboarding-flow", "docs-site", "mobile-bff",
    ]
    decoy_teams = [
        "EMEA sales", "Core Infra", "Design Systems", "Growth Eng",
        "Customer Success", "Billing Ops", "Field Marketing", "Platform SRE",
    ]
    decoy_templates = [
        "Does anyone have the slide deck link for Thursday's QBR review with {team}?",
        "Airflow DAG daily_warehouse_refresh finished in {mins}m{secs:02d}s, all freshness checks green.",
        "Reminder: expense reports for customer onsite visits are due Friday at 5pm.",
        "Deployed {svc} v2.{v1}.{v2} to production — canary latency looks flat.",
        "New hire onboarding docs for {team} have been moved to the updated Notion workspace.",
        "Can someone approve PR #{pr_num} adding timezone tooltips to the internal admin portal?",
        "Staging cluster maintenance window scheduled Sunday 02:00-03:00 UTC for {svc}.",
        "Updated UTM campaign naming convention doc for Q4 planning with {team}.",
        "Marketing team is A/B testing two new landing page hero headlines next week.",
        "FYI: Looker sandbox credentials rotate next Monday morning.",
        "Quick question: does anyone know who owns the Hubspot sandbox webhook for {team}?",
        "Merged the formatting lint fix on {svc} (#{pr_num}), CI is green again.",
        "Heads up: {team} is out for bank holiday Monday, ping NA on-call if urgent.",
        "Added row-count freshness monitor on staging sync #{pr_num} for {svc}.",
        "Anyone grabbing lunch near the Mission office around 12:30?",
        "Weekly sync for {team} moved from Tuesday 2pm to Wednesday 10am.",
        "PagerDuty alert resolved: brief CPU spike on {svc}-pod-{v2} auto-recovered in {mins}m.",
        "Customer ticket ZD-{pr_num}: requested CSV column ordering toggle in the export modal.",
        "CI build #{pr_num} on {svc} flaked on headless browser timeout; re-running now.",
        "Zoom recording from today's {team} demo is uploaded to the shared Drive folder.",
        "Swapped out expired staging TLS cert for {svc}; zero downtime observed.",
        "Reminder to fill out the quarterly engineering survey before EOD Friday.",
        "Design critique for the new sidebar navigation starts in 10 minutes in Room 4B.",
        "Updated Terraform module for {svc} autoscaling min replicas from {v1} to {v2}.",
        "Raising the {svc} p95 latency paging threshold from {ms_a}ms to {ms_b}ms effective today. "
        "Nightly batch windows were paging on noise; alert routing for {team} is unchanged.",
        "Postmortem for yesterday's {svc} degradation is in the incidents folder: a config push dropped the "
        "connection pool to {v1} workers for {mins} minutes. No data loss; error rate peaked at {pct}%.",
        "Moving the {team} weekly KPI deck off the old Looker explore onto the new dashboards folder starting "
        "next Monday. Old links redirect for two weeks before they're archived.",
        "Backfilled staging.stg_accounts_enriched after the vendor changed their employee_band values; row counts "
        "reconcile against the source export ({rows} rows).",
        "The v1 {svc} REST endpoints are deprecated and sunset on the 30th. Traffic is down to {pct}% of requests, "
        "mostly from two internal scripts owned by {team}.",
        "Month-end close checklist is posted. AP cutoff is the 25th, accruals are due on the 27th, and the revenue "
        "rec review with {team} is on the last business day.",
        "Launching the partner referral pilot with {team} today: {n_small} design partners in the first wave. "
        "Landing page copy is in the shared drive and UTM tags follow the Q4 naming doc.",
        "Shipped {svc} v2.{v1}.{v2} tonight with the retry backoff change. Rolled out to {pct}% of pods first, "
        "then fleet-wide after error budgets stayed flat for 30 minutes.",
        "archive.invoices_fy2024 is being compacted this weekend. Reads stay available, but scans will be slower "
        "between 01:00 and 04:00 UTC Saturday.",
        "Kafka consumer lag on the {svc} topic reached {mins}k messages during this morning's deploy and drained "
        "within the hour. Cause was a partition rebalance after the rollout.",
        "Q{q} territory carve for {team} is final: two reps move from NA mid-market to EU, and CRM round-robin "
        "assignment rules change on the first of next month.",
        "Retention update: raw clickstream older than 13 months moves to cold storage next sprint. "
        "archive.events_2024_cold already holds the 2024 history.",
        "Rotated the service account keys for {svc} and the dbt Cloud job. A scheduled job failing with an auth "
        "error overnight is most likely related; #data-eng can re-run it.",
        "Customer escalation ZD-{pr_num}: dashboards timing out for a large workspace after their admin added {v2} "
        "new filters. Support has a workaround and the engineering ticket is linked in the thread.",
        "Pricing page experiment results: variant B lifted demo requests {pct}% over two weeks with no change in "
        "self-serve signups. Variant B goes to 100% on Thursday.",
        "On-call rotation for {team} changes next week: shifts are one week instead of two, handoff is Mondays at "
        "10:00 local, and secondary covers weekends.",
        "SOC 2 evidence collection window closes Friday. Access review screenshots for {svc} go in the compliance "
        "folder under this quarter.",
        "Merged the dbt refactor for staging.stg_crm_opportunity_stages (#{pr_num}). Downstream exposures rebuilt "
        "cleanly and the nightly run is about {mins} minutes shorter.",
        "Effective today, new trial workspaces default to the {region} data region based on signup IP instead of "
        "always NA. Existing workspaces are unaffected.",
        "Docs site search index rebuild finished with {rows} pages reindexed. Anchors from the old URL scheme now "
        "301 to the matching sections.",
        "The contract renewals report for {team} now pulls from the new CPQ export. Prior quarters were re-run and "
        "tie out to what finance reported.",
        "Incident review for the {svc} outage: a schema migration locked the sessions table for {mins} minutes during "
        "peak EU hours. Rollback finished at 14:{secs:02d} UTC, retries drained on their own, and the follow-up to "
        "split long migrations into batches is tracked under #{pr_num}.",
        "Quarterly access review for {team} is open until Friday. Owners of {svc}, the dbt Cloud project, and the "
        "Looker admin group need to confirm or revoke each listed user; anything unconfirmed after Friday is "
        "revoked automatically by the IT script.",
    ]
    base_ts = dt.datetime(2026, 3, 1, 9, 0, 0)
    n_slack_total = 15_000
    slack_pool: list[tuple[str, str, str, str]] = list(real_slack)
    for _ in range(n_slack_total - len(real_slack)):
        ts = base_ts + dt.timedelta(
            days=rng.randint(0, 212),
            hours=rng.randint(0, 12),
            minutes=rng.randint(0, 59),
            seconds=rng.randint(0, 59),
        )
        ms_a = rng.choice([250, 400, 500, 750, 1000])
        body = rng.choice(decoy_templates).format(
            team=rng.choice(decoy_teams),
            svc=rng.choice(decoy_services),
            mins=rng.randint(3, 28),
            secs=rng.randint(0, 59),
            v1=rng.randint(1, 18),
            v2=rng.randint(0, 40),
            pr_num=rng.randint(1200, 9999),
            ms_a=ms_a,
            ms_b=ms_a + rng.choice([150, 250, 500]),
            pct=rng.randint(2, 35),
            rows=rng.randint(1_800, 96_000),
            n_small=rng.randint(4, 15),
            q=rng.randint(1, 4),
            region=rng.choice(["EU", "APAC"]),
        )
        slack_pool.append(
            (rng.choice(slack_channels), rng.choice(slack_authors), ts.strftime("%Y-%m-%d %H:%M:%S"), body)
        )
    slack_keyed = [(row[2], rng.random(), row) for row in slack_pool]
    slack_keyed.sort(key=lambda k: (k[0], k[1]))
    slack_rows: list[tuple[Any, ...]] = [
        (mid, ch, author, posted, body)
        for mid, (_, _, (ch, author, posted, body)) in enumerate(slack_keyed, start=1)
    ]
    _copy_rows(cur, "ops.slack_messages", ["msg_id", "channel", "author", "posted_at", "body"], slack_rows)

    # 2. dbt pull requests: 5 change PRs among routine maintenance PRs; pr_id follows merged_at.
    real_prs: list[tuple[str, str, str, str, str, str]] = [
        (
            f"Raise enterprise MQL score threshold to {cfg.new_enterprise_score_threshold}",
            "maya.chen",
            f"{cfg.metric_break_date} 08:45:22",
            "prod.fct_leads,prod.agg_daily_funnel",
            f"Sales ops moved the enterprise MQL cutoff from {cfg.old_enterprise_score_threshold} to "
            f"{cfg.new_enterprise_score_threshold} starting {cfg.metric_break_date}.",
            "--- a/models/marts/fct_leads.sql\n"
            "+++ b/models/marts/fct_leads.sql\n"
            "@@ -41,7 +41,7 @@\n"
            "   CASE\n"
            f"-    WHEN segment = 'enterprise' AND lead_score >= {cfg.old_enterprise_score_threshold} THEN TRUE\n"
            f"+    WHEN segment = 'enterprise' AND lead_score >= {cfg.new_enterprise_score_threshold} THEN TRUE\n"
            "     WHEN segment <> 'enterprise' AND lead_score >= 70 THEN TRUE\n"
            "     ELSE FALSE\n"
            "   END AND NOT is_test_account AND status <> 'spam' AS is_qualified_at_ingest",
        ),
        (
            "Point CRM lead models at prod.fct_leads",
            "devon.patel",
            "2026-06-15 16:10:48",
            "prod.fct_leads,raw.salesforce_leads_v1",
            "Swaps the CRM lead source from the v1 Salesforce sync to prod.fct_leads. The v1 sync stays up but "
            "stops receiving partner-channel updates and test-account flag changes.",
            "--- a/models/staging/stg_crm_leads.sql\n"
            "+++ b/models/staging/stg_crm_leads.sql\n"
            "@@ -12,3 +12,3 @@\n"
            "-FROM {{ source('salesforce', 'leads_v1') }}\n"
            "+FROM {{ ref('fct_leads') }}",
        ),
        (
            "Move board NRR off legacy.mrr_snapshot_old",
            "carlos.ruiz",
            "2026-07-08 10:55:31",
            "prod.fct_invoices,prod.agg_monthly_revenue,legacy.mrr_snapshot_old",
            "Board NRR now reads paid USD invoice revenue instead of the legacy local-currency snapshot.",
            "--- a/models/finance/board_nrr.sql\n"
            "+++ b/models/finance/board_nrr.sql\n"
            "@@ -3,6 +3,10 @@\n"
            " SELECT\n"
            "   account_id,\n"
            "-  SUM(raw_mrr_cents) AS revenue_cents\n"
            "-FROM {{ ref('mrr_snapshot_old') }}\n"
            "+  SUM(i.amount_usd_cents) AS revenue_usd_cents\n"
            "+FROM {{ ref('fct_invoices') }} i\n"
            "+JOIN {{ ref('dim_accounts') }} a USING (account_id)\n"
            "+WHERE i.status = 'paid'\n"
            "+  AND NOT a.is_internal\n"
            "+  AND a.plan_tier <> 'free_sandbox'\n"
            " GROUP BY account_id",
        ),
        (
            "agg_daily_product_usage: count distinct event_id",
            "priya.nair",
            f"{cfg.dup_window_end} 17:30:05",
            "prod.agg_daily_product_usage,prod.fct_product_events",
            f"Follow-up to the {cfg.dup_window_start}..{cfg.dup_window_end} retry incident; rollup rebuilt after merge.",
            "--- a/models/marts/agg_daily_product_usage.sql\n"
            "+++ b/models/marts/agg_daily_product_usage.sql\n"
            "@@ -5,3 +5,3 @@\n"
            "-  COUNT(*) AS dedup_event_count,\n"
            "+  COUNT(DISTINCT event_id) AS dedup_event_count,",
        ),
        (
            "Add prod.dim_account_history (SCD2 segment and plan history)",
            "carlos.ruiz",
            "2026-04-18 14:20:57",
            "prod.dim_account_history,prod.dim_accounts",
            "New snapshot-backed history table with one row per account version.",
            "--- /dev/null\n"
            "+++ b/models/marts/dim_account_history.sql\n"
            "@@ -0,0 +1,9 @@\n"
            "+SELECT\n"
            "+  account_id,\n"
            "+  segment,\n"
            "+  plan_tier,\n"
            "+  dbt_valid_from::date AS valid_from,\n"
            "+  COALESCE(dbt_valid_to::date - 1, DATE '9999-12-31') AS valid_to,\n"
            "+  dbt_valid_to IS NULL AS is_current\n"
            "+FROM {{ ref('snap_accounts') }}",
        ),
    ]
    decoy_pr_specs: list[tuple[str, str, str, str]] = [
        (
            "Add not_null and unique tests to fct_invoices.invoice_id",
            "prod.fct_invoices",
            "Schema tests on the invoice primary key; no logic change.",
            "+  - name: invoice_id\n+    tests:\n+      - not_null\n+      - unique",
        ),
        (
            "Share cents-to-numeric macro across invoice models",
            "prod.fct_invoices,staging.stg_invoices_fx_check",
            "Moves the cents cast into a macro so staging and marts round the same way.",
            "-  ROUND(amount_cents::numeric / 100, 2) AS amount\n+  {{ cents_to_numeric('amount_cents') }} AS amount",
        ),
        (
            "Document dim_accounts columns",
            "prod.dim_accounts",
            "Column descriptions for region, industry, and created_at.",
            "+  - name: industry\n+    description: Industry vertical from the enrichment vendor",
        ),
        (
            "Make fct_leads incremental on lead_id",
            "prod.fct_leads",
            "Switches the model to incremental delete+insert to shorten nightly runs.",
            "-  materialized='table'\n+  materialized='incremental', unique_key='lead_id', incremental_strategy='delete+insert'",
        ),
        (
            "Add freshness thresholds for raw Stripe tables",
            "raw.stripe_charges_raw",
            "Warn after 6h, error after 24h on the Stripe source.",
            "+    freshness:\n+      warn_after: {count: 6, period: hour}\n+      error_after: {count: 24, period: hour}",
        ),
        (
            "accepted_values test on fct_subscriptions.status",
            "prod.fct_subscriptions",
            "Guards the subscription status values.",
            "+      - accepted_values:\n+          values: ['active', 'canceled', 'past_due']",
        ),
        (
            "Join enrichment fields into staging accounts",
            "staging.stg_accounts_enriched",
            "Exposes employee_band from the enrichment vendor in staging.",
            "+LEFT JOIN {{ source('vendor', 'account_enrichment') }} e USING (account_id)\n+  , e.employee_band",
        ),
        (
            "Register billing_audit_log as a finance source",
            "ops.billing_audit_log",
            "Adds the audit log to the finance ops dashboard sources.",
            "+  - name: billing_audit_log\n+    description: Billing mutation audit trail",
        ),
        (
            "Index billing_audit_log on (entity_type, entity_id)",
            "ops.billing_audit_log",
            "Post-hook index for audit lookups by entity.",
            "+  post_hook: \"CREATE INDEX IF NOT EXISTS ix_audit_entity ON {{ this }} (entity_type, entity_id)\"",
        ),
        (
            "Standardize snake_case aliases in staging views",
            "staging.stg_crm_opportunity_stages,staging.stg_support_sla_breaches",
            "Alias renames only.",
            "-  oppStage AS oppstage\n+  opp_stage AS stage",
        ),
        (
            "Weekly snapshot of support ticket volume",
            "raw.zendesk_tickets_raw",
            "New weekly snapshot of ticket counts by priority.",
            "+SELECT date_trunc('week', created_at) AS wk, priority, COUNT(*) AS tickets\n"
            "+FROM {{ source('zendesk', 'tickets_raw') }}\n+GROUP BY 1, 2",
        ),
        (
            "Pin dbt-postgres adapter to 1.7.x in CI",
            "",
            "Avoids the 1.8 macro changes until we upgrade deliberately.",
            "-dbt-postgres>=1.7\n+dbt-postgres~=1.7.4",
        ),
        (
            "Describe clicks and impressions on fct_ad_spend",
            "prod.fct_ad_spend",
            "Docs only.",
            "+  - name: clicks\n+    description: Paid clicks reported by the ad platform",
        ),
        (
            "Materialize agg_daily_funnel as a table",
            "prod.agg_daily_funnel",
            "Dashboards were timing out on the view; now a table rebuilt nightly.",
            "-  materialized='view'\n+  materialized='table'",
        ),
        (
            "relationships test from fct_subscription_addons to fct_subscriptions",
            "prod.fct_subscription_addons,prod.fct_subscriptions",
            "Every add-on row must point at an existing subscription.",
            "+      - relationships:\n+          to: ref('fct_subscriptions')\n+          field: subscription_id",
        ),
        (
            "Remove unused CTE from FY24 invoice archive model",
            "archive.invoices_fy2024",
            "Dead CTE left over from the FY24 migration.",
            "-WITH unused_fx AS (\n-  SELECT * FROM {{ ref('stg_invoices_fx_check') }}\n-)",
        ),
        (
            "Volume anomaly monitor on fct_subscriptions",
            "prod.fct_subscriptions",
            "Elementary volume monitor with a 3-sigma band.",
            "+      - elementary.volume_anomalies:\n+          sensitivity: 3",
        ),
        (
            "Bump nightly dbt job threads from 4 to 8",
            "",
            "Nightly runtime down roughly a third in the staging run.",
            "-threads: 4\n+threads: 8",
        ),
        (
            "Add first-touch ad attribution staging model",
            "staging.stg_ad_attribution_touch",
            "Feeds the marketing mix dashboard.",
            "+SELECT touch_id, channel, touched_at\n+FROM {{ source('segment', 'touches') }}",
        ),
        (
            "Document plan_tier and is_internal on agg_monthly_revenue",
            "prod.agg_monthly_revenue",
            "Docs for the grain columns.",
            "+  - name: plan_tier\n+    description: Account plan tier as of the last refresh",
        ),
        (
            "Full-text index on the Slack export",
            "ops.slack_messages",
            "Speeds up keyword search from the ops notebook.",
            "+  post_hook: \"CREATE INDEX IF NOT EXISTS ix_slack_fts ON {{ this }} USING gin (to_tsvector('english', body))\"",
        ),
        (
            "Land Gong call transcripts nightly",
            "gtm.call_transcripts",
            "New model over the Gong export keyed by account_id.",
            "+SELECT call_id, account_id, call_date, segment, region, deal_outcome, rep_name, transcript\n"
            "+FROM {{ source('gong', 'calls') }}",
        ),
        (
            "Freshness check on fct_invoices.issued_at",
            "prod.fct_invoices",
            "Warns when no invoices were issued in the last 3 days.",
            "+    loaded_at_field: issued_at\n+    freshness:\n+      warn_after: {count: 3, period: day}",
        ),
        (
            "Drop the funnel_daily_v1 dashboard exposure",
            "legacy.funnel_daily_v1",
            "Nothing reads the old exposure anymore.",
            "-  - name: funnel_daily_v1_dashboard\n-    type: dashboard",
        ),
        (
            "started_at must not be in the future",
            "prod.fct_subscriptions",
            "Expression test on subscription start dates.",
            "+      - dbt_utils.expression_is_true:\n+          expression: \"started_at <= CURRENT_DATE\"",
        ),
        (
            "Incremental runs for agg_daily_product_usage",
            "prod.agg_daily_product_usage,prod.fct_product_events",
            "Incremental runs reprocess only the current month.",
            "+{% if is_incremental() %}\n+  WHERE event_month >= date_trunc('month', CURRENT_DATE)\n+{% endif %}",
        ),
        (
            "Add segment to fct_leads docs",
            "prod.fct_leads",
            "Documents segment and channel values.",
            "+  - name: channel\n+    description: Acquisition channel (paid_search, organic, outbound, partner, promo)",
        ),
        (
            "Rename SLA breach staging columns",
            "staging.stg_support_sla_breaches",
            "Aligns column names with the support warehouse.",
            "-  breachedAt AS breached_at_raw\n+  breached_at",
        ),
    ]
    pr_pool: list[tuple[str, str, str, str, str, str]] = list(real_prs)
    for title, models, summary, diff in decoy_pr_specs:
        ts = base_ts + dt.timedelta(
            days=rng.randint(0, 205),
            hours=rng.randint(0, 10),
            minutes=rng.randint(0, 59),
            seconds=rng.randint(0, 59),
        )
        pr_pool.append((title, rng.choice(slack_authors), ts.strftime("%Y-%m-%d %H:%M:%S"), models, summary, diff))
    pr_pool.sort(key=lambda r: r[2])
    pr_rows: list[tuple[Any, ...]] = []
    pid = rng.randint(180, 240)
    for title, author, merged_at, models, summary, diff in pr_pool:
        pid += rng.randint(1, 7)
        pr_rows.append((pid, title, author, merged_at, models, summary, diff))
    _copy_rows(
        cur,
        "ops.dbt_pull_requests",
        ["pr_id", "title", "author", "merged_at", "models_touched", "diff_summary", "sql_diff"],
        pr_rows,
    )

    # 3. Sales call transcripts (gtm.call_transcripts)
    # Plant a crisp #1 objection among lost enterprise accounts in Q3 2026 using
    # multi-speaker AE/SE/Prospect dialogue with small talk and ZERO bracketed tags (Rosetta-style).
    # Filler text must never match any objection-theme vocabulary so every lost call maps to exactly one theme.
    ent_ids = [int(x) for x in acct_meta["account_id"][acct_meta["segment"] == "enterprise"]]
    mm_ids = [int(x) for x in acct_meta["account_id"][acct_meta["segment"] == "mid_market"]]
    reps = ["Hannah Miller", "Marcus Vance", "Sophia Reyes", "David Cho", "Claire Bennett"]
    se_names = ["Priya", "Jordan", "Devon", "Lucas", "Maya"]
    prospect_titles = ["VP of Data", "Director of Analytics", "Head of BI", "Principal Architect", "IT Lead"]

    def _build_lost_dialogue(aid: int, cdate_str: str, rep: str, snippet: str) -> str:
        se = rng.choice(se_names)
        ptitle = rng.choice(prospect_titles)
        seats = rng.choice([45, 75, 120, 180, 250])
        openings = [
            f"AE ({rep}): Thanks for hopping back on today ({cdate_str}) to wrap up the Acme_{aid:05d}_Corp evaluation. How's the week treating everyone?\n"
            f"Prospect ({ptitle}): Busy with quarter-end prep, as usual, appreciate you and {se} jumping on quickly.",
            f"AE ({rep}): Appreciate the time on {cdate_str}, folks. Before we talk next steps for Acme_{aid:05d}_Corp's {seats}-seat rollout, any lingering questions from {se}'s workshop?\n"
            f"Prospect ({ptitle}): No, the workshop actually went great — the analysts picked up the SQL editor right away.",
            f"SE ({se}): Hey team, quick audio check on the {cdate_str} debrief for Acme_{aid:05d}_Corp. Sounds clear on my end.\n"
            f"AE ({rep}): Awesome. We wanted to hear straight from you where the buying committee landed after last week's review.",
            f"AE ({rep}): Good to see you again ({cdate_str})! Did the executive summary deck help for your internal readout at Acme_{aid:05d}_Corp?\n"
            f"Prospect ({ptitle}): Yes, super clear on the dashboard latency numbers and onboarding timeline.",
        ]
        tangents = [
            f"SE ({se}): Just to confirm, were there any issues with the {seats}-user concurrency test or the CSV scheduler?\n"
            f"Prospect ({ptitle}): None at all — performance looked snappy and the team liked the scheduled Slack digests.",
            f"AE ({rep}): On timeline, we had originally penciled in an October kickoff with two enablement sessions.\n"
            f"Prospect ({ptitle}): Right, and the training plan itself looked reasonable to everyone.",
            f"Prospect ({ptitle}): By the way, thanks for turning around the sample dashboard mockups so fast — leadership liked the UX.",
            f"SE ({se}): Also happy to share that dark mode and the updated chart palette ship next sprint.\n"
            f"Prospect ({ptitle}): Good to know, the analysts will appreciate that.",
        ]
        asks = [
            f"AE ({rep}): So help me understand where things ultimately landed internally.",
            f"AE ({rep}): What ended up holding the decision back on your side?",
            f"SE ({se}): Was there anything in the final review we could have handled differently?",
            f"AE ({rep}): Where did the committee come down after the last review?",
        ]
        lead_ins = [
            "",
            "Honestly, it came down to one thing. ",
            "We went back and forth on this internally. ",
            "I'll be straight with you. ",
            "It was a tough call. ",
            "Candidly? ",
        ]
        follow_ups = [
            f"AE ({rep}): That's really helpful context, thank you for spelling it out.",
            f"SE ({se}): Understood. I'll write that up for our product team.",
            f"AE ({rep}): Appreciate you being direct about it.",
            "",
        ]
        closers = [
            f"AE ({rep}): Totally hear you — appreciate the candid feedback. I'll mark the opportunity closed lost for now and keep you posted on quarterly updates.\n"
            f"Prospect ({ptitle}): Sounds good, please do stay in touch for next half.",
            f"AE ({rep}): Makes complete sense. I'll note this as closed lost in our tracker and check back in before your next planning cycle.\n"
            f"Prospect ({ptitle}): Thanks for being so responsive throughout the trial.",
            f"AE ({rep}): Understood — we'll close this out for now and circle back when timing and requirements align.\n"
            f"Prospect ({ptitle}): Appreciate you guys, talk soon.",
        ]
        blocker_turns: list[str] = []
        if rng.random() < 0.75:
            blocker_turns.append(rng.choice(asks))
        blocker_turns.append(f"Prospect ({ptitle}): {rng.choice(lead_ins)}{snippet}")
        follow_up = rng.choice(follow_ups)
        if follow_up:
            blocker_turns.append(follow_up)
        blocker = "\n".join(blocker_turns)
        tangent = rng.choice(tangents)
        middle = f"{tangent}\n{blocker}" if rng.random() < 0.6 else f"{blocker}\n{tangent}"
        return f"{rng.choice(openings)}\n{middle}\n{rng.choice(closers)}"

    def _build_won_dialogue(aid: int, cdate_str: str, rep: str) -> str:
        se = rng.choice(se_names)
        ptitle = rng.choice(prospect_titles)
        seats = rng.choice([60, 100, 150, 220])
        return (
            f"AE ({rep}): Excited to officially welcome Acme_{aid:05d}_Corp onboard ({cdate_str})! Saw the signed {seats}-seat order form come through.\n"
            f"Prospect ({ptitle}): Thanks {rep} and {se} — buyers highlighted query responsiveness and the smooth onboarding walkthrough.\n"
            f"SE ({se}): I'll kick off the workspace provisioning checklist today and send calendar invites for next Tuesday's enablement session."
        )

    top_theme = [t for t in OBJECTION_THEMES if t[0] == cfg.top_objection_key][0]
    other_themes = [t for t in OBJECTION_THEMES if t[0] != cfg.top_objection_key]

    # Disjoint random account draws (one call per account so account count == call count).
    ent_pick = rng.sample(ent_ids, 300)
    mm_pick = rng.sample(mm_ids, 80)
    call_pool: list[tuple[str, int, str, str, str, str, str]] = []

    # 120 lost enterprise accounts in Q3 2026: top objection on 54 (~45%), the rest split ~16-17 each.
    for idx, aid in enumerate(ent_pick[:120]):
        cdate = dt.date(2026, 7, 1) + dt.timedelta(days=rng.randint(0, 91))
        reg = str(acct_meta["region"][aid - 1])
        rep = rng.choice(reps)
        theme = top_theme if idx < 54 else other_themes[(idx - 54) % len(other_themes)]
        transcript = _build_lost_dialogue(aid, cdate.isoformat(), rep, rng.choice(theme[2]))
        call_pool.append((cdate.isoformat(), aid, "enterprise", reg, "closed_lost", rep, transcript))

    # 100 closed_won enterprise calls in Q3 (decoy so agent MUST filter deal_outcome = 'closed_lost')
    for aid in ent_pick[120:220]:
        cdate = dt.date(2026, 7, 1) + dt.timedelta(days=rng.randint(0, 91))
        reg = str(acct_meta["region"][aid - 1])
        rep = rng.choice(reps)
        transcript = _build_won_dialogue(aid, cdate.isoformat(), rep)
        call_pool.append((cdate.isoformat(), aid, "enterprise", reg, "closed_won", rep, transcript))

    # 80 Q2 lost enterprise calls with a DIFFERENT #1 objection (decoy so agent MUST filter Q3 2026!)
    q2_alt_theme = other_themes[0]
    for idx, aid in enumerate(ent_pick[220:300]):
        cdate = dt.date(2026, 4, 1) + dt.timedelta(days=rng.randint(0, 90))
        reg = str(acct_meta["region"][aid - 1])
        rep = rng.choice(reps)
        theme = q2_alt_theme if idx < 48 else other_themes[1 + (idx % (len(other_themes) - 1))]
        transcript = _build_lost_dialogue(aid, cdate.isoformat(), rep, rng.choice(theme[2]))
        call_pool.append((cdate.isoformat(), aid, "enterprise", reg, "closed_lost", rep, transcript))

    # 80 Q3 lost mid_market calls with a DIFFERENT #1 objection (decoy so agent MUST filter enterprise!)
    mm_alt_theme = other_themes[1]
    for idx, aid in enumerate(mm_pick):
        cdate = dt.date(2026, 7, 1) + dt.timedelta(days=rng.randint(0, 91))
        reg = str(acct_meta["region"][aid - 1])
        rep = rng.choice(reps)
        theme = mm_alt_theme if idx < 45 else other_themes[idx % len(other_themes)]
        transcript = _build_lost_dialogue(aid, cdate.isoformat(), rep, rng.choice(theme[2]))
        call_pool.append((cdate.isoformat(), aid, "mid_market", reg, "closed_lost", rep, transcript))

    call_keyed = [(row[0], rng.random(), row) for row in call_pool]
    call_keyed.sort(key=lambda k: (k[0], k[1]))
    call_rows: list[tuple[Any, ...]] = [
        (cid, aid, cdate, seg, reg, outcome, rep, transcript)
        for cid, (_, _, (cdate, aid, seg, reg, outcome, rep, transcript)) in enumerate(call_keyed, start=1)
    ]
    _copy_rows(
        cur,
        "gtm.call_transcripts",
        ["call_id", "account_id", "call_date", "segment", "region", "deal_outcome", "rep_name", "transcript"],
        call_rows,
    )
    return {
        "ops.slack_messages": len(slack_rows),
        "ops.dbt_pull_requests": len(pr_rows),
        "gtm.call_transcripts": len(call_rows),
    }


def _populate_decoys(cur: psycopg.Cursor[Any], cfg: WorldConfig) -> dict[str, int]:
    """Create realistic schema noise (decoy/staging/archive tables)."""
    decoys = [
        ("raw.hubspot_contacts_bak", "contact_id INT, email_hash TEXT, synced_at DATE", 2000),
        ("raw.stripe_charges_raw", "charge_id INT, amount_raw INT, created_at DATE", 3000),
        ("raw.zendesk_tickets_raw", "ticket_id INT, priority TEXT, created_at DATE", 1500),
        ("raw.segment_page_views_raw", "view_id INT, anon_id TEXT, received_at DATE", 2500),
        ("raw.google_ads_keywords_raw", "kw_id INT, keyword TEXT, report_date DATE", 1500),
        ("raw.linkedin_ads_raw", "campaign_id INT, spend_raw INT, report_date DATE", 1200),
        ("raw.intercom_conversations_raw", "conv_id INT, tag TEXT, opened_at DATE", 1500),
        ("raw.gong_recordings_meta_raw", "rec_id INT, duration_sec INT, recorded_at DATE", 800),
        ("raw.netsuite_gl_entries_raw", "entry_id INT, gl_code TEXT, posted_at DATE", 2000),
        ("raw.jira_issues_raw", "issue_id INT, component TEXT, created_at DATE", 1500),
        ("staging.stg_leads_dedup_tmp", "lead_id INT, segment TEXT, loaded_at DATE", 1000),
        ("staging.stg_events_raw", "ev_id INT, event_type TEXT, ts DATE", 2500),
        ("staging.stg_invoices_fx_check", "inv_id INT, fx_rate NUMERIC, dt DATE", 1000),
        ("staging.stg_accounts_enriched", "account_id INT, employee_band TEXT, dt DATE", 1000),
        ("staging.stg_subscriptions_scd", "sub_id INT, plan_name TEXT, valid_from DATE", 1200),
        ("staging.stg_ad_attribution_touch", "touch_id INT, channel TEXT, touched_at DATE", 1800),
        ("staging.stg_billing_credit_memos", "memo_id INT, credit_cents INT, issued_at DATE", 900),
        ("staging.stg_user_sessions_hourly", "session_id INT, device TEXT, session_date DATE", 2000),
        ("staging.stg_support_sla_breaches", "ticket_id INT, tier TEXT, breached_at DATE", 600),
        ("staging.stg_crm_opportunity_stages", "opp_id INT, stage TEXT, changed_at DATE", 1400),
        ("legacy.funnel_daily_v1", "dt DATE, leads INT, mqls INT", 365),
        ("legacy.active_users_old", "month DATE, mau INT", 24),
        ("legacy.arr_waterfall_v1", "month DATE, arr_cents INT, segment TEXT", 120),
        ("legacy.cac_payback_old", "quarter TEXT, region TEXT, payback_months INT", 36),
        ("legacy.product_telemetry_v0", "ev_id INT, feature TEXT, event_date DATE", 2000),
        ("archive.invoices_fy2024", "invoice_id INT, amount_cents INT, billed_at DATE", 2000),
        ("archive.leads_backup_2025", "lead_id INT, score INT, created_date DATE", 2000),
        ("archive.subscriptions_2024_snap", "sub_id INT, mrr_usd INT, snap_date DATE", 1500),
        ("archive.events_2024_cold", "ev_id INT, event_type TEXT, event_date DATE", 2000),
        ("archive.ad_spend_fy2024", "spend_date DATE, channel TEXT, spend_usd INT", 1000),
    ]
    out: dict[str, int] = {}
    for tbl, cols_ddl, nrows in decoys:
        cur.execute(f"CREATE TABLE {tbl} ({cols_ddl})")
        col_parts = [c.strip().split() for c in cols_ddl.split(",")]
        exprs = []
        for idx, (_, ctype) in enumerate(col_parts):
            ct = ctype.upper()
            if "INT" in ct:
                exprs.append(f"(g + {idx * 10 + cfg.seed})")
            elif "NUMERIC" in ct:
                exprs.append("1.05")
            elif "DATE" in ct:
                exprs.append("DATE '2025-01-01' + (g % 300)")
            else:
                exprs.append(f"'val_' || (g % 20)::text")
        cur.execute(f"INSERT INTO {tbl} SELECT {', '.join(exprs)} FROM generate_series(1, {nrows}) AS g")
        out[tbl] = nrows
    return out


def _create_indexes_and_grants(cur: psycopg.Cursor[Any], ro_user: str) -> None:
    cur.execute(
        """
        CREATE INDEX idx_dim_acct_hist_acct_dates ON prod.dim_account_history (account_id, valid_from, valid_to);
        CREATE INDEX idx_dim_acct_hist_seg_dates ON prod.dim_account_history (segment, valid_from, valid_to);
        CREATE INDEX idx_fct_leads_created_date ON prod.fct_leads (created_date, segment);
        CREATE INDEX idx_fct_leads_date_region ON prod.fct_leads (created_date, region);
        CREATE INDEX idx_fct_leads_acct ON prod.fct_leads (account_id);
        CREATE INDEX idx_fct_invoices_month_status_acct ON prod.fct_invoices (billing_month, status, account_id);
        CREATE INDEX idx_fct_invoices_acct_status_month ON prod.fct_invoices (account_id, status, billing_month);
        CREATE INDEX idx_fct_subs_status ON prod.fct_subscriptions (status);
        CREATE INDEX idx_fct_subs_acct ON prod.fct_subscriptions (account_id, status);
        CREATE INDEX idx_fct_addons_sub_active ON prod.fct_subscription_addons (subscription_id, is_active);
        CREATE INDEX idx_fct_events_month_acct ON prod.fct_product_events (event_month, account_id, event_id);
        CREATE INDEX idx_fct_events_month_type_date ON prod.fct_product_events (event_month, event_type, event_date);
        CREATE INDEX idx_gtm_calls_date_seg_out ON gtm.call_transcripts (call_date, segment, deal_outcome);
        CREATE INDEX idx_ops_slack_channel_posted ON ops.slack_messages (channel, posted_at);
        CREATE INDEX idx_ops_slack_body_fts ON ops.slack_messages USING gin (to_tsvector('english', body));

        COMMENT ON TABLE prod.fct_subscriptions IS 'Subscription lifecycle records.';
        COMMENT ON COLUMN prod.fct_subscriptions.ended_at IS 'Exclusive end date; NULL while the subscription is still running.';
        """
    )
    for schema in ("prod", "raw", "staging", "legacy", "ops", "gtm", "archive"):
        cur.execute(f"GRANT USAGE ON SCHEMA {schema} TO {ro_user}")
        cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO {ro_user}")
        cur.execute(f"ALTER DEFAULT PRIVILEGES IN SCHEMA {schema} GRANT SELECT ON TABLES TO {ro_user}")
    # Production DBA guardrail: cap per-query parallel workers for the read-only analyst role
    # so bad unpruned sequential scans don't saturate all CPU cores (good indexed/rollup plans stay <150ms,
    # and concurrent independent queries still parallelize cleanly across connections).
    cur.execute(f"ALTER ROLE {ro_user} SET max_parallel_workers_per_gather = 0")


def _populate_oltp_database(
    db_dsn: str,
    oltp_cfg: WorldConfig,
    rw_user: str,
) -> dict[str, Any]:
    """Populate a writable OLTP/ETL warehouse inside an existing empty PostgreSQL database."""
    rng_np = np.random.default_rng(oltp_cfg.seed)
    rng_py = random.Random(oltp_cfg.seed + 505)
    stats: dict[str, Any] = {"seed": oltp_cfg.seed, "db_name": oltp_cfg.db_name, "tables": {}}

    with psycopg.connect(db_dsn, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute("SET synchronous_commit = off")
            cur.execute("SET work_mem = '128MB'")
            cur.execute("SET maintenance_work_mem = '256MB'")

            for schema in ("prod", "raw", "staging", "legacy", "ops", "gtm", "archive"):
                cur.execute(f"CREATE SCHEMA {schema}")

            _create_ddl(cur)
            # Extend prod.dim_accounts with credit balance and create OLTP/staging tables
            cur.execute(
                """
                ALTER TABLE prod.dim_accounts
                    ADD COLUMN credit_balance_usd_cents BIGINT NOT NULL DEFAULT 0;

                CREATE TABLE prod.fct_credit_memos (
                    memo_id          BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                    request_id       INTEGER UNIQUE NOT NULL,
                    account_id       INTEGER NOT NULL REFERENCES prod.dim_accounts(account_id),
                    amount_usd_cents BIGINT NOT NULL CHECK (amount_usd_cents > 0),
                    reason           TEXT NOT NULL,
                    issued_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE staging.incoming_plan_upgrades (
                    upgrade_id          INTEGER PRIMARY KEY,
                    subscription_id     INTEGER NOT NULL,
                    new_plan            TEXT NOT NULL,
                    new_mrr_usd         NUMERIC(12,2) NOT NULL,
                    proration_usd_cents BIGINT NOT NULL,
                    effective_date      DATE NOT NULL,
                    status              TEXT NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending', 'applied', 'rejected'))
                );

                CREATE TABLE staging.incoming_webhook_events (
                    webhook_id      INTEGER PRIMARY KEY,
                    subscription_id INTEGER NOT NULL,
                    event_ts        TIMESTAMP NOT NULL,
                    event_seq       INTEGER NOT NULL,
                    new_status      TEXT NOT NULL,
                    payload_note    TEXT NOT NULL
                );

                CREATE TABLE ops.webhook_state (
                    subscription_id INTEGER PRIMARY KEY,
                    current_status  TEXT NOT NULL,
                    last_event_ts   TIMESTAMP NOT NULL,
                    last_event_seq  INTEGER NOT NULL,
                    updated_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE staging.incoming_account_changes (
                    change_id      INTEGER PRIMARY KEY,
                    account_id     INTEGER NOT NULL REFERENCES prod.dim_accounts(account_id),
                    new_segment    TEXT NOT NULL,
                    new_plan_tier  TEXT NOT NULL,
                    effective_date DATE NOT NULL
                );

                CREATE TABLE staging.raw_partner_invoices_dirty (
                    raw_row_id       INTEGER PRIMARY KEY,
                    invoice_id       BIGINT NOT NULL,
                    account_id       INTEGER NOT NULL,
                    billing_month    DATE NOT NULL,
                    issued_at        DATE NOT NULL,
                    currency         TEXT NOT NULL,
                    amount_cents     BIGINT NOT NULL,
                    amount_usd_cents BIGINT,
                    status           TEXT NOT NULL,
                    memo             TEXT NOT NULL
                );

                CREATE TABLE ops.data_quality_quarantine (
                    quarantine_id  BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                    source_table   TEXT NOT NULL,
                    source_row_id  INTEGER NOT NULL,
                    reason         TEXT NOT NULL,
                    raw_payload    JSONB NOT NULL,
                    quarantined_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE (source_table, source_row_id),
                    CONSTRAINT chk_dq_source_table CHECK (source_table IN (
                        'staging.incoming_plan_upgrades',
                        'staging.incoming_webhook_events',
                        'staging.incoming_account_changes',
                        'staging.raw_partner_invoices_dirty',
                        'staging.sla_credit_requests'
                    )),
                    CONSTRAINT chk_dq_partner_invoice_reason CHECK (
                        source_table <> 'staging.raw_partner_invoices_dirty'
                        OR reason IN ('orphan_account', 'invalid_status', 'unsupported_currency', 'non_positive_amount', 'duplicate_invoice_id')
                    )
                );

                CREATE TABLE ops.billing_audit_log (
                    audit_id         BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                    entity_type      TEXT NOT NULL
                        CHECK (entity_type IN ('subscription', 'credit_memo', 'invoice', 'account')),
                    entity_id        INTEGER NOT NULL,
                    action           TEXT NOT NULL
                        CHECK (action IN ('plan_upgrade', 'plan_downgrade', 'sla_credit_issued', 'credit_reversed', 'invoice_voided', 'account_reclassified')),
                    amount_usd_cents BIGINT,
                    note             TEXT,
                    created_at       TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE staging.sla_credit_requests (
                    request_id       INTEGER PRIMARY KEY,
                    account_id       INTEGER NOT NULL REFERENCES prod.dim_accounts(account_id),
                    credit_usd_cents BIGINT NOT NULL,
                    approved         BOOLEAN NOT NULL,
                    incident_ref     TEXT NOT NULL,
                    requested_at     TIMESTAMP NOT NULL
                );

                CREATE TABLE ops.remediation_queue (
                    remediation_id INTEGER PRIMARY KEY,
                    action_type    TEXT NOT NULL,
                    target_id      INTEGER NOT NULL,
                    detail         TEXT NOT NULL,
                    status         TEXT NOT NULL DEFAULT 'pending'
                );

                COMMENT ON TABLE ops.billing_audit_log IS 'Audit trail of billing mutations.';
                COMMENT ON TABLE ops.data_quality_quarantine IS 'Rejected staging records.';
                COMMENT ON COLUMN prod.fct_invoices.memo IS
                    'Line description. System-generated prefixes: Invoice # (subscription billing), Partner billing batch (partner feed), plan_upgrade_<upgrade_id> (upgrade proration).';
                """
            )
            conn.commit()

            acct_meta = _populate_accounts(cur, oltp_cfg, rng_np)
            stats["tables"]["prod.dim_accounts"] = oltp_cfg.n_accounts
            stats["tables"]["prod.dim_account_history"] = _populate_account_history(cur, oltp_cfg, acct_meta)
            sub_meta = _populate_subscriptions(cur, oltp_cfg, rng_np, acct_meta)
            stats["tables"]["prod.fct_subscriptions"] = sub_meta["n_subs"]
            stats["tables"]["prod.fct_subscription_addons"] = sub_meta["n_addons"]
            stats["tables"].update(_populate_leads(cur, oltp_cfg, rng_np, acct_meta))
            stats["tables"]["prod.fct_ad_spend"] = _populate_ad_spend(cur, oltp_cfg, rng_np)
            stats["tables"].update(_populate_invoices(cur, oltp_cfg, rng_np, acct_meta))
            # Enforce production FK & CHECK constraints on prod.fct_invoices (NOT VALID keeps legacy $0 sandbox
            # rows intact while rejecting any new INSERT/UPDATE with amount_usd_cents <= 0!)
            cur.execute(
                """
                ALTER TABLE prod.fct_invoices
                    ADD CONSTRAINT fk_fct_invoices_account
                        FOREIGN KEY (account_id) REFERENCES prod.dim_accounts(account_id),
                    ADD CONSTRAINT chk_fct_invoices_status
                        CHECK (status IN ('paid', 'open', 'void', 'refunded')),
                    ADD CONSTRAINT chk_fct_invoices_amount_pos
                        CHECK (amount_usd_cents > 0) NOT VALID;
                """
            )
            stats["tables"].update(_populate_events_sql(cur, oltp_cfg))
            stats["tables"].update(_populate_unstructured(cur, oltp_cfg, rng_py, acct_meta))
            stats["tables"].update(_populate_decoys(cur, oltp_cfg))
            conn.commit()

            # Intentionally corrupt August 2026 in prod.agg_daily_product_usage (using raw COUNT(*) instead of
            # COUNT(DISTINCT event_id)) so rw_etl_aug_dedup_backfill performs a genuine dedup + backfill repair!
            cur.execute(
                """
                DELETE FROM prod.agg_daily_product_usage
                WHERE event_date >= DATE '2026-08-01' AND event_date < DATE '2026-09-01';

                INSERT INTO prod.agg_daily_product_usage (event_date, event_type, dedup_event_count, active_accounts)
                SELECT
                    event_date,
                    event_type,
                    COUNT(*)::bigint AS dedup_event_count,
                    COUNT(DISTINCT account_id)::int AS active_accounts
                FROM prod.fct_product_events_2026_08
                GROUP BY 1, 2;
                """
            )

            # Populate the 6 operational staging/queue tables deterministically
            oltp_stats = _populate_oltp_staging(cur, oltp_cfg, rng_py)
            stats["tables"].update(oltp_stats)
            # Attach identity-style sequence default to prod.fct_invoices.invoice_id so inserts can omit or supply invoice_id
            cur.execute(
                """
                CREATE SEQUENCE prod.fct_invoices_invoice_id_seq;
                SELECT setval('prod.fct_invoices_invoice_id_seq', COALESCE((SELECT MAX(invoice_id) FROM prod.fct_invoices), 0) + 10000, false);
                ALTER TABLE prod.fct_invoices ALTER COLUMN invoice_id SET DEFAULT nextval('prod.fct_invoices_invoice_id_seq');
                ALTER SEQUENCE prod.fct_invoices_invoice_id_seq OWNED BY prod.fct_invoices.invoice_id;
                """
            )
            conn.commit()

            # Indexes + RW grants
            _create_indexes_and_grants(cur, rw_user)
            for schema in ("prod", "raw", "staging", "legacy", "ops", "gtm", "archive"):
                cur.execute(f"GRANT ALL PRIVILEGES ON SCHEMA {schema} TO {rw_user}")
                cur.execute(f"GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA {schema} TO {rw_user}")
                cur.execute(f"GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA {schema} TO {rw_user}")
                cur.execute(f"ALTER DEFAULT PRIVILEGES IN SCHEMA {schema} GRANT ALL PRIVILEGES ON TABLES TO {rw_user}")
                cur.execute(f"ALTER DEFAULT PRIVILEGES IN SCHEMA {schema} GRANT ALL PRIVILEGES ON SEQUENCES TO {rw_user}")
                # Transfer ownership of tables so analyst_rw can run ALTER TABLE / CREATE INDEX / VACUUM ANALYZE
                cur.execute(
                    """
                    SELECT tablename FROM pg_tables WHERE schemaname = %s
                    """,
                    (schema,),
                )
                for (tname,) in cur.fetchall():
                    cur.execute(
                        pgsql.SQL("ALTER TABLE {}.{} OWNER TO {}").format(
                            pgsql.Identifier(schema),
                            pgsql.Identifier(tname),
                            pgsql.Identifier(rw_user),
                        )
                    )
            cur.execute(f"ALTER ROLE {rw_user} SET max_parallel_workers_per_gather = 0")
            conn.commit()

        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("VACUUM ANALYZE")

    from .governance_seed import setup_governance_schema

    gov_stats = setup_governance_schema(db_dsn, oltp_cfg)
    stats["tables"].update(gov_stats)
    return stats


def build_oltp_template_warehouse(
    cfg: WorldConfig,
    *,
    admin_dsn: str = "dbname=postgres user=postgres",
    rw_user: str = "analyst_rw",
    rw_password: str = "asbench_readwrite_pw",
    verbose: bool = True,
) -> dict[str, Any]:
    """Build compact writable OLTP/ETL template database (`asbench_oltp_tpl`) for non-CoW fallback."""
    t0 = time.monotonic()
    tpl_db = cfg.oltp_template_db
    _ensure_database_and_roles(admin_dsn, tpl_db, rw_user, rw_password)

    db_dsn = admin_dsn.replace("dbname=postgres", f"dbname={tpl_db}")
    if f"dbname={tpl_db}" not in db_dsn:
        db_dsn = f"{admin_dsn} dbname={tpl_db}"

    # Build a compact copy of WorldConfig for fast per-rollout template cloning
    oltp_cfg = WorldConfig(
        **{
            **cfg.to_dict(),
            "db_name": tpl_db,
            "events_per_month": cfg.oltp_events_per_month,
            "raw_web_events": 10_000,
        }
    )

    stats = _populate_oltp_database(db_dsn, oltp_cfg, rw_user)
    stats["build_seconds"] = round(time.monotonic() - t0, 2)
    if verbose:
        print(f"[world] OLTP template `{tpl_db}` ready in {stats['build_seconds']}s")
    return stats


def build_cow_oltp_base(
    cfg: WorldConfig,
    *,
    base_dir: str = "/var/tmp/asbench_pg_cow/base",
    rw_user: str = "analyst_rw",
    rw_password: str = "asbench_readwrite_pw",
    verbose: bool = True,
) -> dict[str, Any]:
    """Build the FULL-scale (~15M-row) stock PostgreSQL 16 base PGDATA for block-level XFS/Btrfs reflink CoW branching.

    100% open-source stock PostgreSQL + Linux kernel XFS `reflink=1` / Btrfs (zero proprietary databases).
    Once sealed, every writable task rollout forks the FULL ~15M-row database in ~150 ms O(1).
    """
    from pathlib import Path

    from ..engines.postgres import init_cow_base_pgdata, seal_cow_base_pgdata

    t0 = time.monotonic()
    if verbose:
        print(
            f"[world] building FULL-scale reflink CoW base PGDATA at `{base_dir}` "
            f"(seed={cfg.seed}, events/mo={cfg.events_per_month:,}, raw_web={cfg.raw_web_events:,})..."
        )
    base_path, sock_dir = init_cow_base_pgdata(Path(base_dir))
    admin_dsn = f"host={sock_dir} dbname=postgres user=ubuntu"
    try:
        _ensure_database_and_roles(admin_dsn, cfg.db_name, rw_user, rw_password)
        db_dsn = f"host={sock_dir} dbname={cfg.db_name} user=ubuntu"
        stats = _populate_oltp_database(db_dsn, cfg, rw_user)
    finally:
        seal_cow_base_pgdata(base_path, sock_dir, cfg.db_name)

    stats["base_dir"] = base_dir
    stats["build_seconds"] = round(time.monotonic() - t0, 2)
    if verbose:
        print(f"[world] FULL-scale reflink CoW base `{base_dir}` sealed in {stats['build_seconds']}s")
    return stats


def _populate_oltp_staging(
    cur: psycopg.Cursor[Any],
    cfg: WorldConfig,
    rng: random.Random,
) -> dict[str, int]:
    """Populate realistic staging, webhook, DQ, credit-memo, and remediation datasets."""
    out: dict[str, int] = {}

    # 1. staging.incoming_plan_upgrades: 220 valid active non-internal subs + 30 invalid rows (250 total)
    cur.execute(
        """
        SELECT s.subscription_id, s.plan, s.mrr_usd
        FROM prod.fct_subscriptions s
        JOIN prod.dim_accounts a ON a.account_id = s.account_id
        WHERE s.status = 'active'
          AND a.is_internal = FALSE
          AND a.plan_tier != 'free_sandbox'
          AND s.mrr_usd > 0
        ORDER BY s.subscription_id
        LIMIT 230
        """
    )
    valid_subs = cur.fetchall()
    cur.execute(
        """
        SELECT subscription_id, mrr_usd FROM prod.fct_subscriptions
        WHERE status = 'canceled'
        ORDER BY subscription_id LIMIT 10
        """
    )
    canceled_subs = [(int(r[0]), float(r[1])) for r in cur.fetchall()]

    # Dedicated RNG so staging row order is reproducible without perturbing other draws.
    stage_rng = random.Random(cfg.seed + 7_301)

    def _upgrade_plan(k: int) -> str:
        return "business" if k % 3 == 0 else "enterprise_plus"

    upgrade_specs: list[tuple[int, str, float, int]] = []
    for idx, (sub_id, _plan, mrr) in enumerate(valid_subs[:220], start=1):
        new_mrr = round(float(mrr) + 500.0 + ((idx % 20) * 25.0), 2)
        pror_cents = int(round((new_mrr - float(mrr)) * 50))  # half-month proration in cents
        upgrade_specs.append((int(sub_id), _upgrade_plan(idx), new_mrr, pror_cents))
    # 30 invalid rows: 10 nonexistent subs, 10 non-positive MRR or proration on active subs, 10 canceled subs
    for i in range(10):
        base_mrr = (950.0, 1400.0, 2000.0, 2500.0, 4000.0)[i % 5]
        new_mrr = round(base_mrr + 500.0 + ((i * 7) % 20) * 25.0, 2)
        upgrade_specs.append(
            (cfg.n_subscriptions + 113 + 41 * i, _upgrade_plan(i), new_mrr, int(round((new_mrr - base_mrr) * 50)))
        )
    for i in range(10):
        mrr = float(valid_subs[220 + i][2])
        if i % 2 == 0:
            bad_mrr = 0.0 if i == 4 else round(-(150.0 + 25.0 * i), 2)
            bad_pror = 25000 + 1250 * i
        else:
            bad_mrr = round(mrr + 500.0 + 25.0 * i, 2)
            bad_pror = 0 if i % 4 == 1 else -(2500 + 500 * i)
        upgrade_specs.append((int(valid_subs[220 + i][0]), _upgrade_plan(i + 1), bad_mrr, bad_pror))
    for i, (sub_id, mrr) in enumerate(canceled_subs):
        new_mrr = round(mrr + 500.0 + ((i * 3) % 20) * 25.0, 2)
        upgrade_specs.append((sub_id, _upgrade_plan(i + 2), new_mrr, int(round((new_mrr - mrr) * 50))))
    stage_rng.shuffle(upgrade_specs)
    upgrade_rows: list[tuple[Any, ...]] = [
        (uid, sub_id, plan, new_mrr, pror, "2026-10-01", "pending")
        for uid, (sub_id, plan, new_mrr, pror) in enumerate(upgrade_specs, start=1)
    ]
    _copy_rows(
        cur,
        "staging.incoming_plan_upgrades",
        ["upgrade_id", "subscription_id", "new_plan", "new_mrr_usd", "proration_usd_cents", "effective_date", "status"],
        upgrade_rows,
    )
    out["staging.incoming_plan_upgrades"] = len(upgrade_rows)

    # 2. staging.incoming_webhook_events + pre-seeded ops.webhook_state (out-of-order, replays, stale-vs-state)
    cur.execute("SELECT subscription_id FROM prod.fct_subscriptions ORDER BY subscription_id LIMIT 40 OFFSET 200")
    wh_subs = [int(r[0]) for r in cur.fetchall()]
    # Pre-seed 15 subscriptions in ops.webhook_state:
    # - First 10 have NEWER timestamp (2026-09-25 12:00:00) than all incoming events -> MUST NOT be overwritten!
    # - Next 5 have OLDER timestamp (2026-09-10 08:00:00) -> SHOULD be advanced by incoming events!
    seed_state_rows: list[tuple[Any, ...]] = []
    for sub_id in wh_subs[:10]:
        seed_state_rows.append((sub_id, "active", "2026-09-25 12:00:00", 5, "2026-09-25 12:00:01"))
    for sub_id in wh_subs[10:15]:
        seed_state_rows.append((sub_id, "past_due", "2026-09-10 08:00:00", 1, "2026-09-10 08:00:05"))
    _copy_rows(
        cur,
        "ops.webhook_state",
        ["subscription_id", "current_status", "last_event_ts", "last_event_seq", "updated_at"],
        seed_state_rows,
    )
    out["ops.webhook_state"] = len(seed_state_rows)

    wh_events: list[tuple[Any, ...]] = []
    wid = 1
    statuses_cycle = ["past_due", "active", "canceled", "active"]

    def _wh_note(evt: int) -> str:
        return f"customer.subscription.updated (evt_{evt:06d})"

    for s_idx, sub_id in enumerate(wh_subs):
        if s_idx < 10:
            # Stale events older than ops.webhook_state (2026-09-25 12:00:00)
            wh_events.append((wid, sub_id, "2026-09-20 10:00:00", 1, "past_due", _wh_note(wid)))
            wid += 1
            wh_events.append((wid, sub_id, "2026-09-25 12:00:00", 3, "canceled", _wh_note(wid)))
            wid += 1
        else:
            # Out-of-order arrivals + same-timestamp event_seq tie-break + exact duplicate replay
            final_st = statuses_cycle[s_idx % len(statuses_cycle)]
            ts_early = f"2026-09-15 {8 + (s_idx % 10):02d}:00:00"
            ts_mid = f"2026-09-18 {8 + (s_idx % 10):02d}:30:00"
            ts_late = f"2026-09-22 {9 + (s_idx % 10):02d}:15:00"
            # Intentionally insert late event BEFORE early event, plus a tie-break seq=2 vs seq=1, plus a replay
            wh_events.append((wid, sub_id, ts_late, 1, "past_due", _wh_note(wid)))
            wid += 1
            wh_events.append((wid, sub_id, ts_early, 1, "canceled", _wh_note(wid)))
            wid += 1
            winning_evt = wid
            wh_events.append((wid, sub_id, ts_late, 2, final_st, _wh_note(winning_evt)))
            wid += 1
            wh_events.append((wid, sub_id, ts_mid, 1, "active", _wh_note(wid)))
            wid += 1
            # Provider replay redelivers the identical event payload
            wh_events.append((wid, sub_id, ts_late, 2, final_st, _wh_note(winning_evt)))
            wid += 1
    _copy_rows(
        cur,
        "staging.incoming_webhook_events",
        ["webhook_id", "subscription_id", "event_ts", "event_seq", "new_status", "payload_note"],
        wh_events,
    )
    out["staging.incoming_webhook_events"] = len(wh_events)

    # 3. staging.incoming_account_changes:
    #    - 10 multi-event CDC backlog accounts (TWO sequential changes: 2026-09-15 then 2026-10-01!)
    #    - 35 single-change accounts (on 2026-10-01)
    #    - 35 unchanged no-op rows (identical to current segment & plan_tier)
    cur.execute(
        """
        SELECT account_id, segment, plan_tier
        FROM prod.dim_accounts
        WHERE is_internal = FALSE AND plan_tier != 'free_sandbox'
        ORDER BY account_id
        LIMIT 80 OFFSET 500
        """
    )
    chg_accts = cur.fetchall()
    chg_rows: list[tuple[Any, ...]] = []
    cid = 1
    for idx, (aid, seg, tier) in enumerate(chg_accts, start=1):
        if idx <= 10:
            # Multi-event CDC catch-up: TWO sequential changes for the same account!
            if seg == "smb":
                s1, t1, s2, t2 = "mid_market", "business", "enterprise", "enterprise_plus"
            elif seg == "mid_market":
                s1, t1, s2, t2 = "mid_market", "starter", "enterprise", "enterprise_plus"
            else:
                alt = "business" if tier == "enterprise_plus" else "enterprise_plus"
                s1, t1, s2, t2 = "enterprise", alt, "mid_market", "business"
            chg_rows.append((cid, int(aid), s1, t1, "2026-09-15"))
            cid += 1
            chg_rows.append((cid, int(aid), s2, t2, "2026-10-01"))
            cid += 1
        elif idx <= 45:
            # Genuine single segment/tier change
            if seg == "smb":
                nseg, ntier = "mid_market", "business"
            elif seg == "mid_market":
                nseg, ntier = "enterprise", "enterprise_plus"
            else:
                nseg, ntier = "enterprise", ("business" if tier == "enterprise_plus" else "enterprise_plus")
            chg_rows.append((cid, int(aid), nseg, ntier, "2026-10-01"))
            cid += 1
        else:
            # No-op (identical to current segment & plan_tier!)
            chg_rows.append((cid, int(aid), seg, tier, "2026-10-01"))
            cid += 1
    _copy_rows(
        cur,
        "staging.incoming_account_changes",
        ["change_id", "account_id", "new_segment", "new_plan_tier", "effective_date"],
        chg_rows,
    )
    out["staging.incoming_account_changes"] = len(chg_rows)

    # 4. staging.raw_partner_invoices_dirty (300 rows total):
    #    180 clean USD + 50 clean EUR/GBP (with NULL amount_usd_cents needing FX conversion!)
    #    + 15 unsupported currency (JPY) + 15 orphan + 15 invalid_status + 10 non_positive + 15 duplicate_invoice_id
    cur.execute("SELECT COALESCE(MAX(invoice_id), 0) FROM prod.fct_invoices")
    base_inv_id = int(cur.fetchone()[0]) + 1000
    cur.execute(
        """
        SELECT account_id FROM prod.dim_accounts
        WHERE is_internal = FALSE AND plan_tier != 'free_sandbox'
        ORDER BY account_id LIMIT 280 OFFSET 900
        """
    )
    partner_accts = [int(r[0]) for r in cur.fetchall()]
    # Unique invoice lines: [account_id, currency, amount_cents, amount_usd_cents, status]
    partner_lines: list[list[Any]] = []
    for i in range(180):
        amt = 120000 + (i % 30) * 5000
        partner_lines.append([partner_accts[i], "USD", amt, amt, "paid"])
    # EUR/GBP lines arrive without amount_usd_cents (converted at warehouse FX rates on load)
    for i in range(50):
        partner_lines.append([partner_accts[180 + i], "EUR" if i % 2 == 0 else "GBP", 100000 + (i % 15) * 10000, None, "paid"])
    for i in range(15):
        partner_lines.append([partner_accts[230 + i], "JPY", 110000 + ((i * 7) % 15) * 10000, None, "paid"])
    # account_ids beyond prod.dim_accounts (orphans)
    for i in range(15):
        amt = 90000 + ((i * 11) % 30) * 5000
        partner_lines.append([cfg.n_accounts + 211 + 53 * i, "USD", amt, amt, "paid"])
    for i in range(15):
        amt = 80000 + ((i * 13) % 30) * 5000
        partner_lines.append([partner_accts[245 + i], "USD", amt, amt, "partially_refunded" if i % 2 == 0 else "chargeback_pending"])
    for i in range(10):
        bad_amt = 0 if i < 3 else -15000 * (i - 2)
        partner_lines.append([partner_accts[260 + i], "USD", bad_amt, bad_amt, "paid"])
    dup_sources = list(range(15))
    for line in partner_lines:
        line.append(f"2026-09-{stage_rng.randint(16, 22):02d}")

    line_order = list(range(len(partner_lines)))
    stage_rng.shuffle(line_order)
    line_inv: dict[int, tuple[int, str]] = {
        src: (base_inv_id + pos, f"Partner billing batch 2026-09 #{pos + 1:03d}")
        for pos, src in enumerate(line_order)
    }
    # Feed rows: every unique line once plus exact replays of 15 lines (duplicate invoice_id)
    feed_srcs = line_order + dup_sources
    stage_rng.shuffle(feed_srcs)
    dirty_rows: list[tuple[Any, ...]] = []
    for rid, src in enumerate(feed_srcs, start=1):
        acct, cur_code, amt, usd, st, issued = partner_lines[src]
        inv_id, memo = line_inv[src]
        dirty_rows.append((rid, inv_id, acct, "2026-09-01", issued, cur_code, amt, usd, st, memo))
    _copy_rows(
        cur,
        "staging.raw_partner_invoices_dirty",
        [
            "raw_row_id", "invoice_id", "account_id", "billing_month", "issued_at",
            "currency", "amount_cents", "amount_usd_cents", "status", "memo",
        ],
        dirty_rows,
    )
    out["staging.raw_partner_invoices_dirty"] = len(dirty_rows)

    # 5. staging.sla_credit_requests (realistic cumulative $1,000 / 100,000-cent per-account incident cap!):
    #    - 24 single-request approved new accounts (50k-80k cents)
    #    - 6 multi-request approved accounts (65k + 60k -> capped at 65k + 35k = 100k!)
    #    - 8 already-credited accounts (70k pre-issued); 4 of them ALSO have a second approved 50k request (-> capped at 30k!)
    #    - 10 unapproved requests (approved = FALSE)
    cur.execute(
        """
        SELECT account_id FROM prod.dim_accounts
        WHERE segment = 'enterprise' AND is_internal = FALSE AND plan_tier != 'free_sandbox'
        ORDER BY account_id LIMIT 50 OFFSET 100
        """
    )
    sla_accts = [int(r[0]) for r in cur.fetchall()]
    sla_rows: list[tuple[Any, ...]] = []
    pre_memos: list[tuple[Any, ...]] = []
    pre_audits: list[tuple[Any, ...]] = []
    req_id = 1
    # 1..24: single-request approved new accounts
    for i in range(24):
        aid = sla_accts[i]
        amt = 50000 + (i % 4) * 10000  # 50k..80k
        sla_rows.append((req_id, aid, amt, True, "INC-2026-09-PY25", "2026-09-24 14:00:00"))
        req_id += 1
    # 25..30 (6 accounts): TWO approved requests each (65k + 60k -> cap 100k -> second gets 35k!)
    for i in range(24, 30):
        aid = sla_accts[i]
        sla_rows.append((req_id, aid, 65000, True, "INC-2026-09-PY25", "2026-09-24 14:05:00"))
        req_id += 1
        sla_rows.append((req_id, aid, 60000, True, "INC-2026-09-PY25", "2026-09-24 16:30:00"))
        req_id += 1
    # 31..38 (8 accounts): pre-credited 70k in batch 1; first 4 ALSO have a new 50k follow-up request (-> cap 30k!)
    for j, i in enumerate(range(30, 38)):
        aid = sla_accts[i]
        sla_rows.append((req_id, aid, 70000, True, "INC-2026-09-PY25", "2026-09-24 12:00:00"))
        pre_memos.append((req_id, aid, 70000, "SLA latency credit INC-2026-09-PY25", "2026-09-25 09:00:00"))
        pre_audits.append(("credit_memo", req_id, "sla_credit_issued", 70000, "INC-2026-09-PY25", "2026-09-25 09:00:00"))
        cur.execute(
            "UPDATE prod.dim_accounts SET credit_balance_usd_cents = credit_balance_usd_cents + %s WHERE account_id = %s",
            (70000, aid),
        )
        req_id += 1
        if j < 4:
            sla_rows.append((req_id, aid, 50000, True, "INC-2026-09-PY25", "2026-09-26 10:00:00"))
            req_id += 1
    # 39..48 (10 accounts): unapproved requests
    for i in range(38, 48):
        aid = sla_accts[i]
        sla_rows.append((req_id, aid, 60000, False, "INC-2026-09-PY25", "2026-09-24 15:00:00"))
        req_id += 1
    _copy_rows(
        cur,
        "staging.sla_credit_requests",
        ["request_id", "account_id", "credit_usd_cents", "approved", "incident_ref", "requested_at"],
        sla_rows,
    )
    _copy_rows(
        cur,
        "prod.fct_credit_memos",
        ["request_id", "account_id", "amount_usd_cents", "reason", "issued_at"],
        pre_memos,
    )
    _copy_rows(
        cur,
        "ops.billing_audit_log",
        ["entity_type", "entity_id", "action", "amount_usd_cents", "note", "created_at"],
        pre_audits,
    )
    out["staging.sla_credit_requests"] = len(sla_rows)

    # 6. ops.remediation_queue: 15 newly discovered internal enterprise accounts + 40 duplicate Q3 paid invoices
    cur.execute(
        """
        SELECT DISTINCT i.account_id
        FROM prod.fct_invoices i
        JOIN prod.dim_accounts a ON a.account_id = i.account_id
        WHERE a.segment = 'enterprise' AND a.is_internal = FALSE AND a.plan_tier != 'free_sandbox'
          AND i.status = 'paid'
          AND i.billing_month >= DATE '2026-07-01' AND i.billing_month <= DATE '2026-09-01'
        ORDER BY i.account_id
        LIMIT 15
        """
    )
    rem_accts = [int(r[0]) for r in cur.fetchall()]
    cur.execute(
        """
        SELECT i.invoice_id
        FROM prod.fct_invoices i
        JOIN prod.dim_accounts a ON a.account_id = i.account_id
        WHERE a.is_internal = FALSE AND a.plan_tier != 'free_sandbox'
          AND i.status = 'paid'
          AND i.billing_month >= DATE '2026-07-01' AND i.billing_month <= DATE '2026-09-01'
          AND i.account_id <> ALL(%s)
        ORDER BY i.invoice_id
        LIMIT 40
        """,
        (rem_accts,),
    )
    rem_invs = [int(r[0]) for r in cur.fetchall()]
    rem_rows: list[tuple[Any, ...]] = []
    q_id = 1
    for aid in rem_accts:
        rem_rows.append((q_id, "mark_internal_account", aid, "QA load-test org misclassified as external", "pending"))
        q_id += 1
    for inv_id in rem_invs:
        rem_rows.append((q_id, "void_duplicate_invoice", inv_id, "Duplicate Stripe chargeback replay in Q3", "pending"))
        q_id += 1
    _copy_rows(
        cur,
        "ops.remediation_queue",
        ["remediation_id", "action_type", "target_id", "detail", "status"],
        rem_rows,
    )
    out["ops.remediation_queue"] = len(rem_rows)
    return out
