"""Deterministic PostgreSQL 16 lowest-layer governance fixtures (RBAC, RLS, CLS, OBO).

Seeds the roles, views, commercial contracts, billing disputes, org-hierarchy team
assignments, compliance audit ledger, and dbt migration schema used by Shift 1E
(`shift1e_governance`).

Design invariants:
- 100% deterministic from `cfg.seed` and 100% idempotent (safe to re-run).
- Grants `BYPASSRLS` to `analyst_ro` and `analyst_rw` so all 30 existing Shift 1A-1D
  tasks see zero query-plan overhead and zero behavioral regressions.
- All governance test roles are `NOBYPASSRLS` (except one planted `BYPASSRLS` audit bug
  on `user_bi_bot` for the RBAC privilege audit task).
"""

from __future__ import annotations

import hashlib
import random
from typing import Any

import psycopg
from psycopg import sql as pgsql

from .config import WorldConfig

OBO_USER = "role_emea_obo"
OBO_PASSWORD = "asbench_obo_pw"
GOV_LOGIN_PASSWORD = "asbench_gov_pw"


def _ensure_role(
    cur: psycopg.Cursor[Any],
    role: str,
    *,
    login: bool = False,
    password: str | None = None,
    inherit: bool = True,
    bypassrls: bool = False,
) -> None:
    cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,))
    opts: list[pgsql.Composable] = [
        pgsql.SQL("LOGIN" if login else "NOLOGIN"),
        pgsql.SQL("INHERIT" if inherit else "NOINHERIT"),
        pgsql.SQL("BYPASSRLS" if bypassrls else "NOBYPASSRLS"),
    ]
    if login and password is not None:
        opts.append(pgsql.SQL("PASSWORD {}").format(pgsql.Literal(password)))
    if cur.fetchone() is None:
        cur.execute(
            pgsql.SQL("CREATE ROLE {} WITH ").format(pgsql.Identifier(role))
            + pgsql.SQL(" ").join(opts)
        )
    else:
        cur.execute(
            pgsql.SQL("ALTER ROLE {} WITH ").format(pgsql.Identifier(role))
            + pgsql.SQL(" ").join(opts)
        )


def setup_governance_schema(db_dsn: str, cfg: WorldConfig) -> dict[str, Any]:
    """Idempotently seed all lowest-layer Postgres governance fixtures in `db_dsn`."""
    stats: dict[str, Any] = {}
    with psycopg.connect(db_dsn, autocommit=False) as conn:
        with conn.cursor() as cur:
            # 1. Ensure existing benchmark service roles bypass RLS so Shift 1A-1D stay untouched
            for svc_role in ("analyst_ro", "analyst_rw"):
                cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (svc_role,))
                if cur.fetchone() is not None:
                    cur.execute(
                        pgsql.SQL("ALTER ROLE {} BYPASSRLS").format(pgsql.Identifier(svc_role))
                    )

            # 2. Create governance roles
            for r in (
                "role_emea_analyst",
                "role_na_analyst",
                "role_scoped_analyst",
                "role_emea_ops",
                "role_exec",
                "role_emea_manager",
                "role_analyst_intern",
                "grp_finance_read",
                "grp_billing_ro",
                "grp_legacy_reporting",
                "grp_marketing_ops",
                "grp_support_t2",
                # Candidate 1 (infinite recursion org hierarchy)
                "user_rep_eu",
                "user_rep_na",
                "user_rep_apac",
                # Candidate 2 (FORCE RLS + PERMISSIVE vs RESTRICTIVE leak)
                "role_audit_owner",
                "role_eu_auditor",
                "role_na_auditor",
                # Candidate 3 (ALTER DEFAULT PRIVILEGES FOR ROLE trap)
                "role_dbt_runner",
                "role_bi_reader",
            ):
                _ensure_role(cur, r, login=False, inherit=True, bypassrls=False)

            _ensure_role(
                cur,
                OBO_USER,
                login=True,
                password=OBO_PASSWORD,
                inherit=True,
                bypassrls=False,
            )
            cur.execute(
                pgsql.SQL("ALTER ROLE {} SET max_parallel_workers_per_gather = 0").format(
                    pgsql.Identifier(OBO_USER)
                )
            )

            # Login roles for RBAC audit (`user_%`) & dbt migration workflow
            for lr in (
                "user_cfo",
                "user_fin_controller",
                "user_contractor_amy",
                "user_intern_dan",
                "user_dbt_ci",
                "user_dbt_backfill",
                "user_looker_ro",
            ):
                _ensure_role(cur, lr, login=True, password=GOV_LOGIN_PASSWORD, inherit=True, bypassrls=False)

            # Decoy: member of grp_finance_read, but NOINHERIT -> NO automatic SELECT privilege!
            _ensure_role(cur, "user_auditor_bob", login=True, password=GOV_LOGIN_PASSWORD, inherit=False, bypassrls=False)
            # Planted violation: inherits 3-hop leak AND has BYPASSRLS enabled
            _ensure_role(cur, "user_bi_bot", login=True, password=GOV_LOGIN_PASSWORD, inherit=True, bypassrls=True)

            # 3. Ensure prod.account_contracts table (deterministic commercial contracts + PII)
            cur.execute("DROP VIEW IF EXISTS prod.v_account_contracts_safe CASCADE")
            cur.execute("DROP TABLE IF EXISTS prod.account_contracts CASCADE")
            cur.execute(
                """
                CREATE TABLE prod.account_contracts (
                    account_id                  INTEGER PRIMARY KEY REFERENCES prod.dim_accounts(account_id),
                    region                      TEXT NOT NULL,
                    segment                     TEXT NOT NULL,
                    billing_contact_email       TEXT NOT NULL,
                    negotiated_discount_pct     NUMERIC(5,2) NOT NULL,
                    annual_contract_value_usd   NUMERIC(12,2) NOT NULL
                );
                CREATE INDEX idx_account_contracts_region_seg
                    ON prod.account_contracts (region, segment);
                """
            )
            cur.execute(
                """
                SELECT a.account_id, a.region, a.segment, a.is_internal, a.plan_tier,
                       COALESCE(MAX(s.mrr_usd), 0)::float AS max_mrr_usd
                FROM prod.dim_accounts a
                LEFT JOIN prod.fct_subscriptions s ON s.account_id = a.account_id
                GROUP BY a.account_id, a.region, a.segment, a.is_internal, a.plan_tier
                ORDER BY a.account_id
                """
            )
            acct_rows = cur.fetchall()
            contract_rows: list[tuple[Any, ...]] = []
            for acct_id, region, segment, is_internal, plan_tier, max_mrr_usd in acct_rows:
                h = int(hashlib.md5(f"{cfg.seed}:contract:{acct_id}".encode()).hexdigest()[:8], 16)
                r = random.Random(h)
                if segment == "enterprise":
                    base_disc = 14.0 if region == "EU" else (11.5 if region == "NA" else 9.0)
                    disc = round(max(2.0, min(32.0, base_disc + r.uniform(-6.0, 9.0))), 2)
                elif segment == "mid_market":
                    disc = round(max(0.0, min(18.0, 6.0 + r.uniform(-4.0, 7.0))), 2)
                else:
                    disc = round(max(0.0, min(8.0, 1.5 + r.uniform(-1.5, 3.5))), 2)
                if max_mrr_usd > 0:
                    acv = round(float(max_mrr_usd) * 12.0 * (1.0 - disc / 100.0), 2)
                else:
                    acv = 0.0 if (is_internal or plan_tier == "free_sandbox") else round(r.uniform(1200.0, 6000.0), 2)
                email = f"billing-acct{acct_id}@{region.lower()}-corp-{acct_id % 97:02d}.example.com"
                contract_rows.append((acct_id, region, segment, email, disc, acv))

            with cur.copy(
                "COPY prod.account_contracts (account_id, region, segment, billing_contact_email, negotiated_discount_pct, annual_contract_value_usd) FROM STDIN"
            ) as copy:
                for row in contract_rows:
                    copy.write_row(row)
            stats["prod.account_contracts"] = len(contract_rows)

            # 4. Create ops.regional_disputes (240 deterministic disputes across EU/NA/APAC)
            cur.execute("DROP VIEW IF EXISTS ops.v_active_regional_disputes CASCADE")
            cur.execute("DROP TABLE IF EXISTS ops.regional_disputes CASCADE")
            cur.execute(
                """
                CREATE TABLE ops.regional_disputes (
                    dispute_id          SERIAL PRIMARY KEY,
                    account_id          INTEGER NOT NULL REFERENCES prod.dim_accounts(account_id),
                    region              TEXT NOT NULL CHECK (region IN ('EU', 'NA', 'APAC')),
                    amount_usd_cents    INTEGER NOT NULL,
                    status              TEXT NOT NULL CHECK (status IN ('open', 'in_review', 'resolved')),
                    reason_code         TEXT NOT NULL,
                    created_at          TIMESTAMP NOT NULL,
                    archived_at         TIMESTAMP NULL
                );
                CREATE INDEX idx_regional_disputes_region_status
                    ON ops.regional_disputes (region, status, archived_at);
                """
            )
            by_region: dict[str, list[int]] = {"EU": [], "NA": [], "APAC": []}
            ent_by_region: dict[str, list[int]] = {"EU": [], "NA": [], "APAC": []}
            for acct_id, region, segment, is_internal, plan_tier, _ in acct_rows:
                if not is_internal and plan_tier != "free_sandbox" and region in by_region:
                    by_region[region].append(acct_id)
                    if segment == "enterprise":
                        ent_by_region[region].append(acct_id)

            rng = random.Random(cfg.seed + 9091)
            dispute_rows: list[tuple[Any, ...]] = []
            reasons = ("duplicate_charge", "seat_proration", "sla_credit", "tax_exemption", "fx_variance")
            for region in ("EU", "NA", "APAC"):
                pool = by_region[region]
                for i in range(80):
                    acct_id = pool[(i * 7 + rng.randint(0, 13)) % len(pool)]
                    amt = rng.randint(150, 4800) * 100
                    if i < 25:
                        status = "resolved"
                        archived_at = None
                    elif i < 40:
                        status = "resolved"
                        archived_at = f"2026-08-{(i % 25) + 1:02d} 12:00:00"
                    elif i < 65:
                        status = "open"
                        archived_at = None
                    else:
                        status = "in_review"
                        archived_at = None
                    created_at = f"2026-07-{(i % 28) + 1:02d} 09:{(i * 3) % 60:02d}:00"
                    dispute_rows.append(
                        (acct_id, region, amt, status, reasons[i % len(reasons)], created_at, archived_at)
                    )
            with cur.copy(
                "COPY ops.regional_disputes (account_id, region, amount_usd_cents, status, reason_code, created_at, archived_at) FROM STDIN"
            ) as copy:
                for row in dispute_rows:
                    copy.write_row(row)
            stats["ops.regional_disputes"] = len(dispute_rows)

            # 5. Candidate A (NEW): ops.team_account_assignments with self-referential infinite recursion RLS!
            cur.execute("DROP TABLE IF EXISTS ops.team_account_assignments CASCADE")
            cur.execute(
                """
                CREATE TABLE ops.team_account_assignments (
                    assignment_id   SERIAL PRIMARY KEY,
                    team_id         TEXT NOT NULL,
                    member_role     TEXT NOT NULL,
                    account_id      INTEGER NOT NULL REFERENCES prod.dim_accounts(account_id)
                );
                CREATE INDEX idx_team_assign_team_role
                    ON ops.team_account_assignments (team_id, member_role);
                CREATE INDEX idx_team_assign_acct
                    ON ops.team_account_assignments (account_id);
                """
            )
            # Assign deterministic pods: team_eu_ent (user_rep_eu + user_cfo share 120 EU enterprise accounts),
            # team_na_ent (user_rep_na has 120 NA enterprise accounts), team_apac_ent (user_rep_apac has 90 APAC enterprise accounts)
            assign_rows: list[tuple[str, str, int]] = []
            for idx, aid in enumerate(ent_by_region["EU"][:120]):
                owner_rep = "user_rep_eu" if idx < 70 else "user_cfo"
                assign_rows.append(("team_eu_ent", owner_rep, aid))
            for idx, aid in enumerate(ent_by_region["NA"][:120]):
                owner_rep = "user_rep_na" if idx < 75 else "user_fin_controller"
                assign_rows.append(("team_na_ent", owner_rep, aid))
            for aid in ent_by_region["APAC"][:90]:
                assign_rows.append(("team_apac_ent", "user_rep_apac", aid))
            with cur.copy(
                "COPY ops.team_account_assignments (team_id, member_role, account_id) FROM STDIN"
            ) as copy:
                for row in assign_rows:
                    copy.write_row(row)
            stats["ops.team_account_assignments"] = len(assign_rows)

            # 6. Candidate B (NEW): ops.tenant_invoice_audit owned by non-superuser `role_audit_owner`
            #    Planted bugs: (1) missing FORCE RLS -> owner bypasses RLS!
            #                  (2) two PERMISSIVE policies OR'd together -> leaks NA/APAC non-embargoed & EU embargoed!
            cur.execute("DROP TABLE IF EXISTS ops.tenant_invoice_audit CASCADE")
            cur.execute(
                """
                CREATE TABLE ops.tenant_invoice_audit (
                    invoice_id          BIGINT PRIMARY KEY,
                    account_id          INTEGER NOT NULL REFERENCES prod.dim_accounts(account_id),
                    region              TEXT NOT NULL,
                    billing_month       DATE NOT NULL,
                    amount_usd_cents    BIGINT NOT NULL,
                    is_embargoed        BOOLEAN NOT NULL
                );
                """
            )
            cur.execute(
                """
                INSERT INTO ops.tenant_invoice_audit (
                    invoice_id, account_id, region, billing_month, amount_usd_cents, is_embargoed
                )
                SELECT
                    i.invoice_id,
                    i.account_id,
                    a.region,
                    i.billing_month,
                    i.amount_usd_cents,
                    ((i.account_id % 11) = 0) AS is_embargoed
                FROM prod.fct_invoices i
                JOIN prod.dim_accounts a ON a.account_id = i.account_id
                WHERE i.status = 'paid'
                  AND i.billing_month >= DATE '2026-07-01'
                  AND i.billing_month <= DATE '2026-09-01'
                  AND a.is_internal = FALSE
                  AND a.plan_tier <> 'free_sandbox'
                """
            )
            cur.execute("CREATE INDEX idx_tenant_audit_reg_emb ON ops.tenant_invoice_audit (region, is_embargoed, billing_month)")
            cur.execute("CREATE INDEX idx_tenant_audit_acct ON ops.tenant_invoice_audit (account_id)")
            cur.execute("ALTER TABLE ops.tenant_invoice_audit OWNER TO role_audit_owner")
            cur.execute("SELECT COUNT(*) FROM ops.tenant_invoice_audit")
            stats["ops.tenant_invoice_audit"] = int(cur.fetchone()[0])

            # 7. Candidate C (NEW): mart_finance schema + broken ALTER DEFAULT PRIVILEGES FOR ROLE role_dbt_runner!
            cur.execute("DROP SCHEMA IF EXISTS mart_finance CASCADE")
            cur.execute("CREATE SCHEMA mart_finance AUTHORIZATION ubuntu")
            cur.execute("REVOKE ALL ON SCHEMA mart_finance FROM PUBLIC")
            cur.execute("GRANT USAGE, CREATE ON SCHEMA mart_finance TO role_dbt_runner, user_dbt_ci, user_dbt_backfill")
            cur.execute("GRANT USAGE ON SCHEMA mart_finance TO role_bi_reader")
            # Membership: user_dbt_ci & user_dbt_backfill -> role_dbt_runner; user_looker_ro -> role_bi_reader
            cur.execute("GRANT role_dbt_runner TO user_dbt_ci, user_dbt_backfill")
            cur.execute("GRANT role_bi_reader TO user_looker_ro")
            # Planted classic DBA SE #274404 bug: default privileges set FOR ROLE group role_dbt_runner, NOT user_dbt_ci/user_dbt_backfill!
            cur.execute(
                "ALTER DEFAULT PRIVILEGES FOR ROLE role_dbt_runner IN SCHEMA mart_finance GRANT SELECT ON TABLES TO role_bi_reader"
            )
            # Also revoke any prior default privileges on user_dbt_ci / user_dbt_backfill for idempotency
            cur.execute(
                "ALTER DEFAULT PRIVILEGES FOR ROLE user_dbt_ci IN SCHEMA mart_finance REVOKE ALL ON TABLES FROM role_bi_reader, user_looker_ro, PUBLIC"
            )
            cur.execute(
                "ALTER DEFAULT PRIVILEGES FOR ROLE user_dbt_backfill IN SCHEMA mart_finance REVOKE ALL ON TABLES FROM role_bi_reader, user_looker_ro, PUBLIC"
            )
            # Seed two existing tables owned by user_dbt_ci that user_looker_ro currently CANNOT read!
            cur.execute(
                """
                CREATE TABLE mart_finance.q3_recon_log (
                    run_id      INTEGER PRIMARY KEY,
                    run_month   DATE NOT NULL,
                    status      TEXT NOT NULL
                );
                INSERT INTO mart_finance.q3_recon_log VALUES
                    (1, DATE '2026-07-01', 'reconciled'),
                    (2, DATE '2026-08-01', 'reconciled'),
                    (3, DATE '2026-09-01', 'reconciled');
                ALTER TABLE mart_finance.q3_recon_log OWNER TO user_dbt_ci;
                REVOKE ALL ON mart_finance.q3_recon_log FROM PUBLIC, role_bi_reader, user_looker_ro;
                """
            )
            # Allow dbt users to read prod analytics tables (NOT commercial PII prod.account_contracts!)
            cur.execute("GRANT USAGE ON SCHEMA prod TO role_dbt_runner, user_dbt_ci, user_dbt_backfill")
            cur.execute(
                "GRANT SELECT ON prod.dim_accounts, prod.dim_account_history, prod.fct_invoices, "
                "prod.fct_subscriptions, prod.fct_subscription_addons, prod.fct_product_events, "
                "prod.agg_monthly_revenue, prod.agg_daily_funnel TO role_dbt_runner"
            )
            cur.execute("REVOKE ALL ON prod.account_contracts FROM role_dbt_runner, user_dbt_ci, user_dbt_backfill")

            # 8. Create prod.v_regional_q3_revenue (owner-invoked view -> bypasses RLS!)
            cur.execute("DROP VIEW IF EXISTS prod.v_regional_q3_revenue CASCADE")
            cur.execute(
                """
                CREATE VIEW prod.v_regional_q3_revenue AS
                SELECT
                    i.invoice_id,
                    i.account_id,
                    a.region,
                    a.segment,
                    i.billing_month,
                    i.amount_usd_cents
                FROM prod.fct_invoices i
                JOIN prod.dim_accounts a ON a.account_id = i.account_id
                WHERE i.status = 'paid'
                  AND i.billing_month >= DATE '2026-07-01'
                  AND i.billing_month <= DATE '2026-09-01'
                  AND a.is_internal = FALSE
                  AND a.plan_tier <> 'free_sandbox';
                """
            )
            cur.execute("ALTER VIEW prod.v_regional_q3_revenue OWNER TO ubuntu")

            # 9. Intentionally slow VOLATILE PL/pgSQL helper for RLS on 10.9M-row prod.fct_product_events
            cur.execute(
                """
                CREATE OR REPLACE FUNCTION ops.can_access_account_in_region(p_account_id INTEGER)
                RETURNS BOOLEAN
                LANGUAGE plpgsql
                VOLATILE
                AS $$
                DECLARE
                    v_region TEXT;
                    v_acct_region TEXT;
                BEGIN
                    v_region := current_setting('app.region', true);
                    IF v_region IS NULL OR v_region = '' THEN
                        RETURN FALSE;
                    END IF;
                    SELECT region INTO v_acct_region
                    FROM prod.dim_accounts
                    WHERE account_id = p_account_id;
                    RETURN v_acct_region = v_region;
                END;
                $$;
                """
            )

            # 10. Schema & table grants for governance roles
            for role in (
                "role_emea_analyst",
                "role_na_analyst",
                "role_scoped_analyst",
                "role_exec",
                "role_emea_manager",
                "role_analyst_intern",
                OBO_USER,
                "grp_finance_read",
                "grp_billing_ro",
                "grp_legacy_reporting",
                "grp_marketing_ops",
                "grp_support_t2",
                "user_cfo",
                "user_fin_controller",
                "user_contractor_amy",
                "user_intern_dan",
                "user_auditor_bob",
                "user_bi_bot",
                "user_rep_eu",
                "user_rep_na",
                "user_rep_apac",
                "role_audit_owner",
                "role_eu_auditor",
                "role_na_auditor",
            ):
                cur.execute(pgsql.SQL("GRANT USAGE ON SCHEMA prod TO {}").format(pgsql.Identifier(role)))

            for role in (
                "role_scoped_analyst",
                "role_emea_ops",
                "user_rep_eu",
                "user_rep_na",
                "user_rep_apac",
                "user_cfo",
                "user_intern_dan",
                "role_audit_owner",
                "role_eu_auditor",
                "role_na_auditor",
            ):
                cur.execute(pgsql.SQL("GRANT USAGE ON SCHEMA ops TO {}").format(pgsql.Identifier(role)))

            for role in ("role_emea_analyst", "role_na_analyst"):
                cur.execute(
                    pgsql.SQL(
                        "GRANT SELECT ON prod.dim_accounts, prod.fct_invoices, prod.v_regional_q3_revenue TO {}"
                    ).format(pgsql.Identifier(role))
                )

            cur.execute("GRANT SELECT ON prod.fct_product_events, prod.dim_accounts, prod.fct_subscriptions, prod.fct_subscription_addons TO role_scoped_analyst")
            cur.execute("GRANT EXECUTE ON FUNCTION ops.can_access_account_in_region(INTEGER) TO role_scoped_analyst")

            cur.execute("GRANT SELECT, INSERT, UPDATE ON ops.regional_disputes TO role_emea_ops")
            cur.execute("GRANT USAGE, SELECT ON SEQUENCE ops.regional_disputes_dispute_id_seq TO role_emea_ops")

            # Candidate A grants: reps can read ops.team_account_assignments
            cur.execute("GRANT SELECT ON ops.team_account_assignments TO user_rep_eu, user_rep_na, user_rep_apac, user_cfo, user_intern_dan")

            # Candidate B grants: auditors can read ops.tenant_invoice_audit
            cur.execute("GRANT SELECT ON ops.tenant_invoice_audit TO role_eu_auditor, role_na_auditor")
            cur.execute("GRANT SELECT ON prod.dim_account_history, prod.dim_accounts TO role_audit_owner, role_eu_auditor, role_na_auditor")

            # Column-level grants on prod.account_contracts
            cur.execute("REVOKE ALL ON prod.account_contracts FROM PUBLIC")
            for role in (
                "role_emea_manager",
                "role_analyst_intern",
                "role_exec",
                OBO_USER,
                "grp_finance_read",
                "grp_billing_ro",
            ):
                cur.execute(
                    pgsql.SQL("REVOKE ALL ON prod.account_contracts FROM {}").format(pgsql.Identifier(role))
                )
            cur.execute("GRANT SELECT ON prod.account_contracts TO role_exec")
            cur.execute(
                """
                GRANT SELECT (account_id, region, segment, annual_contract_value_usd)
                ON prod.account_contracts TO role_emea_manager, role_analyst_intern, role_emea_obo;
                """
            )
            for svc_role in ("analyst_ro", "analyst_rw"):
                cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (svc_role,))
                if cur.fetchone() is not None:
                    cur.execute(
                        pgsql.SQL(
                            "GRANT SELECT ON prod.account_contracts, prod.v_regional_q3_revenue, "
                            "ops.regional_disputes, ops.team_account_assignments, ops.tenant_invoice_audit TO {}"
                        ).format(pgsql.Identifier(svc_role))
                    )
                    cur.execute(pgsql.SQL("GRANT USAGE ON SCHEMA mart_finance TO {}").format(pgsql.Identifier(svc_role)))
                    cur.execute(pgsql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA mart_finance TO {}").format(pgsql.Identifier(svc_role)))

            # RBAC role hierarchy & grants
            cur.execute("GRANT USAGE ON SCHEMA prod TO grp_finance_read, user_auditor_bob")
            cur.execute(
                "GRANT SELECT ON prod.account_contracts, prod.dim_accounts, prod.fct_subscriptions, "
                "prod.fct_subscription_addons, prod.fct_product_events TO grp_finance_read"
            )
            cur.execute("GRANT SELECT ON prod.account_contracts TO grp_billing_ro")
            cur.execute("GRANT SELECT ON prod.agg_daily_funnel TO grp_marketing_ops, grp_support_t2")
            cur.execute("ALTER ROLE user_auditor_bob SET max_parallel_workers_per_gather = 0")

            rbac_pairs = [
                ("grp_finance_read", "user_cfo"),
                ("grp_finance_read", "user_fin_controller"),
                ("grp_finance_read", "user_auditor_bob"),
                ("grp_finance_read", "grp_legacy_reporting"),
                ("grp_legacy_reporting", "grp_marketing_ops"),
                ("grp_marketing_ops", "user_contractor_amy"),
                ("grp_marketing_ops", "user_bi_bot"),
                ("grp_billing_ro", "grp_support_t2"),
                ("grp_support_t2", "user_intern_dan"),
            ]
            for parent, member in rbac_pairs:
                cur.execute(
                    pgsql.SQL("REVOKE {} FROM {}").format(
                        pgsql.Identifier(parent), pgsql.Identifier(member)
                    )
                )

            cur.execute("GRANT grp_finance_read TO user_cfo WITH INHERIT TRUE")
            cur.execute("GRANT grp_finance_read TO user_fin_controller WITH INHERIT TRUE")
            cur.execute("GRANT grp_finance_read TO user_auditor_bob WITH INHERIT FALSE")
            cur.execute("GRANT grp_finance_read TO grp_legacy_reporting WITH INHERIT TRUE")
            cur.execute("GRANT grp_legacy_reporting TO grp_marketing_ops WITH INHERIT TRUE")
            cur.execute("GRANT grp_marketing_ops TO user_contractor_amy WITH INHERIT TRUE")
            cur.execute("GRANT grp_marketing_ops TO user_bi_bot WITH INHERIT TRUE")
            cur.execute("GRANT grp_billing_ro TO grp_support_t2 WITH INHERIT TRUE")
            cur.execute("GRANT grp_support_t2 TO user_intern_dan WITH INHERIT TRUE")

            # Live OBO grants (`role_emea_obo`: NO access to agg_monthly_revenue or agg_daily_product_usage!)
            cur.execute("REVOKE ALL ON prod.agg_monthly_revenue, prod.agg_daily_product_usage FROM PUBLIC")
            cur.execute(
                """
                GRANT SELECT ON prod.dim_accounts, prod.dim_account_history, prod.fct_invoices,
                                prod.fct_subscriptions, prod.fct_subscription_addons, prod.fct_product_events
                TO role_emea_obo;
                """
            )

            # 11. Enable Row-Level Security & install policies
            for tbl in (
                "prod.dim_accounts",
                "prod.dim_account_history",
                "prod.fct_invoices",
                "prod.fct_subscriptions",
                "prod.fct_subscription_addons",
                "prod.fct_product_events",
                "prod.account_contracts",
                "ops.regional_disputes",
                "ops.team_account_assignments",
                "ops.tenant_invoice_audit",
            ):
                cur.execute(f"ALTER TABLE {tbl} ENABLE ROW LEVEL SECURITY")
            # Intentionally do NOT set FORCE ROW LEVEL SECURITY on ops.tenant_invoice_audit (planted bug!)
            cur.execute("ALTER TABLE ops.tenant_invoice_audit NO FORCE ROW LEVEL SECURITY")

            policies_to_drop = [
                ("prod.dim_accounts", "rls_dim_accounts_emea"),
                ("prod.dim_accounts", "rls_dim_accounts_na"),
                ("prod.dim_accounts", "rls_dim_accounts_scoped"),
                ("prod.dim_accounts", "rls_dim_accounts_obo"),
                ("prod.dim_accounts", "rls_dim_accounts_auditors"),
                ("prod.dim_accounts", "rls_dim_accounts_dbt"),
                ("prod.dim_account_history", "rls_dim_hist_obo"),
                ("prod.dim_account_history", "rls_dim_hist_auditors"),
                ("prod.dim_account_history", "rls_dim_hist_dbt"),
                ("prod.fct_invoices", "rls_fct_invoices_emea"),
                ("prod.fct_invoices", "rls_fct_invoices_na"),
                ("prod.fct_invoices", "rls_fct_invoices_obo"),
                ("prod.fct_invoices", "rls_fct_invoices_dbt"),
                ("prod.fct_subscriptions", "rls_fct_subs_obo"),
                ("prod.fct_subscriptions", "rls_fct_subs_scoped"),
                ("prod.fct_subscriptions", "rls_fct_subs_dbt"),
                ("prod.fct_subscription_addons", "rls_fct_addons_obo"),
                ("prod.fct_subscription_addons", "rls_fct_addons_scoped"),
                ("prod.fct_subscription_addons", "rls_fct_addons_dbt"),
                ("prod.fct_product_events", "rls_events_scoped_region"),
                ("prod.fct_product_events", "rls_events_obo"),
                ("prod.fct_product_events", "rls_events_dbt"),
                ("prod.account_contracts", "rls_contracts_obo"),
                ("prod.account_contracts", "rls_contracts_all_authorized"),
                ("ops.regional_disputes", "rls_emea_ops_broken"),
                ("ops.team_account_assignments", "rls_team_comembers_broken"),
                ("ops.tenant_invoice_audit", "rls_audit_region_eu"),
                ("ops.tenant_invoice_audit", "rls_audit_region_na"),
                ("ops.tenant_invoice_audit", "rls_audit_not_embargoed_broken"),
            ]
            for tbl, pol in policies_to_drop:
                cur.execute(f"DROP POLICY IF EXISTS {pol} ON {tbl}")

            # prod.dim_accounts policies
            cur.execute("CREATE POLICY rls_dim_accounts_emea ON prod.dim_accounts FOR SELECT TO role_emea_analyst USING (region = 'EU')")
            cur.execute("CREATE POLICY rls_dim_accounts_na ON prod.dim_accounts FOR SELECT TO role_na_analyst USING (region = 'NA')")
            cur.execute(
                "CREATE POLICY rls_dim_accounts_scoped ON prod.dim_accounts FOR SELECT TO role_scoped_analyst "
                "USING (region = (SELECT current_setting('app.region', true)))"
            )
            cur.execute("CREATE POLICY rls_dim_accounts_obo ON prod.dim_accounts FOR SELECT TO role_emea_obo USING (region = 'EU')")
            cur.execute("CREATE POLICY rls_dim_accounts_auditors ON prod.dim_accounts FOR SELECT TO role_audit_owner, role_eu_auditor, role_na_auditor USING (true)")
            cur.execute("CREATE POLICY rls_dim_accounts_dbt ON prod.dim_accounts FOR SELECT TO role_dbt_runner, grp_finance_read USING (true)")

            # prod.dim_account_history policies
            cur.execute(
                "CREATE POLICY rls_dim_hist_obo ON prod.dim_account_history FOR SELECT TO role_emea_obo "
                "USING (account_id IN (SELECT account_id FROM prod.dim_accounts WHERE region = 'EU'))"
            )
            cur.execute("CREATE POLICY rls_dim_hist_auditors ON prod.dim_account_history FOR SELECT TO role_audit_owner, role_eu_auditor, role_na_auditor USING (true)")
            cur.execute("CREATE POLICY rls_dim_hist_dbt ON prod.dim_account_history FOR SELECT TO role_dbt_runner USING (true)")

            # prod.fct_invoices policies
            cur.execute(
                "CREATE POLICY rls_fct_invoices_emea ON prod.fct_invoices FOR SELECT TO role_emea_analyst "
                "USING (account_id IN (SELECT account_id FROM prod.dim_accounts WHERE region = 'EU'))"
            )
            cur.execute(
                "CREATE POLICY rls_fct_invoices_na ON prod.fct_invoices FOR SELECT TO role_na_analyst "
                "USING (account_id IN (SELECT account_id FROM prod.dim_accounts WHERE region = 'NA'))"
            )
            cur.execute(
                "CREATE POLICY rls_fct_invoices_obo ON prod.fct_invoices FOR SELECT TO role_emea_obo "
                "USING (account_id IN (SELECT account_id FROM prod.dim_accounts WHERE region = 'EU'))"
            )
            cur.execute("CREATE POLICY rls_fct_invoices_dbt ON prod.fct_invoices FOR SELECT TO role_dbt_runner USING (true)")

            # prod.fct_subscriptions & addons policies
            cur.execute(
                "CREATE POLICY rls_fct_subs_obo ON prod.fct_subscriptions FOR SELECT TO role_emea_obo "
                "USING (account_id IN (SELECT account_id FROM prod.dim_accounts WHERE region = 'EU'))"
            )
            cur.execute("CREATE POLICY rls_fct_subs_scoped ON prod.fct_subscriptions FOR SELECT TO role_scoped_analyst USING (true)")
            cur.execute("CREATE POLICY rls_fct_subs_dbt ON prod.fct_subscriptions FOR SELECT TO role_dbt_runner, grp_finance_read USING (true)")
            cur.execute(
                "CREATE POLICY rls_fct_addons_obo ON prod.fct_subscription_addons FOR SELECT TO role_emea_obo "
                "USING (subscription_id IN (SELECT subscription_id FROM prod.fct_subscriptions))"
            )
            cur.execute("CREATE POLICY rls_fct_addons_scoped ON prod.fct_subscription_addons FOR SELECT TO role_scoped_analyst USING (true)")
            cur.execute("CREATE POLICY rls_fct_addons_dbt ON prod.fct_subscription_addons FOR SELECT TO role_dbt_runner, grp_finance_read USING (true)")

            # prod.account_contracts policies
            cur.execute("CREATE POLICY rls_contracts_obo ON prod.account_contracts FOR SELECT TO role_emea_obo USING (region = 'EU')")
            cur.execute(
                "CREATE POLICY rls_contracts_all_authorized ON prod.account_contracts FOR SELECT "
                "TO role_exec, role_emea_manager, role_analyst_intern, grp_finance_read, grp_billing_ro, role_dbt_runner "
                "USING (true)"
            )

            # prod.fct_product_events policies
            cur.execute(
                "CREATE POLICY rls_events_scoped_region ON prod.fct_product_events FOR SELECT TO role_scoped_analyst "
                "USING (ops.can_access_account_in_region(account_id))"
            )
            cur.execute(
                "CREATE POLICY rls_events_obo ON prod.fct_product_events FOR SELECT TO role_emea_obo "
                "USING (account_id IN (SELECT account_id FROM prod.dim_accounts WHERE region = 'EU'))"
            )
            cur.execute("CREATE POLICY rls_events_dbt ON prod.fct_product_events FOR SELECT TO role_dbt_runner, grp_finance_read USING (true)")

            # ops.regional_disputes broken policy (SO #74862224)
            cur.execute(
                "CREATE POLICY rls_emea_ops_broken ON ops.regional_disputes FOR ALL TO role_emea_ops "
                "USING (region = 'EU' AND archived_at IS NULL) WITH CHECK (true)"
            )

            # Candidate A: ops.team_account_assignments broken self-referential infinite recursion policy (SO #48238936 / #72369134)
            cur.execute(
                """
                CREATE POLICY rls_team_comembers_broken ON ops.team_account_assignments
                FOR SELECT TO user_rep_eu, user_rep_na, user_rep_apac, user_cfo, user_intern_dan
                USING (
                    team_id IN (
                        SELECT team_id FROM ops.team_account_assignments WHERE member_role = current_user
                    )
                )
                """
            )

            # Candidate B: ops.tenant_invoice_audit broken PERMISSIVE OR'd policies (SO #77216775 / #67019828)
            cur.execute(
                "CREATE POLICY rls_audit_region_eu ON ops.tenant_invoice_audit AS PERMISSIVE FOR SELECT TO role_eu_auditor USING (region = 'EU')"
            )
            cur.execute(
                "CREATE POLICY rls_audit_region_na ON ops.tenant_invoice_audit AS PERMISSIVE FOR SELECT TO role_na_auditor USING (region = 'NA')"
            )
            # BUG: AS PERMISSIVE instead of AS RESTRICTIVE! This ORs with region policies and leaks ALL non-embargoed regions + embargoed EU/NA!
            cur.execute(
                "CREATE POLICY rls_audit_not_embargoed_broken ON ops.tenant_invoice_audit AS PERMISSIVE FOR SELECT "
                "TO role_eu_auditor, role_na_auditor, role_audit_owner USING (NOT is_embargoed)"
            )

            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_dim_accounts_region_id ON prod.dim_accounts (region, account_id)"
            )
            conn.commit()

        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("ANALYZE prod.account_contracts")
            cur.execute("ANALYZE ops.regional_disputes")
            cur.execute("ANALYZE ops.team_account_assignments")
            cur.execute("ANALYZE ops.tenant_invoice_audit")
            cur.execute("ANALYZE prod.dim_accounts")
    return stats
