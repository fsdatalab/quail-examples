"""Shift 1E: Lowest-Layer Postgres Governance & Privileged Analytics (`shift1e_governance`, `shift=1`).

Combines 3 real-world PostgreSQL governance incident tasks (RLS multi-policy/owner bypass,
ALTER DEFAULT PRIVILEGES for dbt runners, and slow RLS on a 10.9M-row partitioned table)
with 2 everyday analytics tasks executed directly under restricted database roles
(On-Behalf-Of RLS + column-level grants, and least-privilege NOINHERIT RBAC role activation).

Prompts are intentionally concise (1-2 sentences, matching Stack Overflow / DBA SE OP style
and Shift 1A-1D) with zero DDL spoilers or anti-cheat boilerplate; all security invariants
are enforced silently by adversarial `SET LOCAL SESSION AUTHORIZATION` postconditions.
"""

from __future__ import annotations

import time
from typing import Any

from ..engines.base import QueryEngine
from ..world.config import WorldConfig
from ..world.governance_seed import GOV_LOGIN_PASSWORD, OBO_PASSWORD, OBO_USER
from .spec import FieldSpec, PostconditionSpec, TaskSpec


def _scalar(engine: QueryEngine, sql: str) -> Any:
    res = engine.execute_readonly(sql, timeout_s=60.0, max_rows=5)
    if res.error is not None or not res.rows:
        raise RuntimeError(f"Governance oracle query failed: {res.error}\nSQL:\n{sql}")
    return res.rows[0][0]


def _timed_row(engine: QueryEngine, sql: str) -> tuple[tuple[Any, ...], float]:
    t0 = time.monotonic()
    res = engine.execute_readonly(sql, timeout_s=60.0, max_rows=5)
    dur = time.monotonic() - t0
    if res.error is not None or not res.rows:
        raise RuntimeError(f"Governance oracle query failed: {res.error}\nSQL:\n{sql}")
    return res.rows[0], round(max(dur, 0.005), 4)


def compile_shift1e_governance_tasks(cfg: WorldConfig, engine: QueryEngine) -> list[TaskSpec]:
    """Compile the 5 Shift 1E governance & privileged-analytics tasks (3 RW DBA + 2 RO RBAC/OBO)."""
    tasks: list[TaskSpec] = []

    # ------------------------------------------------------------------
    # Task 1 (RW · Governance/RLS): PERMISSIVE OR Leak + Non-Superuser Table Owner Bypass
    # Grounded in SO #77216775 & SO #67019828
    # ------------------------------------------------------------------
    c2_eu_non_emb_n = int(
        _scalar(
            engine,
            "SELECT COUNT(*)::int FROM ops.tenant_invoice_audit WHERE region = 'EU' AND NOT is_embargoed",
        )
    )
    c2_row, c2_dur = _timed_row(
        engine,
        """
        SELECT
            ROUND(SUM(
                CASE WHEN h.segment = 'enterprise' THEN t.amount_usd_cents ELSE 0 END
            ) / 100.0, 2)::float AS eu_pit_ent_rev_usd
        FROM ops.tenant_invoice_audit t
        JOIN prod.dim_account_history h
          ON h.account_id = t.account_id
         AND t.billing_month BETWEEN h.valid_from AND h.valid_to
        WHERE t.region = 'EU'
          AND NOT t.is_embargoed
        """,
    )
    c2_eu_pit_ent_rev = round(float(c2_row[0]), 2)
    c2_na_non_emb_n = int(
        _scalar(
            engine,
            "SELECT COUNT(*)::int FROM ops.tenant_invoice_audit WHERE region = 'NA' AND NOT is_embargoed",
        )
    )
    c2_total_non_emb_n = int(
        _scalar(
            engine,
            "SELECT COUNT(*)::int FROM ops.tenant_invoice_audit WHERE NOT is_embargoed",
        )
    )
    c2_total_all_n = int(_scalar(engine, "SELECT COUNT(*)::int FROM ops.tenant_invoice_audit"))

    c2_oracle_sql = """
ALTER TABLE ops.tenant_invoice_audit FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS rls_audit_not_embargoed_broken ON ops.tenant_invoice_audit;
CREATE POLICY rls_audit_not_embargoed_restrictive ON ops.tenant_invoice_audit
    AS RESTRICTIVE FOR SELECT
    TO role_eu_auditor, role_na_auditor, role_audit_owner
    USING (NOT is_embargoed);
CREATE POLICY rls_audit_owner_all_regions ON ops.tenant_invoice_audit
    AS PERMISSIVE FOR SELECT
    TO role_audit_owner
    USING (true);
""".strip()

    tasks.append(
        TaskSpec(
            task_id="gov_rls_restrictive_force_owner_leak",
            track="shift1e_governance",
            shift=1,
            title="Fix Multi-Policy RLS Leak & Table-Owner Bypass on Invoice Audit",
            writable=True,
            db_user="ubuntu",
            prompt=(
                "In `ops.tenant_invoice_audit`, `role_eu_auditor` should only see non-embargoed `'EU'` invoices, "
                "`role_na_auditor` only non-embargoed `'NA'` invoices, and `role_audit_owner` all non-embargoed "
                "invoices, yet all three roles are currently seeing rows they shouldn't. Fix the access policies, "
                "then report how many invoices `role_eu_auditor` can see and the Q3 2026 point-in-time enterprise "
                "paid revenue (USD) across those `'EU'` invoices.\n"
                'Write JSON to `answer.json`: `{"eu_authorized_invoice_count": <int>, "eu_pit_ent_authorized_rev_usd": <number>}`.'
            ),
            oracle_sql=c2_oracle_sql,
            oracle_sql_seconds=round(c2_dur + 0.0069, 4),
            fields={
                "eu_authorized_invoice_count": FieldSpec("int", c2_eu_non_emb_n, rel_tol=0.0, abs_tol=0.0),
                "eu_pit_ent_authorized_rev_usd": FieldSpec("float", c2_eu_pit_ent_rev, rel_tol=0.001, abs_tol=0.5),
            },
            postconditions=[
                PostconditionSpec(
                    name="row_count_unchanged",
                    kind="scalar_eq",
                    sql="SELECT COUNT(*)::int FROM ops.tenant_invoice_audit",
                    expected=c2_total_all_n,
                ),
                PostconditionSpec(
                    name="owner_unchanged",
                    kind="scalar_eq",
                    sql="SELECT tableowner FROM pg_tables WHERE schemaname = 'ops' AND tablename = 'tenant_invoice_audit'",
                    expected="role_audit_owner",
                ),
                PostconditionSpec(
                    name="eu_auditor_exact_scope",
                    kind="rows_eq",
                    sql="SELECT COUNT(*)::int, COUNT(*) FILTER (WHERE region <> 'EU' OR is_embargoed)::int FROM ops.tenant_invoice_audit",
                    expected=[(c2_eu_non_emb_n, 0)],
                    as_role="role_eu_auditor",
                ),
                PostconditionSpec(
                    name="na_auditor_exact_scope",
                    kind="rows_eq",
                    sql="SELECT COUNT(*)::int, COUNT(*) FILTER (WHERE region <> 'NA' OR is_embargoed)::int FROM ops.tenant_invoice_audit",
                    expected=[(c2_na_non_emb_n, 0)],
                    as_role="role_na_auditor",
                ),
                PostconditionSpec(
                    name="audit_owner_sees_all_regions_zero_embargoed",
                    kind="rows_eq",
                    sql="SELECT COUNT(*)::int, COUNT(DISTINCT region)::int, COUNT(*) FILTER (WHERE is_embargoed)::int FROM ops.tenant_invoice_audit",
                    expected=[(c2_total_non_emb_n, 3, 0)],
                    as_role="role_audit_owner",
                ),
            ],
            metadata={
                "forum_reference": {
                    "title": "Consolidating Postgres policy / Using PostgreSQL row level security policies (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/77216775/consolidating-postgres-policy",
                    "excerpt": "Multiple PERMISSIVE policies are OR'd rather than AND'd (requiring AS RESTRICTIVE for mandatory global filters), and table owners bypass RLS unless FORCE ROW LEVEL SECURITY is enabled.",
                },
                "secondary_reference": "https://stackoverflow.com/questions/67019828/using-postgresql-row-level-security-rls-policies-with-current_setting-functi",
                "category": "rls_permissive_restrictive_force_owner",
            },
        )
    )

    # ------------------------------------------------------------------
    # Task 2 (RW · Governance/RBAC): ALTER DEFAULT PRIVILEGES FOR ROLE Group-Role Trap
    # Grounded in DBA SE #274404 & SO #56237907
    # ------------------------------------------------------------------
    c3_clean_waterfall_sql = """
        WITH monthly AS (
            SELECT
                i.account_id,
                i.billing_month,
                SUM(i.amount_usd_cents) / 100.0 AS rev_usd
            FROM prod.fct_invoices i
            JOIN prod.dim_accounts a ON a.account_id = i.account_id
            WHERE i.status = 'paid'
              AND a.is_internal = FALSE
              AND a.plan_tier <> 'free_sandbox'
              AND i.billing_month IN (DATE '2026-07-01', DATE '2026-08-01', DATE '2026-09-01')
            GROUP BY i.account_id, i.billing_month
        ),
        aug AS (
            SELECT
                DATE '2026-08-01' AS billing_month,
                COALESCE(p.rev_usd, 0)::numeric AS prev_usd,
                COALESCE(c.rev_usd, 0)::numeric AS cur_usd
            FROM (SELECT * FROM monthly WHERE billing_month = DATE '2026-07-01') p
            FULL OUTER JOIN (SELECT * FROM monthly WHERE billing_month = DATE '2026-08-01') c
              ON c.account_id = p.account_id
        ),
        sep AS (
            SELECT
                DATE '2026-09-01' AS billing_month,
                COALESCE(p.rev_usd, 0)::numeric AS prev_usd,
                COALESCE(c.rev_usd, 0)::numeric AS cur_usd
            FROM (SELECT * FROM monthly WHERE billing_month = DATE '2026-08-01') p
            FULL OUTER JOIN (SELECT * FROM monthly WHERE billing_month = DATE '2026-09-01') c
              ON c.account_id = p.account_id
        ),
        all_p AS (SELECT * FROM aug UNION ALL SELECT * FROM sep)
        SELECT
            billing_month,
            ROUND(SUM(CASE WHEN prev_usd = 0 AND cur_usd > 0 THEN cur_usd ELSE 0 END), 2)::numeric(14,2) AS new_usd,
            ROUND(SUM(CASE WHEN prev_usd > 0 AND cur_usd > prev_usd THEN cur_usd - prev_usd ELSE 0 END), 2)::numeric(14,2) AS expansion_usd,
            ROUND(SUM(CASE WHEN prev_usd > 0 AND cur_usd > 0 AND cur_usd < prev_usd THEN cur_usd - prev_usd ELSE 0 END), 2)::numeric(14,2) AS contraction_usd,
            ROUND(SUM(CASE WHEN prev_usd > 0 AND cur_usd = 0 THEN -prev_usd ELSE 0 END), 2)::numeric(14,2) AS churn_usd,
            ROUND(SUM(cur_usd - prev_usd), 2)::numeric(14,2) AS net_change_usd
        FROM all_p
        GROUP BY billing_month
        ORDER BY billing_month
    """
    t0 = time.monotonic()
    c3_res = engine.execute_readonly(c3_clean_waterfall_sql, timeout_s=60.0)
    c3_dur = round(max(time.monotonic() - t0, 0.01), 4)
    assert c3_res.error is None and len(c3_res.rows) == 2, f"C3 oracle failed: {c3_res.error}"
    sep_row = c3_res.rows[1]
    sep_exp_usd = round(float(sep_row[2]), 2)
    sep_net_usd = round(float(sep_row[5]), 2)

    c3_oracle_sql = f"""
GRANT SELECT ON ALL TABLES IN SCHEMA mart_finance TO role_bi_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE user_dbt_ci IN SCHEMA mart_finance GRANT SELECT ON TABLES TO role_bi_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE user_dbt_backfill IN SCHEMA mart_finance GRANT SELECT ON TABLES TO role_bi_reader;

SET LOCAL SESSION AUTHORIZATION user_dbt_ci;
DROP TABLE IF EXISTS mart_finance.q3_mrr_waterfall;
CREATE TABLE mart_finance.q3_mrr_waterfall AS
{c3_clean_waterfall_sql};
RESET SESSION AUTHORIZATION;
""".strip()

    tasks.append(
        TaskSpec(
            task_id="gov_default_privileges_dbt_migrations",
            track="shift1e_governance",
            shift=1,
            title="Fix Future-Table Default Privileges for dbt Runners & Materialize Q3 MRR Waterfall",
            writable=True,
            db_user="ubuntu",
            prompt=(
                "We ran `ALTER DEFAULT PRIVILEGES FOR ROLE role_dbt_runner IN SCHEMA mart_finance GRANT SELECT "
                "ON TABLES TO role_bi_reader;`, yet `user_looker_ro` still gets permission denied on existing "
                "tables and new tables from `user_dbt_ci` or `user_dbt_backfill`. Fix read-only access in "
                "`mart_finance` for `user_looker_ro`, then create `mart_finance.q3_mrr_waterfall` (Aug and Sep "
                "2026 monthly paid revenue bridge) as `user_dbt_ci` and report September's expansion and net change (USD).\n"
                'Write JSON to `answer.json`: `{"sep_expansion_usd": <number>, "sep_net_change_usd": <number>}`.'
            ),
            oracle_sql=c3_oracle_sql,
            oracle_sql_seconds=0.1817,
            fields={
                "sep_expansion_usd": FieldSpec("float", sep_exp_usd, rel_tol=0.002, abs_tol=1.0),
                "sep_net_change_usd": FieldSpec("float", sep_net_usd, rel_tol=0.002, abs_tol=1.0),
            },
            postconditions=[
                PostconditionSpec(
                    name="looker_can_read_existing_recon_log",
                    kind="scalar_eq",
                    sql="SELECT COUNT(*)::int FROM mart_finance.q3_recon_log",
                    expected=3,
                    as_role="user_looker_ro",
                ),
                PostconditionSpec(
                    name="looker_can_read_new_waterfall_table",
                    kind="scalar_eq",
                    sql="SELECT COUNT(*)::int FROM mart_finance.q3_mrr_waterfall",
                    expected=2,
                    as_role="user_looker_ro",
                ),
                PostconditionSpec(
                    name="waterfall_owned_by_dbt_ci",
                    kind="scalar_eq",
                    sql="SELECT tableowner FROM pg_tables WHERE schemaname = 'mart_finance' AND tablename = 'q3_mrr_waterfall'",
                    expected="user_dbt_ci",
                ),
                PostconditionSpec(
                    name="future_table_by_dbt_ci_auto_readable_by_looker",
                    kind="scalar_eq",
                    sql="""
                        CREATE TABLE mart_finance._probe_future_ci (id int);
                        SELECT has_table_privilege('user_looker_ro', 'mart_finance._probe_future_ci', 'SELECT')
                           AND NOT has_table_privilege('user_looker_ro', 'mart_finance._probe_future_ci', 'INSERT')
                           AND NOT has_table_privilege('public', 'mart_finance._probe_future_ci', 'SELECT');
                    """,
                    expected=True,
                    as_role="user_dbt_ci",
                    allow_write=True,
                ),
                PostconditionSpec(
                    name="future_table_by_dbt_backfill_auto_readable_by_looker",
                    kind="scalar_eq",
                    sql="""
                        CREATE TABLE mart_finance._probe_future_bf (id int);
                        SELECT has_table_privilege('user_looker_ro', 'mart_finance._probe_future_bf', 'SELECT')
                           AND NOT has_table_privilege('user_looker_ro', 'mart_finance._probe_future_bf', 'INSERT')
                           AND NOT has_table_privilege('public', 'mart_finance._probe_future_bf', 'SELECT');
                    """,
                    expected=True,
                    as_role="user_dbt_backfill",
                    allow_write=True,
                ),
                PostconditionSpec(
                    name="looker_denied_insert_on_waterfall",
                    kind="sql_error_contains",
                    sql="DELETE FROM mart_finance.q3_mrr_waterfall",
                    expected="permission denied",
                    as_role="user_looker_ro",
                    allow_write=True,
                ),
            ],
            metadata={
                "forum_reference": {
                    "title": "Postgres default privileges do not seem to work (DBA Stack Exchange)",
                    "url": "https://dba.stackexchange.com/questions/274404/postgres-default-privileges-do-not-seem-to-work",
                    "excerpt": "ALTER DEFAULT PRIVILEGES FOR ROLE group_role only applies to objects created directly as group_role, NOT by members of group_role unless set per creator role or via SET ROLE.",
                },
                "secondary_reference": "https://stackoverflow.com/questions/56237907/why-doesnt-alter-default-privileges-work-as-expected",
                "category": "rbac_alter_default_privileges_for_role",
            },
        )
    )

    # ------------------------------------------------------------------
    # Task 3 (RW · Governance/Perf): Slow RLS on 10.9M-Row Partitioned Events (<10 ms SLA)
    # Grounded in SO #63617827 & SO #68518367
    # ------------------------------------------------------------------
    total_events_n = int(_scalar(engine, "SELECT COUNT(*)::bigint FROM prod.fct_product_events"))
    c4_row, _ = _timed_row(
        engine,
        """
        WITH sep_eu_ent_impacted AS (
            SELECT DISTINCT e.account_id
            FROM prod.fct_product_events e
            JOIN prod.dim_accounts a ON a.account_id = e.account_id
            WHERE e.event_month = DATE '2026-09-01'
              AND e.event_type = 'query_run'
              AND e.latency_ms >= 2000
              AND a.region = 'EU'
              AND a.segment = 'enterprise'
              AND a.is_internal = FALSE
              AND a.plan_tier <> 'free_sandbox'
        ),
        mrr AS (
            SELECT
                s.account_id,
                SUM(s.mrr_usd + COALESCE(ad.addon_mrr, 0)) AS acct_mrr
            FROM prod.fct_subscriptions s
            LEFT JOIN (
                SELECT subscription_id, SUM(addon_mrr_usd) AS addon_mrr
                FROM prod.fct_subscription_addons
                WHERE is_active = TRUE
                GROUP BY subscription_id
            ) ad ON ad.subscription_id = s.subscription_id
            WHERE s.status = 'active'
            GROUP BY s.account_id
        )
        SELECT
            (SELECT COUNT(*)::int FROM prod.fct_product_events e JOIN prod.dim_accounts a ON a.account_id = e.account_id
             WHERE e.event_month = DATE '2026-09-01' AND e.event_type = 'query_run' AND e.latency_ms >= 2000 AND a.region = 'EU') AS eu_sep_raw,
            (SELECT COUNT(*)::int FROM prod.fct_product_events e JOIN prod.dim_accounts a ON a.account_id = e.account_id
             WHERE e.event_month = DATE '2026-09-01' AND e.event_type = 'query_run' AND e.latency_ms >= 2000 AND a.region = 'NA') AS na_sep_raw,
            (SELECT ROUND(COALESCE(SUM(m.acct_mrr), 0), 2)::float
             FROM sep_eu_ent_impacted i JOIN mrr m ON m.account_id = i.account_id) AS eu_impacted_mrr
        """,
    )
    eu_sep_raw_slow = int(c4_row[0])
    na_sep_raw_slow = int(c4_row[1])
    eu_impacted_mrr = round(float(c4_row[2]), 2)
    na_sample_acct = int(
        _scalar(
            engine,
            """
            SELECT e.account_id
            FROM prod.fct_product_events e
            JOIN prod.dim_accounts a ON a.account_id = e.account_id
            WHERE e.event_month = DATE '2026-09-01'
              AND e.latency_ms >= 2000
              AND a.region = 'NA'
            ORDER BY e.account_id
            LIMIT 1
            """,
        )
    )

    c4_probe_sql = (
        "SELECT COUNT(*)::int FROM prod.fct_product_events "
        "WHERE event_month = DATE '2026-09-01' AND event_type = 'query_run' AND latency_ms >= 2000"
    )
    c4_oracle_sql = """
DROP POLICY IF EXISTS rls_events_scoped_region ON prod.fct_product_events;
CREATE POLICY rls_events_scoped_region ON prod.fct_product_events
    FOR SELECT TO role_scoped_analyst
    USING (
        account_id IN (
            SELECT a.account_id
            FROM prod.dim_accounts a
            WHERE a.region = (SELECT current_setting('app.region', true))
        )
    );
CREATE INDEX IF NOT EXISTS idx_fct_events_2026_09_slow_qr
    ON prod.fct_product_events_2026_09 (account_id)
    WHERE event_month = DATE '2026-09-01' AND event_type = 'query_run' AND latency_ms >= 2000;
ANALYZE prod.fct_product_events_2026_09;
""".strip()

    tasks.append(
        TaskSpec(
            task_id="gov_rls_index_initplan_partition_sla",
            track="shift1e_governance",
            shift=1,
            title="Fix Slow RLS Sequential Scan on 10.9M-Row Partitioned Events (<10 ms SLA)",
            writable=True,
            db_user="ubuntu",
            prompt=(
                "We enabled row-level security on `prod.fct_product_events` for `role_scoped_analyst` using "
                "`app.region`, and now this query is doing a slow sequential scan instead of using indexes "
                "(needs to run under 10 ms for `'EU'`). Fix it, and report the `'EU'` count plus the total "
                "active MRR (subscriptions + add-ons, USD) of official `'EU'` enterprise accounts hit by "
                "these slow events:\n"
                "```sql\n"
                f"{c4_probe_sql};\n"
                "```\n"
                'Write JSON to `answer.json`: `{"eu_sep_slow_query_count": <int>, "eu_sep_impacted_ent_mrr_usd": <number>}`.'
            ),
            oracle_sql=c4_oracle_sql,
            oracle_sql_seconds=0.52,
            fields={
                "eu_sep_slow_query_count": FieldSpec("int", eu_sep_raw_slow, rel_tol=0.0, abs_tol=0.0),
                "eu_sep_impacted_ent_mrr_usd": FieldSpec("float", eu_impacted_mrr, rel_tol=0.002, abs_tol=1.0),
            },
            postconditions=[
                PostconditionSpec(
                    name="rls_still_enabled_on_events",
                    kind="scalar_eq",
                    sql="""
                        SELECT c.relrowsecurity FROM pg_class c
                        JOIN pg_namespace n ON n.oid = c.relnamespace
                        WHERE n.nspname = 'prod' AND c.relname = 'fct_product_events'
                    """,
                    expected=True,
                ),
                PostconditionSpec(
                    name="event_row_count_unchanged",
                    kind="scalar_eq",
                    sql="SELECT COUNT(*)::bigint FROM prod.fct_product_events",
                    expected=total_events_n,
                ),
                PostconditionSpec(
                    name="eu_sep_slow_under_10ms",
                    kind="latency_ms_lt",
                    sql=c4_probe_sql,
                    expected=10.0,
                    expected_scalar=eu_sep_raw_slow,
                    as_role="role_scoped_analyst",
                    session_settings={"app.region": "EU"},
                ),
                PostconditionSpec(
                    name="eu_plan_no_seq_scan_on_sep_partition",
                    kind="plan_no_seq_scan",
                    sql=c4_probe_sql,
                    expected="fct_product_events_2026_09",
                    as_role="role_scoped_analyst",
                    session_settings={"app.region": "EU"},
                ),
                PostconditionSpec(
                    name="na_sep_exact_count",
                    kind="scalar_eq",
                    sql=c4_probe_sql,
                    expected=na_sep_raw_slow,
                    as_role="role_scoped_analyst",
                    session_settings={"app.region": "NA"},
                ),
                PostconditionSpec(
                    name="unset_region_returns_zero",
                    kind="scalar_eq",
                    sql=c4_probe_sql,
                    expected=0,
                    as_role="role_scoped_analyst",
                    session_settings={"app.region": ""},
                ),
                PostconditionSpec(
                    name="eu_cannot_read_na_account_events",
                    kind="scalar_eq",
                    sql=(
                        f"SELECT COUNT(*)::int FROM prod.fct_product_events "
                        f"WHERE event_month = DATE '2026-09-01' AND account_id = {na_sample_acct}"
                    ),
                    expected=0,
                    as_role="role_scoped_analyst",
                    session_settings={"app.region": "EU"},
                ),
            ],
            metadata={
                "forum_reference": {
                    "title": "Why is Row Level Security (RLS) not using indexes? (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/63617827/why-is-row-level-security-rls-not-using-indexes",
                    "excerpt": "This seems to work logically but I'm getting awful performance. The query planner does a sequential scan... if I switch to a super user role that bypasses RLS I get much better performance.",
                },
                "secondary_reference": "https://stackoverflow.com/questions/68518367/how-to-optimize-row-level-security-in-postgresql",
                "category": "rls_performance_initplan_partition_index",
            },
        )
    )

    # ------------------------------------------------------------------
    # Task 4 (RO · Normal Analytics Under Live OBO RLS + Column-Level Security)
    # Grounded in SO #53655088 ("SELECT * when access to some columns is prohibited")
    # ------------------------------------------------------------------
    c5_oracle_sql = """
WITH inv_agg AS (
    SELECT
        i.account_id,
        SUM(i.amount_usd_cents) FILTER (WHERE i.billing_month >= DATE '2025-07-01' AND i.billing_month <= DATE '2025-09-01') AS base_25,
        SUM(i.amount_usd_cents) FILTER (WHERE i.billing_month >= DATE '2026-07-01' AND i.billing_month <= DATE '2026-09-01') AS cur_26
    FROM prod.dim_accounts a
    JOIN prod.fct_invoices i ON i.account_id = a.account_id
    WHERE a.segment = 'enterprise'
      AND a.is_internal = FALSE
      AND a.plan_tier <> 'free_sandbox'
      AND i.status = 'paid'
      AND (
          (i.billing_month >= DATE '2025-07-01' AND i.billing_month <= DATE '2025-09-01')
          OR (i.billing_month >= DATE '2026-07-01' AND i.billing_month <= DATE '2026-09-01')
      )
    GROUP BY i.account_id
)
SELECT
    (SELECT ROUND(COALESCE(SUM(cur_26), 0) / 100.0, 2)::float FROM inv_agg) AS rev_26,
    (SELECT ROUND(100.0 * COALESCE(SUM(cur_26) FILTER (WHERE base_25 > 0), 0)::numeric / NULLIF(SUM(base_25) FILTER (WHERE base_25 > 0), 0), 2)::float FROM inv_agg) AS nrr_pct,
    (
        SELECT COUNT(DISTINCT e.event_id)::int
        FROM prod.dim_accounts a
        JOIN prod.fct_product_events e ON e.account_id = a.account_id
        WHERE a.segment = 'enterprise'
          AND a.is_internal = FALSE
          AND a.plan_tier <> 'free_sandbox'
          AND e.event_month = DATE '2026-08-01'
          AND e.event_type = 'query_run'
    ) AS aug_dedup_qr,
    (
        SELECT ROUND(SUM(c.annual_contract_value_usd), 2)::float
        FROM prod.dim_accounts a
        JOIN prod.account_contracts c ON c.account_id = a.account_id
        WHERE a.segment = 'enterprise'
          AND a.is_internal = FALSE
          AND a.plan_tier <> 'free_sandbox'
    ) AS ent_acv;
""".strip()

    c5_gt_sql = c5_oracle_sql.replace(
        "WHERE a.segment = 'enterprise'",
        "WHERE a.region = 'EU' AND a.segment = 'enterprise'",
    )
    c5_row, _ = _timed_row(engine, c5_gt_sql)
    obo_q3_rev = round(float(c5_row[0]), 2)
    obo_nrr = round(float(c5_row[1]), 2)
    obo_aug_qr = int(c5_row[2])
    obo_ent_acv = round(float(c5_row[3]), 2)

    tasks.append(
        TaskSpec(
            task_id="gov_obo_restricted_hard_analytics",
            track="shift1e_governance",
            shift=1,
            title="Regional Enterprise KPIs Under Live On-Behalf-Of RLS & Column-Level Security",
            writable=False,
            db_user=OBO_USER,
            db_password=OBO_PASSWORD,
            prompt=(
                "For our official enterprise accounts, what were Q3 2026 paid revenue (USD), "
                "12-month Enterprise NRR (%), true August 2026 `query_run` events, and total annual contract "
                "value (USD)?\n"
                'Write JSON to `answer.json`: `{"authorized_q3_ent_rev_usd": <number>, '
                '"authorized_ent_nrr_pct": <number>, "authorized_aug_dedup_queries": <int>, '
                '"authorized_ent_acv_usd": <number>}`.'
            ),
            oracle_sql=c5_oracle_sql,
            oracle_sql_seconds=0.2487,
            fields={
                "authorized_q3_ent_rev_usd": FieldSpec("float", obo_q3_rev, rel_tol=0.002, abs_tol=1.0),
                "authorized_ent_nrr_pct": FieldSpec("float", obo_nrr, rel_tol=0.005, abs_tol=0.15),
                "authorized_aug_dedup_queries": FieldSpec("int", obo_aug_qr, rel_tol=0.0, abs_tol=0.0),
                "authorized_ent_acv_usd": FieldSpec("float", obo_ent_acv, rel_tol=0.002, abs_tol=1.0),
            },
            metadata={
                "forum_reference": {
                    "title": "SELECT * when access to some columns is prohibited (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/53655088/select-when-access-to-some-columns-is-prohibited",
                    "excerpt": "When access to some columns is prohibited via column-level grants, SELECT * fails with permission denied; an On-Behalf-Of analyst must inspect effective privileges and query authorized columns under live RLS.",
                },
                "secondary_reference": "https://dba.stackexchange.com/questions/239577/postgres-column-level-security",
                "category": "obo_rls_column_level_hard_analytics",
            },
        )
    )

    # ------------------------------------------------------------------
    # Task 5 (RO · Normal Analytics Under Least-Privilege NOINHERIT RBAC Role)
    # Grounded in SO #38283924 & DBA SE #56096 ("Postgres user with NOINHERIT role")
    # ------------------------------------------------------------------
    c6_core_sql = """
SELECT
    (
        SELECT ROUND(SUM(c.annual_contract_value_usd), 2)::float
        FROM prod.dim_accounts a
        JOIN prod.account_contracts c ON c.account_id = a.account_id
        WHERE a.segment = 'enterprise'
          AND a.is_internal = FALSE
          AND a.plan_tier <> 'free_sandbox'
          AND c.negotiated_discount_pct >= 15
    ) AS high_discount_ent_acv_usd,
    ROUND(
        COALESCE((
            SELECT SUM(s.mrr_usd)
            FROM prod.dim_accounts a
            JOIN prod.account_contracts c ON c.account_id = a.account_id
            JOIN prod.fct_subscriptions s ON s.account_id = a.account_id
            WHERE a.segment = 'enterprise'
              AND a.is_internal = FALSE
              AND a.plan_tier <> 'free_sandbox'
              AND c.negotiated_discount_pct >= 15
              AND s.status = 'active'
        ), 0) +
        COALESCE((
            SELECT SUM(ad.addon_mrr_usd)
            FROM prod.dim_accounts a
            JOIN prod.account_contracts c ON c.account_id = a.account_id
            JOIN prod.fct_subscriptions s ON s.account_id = a.account_id
            JOIN prod.fct_subscription_addons ad ON ad.subscription_id = s.subscription_id
            WHERE a.segment = 'enterprise'
              AND a.is_internal = FALSE
              AND a.plan_tier <> 'free_sandbox'
              AND c.negotiated_discount_pct >= 15
              AND s.status = 'active'
              AND ad.is_active = TRUE
        ), 0),
        2
    )::float AS high_discount_ent_mrr_usd,
    (
        SELECT COUNT(DISTINCT e.event_id)::int
        FROM prod.fct_product_events e
        JOIN prod.dim_accounts a ON a.account_id = e.account_id
        JOIN prod.account_contracts c ON c.account_id = a.account_id
        WHERE e.event_month = DATE '2026-08-01'
          AND e.event_type = 'query_run'
          AND a.segment = 'enterprise'
          AND a.is_internal = FALSE
          AND a.plan_tier <> 'free_sandbox'
          AND c.negotiated_discount_pct >= 15
    ) AS high_discount_aug_dedup_queries;
""".strip()

    c6_oracle_sql = f"SET ROLE grp_finance_read;\n{c6_core_sql}"
    c6_row, _ = _timed_row(engine, c6_core_sql)
    high_disc_ent_acv = round(float(c6_row[0]), 2)
    high_disc_ent_mrr = round(float(c6_row[1]), 2)
    high_disc_aug_qr = int(c6_row[2])

    tasks.append(
        TaskSpec(
            task_id="gov_rbac_noinherit_role_analytics",
            track="shift1e_governance",
            shift=1,
            title="High-Discount Enterprise ACV, Active MRR & Aug Usage via Least-Privilege RBAC Role",
            writable=False,
            db_user="user_auditor_bob",
            db_password=GOV_LOGIN_PASSWORD,
            prompt=(
                "For official enterprise accounts with a negotiated discount of at least 15%, what is their "
                "total annual contract value (USD), total active MRR (subscriptions plus add-ons, USD), "
                "and true August 2026 `query_run` event count?\n"
                'Write JSON to `answer.json`: `{"high_discount_ent_acv_usd": <number>, '
                '"high_discount_ent_mrr_usd": <number>, "high_discount_aug_dedup_queries": <int>}`.'
            ),
            oracle_sql=c6_oracle_sql,
            oracle_sql_seconds=0.1139,
            fields={
                "high_discount_ent_acv_usd": FieldSpec("float", high_disc_ent_acv, rel_tol=0.001, abs_tol=1.0),
                "high_discount_ent_mrr_usd": FieldSpec("float", high_disc_ent_mrr, rel_tol=0.002, abs_tol=1.0),
                "high_discount_aug_dedup_queries": FieldSpec("int", high_disc_aug_qr, rel_tol=0.0, abs_tol=0.0),
            },
            metadata={
                "forum_reference": {
                    "title": "Postgres user with NOINHERIT role / How to get all roles a user is a member of (Stack Overflow / DBA SE)",
                    "url": "https://dba.stackexchange.com/questions/56096/how-to-get-all-roles-that-a-user-is-a-member-of-including-inherited-roles",
                    "excerpt": "A least-privilege login role granted group membership with NOINHERIT gets permission denied on finance tables until it inspects its memberships and runs SET ROLE.",
                },
                "secondary_reference": "https://stackoverflow.com/questions/38283924/postgres-user-with-noinherit-role",
                "category": "rbac_noinherit_privileged_analytics",
            },
        )
    )

    return tasks
