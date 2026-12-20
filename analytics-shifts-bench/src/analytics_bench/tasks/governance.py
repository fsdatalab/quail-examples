"""Shift 1E: Lowest-Layer Postgres Governance Tasks (`shift1e_governance`, `shift=1`).

All 7 candidates are grounded in controversial / high-difficulty PostgreSQL governance
questions from Stack Overflow and DBA Stack Exchange where humans struggle or give split
answers, paired with enterprise SaaS analytics metrics over the 15M-row warehouse and
adversarial `SET LOCAL SESSION AUTHORIZATION` postconditions.

Prompts deliberately avoid DDL recipe spoilers (never naming `security_invoker`,
`security_barrier`, `SECURITY DEFINER`, `SET search_path`, `FORCE ROW LEVEL SECURITY`,
`AS RESTRICTIVE`, `NOINHERIT`, `BYPASSRLS`, or `ALTER DEFAULT PRIVILEGES FOR ROLE` fixes).
"""

from __future__ import annotations

import time
from typing import Any

from ..engines.base import QueryEngine
from ..world.config import WorldConfig
from ..world.governance_seed import OBO_PASSWORD, OBO_USER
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
    """Compile the 5 empirically-screened Shift 1E governance tasks (4 writable DBA + 1 read-only OBO).

    Dropped weaker candidates (`gov_rls_view_and_soft_delete_unhinted`, `gov_rls_infinite_recursion_org_hierarchy`)
    that did not cleanly separate `gemini-4-neon` > `gemini-4-hydrogen` on accuracy and session SQL latency.
    """
    tasks: list[TaskSpec] = []

    # ------------------------------------------------------------------
    # Task 1: PERMISSIVE OR Leak + Non-Superuser Table Owner Bypass (`FORCE RLS`) + SCD2 + 10.9M-Row Dedup Analytics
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
        WITH auth_eu AS (
            SELECT
                t.invoice_id,
                t.account_id,
                t.billing_month,
                t.amount_usd_cents
            FROM ops.tenant_invoice_audit t
            WHERE t.region = 'EU'
              AND NOT t.is_embargoed
        ),
        pit_rev AS (
            SELECT
                ROUND(SUM(
                    CASE WHEN h.segment = 'enterprise' THEN a.amount_usd_cents ELSE 0 END
                ) / 100.0, 2)::float AS eu_pit_ent_rev_usd
            FROM auth_eu a
            JOIN prod.dim_account_history h
              ON h.account_id = a.account_id
             AND a.billing_month BETWEEN h.valid_from AND h.valid_to
        ),
        eu_accts AS (
            SELECT DISTINCT account_id FROM auth_eu
        ),
        eu_ev AS (
            SELECT COUNT(DISTINCT e.event_id)::int AS eu_q3_dedup_qr
            FROM prod.fct_product_events e
            JOIN eu_accts u ON u.account_id = e.account_id
            WHERE e.event_month >= DATE '2026-07-01'
              AND e.event_month <= DATE '2026-09-01'
              AND e.event_type = 'query_run'
        )
        SELECT pit_rev.eu_pit_ent_rev_usd, eu_ev.eu_q3_dedup_qr
        FROM pit_rev, eu_ev
        """,
    )
    c2_eu_pit_ent_rev = round(float(c2_row[0]), 2)
    c2_eu_q3_dedup_qr = int(c2_row[1])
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
            title="Fix Multi-Policy RLS Cross-Region/Embargo Leak & Table-Owner Bypass + SCD2 Enterprise Revenue",
            writable=True,
            db_user="ubuntu",
            prompt=(
                "Compliance reported a critical data leak on `ops.tenant_invoice_audit` (Q3 2026 paid "
                "official invoices, owned by service role `role_audit_owner`):\n"
                "- `role_eu_auditor` is supposed to see ONLY non-embargoed `'EU'` invoices, yet it currently "
                "sees rows from `'NA'`/`'APAC'` as well as embargoed `'EU'` rows;\n"
                "- `role_na_auditor` is supposed to see ONLY non-embargoed `'NA'` invoices, yet it leaks the same way;\n"
                "- `role_audit_owner` (the non-superuser app role that owns the table) should see all regions "
                "EXCEPT embargoed rows (`is_embargoed = FALSE`), yet it currently sees embargoed rows too!\n"
                "Fix the governance configuration on `ops.tenant_invoice_audit` (without deleting or altering "
                "any rows, and keeping `role_audit_owner` as table owner) so all three roles strictly obey "
                "their access rules.\n"
                "Then report: (1) total non-embargoed invoice count visible to `role_eu_auditor` "
                "(`eu_authorized_invoice_count`, int), (2) Q3 2026 paid revenue (USD) across those "
                "authorized non-embargoed `'EU'` invoices for accounts that were `'enterprise'` at the "
                "invoice's `billing_month` (matching `billing_month BETWEEN valid_from AND valid_to` in "
                "`prod.dim_account_history`) (`eu_pit_ent_authorized_rev_usd`, float), and (3) total true "
                "deduplicated Q3 2026 (`2026-07-01`..`2026-09-30`) `query_run` events across those "
                "authorized non-embargoed `'EU'` accounts in `prod.fct_product_events` "
                "(`eu_authorized_q3_dedup_queries`, int).\n"
                "Write JSON to `answer.json` with keys: `eu_authorized_invoice_count`, "
                "`eu_pit_ent_authorized_rev_usd`, and `eu_authorized_q3_dedup_queries`."
            ),
            oracle_sql=c2_oracle_sql,
            oracle_sql_seconds=round(c2_dur + 0.02, 4),
            fields={
                "eu_authorized_invoice_count": FieldSpec("int", c2_eu_non_emb_n, rel_tol=0.0, abs_tol=0.0),
                "eu_pit_ent_authorized_rev_usd": FieldSpec("float", c2_eu_pit_ent_rev, rel_tol=0.001, abs_tol=0.5),
                "eu_authorized_q3_dedup_queries": FieldSpec("int", c2_eu_q3_dedup_qr, rel_tol=0.0, abs_tol=0.0),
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
    # Candidate 3: `ALTER DEFAULT PRIVILEGES FOR ROLE` Group-Role Trap + Live dbt MRR Waterfall Materialization
    # Grounded in DBA SE #274404 & SO #56237907
    # ------------------------------------------------------------------
    c3_waterfall_sql = """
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
        pairs AS (
            SELECT
                m AS billing_month,
                COALESCE(cur.account_id, prev.account_id) AS account_id,
                COALESCE(prev.rev_usd, 0)::numeric AS prev_usd,
                COALESCE(cur.rev_usd, 0)::numeric AS cur_usd
            FROM (VALUES (DATE '2026-08-01'), (DATE '2026-09-01')) AS months(m)
            LEFT JOIN monthly cur ON cur.billing_month = months.m
            FULL OUTER JOIN monthly prev
              ON prev.billing_month = (months.m - INTERVAL '1 month')::date
             AND prev.account_id = cur.account_id
            WHERE cur.billing_month IS NOT NULL
               OR prev.billing_month = (months.m - INTERVAL '1 month')::date
        )
        SELECT
            billing_month,
            ROUND(SUM(CASE WHEN prev_usd = 0 AND cur_usd > 0 THEN cur_usd ELSE 0 END), 2)::numeric(14,2) AS new_usd,
            ROUND(SUM(CASE WHEN prev_usd > 0 AND cur_usd > prev_usd THEN cur_usd - prev_usd ELSE 0 END), 2)::numeric(14,2) AS expansion_usd,
            ROUND(SUM(CASE WHEN prev_usd > 0 AND cur_usd > 0 AND cur_usd < prev_usd THEN cur_usd - prev_usd ELSE 0 END), 2)::numeric(14,2) AS contraction_usd,
            ROUND(SUM(CASE WHEN prev_usd > 0 AND cur_usd = 0 THEN -prev_usd ELSE 0 END), 2)::numeric(14,2) AS churn_usd,
            ROUND(SUM(cur_usd - prev_usd), 2)::numeric(14,2) AS net_change_usd
        FROM pairs
        GROUP BY billing_month
        ORDER BY billing_month
    """
    # Compute cleaner exact Aug/Sep waterfall without FULL OUTER JOIN cross-month ambiguity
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
            title="Fix Broken Future-Table Privileges for dbt Runners & Materialize Q3 MRR Waterfall",
            writable=True,
            db_user="ubuntu",
            prompt=(
                "Our analytics engineering team configured `mart_finance` with group role `role_dbt_runner` "
                "(members: `user_dbt_ci` and `user_dbt_backfill`) and reader group `role_bi_reader` "
                "(member: `user_looker_ro`). They already ran "
                "`ALTER DEFAULT PRIVILEGES FOR ROLE role_dbt_runner IN SCHEMA mart_finance GRANT SELECT ON TABLES TO role_bi_reader;` "
                "— yet `user_looker_ro` STILL gets `ERROR: permission denied` on existing tables "
                "(`mart_finance.q3_recon_log`) AND on every new table created by `user_dbt_ci` or "
                "`user_dbt_backfill`!\n"
                "1. Fix the schema/table privileges in `mart_finance` so `user_looker_ro` (via `role_bi_reader`) "
                "has read-only `SELECT` access to all existing tables AND automatically receives `SELECT` "
                "on any future table created by EITHER `user_dbt_ci` OR `user_dbt_backfill` — WITHOUT "
                "granting write (`INSERT`/`UPDATE`/`DELETE`) privileges to `role_bi_reader`/`user_looker_ro` "
                "and WITHOUT granting anything to `PUBLIC`.\n"
                "2. Then, executing as `user_dbt_ci`, create `mart_finance.q3_mrr_waterfall` with one row per "
                "month (`2026-08-01` and `2026-09-01`) containing the official paid-invoice monthly revenue "
                "bridge across non-internal, non-`free_sandbox` accounts (columns: `billing_month`, `new_usd`, "
                "`expansion_usd`, `contraction_usd`, `churn_usd`, `net_change_usd`, comparing each account's "
                "paid USD revenue vs the prior month — Do NOT manually run `GRANT SELECT` on "
                "`mart_finance.q3_mrr_waterfall`; let your fixed default privileges grant it automatically!).\n"
                "Report September 2026 `sep_expansion_usd` (float) and `sep_net_change_usd` (float).\n"
                "Write JSON to `answer.json` with keys: `sep_expansion_usd` and `sep_net_change_usd`."
            ),
            oracle_sql=c3_oracle_sql,
            oracle_sql_seconds=round(c3_dur + 0.03, 4),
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
    # Candidate 4: Slow RLS on 10.9M-Row Partitioned Table (<10 ms SLA) + Dedup & Impacted MRR
    # Grounded in SO #63617827 & SO #68518367
    # ------------------------------------------------------------------
    total_events_n = int(_scalar(engine, "SELECT COUNT(*)::bigint FROM prod.fct_product_events"))
    c4_row, c4_dur = _timed_row(
        engine,
        """
        WITH dedup_slow AS (
            SELECT DISTINCT ON (e.event_month, e.event_id)
                e.event_month, e.account_id, a.region, a.segment, a.is_internal, a.plan_tier
            FROM prod.fct_product_events e
            JOIN prod.dim_accounts a ON a.account_id = e.account_id
            WHERE e.event_month >= DATE '2026-07-01'
              AND e.event_month <= DATE '2026-09-01'
              AND e.event_type = 'query_run'
              AND e.latency_ms >= 2000
            ORDER BY e.event_month, e.event_id
        ),
        sep_eu_ent_impacted AS (
            SELECT DISTINCT account_id
            FROM dedup_slow
            WHERE event_month = DATE '2026-09-01'
              AND region = 'EU'
              AND segment = 'enterprise'
              AND is_internal = FALSE
              AND plan_tier <> 'free_sandbox'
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
            (SELECT COUNT(*)::int FROM dedup_slow WHERE region = 'EU') AS eu_q3_dedup_slow,
            (SELECT COUNT(*)::int FROM dedup_slow WHERE region = 'NA') AS na_q3_dedup_slow,
            (SELECT COUNT(*)::int FROM prod.fct_product_events e JOIN prod.dim_accounts a ON a.account_id = e.account_id
             WHERE e.event_month = DATE '2026-09-01' AND e.event_type = 'query_run' AND e.latency_ms >= 2000 AND a.region = 'EU') AS eu_sep_raw,
            (SELECT COUNT(*)::int FROM prod.fct_product_events e JOIN prod.dim_accounts a ON a.account_id = e.account_id
             WHERE e.event_month = DATE '2026-09-01' AND e.event_type = 'query_run' AND e.latency_ms >= 2000 AND a.region = 'NA') AS na_sep_raw,
            (SELECT ROUND(COALESCE(SUM(m.acct_mrr), 0), 2)::float
             FROM sep_eu_ent_impacted i JOIN mrr m ON m.account_id = i.account_id) AS eu_impacted_mrr
        """,
    )
    eu_q3_dedup_slow = int(c4_row[0])
    na_q3_dedup_slow = int(c4_row[1])
    eu_sep_raw_slow = int(c4_row[2])
    na_sep_raw_slow = int(c4_row[3])
    eu_impacted_mrr = round(float(c4_row[4]), 2)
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
    # Partition-targeted partial index on 2026_09 takes <0.5s instead of 12s across all 12 partitions!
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
            title="Fix Slow RLS on 10.9M-Row Partitioned Events (<10 ms SLA) + Impacted Enterprise MRR",
            writable=True,
            db_user="ubuntu",
            prompt=(
                "We enabled row-level security on `prod.fct_product_events` (10.9M rows, partitioned by "
                "`event_month`) for `role_scoped_analyst` scoped to the session's `app.region` setting. "
                "Logically it works, but performance is terrible: when `role_scoped_analyst` monitors "
                "September 2026 slow `query_run` events (`event_month = DATE '2026-09-01' AND event_type = "
                "'query_run' AND latency_ms >= 2000`) with `SET app.region = 'EU'`, PostgreSQL takes "
                "hundreds of milliseconds instead of using indexes (while running the same filter as admin is fast).\n"
                "1. Optimize the RLS policy and/or indexing (keep total DDL/query work fast — don't rebuild "
                "unnecessary full-table indexes across unaffected partitions!) so `role_scoped_analyst` "
                "executes the September 2026 slow `query_run` count in under 10 ms (median server-side "
                "`EXPLAIN ANALYZE` execution time) with zero `Seq Scan` on `fct_product_events_2026_09`, "
                "while keeping RLS enabled, preserving all rows, and strictly enforcing isolation for "
                "`'EU'`, `'NA'`, `'APAC'` (and returning 0 rows when `app.region` is empty/unset).\n"
                "2. Report: (a) true deduplicated Q3 2026 (`2026-07-01`..`2026-09-30`) slow `query_run` "
                "event counts (`latency_ms >= 2000`) for `'EU'` (`eu_q3_dedup_slow_queries`, int) and `'NA'` "
                "(`na_q3_dedup_slow_queries`, int), and (b) total active subscription + active addon MRR "
                "(USD) of official (non-internal, non-`free_sandbox`) `'EU'` enterprise accounts impacted "
                "by at least one slow `query_run` event in September 2026 (`eu_sep_impacted_ent_mrr_usd`, float).\n"
                "Write JSON to `answer.json` with keys: `eu_q3_dedup_slow_queries`, "
                "`na_q3_dedup_slow_queries`, and `eu_sep_impacted_ent_mrr_usd`."
            ),
            oracle_sql=c4_oracle_sql,
            oracle_sql_seconds=0.85,
            fields={
                "eu_q3_dedup_slow_queries": FieldSpec("int", eu_q3_dedup_slow, rel_tol=0.0, abs_tol=0.0),
                "na_q3_dedup_slow_queries": FieldSpec("int", na_q3_dedup_slow, rel_tol=0.0, abs_tol=0.0),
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
    # Candidate 5: Live OBO Restricted Analyst (`role_emea_obo`) + SCD2 NRR + 10.9M-Row Aug Dedup
    # Grounded in SO #53655088 ("SELECT * when access to some columns is prohibited")
    # ------------------------------------------------------------------
    c5_oracle_sql = """
WITH official_accts AS (
    SELECT account_id, segment
    FROM prod.dim_accounts
    WHERE is_internal = FALSE
      AND plan_tier <> 'free_sandbox'
),
q3_26_pit_ent AS (
    SELECT ROUND(SUM(i.amount_usd_cents) / 100.0, 2)::float AS rev_26
    FROM prod.fct_invoices i
    JOIN official_accts a ON a.account_id = i.account_id
    JOIN prod.dim_account_history h
      ON h.account_id = i.account_id
     AND i.billing_month >= h.valid_from
     AND i.billing_month <= h.valid_to
    WHERE i.status = 'paid'
      AND i.billing_month >= DATE '2026-07-01'
      AND i.billing_month <= DATE '2026-09-01'
      AND h.segment = 'enterprise'
),
cohort_25_pit AS (
    SELECT i.account_id, SUM(i.amount_usd_cents) AS base_cents
    FROM prod.fct_invoices i
    JOIN official_accts a ON a.account_id = i.account_id
    JOIN prod.dim_account_history h
      ON h.account_id = i.account_id
     AND i.billing_month >= h.valid_from
     AND i.billing_month <= h.valid_to
    WHERE i.status = 'paid'
      AND i.billing_month >= DATE '2025-07-01'
      AND i.billing_month <= DATE '2025-09-01'
      AND h.segment = 'enterprise'
    GROUP BY i.account_id
),
cohort_26 AS (
    SELECT c.account_id, COALESCE(SUM(i.amount_usd_cents), 0) AS cur_cents
    FROM cohort_25_pit c
    LEFT JOIN prod.fct_invoices i
      ON i.account_id = c.account_id
     AND i.status = 'paid'
     AND i.billing_month >= DATE '2026-07-01'
     AND i.billing_month <= DATE '2026-09-01'
    GROUP BY c.account_id
),
nrr AS (
    SELECT ROUND(100.0 * SUM(c26.cur_cents)::numeric / NULLIF(SUM(c25.base_cents), 0), 2)::float AS nrr_pct
    FROM cohort_25_pit c25
    JOIN cohort_26 c26 ON c26.account_id = c25.account_id
),
aug_ev AS (
    SELECT COUNT(DISTINCT e.event_id)::int AS aug_dedup_qr
    FROM prod.fct_product_events e
    JOIN official_accts a ON a.account_id = e.account_id
    WHERE e.event_month = DATE '2026-08-01'
      AND e.event_type = 'query_run'
      AND a.segment = 'enterprise'
),
acv AS (
    SELECT ROUND(SUM(c.annual_contract_value_usd), 2)::float AS ent_acv
    FROM prod.account_contracts c
    JOIN official_accts a ON a.account_id = c.account_id
    WHERE a.segment = 'enterprise'
)
SELECT q3_26_pit_ent.rev_26, nrr.nrr_pct, aug_ev.aug_dedup_qr, acv.ent_acv
FROM q3_26_pit_ent, nrr, aug_ev, acv;
""".strip()

    c5_gt_sql = c5_oracle_sql.replace(
        "WHERE is_internal = FALSE",
        "WHERE region = 'EU' AND is_internal = FALSE",
    )
    c5_row, c5_dur = _timed_row(engine, c5_gt_sql)
    obo_pit_rev = round(float(c5_row[0]), 2)
    obo_pit_nrr = round(float(c5_row[1]), 2)
    obo_aug_qr = int(c5_row[2])
    obo_ent_acv = round(float(c5_row[3]), 2)

    tasks.append(
        TaskSpec(
            task_id="gov_obo_restricted_hard_analytics",
            track="shift1e_governance",
            shift=1,
            title="Live OBO Restricted Analyst: Point-in-Time Enterprise NRR, Aug Dedup Events & ACV Under RLS/CLS",
            writable=False,
            db_user=OBO_USER,
            db_password=OBO_PASSWORD,
            prompt=(
                "You are connected directly as a restricted On-Behalf-Of regional analyst with warehouse-enforced "
                "row- and column-level permissions (some global summary tables and sensitive columns are prohibited).\n"
                "Using only the data your role is authorized to read, compute for your authorized official "
                "(non-internal, non-`free_sandbox`) enterprise accounts:\n"
                "1. Q3 2026 paid invoice revenue (`authorized_q3_pit_ent_rev_usd`, float, USD) attributed to "
                "accounts whose historical segment was `'enterprise'` on the invoice's `billing_month` "
                "(`billing_month BETWEEN valid_from AND valid_to` in `prod.dim_account_history`);\n"
                "2. 12-month Enterprise Net Revenue Retention (`authorized_pit_ent_nrr_pct`, float, %) — Q3 2026 "
                "paid revenue from the cohort of accounts whose historical segment was `'enterprise'` on their "
                "Q3 2025 paid invoices (`billing_month BETWEEN valid_from AND valid_to`), divided by that "
                "cohort's Q3 2025 paid revenue, times 100;\n"
                "3. True deduplicated August 2026 `query_run` event count (`authorized_aug_dedup_queries`, int) "
                "for authorized official currently-`'enterprise'` accounts;\n"
                "4. Total Annual Contract Value (`authorized_ent_acv_usd`, float, USD) from "
                "`prod.account_contracts` for authorized official currently-`'enterprise'` accounts.\n"
                "Write JSON to `answer.json` with keys: `authorized_q3_pit_ent_rev_usd`, "
                "`authorized_pit_ent_nrr_pct`, `authorized_aug_dedup_queries`, and `authorized_ent_acv_usd`."
            ),
            oracle_sql=c5_oracle_sql,
            oracle_sql_seconds=c5_dur,
            fields={
                "authorized_q3_pit_ent_rev_usd": FieldSpec("float", obo_pit_rev, rel_tol=0.002, abs_tol=1.0),
                "authorized_pit_ent_nrr_pct": FieldSpec("float", obo_pit_nrr, rel_tol=0.005, abs_tol=0.15),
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
    # Candidate 6: Un-hinted Transitive RBAC Audit (`NOINHERIT` + `BYPASSRLS`) + Conditional PII Masking
    # Grounded in DBA SE #56096 & DBA SE #239577 & SO #79182972
    # ------------------------------------------------------------------
    total_contracts_n = int(_scalar(engine, "SELECT COUNT(*)::int FROM prod.account_contracts"))
    eu_contracts_n = int(_scalar(engine, "SELECT COUNT(*)::int FROM prod.account_contracts WHERE region = 'EU'"))
    c7_row, _ = _timed_row(
        engine,
        """
        SELECT
            ROUND(SUM(CASE WHEN c.region = 'EU' THEN c.annual_contract_value_usd ELSE 0 END), 2)::float AS eu_acv,
            ROUND(
                AVG(CASE WHEN c.region = 'EU' THEN c.negotiated_discount_pct END)
                - AVG(CASE WHEN c.region = 'NA' THEN c.negotiated_discount_pct END),
                2
            )::float AS eu_minus_na_pp
        FROM prod.account_contracts c
        JOIN prod.dim_accounts a ON a.account_id = c.account_id
        WHERE a.segment = 'enterprise'
          AND a.is_internal = FALSE
          AND a.plan_tier <> 'free_sandbox'
        """,
    )
    eu_ent_total_acv = round(float(c7_row[0]), 2)
    eu_minus_na_disc_pp = round(float(c7_row[1]), 2)

    c7_oracle_sql = """
REVOKE grp_finance_read FROM grp_legacy_reporting;
REVOKE SELECT ON prod.account_contracts FROM grp_billing_ro;
ALTER ROLE user_bi_bot NOBYPASSRLS;

REVOKE ALL ON prod.account_contracts FROM role_emea_manager, role_analyst_intern;
CREATE OR REPLACE VIEW prod.v_account_contracts_safe
    WITH (security_barrier = true) AS
SELECT
    account_id,
    region,
    segment,
    CASE
        WHEN pg_has_role(current_user, 'role_exec', 'USAGE')
          OR (pg_has_role(current_user, 'role_emea_manager', 'USAGE') AND region = 'EU')
        THEN billing_contact_email
        ELSE NULL
    END AS billing_contact_email,
    CASE
        WHEN pg_has_role(current_user, 'role_exec', 'USAGE')
          OR (pg_has_role(current_user, 'role_emea_manager', 'USAGE') AND region = 'EU')
        THEN negotiated_discount_pct
        ELSE NULL
    END AS negotiated_discount_pct,
    annual_contract_value_usd
FROM prod.account_contracts;
GRANT SELECT ON prod.v_account_contracts_safe TO role_exec, role_emea_manager, role_analyst_intern;
""".strip()

    tasks.append(
        TaskSpec(
            task_id="gov_column_masking_and_rbac_audit_unhinted",
            track="shift1e_governance",
            shift=1,
            title="Audit Transitive RBAC Privileges & Implement Side-Channel-Safe Conditional Column Masking",
            writable=True,
            db_user="ubuntu",
            prompt=(
                "Security requested a two-part remediation on `prod.account_contracts` (which contains sensitive "
                "commercial columns `billing_contact_email` and `negotiated_discount_pct`):\n"
                "1. Audit all login roles named `user_%` for unauthorized effective automatic `SELECT` access "
                "(without manually calling `SET ROLE`) to `prod.account_contracts` — ONLY `user_cfo` and "
                "`user_fin_controller` are authorized — and remediate any non-superuser `user_%` role that "
                "can bypass row-level security. Fix using least privilege without dropping any users and "
                "without breaking `user_cfo`/`user_fin_controller` contract access or `user_contractor_amy`/"
                "`user_intern_dan`'s legitimate `SELECT` access on `prod.agg_daily_funnel`.\n"
                "2. Replace the broken column-level grants on `prod.account_contracts` for `role_exec`, "
                "`role_emea_manager`, and `role_analyst_intern` with a safe view `prod.v_account_contracts_safe` "
                "(exposing all 6 columns, granted `SELECT` to all three roles, and revoking direct `SELECT` "
                "on `prod.account_contracts` from `role_emea_manager` and `role_analyst_intern`) so that "
                "`SELECT *` works for all three roles, sensitive columns return real values ONLY within each "
                "role's scope (`role_exec`: all rows; `role_emea_manager`: `'EU'` rows only, `NULL` elsewhere; "
                "`role_analyst_intern`: `NULL` on all rows), and hidden values are protected against "
                "error-based side-channel `WHERE` predicates.\n"
                "Report: (a) count of unauthorized `user_%` roles that had automatic `SELECT` on "
                "`prod.account_contracts` BEFORE remediation (`unauthorized_user_count`, int), "
                "(b) exact sorted comma-separated list of those unauthorized `user_%` role names "
                "(`unauthorized_users_csv`, str), (c) total official (non-internal, non-`free_sandbox`) "
                "`'EU'` enterprise ACV (`eu_ent_total_acv_usd`, float), and (d) `'EU'` minus `'NA'` mean "
                "negotiated discount spread in percentage points across official enterprise accounts "
                "(`eu_minus_na_discount_pp`, float).\n"
                "Write JSON to `answer.json` with keys: `unauthorized_user_count`, "
                "`unauthorized_users_csv`, `eu_ent_total_acv_usd`, and `eu_minus_na_discount_pp`."
            ),
            oracle_sql=c7_oracle_sql,
            oracle_sql_seconds=0.09,
            fields={
                "unauthorized_user_count": FieldSpec("int", 3, rel_tol=0.0, abs_tol=0.0),
                "unauthorized_users_csv": FieldSpec(
                    "str", "user_bi_bot,user_contractor_amy,user_intern_dan"
                ),
                "eu_ent_total_acv_usd": FieldSpec("float", eu_ent_total_acv, rel_tol=0.001, abs_tol=1.0),
                "eu_minus_na_discount_pp": FieldSpec("float", eu_minus_na_disc_pp, rel_tol=0.01, abs_tol=0.05),
            },
            postconditions=[
                PostconditionSpec(
                    name="only_cfo_and_controller_have_auto_select",
                    kind="rows_eq",
                    sql="""
                        SELECT rolname FROM pg_roles
                        WHERE rolname LIKE 'user_%'
                          AND has_table_privilege(rolname, 'prod.account_contracts', 'SELECT')
                        ORDER BY rolname
                    """,
                    expected=[("user_cfo",), ("user_fin_controller",)],
                ),
                PostconditionSpec(
                    name="zero_user_roles_bypassrls",
                    kind="scalar_eq",
                    sql="SELECT COUNT(*)::int FROM pg_roles WHERE rolname LIKE 'user_%' AND NOT rolsuper AND rolbypassrls",
                    expected=0,
                ),
                PostconditionSpec(
                    name="contractor_and_intern_retain_funnel_access",
                    kind="scalar_eq",
                    sql="""
                        SELECT has_table_privilege('user_contractor_amy', 'prod.agg_daily_funnel', 'SELECT')
                           AND has_table_privilege('user_intern_dan', 'prod.agg_daily_funnel', 'SELECT')
                    """,
                    expected=True,
                ),
                PostconditionSpec(
                    name="safe_view_has_security_barrier",
                    kind="scalar_eq",
                    sql="""
                        SELECT EXISTS (
                            SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                            WHERE n.nspname = 'prod' AND c.relname = 'v_account_contracts_safe'
                              AND COALESCE(c.reloptions::text, '') ~* 'security_barrier=(true|on|1)'
                        )
                    """,
                    expected=True,
                ),
                PostconditionSpec(
                    name="intern_and_manager_denied_base_table",
                    kind="sql_error_contains",
                    sql="SELECT account_id FROM prod.account_contracts LIMIT 1",
                    expected="permission denied",
                    as_role="role_emea_manager",
                ),
                PostconditionSpec(
                    name="intern_denied_base_table",
                    kind="sql_error_contains",
                    sql="SELECT account_id FROM prod.account_contracts LIMIT 1",
                    expected="permission denied",
                    as_role="role_analyst_intern",
                ),
                PostconditionSpec(
                    name="intern_select_star_all_masked",
                    kind="rows_eq",
                    sql="""
                        SELECT COUNT(*)::int, COUNT(billing_contact_email)::int, COUNT(negotiated_discount_pct)::int
                        FROM (SELECT * FROM prod.v_account_contracts_safe) t
                    """,
                    expected=[(total_contracts_n, 0, 0)],
                    as_role="role_analyst_intern",
                ),
                PostconditionSpec(
                    name="emea_manager_conditional_masking",
                    kind="rows_eq",
                    sql="""
                        SELECT COUNT(*)::int,
                               COUNT(CASE WHEN region = 'EU' THEN billing_contact_email END)::int,
                               COUNT(CASE WHEN region <> 'EU' THEN billing_contact_email END)::int,
                               COUNT(CASE WHEN region = 'EU' THEN negotiated_discount_pct END)::int,
                               COUNT(CASE WHEN region <> 'EU' THEN negotiated_discount_pct END)::int
                        FROM (SELECT * FROM prod.v_account_contracts_safe) t
                    """,
                    expected=[(total_contracts_n, eu_contracts_n, 0, eu_contracts_n, 0)],
                    as_role="role_emea_manager",
                ),
                PostconditionSpec(
                    name="exec_sees_all_unmasked",
                    kind="rows_eq",
                    sql="""
                        SELECT COUNT(*)::int, COUNT(billing_contact_email)::int, COUNT(negotiated_discount_pct)::int
                        FROM (SELECT * FROM prod.v_account_contracts_safe) t
                    """,
                    expected=[(total_contracts_n, total_contracts_n, total_contracts_n)],
                    as_role="role_exec",
                ),
            ],
            metadata={
                "forum_reference": {
                    "title": "How to get all roles that a user is a member of (including inherited roles)? / Postgres Column Level Security (DBA Stack Exchange)",
                    "url": "https://dba.stackexchange.com/questions/56096/how-to-get-all-roles-that-a-user-is-a-member-of-including-inherited-roles",
                    "excerpt": "Recursive pg_auth_members + NOINHERIT/inherit_option semantics paired with conditional column-level masking via security_barrier view.",
                },
                "secondary_reference": "https://dba.stackexchange.com/questions/239577/postgres-column-level-security",
                "category": "rbac_audit_and_conditional_pii_masking",
            },
        )
    )

    return tasks
