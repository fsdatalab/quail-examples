"""Shift 2 tracks:
  - Track 2A (Context Curation / "Shift Evals Left"): update a stale T1 context layer
    using ops.dbt_pull_requests + ops.slack_messages + live warehouse, graded end-to-end
    by downstream Shift-1 task accuracy!
  - Track 2C (Trace Analytics): ingest real Shift-1 JSONL execution traces into a
    Postgres `traces` schema and compile deterministic analytical tasks over those traces!
"""

from __future__ import annotations

import datetime as dt
import json
import statistics
from pathlib import Path
from typing import Any

import psycopg

from analytics_bench.engines.base import QueryEngine
from analytics_bench.world.config import WorldConfig

from .spec import FieldSpec, TaskSpec


CURATION_PROMPT = """The analytics context layer in `./context/` is stale (from Q1 2026).
Recent schema changes, table deprecations, data quality incidents, and official metric
definition updates have occurred since then and are recorded in the warehouse's operational
tables (`ops.dbt_pull_requests`, `ops.slack_messages`) and live schemas.

Investigate what changed and update the files in `./context/` (such as `semantic_models.yml`
and `operational_notes.md`) so that any downstream analyst agent reading `./context/` will:
1. Use the current authoritative tables (and avoid deprecated tables),
2. Apply all current official metric definitions and exclusion rules,
3. Account for historical metric breaks and known duplicate-ingestion windows.

Edit the files in `./context/` in place. When finished, write a brief summary JSON to
`answer.json` with keys `{"files_updated": [<str>, ...], "changes_found": <int>}`."""

# Downstream tasks affected by the T1 -> T2 context drift
CURATION_DOWNSTREAM_TASK_IDS = [
    "1a_aug_api_calls",
    "1b_enterprise_mqls_q3",
    "1b_metric_break_apples_to_apples",
    "1b_official_enterprise_nrr",
]


def ingest_traces_to_postgres(
    trace_jsonl_path: Path,
    *,
    admin_dsn: str = "dbname=asbench_saas user=ubuntu",
    ro_user: str = "analyst_ro",
) -> dict[str, int]:
    """Load Shift-1 JSONL run traces into `traces.agent_runs` and `traces.sql_executions`."""
    runs: list[dict[str, Any]] = []
    with trace_jsonl_path.open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                runs.append(json.loads(line))

    with psycopg.connect(admin_dsn, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS traces")
            cur.execute("DROP TABLE IF EXISTS traces.sql_executions")
            cur.execute("DROP TABLE IF EXISTS traces.agent_runs")
            cur.execute(
                """
                CREATE TABLE traces.agent_runs (
                    run_id                  TEXT PRIMARY KEY,
                    model                   TEXT NOT NULL,
                    task_id                 TEXT NOT NULL,
                    track                   TEXT NOT NULL,
                    context_mode            TEXT NOT NULL,
                    trial                   INTEGER NOT NULL,
                    passed                  BOOLEAN NOT NULL,
                    score                   DOUBLE PRECISION NOT NULL,
                    sql_seconds             DOUBLE PRECISION NOT NULL,
                    unmerged_sql_seconds    DOUBLE PRECISION NOT NULL,
                    oracle_sql_seconds      DOUBLE PRECISION NOT NULL,
                    num_queries             INTEGER NOT NULL,
                    num_errors              INTEGER NOT NULL,
                    turns                   INTEGER NOT NULL,
                    prompt_tokens           INTEGER NOT NULL,
                    output_tokens           INTEGER NOT NULL,
                    thought_tokens          INTEGER NOT NULL,
                    wall_seconds            DOUBLE PRECISION NOT NULL
                );

                CREATE TABLE traces.sql_executions (
                    exec_id         BIGSERIAL PRIMARY KEY,
                    run_id          TEXT NOT NULL,
                    query_index     INTEGER NOT NULL,
                    sql_text        TEXT NOT NULL,
                    t_start         DOUBLE PRECISION NOT NULL,
                    t_end           DOUBLE PRECISION NOT NULL,
                    duration_s      DOUBLE PRECISION NOT NULL,
                    row_count       INTEGER NOT NULL,
                    bytes_returned  INTEGER NOT NULL,
                    truncated       BOOLEAN NOT NULL,
                    error           TEXT,
                    is_explain      BOOLEAN NOT NULL
                );
                """
            )
            n_runs = 0
            n_execs = 0
            for idx, r in enumerate(runs):
                run_id = r.get("run_id") or f"run_{idx:05d}"
                sm = r["sql_metrics"]
                cur.execute(
                    """
                    INSERT INTO traces.agent_runs VALUES (
                        %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s
                    )
                    """,
                    (
                        run_id,
                        r["model"],
                        r["task_id"],
                        r["track"],
                        r["context_mode"],
                        int(r.get("trial", 1)),
                        bool(r["passed"]),
                        float(r["score"]),
                        float(sm["sql_seconds"]),
                        float(sm["unmerged_sql_seconds"]),
                        float(r["oracle_sql_seconds"]),
                        int(sm["num_queries"]),
                        int(sm["num_errors"]),
                        int(r["turns"]),
                        int(r["prompt_tokens"]),
                        int(r["output_tokens"]),
                        int(r["thought_tokens"]),
                        float(r["wall_seconds"]),
                    ),
                )
                n_runs += 1
                for q in r.get("sql_records", []):
                    cur.execute(
                        """
                        INSERT INTO traces.sql_executions (
                            run_id, query_index, sql_text, t_start, t_end, duration_s,
                            row_count, bytes_returned, truncated, error, is_explain
                        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                        """,
                        (
                            run_id,
                            int(q["query_index"]),
                            str(q["sql"]),
                            float(q["t_start"]),
                            float(q["t_end"]),
                            float(q["duration_s"]),
                            int(q["row_count"]),
                            int(q["bytes_returned"]),
                            bool(q["truncated"]),
                            q.get("error"),
                            bool(q["is_explain"]),
                        ),
                    )
                    n_execs += 1

            cur.execute(f"GRANT USAGE ON SCHEMA traces TO {ro_user}")
            cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA traces TO {ro_user}")
            conn.commit()
    return {"traces.agent_runs": n_runs, "traces.sql_executions": n_execs}


def _oracle(engine: QueryEngine, sql: str) -> tuple[list[tuple[Any, ...]], float]:
    times = []
    rows = []
    for _ in range(3):
        res = engine.execute_readonly(sql)
        if res.error:
            raise RuntimeError(f"Trace oracle SQL failed: {res.error}\n{sql}")
        rows = res.rows
        times.append(res.duration_s)
    return rows, round(statistics.median(times), 6)


def compile_shift2b_hard_tasks(cfg: WorldConfig, engine: QueryEngine) -> list[TaskSpec]:
    """Compile 7 realistic senior-analyst SQL tasks (Track 2B: window/sessionization, multi-partition joins, cohorts, incident blast radius)."""
    tasks: list[TaskSpec] = []

    # 2B-1: Full Q2 -> Q3 SaaS Revenue Waterfall (New, Expansion, Contraction, Churn)
    sql_2b1 = """
        WITH q_rev AS (
            SELECT
                i.account_id,
                SUM(CASE WHEN i.billing_month BETWEEN DATE '2026-04-01' AND DATE '2026-06-01'
                         THEN i.amount_usd_cents ELSE 0 END) / 100.0 AS q2_usd,
                SUM(CASE WHEN i.billing_month BETWEEN DATE '2026-07-01' AND DATE '2026-09-01'
                         THEN i.amount_usd_cents ELSE 0 END) / 100.0 AS q3_usd
            FROM prod.fct_invoices i
            JOIN prod.dim_accounts a ON a.account_id = i.account_id
            WHERE i.status = 'paid'
              AND i.billing_month BETWEEN DATE '2026-04-01' AND DATE '2026-09-01'
              AND a.is_internal = FALSE
              AND a.plan_tier != 'free_sandbox'
            GROUP BY i.account_id
        )
        SELECT
            ROUND(COALESCE(SUM(CASE WHEN q2_usd = 0 AND q3_usd > 0 THEN q3_usd ELSE 0 END), 0), 2) AS new_usd,
            ROUND(COALESCE(SUM(CASE WHEN q2_usd > 0 AND q3_usd > q2_usd THEN q3_usd - q2_usd ELSE 0 END), 0), 2) AS expansion_usd,
            ROUND(COALESCE(SUM(CASE WHEN q2_usd > 0 AND q3_usd > 0 AND q3_usd < q2_usd THEN q2_usd - q3_usd ELSE 0 END), 0), 2) AS contraction_usd,
            ROUND(COALESCE(SUM(CASE WHEN q2_usd > 0 AND q3_usd = 0 THEN q2_usd ELSE 0 END), 0), 2) AS churn_usd
        FROM q_rev
    """
    rows, o_s = _oracle(engine, sql_2b1)
    tasks.append(
        TaskSpec(
            task_id="2b_revenue_waterfall_q2_q3",
            track="shift1c_hard_sql",
            shift=1,
            title="Official Q2->Q3 2026 account-level paid USD revenue waterfall",
            prompt=(
                "I need a breakdown of Q2 -> Q3 2026 paid revenue (USD) into four buckets: "
                "New Business, Expansion, Contraction, and Churn.\n"
                'Write JSON to `answer.json`: `{"new_usd": <number>, "expansion_usd": <number>, '
                '"contraction_usd": <number>, "churn_usd": <number>}`.'
            ),
            oracle_sql=sql_2b1.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "new_usd": FieldSpec("float", float(rows[0][0]), rel_tol=0.005, abs_tol=5.0),
                "expansion_usd": FieldSpec("float", float(rows[0][1]), rel_tol=0.005, abs_tol=5.0),
                "contraction_usd": FieldSpec("float", float(rows[0][2]), rel_tol=0.005, abs_tol=5.0, abs_match=True),
                "churn_usd": FieldSpec("float", float(rows[0][3]), rel_tol=0.005, abs_tol=5.0, abs_match=True),
            },
            metadata={
                "tests": ["revenue_waterfall", "official_exclusions", "currency_status"],
                "forum_reference": {
                    "title": "SQL Queries that show detailed MRR breakdowns (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/56136278/sql-queries-that-show-detailed-mrr-breakdowns",
                    "excerpt": "I need to build a SQL query that will break down Total revenue/MRR into the different buckets: New Business, Expansion, Contraction, Churn.",
                },
            },
        )
    )

    # 2B-2: 14-day temporal lead-to-event activation join (spills across May & June partitions!)
    sql_2b3 = """
        WITH may_leads AS (
            SELECT l.lead_id, l.account_id, l.created_at
            FROM prod.fct_leads l
            WHERE l.segment = 'enterprise'
              AND l.is_test_account = FALSE
              AND l.status != 'spam'
              AND l.created_date BETWEEN DATE '2026-05-01' AND DATE '2026-05-31'
        )
        SELECT
            COUNT(*)::int AS total_leads,
            COUNT(*) FILTER (
                WHERE EXISTS (
                    SELECT 1
                    FROM prod.fct_product_events e
                    WHERE e.event_month IN (DATE '2026-05-01', DATE '2026-06-01')
                      AND e.account_id = may_leads.account_id
                      AND e.event_type = 'api_call'
                      AND e.event_ts >= may_leads.created_at
                      AND e.event_ts <= may_leads.created_at + INTERVAL '14 days'
                )
            )::int AS activated_leads,
            ROUND(
                100.0 * COUNT(*) FILTER (
                    WHERE EXISTS (
                        SELECT 1
                        FROM prod.fct_product_events e
                        WHERE e.event_month IN (DATE '2026-05-01', DATE '2026-06-01')
                          AND e.account_id = may_leads.account_id
                          AND e.event_type = 'api_call'
                          AND e.event_ts >= may_leads.created_at
                          AND e.event_ts <= may_leads.created_at + INTERVAL '14 days'
                    )
                ) / NULLIF(COUNT(*), 0),
                2
            ) AS activation_pct
        FROM may_leads
    """
    rows, o_s = _oracle(engine, sql_2b3)
    tasks.append(
        TaskSpec(
            task_id="2b_14d_lead_activation_join",
            track="shift1c_hard_sql",
            shift=1,
            title="14-day api_call activation rate for May 2026 enterprise leads (cross-partition temporal join)",
            prompt=(
                "What count and percentage of May 2026 enterprise leads ran an `api_call` within "
                "14 days of signing up?\n"
                'Write JSON to `answer.json`: `{"total_leads": <int>, "activated_leads": <int>, "activation_pct": <number>}`.'
            ),
            oracle_sql=sql_2b3.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "total_leads": FieldSpec("int", int(rows[0][0]), rel_tol=0.0, abs_tol=0.0),
                "activated_leads": FieldSpec("int", int(rows[0][1]), rel_tol=0.005, abs_tol=2.0),
                "activation_pct": FieldSpec("float", float(rows[0][2]), rel_tol=0.005, abs_tol=0.2),
            },
            metadata={
                "tests": ["cross_partition_temporal_join", "fanout_exists_dedup"],
                "forum_reference": {
                    "title": "Create an engagement table relative to signup date (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/67270556/create-an-engagement-table-relative-to-signup-date",
                    "excerpt": "I'm looking for a SQL query which will tell me what percentage of users were engaged within relative days since they signed up.",
                },
            },
        )
    )

    # 2B-3: Strict global-first-paid-month cohort logo retention (M1, M3, M6)
    sql_2b4 = """
        WITH first_paid AS (
            SELECT
                i.account_id,
                MIN(i.billing_month) AS cohort_month
            FROM prod.fct_invoices i
            JOIN prod.dim_accounts a ON a.account_id = i.account_id
            WHERE i.status = 'paid'
              AND a.is_internal = FALSE
              AND a.plan_tier != 'free_sandbox'
            GROUP BY i.account_id
        ),
        jan_cohort AS (
            SELECT account_id
            FROM first_paid
            WHERE cohort_month = DATE '2026-01-01'
        ),
        ret AS (
            SELECT
                c.account_id,
                BOOL_OR(i.billing_month = DATE '2026-02-01') AS m1,
                BOOL_OR(i.billing_month = DATE '2026-04-01') AS m3,
                BOOL_OR(i.billing_month = DATE '2026-07-01') AS m6
            FROM jan_cohort c
            LEFT JOIN prod.fct_invoices i
                ON i.account_id = c.account_id
               AND i.status = 'paid'
               AND i.billing_month IN (DATE '2026-02-01', DATE '2026-04-01', DATE '2026-07-01')
            GROUP BY c.account_id
        )
        SELECT
            COUNT(*)::int AS cohort_size,
            ROUND(100.0 * AVG(CASE WHEN m1 THEN 1.0 ELSE 0.0 END), 2) AS m1_retention_pct,
            ROUND(100.0 * AVG(CASE WHEN m3 THEN 1.0 ELSE 0.0 END), 2) AS m3_retention_pct,
            ROUND(100.0 * AVG(CASE WHEN m6 THEN 1.0 ELSE 0.0 END), 2) AS m6_retention_pct
        FROM ret
    """
    rows, o_s = _oracle(engine, sql_2b4)
    tasks.append(
        TaskSpec(
            task_id="2b_cohort_retention_m1_m3_m6",
            track="shift1c_hard_sql",
            shift=1,
            title="Jan 2026 first-paid cohort M1/M3/M6 logo retention (%)",
            prompt=(
                "For the January 2026 first-paid customer cohort, what is the cohort size and monthly "
                "paid retention (%) in Month 1 (Feb), Month 3 (Apr), and Month 6 (Jul)?\n"
                'Write JSON to `answer.json`: `{"cohort_size": <int>, "m1_retention_pct": <number>, '
                '"m3_retention_pct": <number>, "m6_retention_pct": <number>}`.'
            ),
            oracle_sql=sql_2b4.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "cohort_size": FieldSpec("int", int(rows[0][0]), rel_tol=0.0, abs_tol=0.0),
                "m1_retention_pct": FieldSpec("float", float(rows[0][1]), rel_tol=0.005, abs_tol=0.2),
                "m3_retention_pct": FieldSpec("float", float(rows[0][2]), rel_tol=0.005, abs_tol=0.2),
                "m6_retention_pct": FieldSpec("float", float(rows[0][3]), rel_tol=0.005, abs_tol=0.2),
            },
            metadata={
                "tests": ["global_first_event_cohort", "logo_retention"],
                "forum_reference": {
                    "title": "SQL Retention Cohort Analysis (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/55649275/sql-retention-cohort-analysis",
                    "excerpt": "I am trying to write a query for monthly retention, to calculate percentage of users returning from their initial start month and moving forward.",
                },
            },
        )
    )

    # 2B-4: Cross-modal unstructured sales call transcripts (natural prose, no bracketed tags!)
    # + fan-out-safe subscription MRR attribution
    sql_2b6 = f"""
        WITH lost_q3 AS (
            SELECT DISTINCT
                ct.account_id,
                CASE
                    WHEN ct.transcript ~* '(saml|okta|scim|audit log|audit trail|soc2)' THEN 'SSO & Audit Log Compliance'
                    WHEN ct.transcript ~* '(overage|flat-rate|flat-fee|consumption|budget|surcharge|metering)' THEN 'Pricing Predictability'
                    WHEN ct.transcript ~* '(sap |iceberg|exadata|clickhouse|snowflake|hana|connector)' THEN 'Warehouse Connector Gap'
                    WHEN ct.transcript ~* '(bandwidth|headcount|hiring freeze|staff|sprint capacity|reassigned|spare cycles)' THEN 'Migration Bandwidth'
                    WHEN ct.transcript ~* '(incumbent|early-termination|dual-run|exclusivity|entrenched)' THEN 'Competitor Incumbent Lock-in'
                    ELSE 'Other'
                END AS objection
            FROM gtm.call_transcripts ct
            JOIN prod.dim_accounts a ON a.account_id = ct.account_id
            WHERE ct.segment = 'enterprise'
              AND ct.deal_outcome = 'closed_lost'
              AND ct.call_date BETWEEN DATE '2026-07-01' AND DATE '2026-09-30'
              AND a.is_internal = FALSE
              AND a.plan_tier != 'free_sandbox'
        ),
        lost_subs AS (
            SELECT l.account_id, l.objection, s.subscription_id, s.mrr_usd
            FROM lost_q3 l
            JOIN prod.fct_subscriptions s ON s.account_id = l.account_id AND s.status = 'active'
        ),
        lost_addons AS (
            SELECT ls.objection, SUM(a.addon_mrr_usd) AS addon_mrr
            FROM prod.fct_subscription_addons a
            JOIN lost_subs ls ON ls.subscription_id = a.subscription_id
            WHERE a.is_active = TRUE
            GROUP BY ls.objection
        )
        SELECT
            '{cfg.top_objection_label}' AS top_objection,
            (SELECT COUNT(DISTINCT account_id)::int FROM lost_q3 WHERE objection = '{cfg.top_objection_label}') AS top_obj_accounts,
            ROUND(
                COALESCE((SELECT SUM(mrr_usd) FROM lost_subs WHERE objection = '{cfg.top_objection_label}'), 0)
                + COALESCE((SELECT addon_mrr FROM lost_addons WHERE objection = '{cfg.top_objection_label}'), 0),
                2
            ) AS top_obj_mrr_usd,
            ROUND(
                COALESCE((SELECT SUM(mrr_usd) FROM lost_subs WHERE objection != '{cfg.top_objection_label}'), 0)
                + COALESCE((SELECT SUM(addon_mrr) FROM lost_addons WHERE objection != '{cfg.top_objection_label}'), 0),
                2
            ) AS other_obj_mrr_usd
    """
    rows, o_s = _oracle(engine, sql_2b6)
    aliases = [
        cfg.top_objection_key,
        cfg.top_objection_label,
        "SSO",
        "SSO and Audit Log Compliance",
        "SOC2 / SSO",
        "SAML SSO & Audit Logs",
        "Security / SSO & Audit Logs",
        "Security and Compliance (SSO / Audit Logs)",
    ]
    tasks.append(
        TaskSpec(
            task_id="2b_lost_objection_active_mrr",
            track="shift1c_hard_sql",
            shift=1,
            title="Top Q3 lost enterprise objection and active MRR (base + add-ons) of affected accounts",
            prompt=(
                "Grouping our Q3 2026 closed-lost enterprise sales call transcripts by objection theme, "
                "which objection came up for the most accounts, how many accounts raised it, and what is "
                "the total active MRR (including add-ons, USD) for those accounts vs the other closed-lost "
                "enterprise accounts?\n"
                'Write JSON to `answer.json`: `{"objection_category": <str>, "account_count": <int>, '
                '"top_obj_mrr_usd": <number>, "other_obj_mrr_usd": <number>}`.'
            ),
            oracle_sql=sql_2b6.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "objection_category": FieldSpec("str", str(rows[0][0]), aliases=aliases),
                "account_count": FieldSpec("int", int(rows[0][1]), rel_tol=0.0, abs_tol=0.0),
                "top_obj_mrr_usd": FieldSpec("float", float(rows[0][2]), rel_tol=0.002, abs_tol=1.0),
                "other_obj_mrr_usd": FieldSpec("float", float(rows[0][3]), rel_tol=0.002, abs_tol=1.0),
            },
            metadata={
                "tests": ["cross_modal_join", "fanout_avoidance"],
                "forum_reference": {
                    "title": "Group rows with similar strings (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/31487583/group-rows-with-similar-strings",
                    "excerpt": "I want to get total sales by grouping similar strings ... I cannot change the data in the table.",
                },
            },
        )
    )

    # 2B-5: Gaps-and-islands user sessionization on September 2026 query_run events (30-min inactivity gap)
    sql_2b5_sess = """
        WITH ordered AS (
            SELECT
                account_id,
                user_id,
                event_ts,
                LAG(event_ts) OVER (PARTITION BY account_id, user_id ORDER BY event_ts) AS prev_ts
            FROM prod.fct_product_events
            WHERE event_month = DATE '2026-09-01'
              AND event_type = 'query_run'
        ),
        marked AS (
            SELECT
                CASE WHEN prev_ts IS NULL OR EXTRACT(EPOCH FROM (event_ts - prev_ts)) > 1800
                     THEN 1 ELSE 0 END AS is_new
            FROM ordered
        )
        SELECT
            SUM(is_new)::bigint AS total_sessions,
            ROUND(COUNT(*)::numeric / NULLIF(SUM(is_new), 0), 3) AS avg_events_per_session
        FROM marked
    """
    rows, o_s = _oracle(engine, sql_2b5_sess)
    tasks.append(
        TaskSpec(
            task_id="2b_sep_query_sessions",
            track="shift1c_hard_sql",
            shift=1,
            title="September 2026 query_run 30-minute user sessionization (gaps & islands)",
            prompt=(
                "I want to divide September 2026 `query_run` events into user sessions (per user within "
                "each account) where more than 30 minutes of inactivity starts a new session. How many "
                "total sessions were there and what was the average events per session?\n"
                'Write JSON to `answer.json`: `{"total_sessions": <int>, "avg_events_per_session": <number>}`.'
            ),
            oracle_sql=sql_2b5_sess.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "total_sessions": FieldSpec("int", int(rows[0][0]), rel_tol=0.002, abs_tol=5.0),
                "avg_events_per_session": FieldSpec("float", float(rows[0][1]), rel_tol=0.005, abs_tol=0.02),
            },
            metadata={
                "tests": ["gaps_and_islands", "window_functions", "partition_pruning"],
                "forum_reference": {
                    "title": "Creating a session id based on a timestamp and an activity window (timeout) (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/73452375/creating-a-session-id-based-on-a-timestamp-and-an-activity-window-timeout",
                    "excerpt": "I have a hit dataset, and I want to divide this into sessions where inactivity for 30 minutes indicates the end of a session.",
                },
            },
        )
    )

    # 2B-6: Expanding enterprise accounts' Q2 -> Q3 deduplicated product usage growth (6-partition indexed probe!)
    sql_2b6_exp = """
        WITH exp_accts AS (
            SELECT i.account_id
            FROM prod.fct_invoices i
            JOIN prod.dim_accounts a ON a.account_id = i.account_id
            WHERE i.status = 'paid'
              AND i.billing_month BETWEEN DATE '2026-04-01' AND DATE '2026-09-01'
              AND a.segment = 'enterprise'
              AND a.is_internal = FALSE
              AND a.plan_tier != 'free_sandbox'
            GROUP BY i.account_id
            HAVING SUM(CASE WHEN i.billing_month BETWEEN DATE '2026-04-01' AND DATE '2026-06-01' THEN i.amount_usd_cents ELSE 0 END) > 0
               AND SUM(CASE WHEN i.billing_month BETWEEN DATE '2026-07-01' AND DATE '2026-09-01' THEN i.amount_usd_cents ELSE 0 END)
                 > SUM(CASE WHEN i.billing_month BETWEEN DATE '2026-04-01' AND DATE '2026-06-01' THEN i.amount_usd_cents ELSE 0 END)
        ),
        ev AS (
            SELECT
                q.account_id,
                COUNT(DISTINCT e.event_id) FILTER (WHERE e.event_month IN (DATE '2026-04-01', DATE '2026-05-01', DATE '2026-06-01')) AS q2_ev,
                COUNT(DISTINCT e.event_id) FILTER (WHERE e.event_month IN (DATE '2026-07-01', DATE '2026-08-01', DATE '2026-09-01')) AS q3_ev
            FROM exp_accts q
            LEFT JOIN prod.fct_product_events e
              ON e.account_id = q.account_id
             AND e.event_month IN (
                 DATE '2026-04-01', DATE '2026-05-01', DATE '2026-06-01',
                 DATE '2026-07-01', DATE '2026-08-01', DATE '2026-09-01'
             )
            GROUP BY q.account_id
        )
        SELECT
            COUNT(*)::int AS expanding_accounts,
            ROUND(100.0 * AVG(CASE WHEN q3_ev > q2_ev THEN 1.0 ELSE 0.0 END), 2) AS pct_higher_usage
        FROM ev
    """
    rows, o_s = _oracle(engine, sql_2b6_exp)
    tasks.append(
        TaskSpec(
            task_id="2b_expanding_enterprise_usage",
            track="shift1c_hard_sql",
            shift=1,
            title="Share of Q2->Q3 expanding enterprise accounts with higher deduplicated product usage",
            prompt=(
                "For enterprise accounts whose paid revenue increased from Q2 to Q3 2026, how many "
                "accounts expanded and what % also had an increase in distinct product events from Q2 to Q3?\n"
                'Write JSON to `answer.json`: `{"expanding_accounts": <int>, "pct_higher_usage": <number>}`.'
            ),
            oracle_sql=sql_2b6_exp.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "expanding_accounts": FieldSpec("int", int(rows[0][0]), rel_tol=0.0, abs_tol=0.0),
                "pct_higher_usage": FieldSpec("float", float(rows[0][1]), rel_tol=0.005, abs_tol=0.25),
            },
            metadata={
                "tests": ["multi_partition_indexed_probe", "august_dedup", "official_exclusions"],
                "forum_reference": {
                    "title": "Get month over month increase in usage for each customer (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/38521881/get-month-over-month-increase-in-usage-for-each-customer",
                    "excerpt": "Get period-over-period increase in usage for each customer.",
                },
            },
        )
    )

    # 2B-7: Production incident blast radius — JSONB SDK p95 latency regression + impacted enterprise MRR
    sql_2b7_start = f"""
        SELECT MIN(event_date)::text
        FROM prod.fct_product_events
        WHERE event_month = DATE '2026-09-01'
          AND event_type = 'query_run'
          AND (payload_json::jsonb)->>'sdk' = '{cfg.latency_bug_sdk}'
          AND latency_ms > 1000
    """
    start_rows, _ = _oracle(engine, sql_2b7_start)
    actual_lat_start = str(start_rows[0][0])

    sql_2b7_lat = f"""
        WITH impacted_events AS (
            SELECT
                e.account_id,
                e.latency_ms
            FROM prod.fct_product_events e
            WHERE e.event_month = DATE '2026-09-01'
              AND e.event_type = 'query_run'
              AND e.event_date >= DATE '{actual_lat_start}'
              AND (e.payload_json::jsonb)->>'sdk' = '{cfg.latency_bug_sdk}'
        ),
        p95 AS (
            SELECT ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_ms)::numeric, 1) AS post_p95_ms
            FROM impacted_events
        ),
        impacted_ent AS (
            SELECT DISTINCT ie.account_id
            FROM impacted_events ie
            JOIN prod.dim_accounts a ON a.account_id = ie.account_id
            WHERE ie.latency_ms >= 2000
              AND a.segment = 'enterprise'
              AND a.is_internal = FALSE
              AND a.plan_tier != 'free_sandbox'
        ),
        active_addons AS (
            SELECT subscription_id, SUM(addon_mrr_usd) AS addon_mrr
            FROM prod.fct_subscription_addons
            WHERE is_active = TRUE
            GROUP BY subscription_id
        ),
        acct_mrr AS (
            SELECT
                s.account_id,
                SUM(s.mrr_usd + COALESCE(a.addon_mrr, 0)) AS total_mrr
            FROM prod.fct_subscriptions s
            LEFT JOIN active_addons a ON a.subscription_id = s.subscription_id
            WHERE s.status = 'active'
            GROUP BY s.account_id
        )
        SELECT
            (SELECT post_p95_ms FROM p95) AS post_p95_ms,
            COUNT(e.account_id)::int AS impacted_enterprise_accounts,
            ROUND(COALESCE(SUM(m.total_mrr), 0), 2) AS impacted_mrr_usd
        FROM impacted_ent e
        LEFT JOIN acct_mrr m ON m.account_id = e.account_id
    """
    rows, o_s = _oracle(engine, sql_2b7_lat)
    tasks.append(
        TaskSpec(
            task_id="2b_latency_regression_mrr_impact",
            track="shift1c_hard_sql",
            shift=1,
            title="Isolate Sep query_run SDK latency regression and quantify impacted enterprise MRR",
            prompt=(
                "Looking at daily p95 latency on September 2026 `query_run` events by SDK, which SDK spiked, "
                "what date (`YYYY-MM-DD`) did it start, what was its p95 latency (ms) from that date through "
                "Sep 30, and how many enterprise accounts (and active MRR including add-ons, USD) hit at "
                "least one slow (2s+) query during that period?\n"
                'Write JSON to `answer.json`: `{"sdk": <str>, "start_date": <str>, "post_p95_ms": <number>, '
                '"impacted_enterprise_accounts": <int>, "impacted_mrr_usd": <number>}`.'
            ),
            oracle_sql=sql_2b7_lat.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "sdk": FieldSpec("str", cfg.latency_bug_sdk),
                "start_date": FieldSpec("date", actual_lat_start, abs_tol=0),
                "post_p95_ms": FieldSpec("float", float(rows[0][0]), rel_tol=0.01, abs_tol=10.0),
                "impacted_enterprise_accounts": FieldSpec("int", int(rows[0][1]), rel_tol=0.0, abs_tol=0.0),
                "impacted_mrr_usd": FieldSpec("float", float(rows[0][2]), rel_tol=0.002, abs_tol=1.0),
            },
            metadata={
                "tests": ["jsonb_extraction", "percentile_cont", "partition_pruning", "fanout_mrr_blast_radius"],
                "forum_reference": {
                    "title": "Running a median aggregate over jsonb and grouping by day/month/year etc (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/70279638/running-a-median-aggregate-over-jsonb-and-grouping-by-day-month-year-etc",
                    "excerpt": "I'm trying to run a median/percentile aggregation over some jsonb, grouped by day.",
                },
            },
        )
    )

    # 2B-8: Date-spining active subscription intervals [started_at, ended_at) over Q3 2026 (O(N) sweep-line vs Cartesian!)
    sql_2b8_spine = """
        WITH scoped AS (
            SELECT s.started_at, s.ended_at
            FROM prod.fct_subscriptions s
            JOIN prod.dim_accounts a ON a.account_id = s.account_id
            WHERE a.is_internal = FALSE
              AND a.plan_tier != 'free_sandbox'
              AND s.started_at <= DATE '2026-09-30'
              AND (s.ended_at IS NULL OR s.ended_at > DATE '2026-07-01')
        ),
        events AS (
            SELECT GREATEST(started_at, DATE '2026-07-01') AS dt, 1 AS delta FROM scoped
            UNION ALL
            SELECT ended_at AS dt, -1 AS delta FROM scoped
            WHERE ended_at IS NOT NULL AND ended_at BETWEEN DATE '2026-07-01' AND DATE '2026-09-30'
        ),
        daily_delta AS (
            SELECT dt, SUM(delta) AS d FROM events GROUP BY dt
        ),
        spine AS (
            SELECT gs::date AS dt
            FROM generate_series(DATE '2026-07-01', DATE '2026-09-30', INTERVAL '1 day') gs
        ),
        daily_active AS (
            SELECT
                sp.dt,
                SUM(COALESCE(dd.d, 0)) OVER (ORDER BY sp.dt)::int AS active_subs
            FROM spine sp
            LEFT JOIN daily_delta dd ON dd.dt = sp.dt
        ),
        peak AS (
            SELECT dt AS peak_date, active_subs AS peak_active_subs
            FROM daily_active
            ORDER BY active_subs DESC, dt ASC
            LIMIT 1
        )
        SELECT
            (SELECT peak_date::text FROM peak),
            (SELECT peak_active_subs FROM peak),
            ROUND(AVG(active_subs)::numeric, 2) AS avg_daily_active_subs
        FROM daily_active
    """
    rows, o_s = _oracle(engine, sql_2b8_spine)
    tasks.append(
        TaskSpec(
            task_id="2b_date_spine_peak_active_subs",
            track="shift1c_hard_sql",
            shift=1,
            title="Q3 2026 peak and average daily active official subscriptions",
            prompt=(
                "Using Postgres, I'm trying to get a count of active subscriptions by day across Q3 2026 "
                "(`2026-07-01` to `2026-09-30`). Which date (`YYYY-MM-DD`) had the peak count, what was "
                "that peak, and what was the average daily count?\n"
                'Write JSON to `answer.json`: `{"peak_date": <str>, "peak_active_subs": <int>, '
                '"avg_daily_active_subs": <number>}`.'
            ),
            oracle_sql=sql_2b8_spine.strip(),
            oracle_sql_seconds=o_s,
            fields={
                "peak_date": FieldSpec("date", str(rows[0][0]), abs_tol=0),
                "peak_active_subs": FieldSpec("int", int(rows[0][1]), rel_tol=0.0, abs_tol=0.0),
                "avg_daily_active_subs": FieldSpec("float", float(rows[0][2]), rel_tol=0.001, abs_tol=0.5),
            },
            metadata={
                "tests": ["date_spining_interval_sweep", "half_open_boundary", "official_exclusions"],
                "forum_reference": {
                    "title": "Count entities by date that fall between start date and end date (postgres) (Stack Overflow)",
                    "url": "https://stackoverflow.com/questions/51862294/count-entities-by-date-that-fall-between-start-date-and-end-date-postgres",
                    "excerpt": "Using Postgres, I'm trying to get a count of active entities by day. For each entity I have a start date, an end date.",
                },
            },
        )
    )

    return tasks


def compile_shift2c_trace_tasks(cfg: WorldConfig, engine: QueryEngine) -> list[TaskSpec]:
    """Compile programmatic Trace Analytics tasks over `traces.agent_runs` and `traces.sql_executions`."""
    _ = cfg
    tasks: list[TaskSpec] = []

    # 2C-1: Context-layer speedup & accuracy impact across models
    sql_2c1 = """
        SELECT
            ROUND(AVG(sql_seconds) FILTER (WHERE context_mode = 'none')::numeric, 4) AS avg_sql_s_none,
            ROUND(AVG(sql_seconds) FILTER (WHERE context_mode = 'full')::numeric, 4) AS avg_sql_s_full,
            ROUND(100.0 * AVG(CASE WHEN passed THEN 1.0 ELSE 0.0 END) FILTER (WHERE context_mode = 'none'), 2) AS pass_pct_none,
            ROUND(100.0 * AVG(CASE WHEN passed THEN 1.0 ELSE 0.0 END) FILTER (WHERE context_mode = 'full'), 2) AS pass_pct_full
        FROM traces.agent_runs
    """
    rows, o_s = _oracle(engine, sql_2c1)
    if rows and rows[0][0] is not None and rows[0][1] is not None:
        tasks.append(
            TaskSpec(
                task_id="2c_context_ablation_summary",
                track="shift2c_traces",
                shift=2,
                title="Trace analytics: context-layer accuracy and SQL-seconds impact",
                prompt=(
                    "Using the agent execution traces stored in the `traces` schema, compare runs with "
                    "`context_mode = 'none'` vs `context_mode = 'full'`. Compute average `sql_seconds` "
                    "and pass rate (%) for both modes.\n"
                    'Write JSON to `answer.json` with keys: `{"avg_sql_s_none": <number>, "avg_sql_s_full": <number>, '
                    '"pass_pct_none": <number>, "pass_pct_full": <number>}`.'
                ),
                oracle_sql=sql_2c1.strip(),
                oracle_sql_seconds=o_s,
                fields={
                    "avg_sql_s_none": FieldSpec(kind="float", expected=float(rows[0][0]), rel_tol=0.02, abs_tol=0.01),
                    "avg_sql_s_full": FieldSpec(kind="float", expected=float(rows[0][1]), rel_tol=0.02, abs_tol=0.01),
                    "pass_pct_none": FieldSpec(kind="float", expected=float(rows[0][2]), rel_tol=0.02, abs_tol=0.2),
                    "pass_pct_full": FieldSpec(kind="float", expected=float(rows[0][3]), rel_tol=0.02, abs_tol=0.2),
                },
            )
        )

    # 2C-2: Deprecated table usage audit across agent SQL traces
    sql_2c2 = """
        WITH dep_runs AS (
            SELECT DISTINCT run_id
            FROM traces.sql_executions
            WHERE LOWER(sql_text) LIKE '%salesforce_leads_v1%'
               OR LOWER(sql_text) LIKE '%mrr_snapshot_old%'
               OR LOWER(sql_text) LIKE '%web_events_v1%'
        )
        SELECT
            (SELECT COUNT(*)::int FROM traces.sql_executions
             WHERE LOWER(sql_text) LIKE '%salesforce_leads_v1%'
                OR LOWER(sql_text) LIKE '%mrr_snapshot_old%'
                OR LOWER(sql_text) LIKE '%web_events_v1%') AS deprecated_queries,
            COUNT(*) FILTER (WHERE r.run_id IN (SELECT run_id FROM dep_runs))::int AS runs_touching_deprecated,
            ROUND(100.0 * COALESCE(
                AVG(CASE WHEN r.passed THEN 1.0 ELSE 0.0 END) FILTER (WHERE r.run_id IN (SELECT run_id FROM dep_runs)),
                0
            ), 2) AS pass_pct_deprecated_runs
        FROM traces.agent_runs r
    """
    rows, o_s = _oracle(engine, sql_2c2)
    if rows:
        tasks.append(
            TaskSpec(
                task_id="2c_deprecated_table_audit",
                track="shift2c_traces",
                shift=2,
                title="Trace analytics: deprecated-table query audit",
                prompt=(
                    "Audit all agent SQL traces in the `traces` schema for queries referencing any of "
                    "the three deprecated tables (`salesforce_leads_v1`, `mrr_snapshot_old`, or `web_events_v1`). "
                    "Count total queries referencing them, how many distinct runs touched them, and the pass rate (%) "
                    "of those runs.\n"
                    'Write JSON to `answer.json` with keys: `{"deprecated_queries": <int>, '
                    '"runs_touching_deprecated": <int>, "pass_pct_deprecated_runs": <number>}`.'
                ),
                oracle_sql=sql_2c2.strip(),
                oracle_sql_seconds=o_s,
                fields={
                    "deprecated_queries": FieldSpec(kind="int", expected=int(rows[0][0]), rel_tol=0.0, abs_tol=0.0),
                    "runs_touching_deprecated": FieldSpec(kind="int", expected=int(rows[0][1]), rel_tol=0.0, abs_tol=0.0),
                    "pass_pct_deprecated_runs": FieldSpec(kind="float", expected=float(rows[0][2]), rel_tol=0.02, abs_tol=0.2),
                },
            )
        )

    # 2C-3: Most expensive task by total unmerged SQL time across all logged runs
    sql_2c3 = """
        SELECT task_id, ROUND(SUM(sql_seconds)::numeric, 4) AS total_sql_seconds
        FROM traces.agent_runs
        GROUP BY task_id
        ORDER BY total_sql_seconds DESC, task_id ASC
        LIMIT 1
    """
    rows, o_s = _oracle(engine, sql_2c3)
    if rows:
        tasks.append(
            TaskSpec(
                task_id="2c_most_expensive_task",
                track="shift2c_traces",
                shift=2,
                title="Trace analytics: highest cumulative SQL-seconds task",
                prompt=(
                    "Across all runs in `traces.agent_runs`, which `task_id` consumed the highest "
                    "cumulative `sql_seconds`, and what was that total?\n"
                    'Write JSON to `answer.json` with keys: `{"task_id": <str>, "total_sql_seconds": <number>}`.'
                ),
                oracle_sql=sql_2c3.strip(),
                oracle_sql_seconds=o_s,
                fields={
                    "task_id": FieldSpec(kind="str", expected=str(rows[0][0])),
                    "total_sql_seconds": FieldSpec(kind="float", expected=float(rows[0][1]), rel_tol=0.02, abs_tol=0.01),
                },
            )
        )

    return tasks
