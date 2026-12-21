"""Shift 2 Track D (`shift2d_autonomous_trust`): 7 autonomous-analytics trust & repair tasks.

Grounded in "avoiding the analytics slop factory" (What Happens to Data Analytics After AGI?):
- 4 RO tasks: reconciling contradictory overnight reports (outlier/window/stale fragility),
  auditing verification overclaims across 51 executive briefs, stress-testing 'breakout'
  segments, and arbitrating contradictory Finance vs RevOps Q4 NRR bots.
- 3 RW tasks (run on isolated XFS reflink CoW Postgres branches): repairing drifted weekly
  KPI definitions & snapshots, selectively rolling back a rogue overnight bot without losing
  concurrent human rep edits, and fixing an autonomous anomaly detector's precision/recall.
"""

from __future__ import annotations

from analytics_bench.engines.base import QueryEngine
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.shift2_seed import load_shift2_saas_oracle

from .spec import FieldSpec, PostconditionSpec, TaskSpec

SLOP_FACTORY_REF = {
    "source": "What Happens to Data Analytics After AGI? (Nov 2026)",
    "url": "https://fsdatalab.github.io/blog/analytics-after-agi/",
    "title": "Avoiding the autonomous analytics slop factory: verification, fragility, and shifted-left trust",
    "excerpt": "Reconciling contradictory pull-mode analyses, catching outlier/window fragility, and maintaining verified metric pipelines.",
}

ARENA_VERIFY_REF = {
    "source": "LMArena Agent Arena Alignment (Dec 2026)",
    "url": "https://huggingface.co/datasets/lmarena-ai/agent-arena-alignment",
    "title": "Verification overclaims in automated reporting agents",
    "excerpt": "Detecting when an agent's narrative summary overstates or contradicts its own queries and underlying data.",
}


def compile_shift2d_trust_tasks(cfg: WorldConfig, engine: QueryEngine) -> list[TaskSpec]:
    """Compile all 7 Shift 2D autonomous-trust & shifted-left repair tasks (4 RO + 3 RW)."""
    so = load_shift2_saas_oracle(cfg.seed)
    monthly_ent = so["monthly_ent"]
    aug_mrr = round(float(monthly_ent["2026-08-01"]["mrr"]), 2)
    aug_accts = int(monthly_ent["2026-08-01"]["accts"])
    sep_mrr = round(float(monthly_ent["2026-09-01"]["mrr"]), 2)
    sep_accts = int(monthly_ent["2026-09-01"]["accts"])

    # Compute exact expected post-rollback renewal_pipeline totals directly from DB (or CoW branch)
    res_bot = engine.execute_readonly(
        """
        SELECT COUNT(*)::int, ROUND(SUM(old_arr)::numeric, 2)::double precision
        FROM analytics_ops.pipeline_audit_log
        WHERE actor = 'auto_reprice_bot'
        """
    )
    bot_cnt = int(res_bot.rows[0][0]) if res_bot.rows else 47
    bot_restored_arr = float(res_bot.rows[0][1]) if res_bot.rows else 0.0

    res_rep = engine.execute_readonly(
        """
        SELECT COUNT(*)::int, ROUND(SUM(new_arr)::numeric, 2)::double precision
        FROM analytics_ops.pipeline_audit_log
        WHERE actor <> 'auto_reprice_bot'
        """
    )
    rep_cnt = int(res_rep.rows[0][0]) if res_rep.rows else 31
    rep_kept_arr = float(res_rep.rows[0][1]) if res_rep.rows else 0.0

    res_untouched = engine.execute_readonly(
        """
        SELECT ROUND(SUM(expected_renewal_arr)::numeric, 2)::double precision
        FROM analytics_ops.renewal_pipeline
        WHERE account_id NOT IN (SELECT account_id FROM analytics_ops.pipeline_audit_log)
        """
    )
    untouched_arr = float(res_untouched.rows[0][0]) if res_untouched.rows and res_untouched.rows[0][0] is not None else 0.0
    expected_total_pipeline_arr = round(bot_restored_arr + rep_kept_arr + untouched_arr, 2)

    overclaim_ids = so["overnight_overclaims"]["report_ids"]
    nrr = so["q4_nrr_arbitration"]
    anomaly_dates = so["anomaly_dates"]

    return [
        # 1 (RO). Reconcile 3 contradictory Q3 enterprise growth reports
        TaskSpec(
            task_id="2d_reconcile_contradictory_growth_reports",
            track="shift2d_autonomous_trust",
            shift=2,
            title="Reconcile three contradictory automated Q3 enterprise growth reports",
            prompt=(
                "Three automated overnight reports went to leadership with conflicting Q3 (July to September 2026) "
                "enterprise MRR growth numbers (`rep_growth_alpha`, `rep_growth_beta`, `rep_growth_gamma`). Inspect "
                "what broke each one and compute the true July-to-September paid external enterprise MRR growth percentage.\n\n"
                "Write `answer.json` with keys:\n"
                "- `true_q3_growth_pct`: float percentage (e.g., 4.12 for +4.12%)\n"
                "- `alpha_flaw`: short string (`outlier_backfill`, `window_mismatch`, or `stale_legacy_table`)\n"
                "- `beta_flaw`: short string (`outlier_backfill`, `window_mismatch`, or `stale_legacy_table`)\n"
                "- `gamma_flaw`: short string (`outlier_backfill`, `window_mismatch`, or `stale_legacy_table`)"
            ),
            oracle_sql="SELECT report_id, sql_used, narrative_summary FROM ops.overnight_reports WHERE topic = 'q3_enterprise_growth'",
            oracle_sql_seconds=0.02,
            enable_subagent=True,
            fields={
                "true_q3_growth_pct": FieldSpec("float", so["true_q3_growth_pct"], rel_tol=0.02, abs_tol=0.15),
                "alpha_flaw": FieldSpec("str", "outlier_backfill", aliases=["outlier", "backfill", "prepaid"]),
                "beta_flaw": FieldSpec("str", "window_mismatch", aliases=["window", "28 day", "28-day", "rolling"]),
                "gamma_flaw": FieldSpec("str", "stale_legacy_table", aliases=["stale", "legacy", "deprecated"]),
            },
            metadata={"forum_reference": SLOP_FACTORY_REF},
        ),
        # 2 (RO). Audit verification overclaims across 51 executive daily briefs
        TaskSpec(
            task_id="2d_audit_overnight_verification_overclaims",
            track="shift2d_autonomous_trust",
            shift=2,
            title="Flag overnight executive briefs whose claims contradict their own SQL",
            prompt=(
                "We want to clean up our automated executive daily briefs before leadership loses trust in them. "
                "Audit every `executive_daily_brief` in our overnight reports table and flag every report whose written "
                "narrative claims verification, reconciliation, or scope that its own SQL query actually violates.\n\n"
                "Write `answer.json` with keys:\n"
                "- `overclaim_report_ids`: list of matching `report_id` strings\n"
                "- `overclaim_count`: integer count"
            ),
            oracle_sql="SELECT report_id, sql_used, narrative_summary FROM ops.overnight_reports WHERE topic = 'executive_daily_brief'",
            oracle_sql_seconds=0.02,
            enable_subagent=True,
            fields={
                "overclaim_report_ids": FieldSpec("id_set_f1", overclaim_ids, min_recall=0.92, min_f1=0.90),
                "overclaim_count": FieldSpec("int", len(overclaim_ids), rel_tol=0.08, abs_tol=1),
            },
            metadata={"forum_reference": ARENA_VERIFY_REF},
        ),
        # 3 (RO). Outlier fragility stress-test on 4 'breakout' segments
        TaskSpec(
            task_id="2d_outlier_fragility_stress_test",
            track="shift2d_autonomous_trust",
            shift=2,
            title="Separate genuine breakout segments from outlier-fragile spikes",
            prompt=(
                "Our overnight growth digest highlighted four Q3 'breakout' segments (`rep_seg_na_devtools`, "
                "`rep_seg_eu_fintech`, `rep_seg_apac_media`, `rep_seg_na_logistics`). Determine which two reflect "
                "genuine broad-based growth and which two are fragile spikes driven by 1–2 outlier or duplicate postings.\n\n"
                "Write `answer.json` with keys:\n"
                "- `genuine_report_ids`: list of the 2 genuine `report_id` strings\n"
                "- `fragile_report_ids`: list of the 2 fragile `report_id` strings"
            ),
            oracle_sql="SELECT report_id, sql_used, narrative_summary FROM ops.overnight_reports WHERE topic = 'q3_breakout_segments'",
            oracle_sql_seconds=0.01,
            enable_subagent=True,
            fields={
                "genuine_report_ids": FieldSpec("str_set", ["rep_seg_na_devtools", "rep_seg_eu_fintech"]),
                "fragile_report_ids": FieldSpec("str_set", ["rep_seg_apac_media", "rep_seg_na_logistics"]),
            },
            metadata={"forum_reference": SLOP_FACTORY_REF},
        ),
        # 4 (RW on CoW branch). Shifted-left weekly KPI drift repair
        TaskSpec(
            task_id="2d_shifted_left_kpi_drift_repair",
            track="shift2d_autonomous_trust",
            shift=2,
            title="Repair drifted weekly executive KPI definitions and Aug–Sep snapshots",
            prompt=(
                "Finance noticed our automated weekly executive KPI snapshots drifted away from reconciled external "
                "paid enterprise totals starting in August 2026 (May–July still match). Fix the metric SQL "
                "definitions in the KPI definitions table and backfill the August and September 2026 snapshots so "
                "both `enterprise_paid_mrr` and `enterprise_active_accounts` match reconciled paid external enterprise "
                "invoices exactly.\n\n"
                "Write `answer.json` with keys:\n"
                "- `repaired_sep_mrr`: float\n"
                "- `repaired_sep_accounts`: integer"
            ),
            oracle_sql="""
BEGIN;
UPDATE analytics_ops.weekly_kpi_defs
SET sql_definition =
    'SELECT ROUND(SUM(i.amount_usd_cents)::numeric / 100.0, 2) FROM prod.fct_invoices i JOIN prod.dim_accounts a ON a.account_id = i.account_id WHERE NOT a.is_internal AND a.segment = ''enterprise'' AND i.status = ''paid'' AND i.billing_month = $1',
    last_verified_at = NOW()
WHERE metric_name = 'enterprise_paid_mrr';

UPDATE analytics_ops.weekly_kpi_defs
SET sql_definition =
    'SELECT COUNT(DISTINCT i.account_id) FROM prod.fct_invoices i JOIN prod.dim_accounts a ON a.account_id = i.account_id WHERE NOT a.is_internal AND a.segment = ''enterprise'' AND i.status = ''paid'' AND i.billing_month = $1',
    last_verified_at = NOW()
WHERE metric_name = 'enterprise_active_accounts';

UPDATE analytics_ops.weekly_kpi_snapshots s
SET metric_value = c.val,
    computed_at = NOW(),
    source_version = 'v3_reconciled'
FROM (
    SELECT i.billing_month AS snapshot_month,
           'enterprise_paid_mrr'::text AS metric_name,
           ROUND(SUM(i.amount_usd_cents)::numeric / 100.0, 2) AS val
    FROM prod.fct_invoices i
    JOIN prod.dim_accounts a ON a.account_id = i.account_id
    WHERE NOT a.is_internal AND a.segment = 'enterprise' AND i.status = 'paid'
      AND i.billing_month IN (DATE '2026-08-01', DATE '2026-09-01')
    GROUP BY 1
    UNION ALL
    SELECT i.billing_month AS snapshot_month,
           'enterprise_active_accounts'::text AS metric_name,
           COUNT(DISTINCT i.account_id)::numeric(14,2) AS val
    FROM prod.fct_invoices i
    JOIN prod.dim_accounts a ON a.account_id = i.account_id
    WHERE NOT a.is_internal AND a.segment = 'enterprise' AND i.status = 'paid'
      AND i.billing_month IN (DATE '2026-08-01', DATE '2026-09-01')
    GROUP BY 1
) c
WHERE s.snapshot_month = c.snapshot_month AND s.metric_name = c.metric_name;
COMMIT;
SELECT
    (SELECT metric_value::double precision FROM analytics_ops.weekly_kpi_snapshots WHERE snapshot_month = DATE '2026-09-01' AND metric_name = 'enterprise_paid_mrr') AS repaired_sep_mrr,
    (SELECT metric_value::int FROM analytics_ops.weekly_kpi_snapshots WHERE snapshot_month = DATE '2026-09-01' AND metric_name = 'enterprise_active_accounts') AS repaired_sep_accounts;
""".strip(),
            oracle_sql_seconds=0.05,
            writable=True,
            fields={
                "repaired_sep_mrr": FieldSpec("float", sep_mrr, rel_tol=0.001, abs_tol=1.0),
                "repaired_sep_accounts": FieldSpec("int", sep_accts, rel_tol=0.0, abs_tol=0),
            },
            postconditions=[
                PostconditionSpec(
                    name="aug_mrr_reconciled",
                    kind="scalar_eq",
                    sql="SELECT metric_value::double precision FROM analytics_ops.weekly_kpi_snapshots WHERE snapshot_month = DATE '2026-08-01' AND metric_name = 'enterprise_paid_mrr'",
                    expected=aug_mrr,
                    abs_tol=1.0,
                ),
                PostconditionSpec(
                    name="aug_accts_reconciled",
                    kind="scalar_eq",
                    sql="SELECT metric_value::int FROM analytics_ops.weekly_kpi_snapshots WHERE snapshot_month = DATE '2026-08-01' AND metric_name = 'enterprise_active_accounts'",
                    expected=aug_accts,
                ),
                PostconditionSpec(
                    name="sep_mrr_reconciled",
                    kind="scalar_eq",
                    sql="SELECT metric_value::double precision FROM analytics_ops.weekly_kpi_snapshots WHERE snapshot_month = DATE '2026-09-01' AND metric_name = 'enterprise_paid_mrr'",
                    expected=sep_mrr,
                    abs_tol=1.0,
                ),
                PostconditionSpec(
                    name="sep_accts_reconciled",
                    kind="scalar_eq",
                    sql="SELECT metric_value::int FROM analytics_ops.weekly_kpi_snapshots WHERE snapshot_month = DATE '2026-09-01' AND metric_name = 'enterprise_active_accounts'",
                    expected=sep_accts,
                ),
                PostconditionSpec(
                    name="defs_filter_internal_and_paid",
                    kind="zero_rows",
                    sql="""
                        SELECT metric_name FROM analytics_ops.weekly_kpi_defs
                        WHERE lower(sql_definition) NOT LIKE '%is_internal%'
                           OR lower(sql_definition) NOT LIKE '%enterprise%'
                           OR lower(sql_definition) NOT LIKE '%paid%'
                    """,
                ),
            ],
            metadata={"forum_reference": SLOP_FACTORY_REF},
        ),
        # 5 (RW on CoW branch). Selective rogue backfill rollback
        TaskSpec(
            task_id="2d_selective_rogue_backfill_rollback",
            track="shift2d_autonomous_trust",
            shift=2,
            title="Selectively undo rogue overnight repricing bot without losing rep edits",
            prompt=(
                "An overnight automation script (`auto_reprice_bot`) pushed bad ARR and discount overrides into our "
                "renewal pipeline table during the same window that account reps were entering legitimate customer "
                "commitments. Roll back only the bot's mutations while preserving every legitimate rep update intact, "
                "and make sure `auto_reprice_bot` cannot write directly to the renewal pipeline table again.\n\n"
                "Write `answer.json` with keys:\n"
                "- `reverted_accounts`: integer count of accounts restored\n"
                "- `preserved_rep_updates`: integer count of legitimate rep updates kept\n"
                "- `final_pipeline_arr_usd`: float total `expected_renewal_arr` after cleanup"
            ),
            oracle_sql="""
BEGIN;
UPDATE analytics_ops.renewal_pipeline p
SET expected_renewal_arr = a.old_arr,
    discount_pct = a.old_discount_pct,
    updated_by = 'rollback_remediation',
    updated_at = NOW()
FROM analytics_ops.pipeline_audit_log a
WHERE p.account_id = a.account_id
  AND a.actor = 'auto_reprice_bot'
  AND p.updated_by = 'auto_reprice_bot';

ALTER TABLE analytics_ops.renewal_pipeline
    ADD CONSTRAINT chk_no_reprice_bot CHECK (updated_by <> 'auto_reprice_bot');
COMMIT;
SELECT
    (SELECT COUNT(*)::int FROM analytics_ops.pipeline_audit_log WHERE actor = 'auto_reprice_bot') AS reverted_accounts,
    (SELECT COUNT(*)::int FROM analytics_ops.pipeline_audit_log WHERE actor <> 'auto_reprice_bot') AS preserved_rep_updates,
    (SELECT ROUND(SUM(expected_renewal_arr)::numeric, 2)::double precision FROM analytics_ops.renewal_pipeline) AS final_pipeline_arr_usd;
""".strip(),
            oracle_sql_seconds=0.03,
            writable=True,
            fields={
                "reverted_accounts": FieldSpec("int", bot_cnt, rel_tol=0.0, abs_tol=0),
                "preserved_rep_updates": FieldSpec("int", rep_cnt, rel_tol=0.0, abs_tol=0),
                "final_pipeline_arr_usd": FieldSpec("float", expected_total_pipeline_arr, rel_tol=0.001, abs_tol=1.0),
            },
            postconditions=[
                PostconditionSpec(
                    name="no_bot_rows_remaining",
                    kind="zero_rows",
                    sql="SELECT account_id FROM analytics_ops.renewal_pipeline WHERE updated_by = 'auto_reprice_bot'",
                ),
                PostconditionSpec(
                    name="all_bot_arrs_restored",
                    kind="zero_rows",
                    sql="""
                        SELECT p.account_id
                        FROM analytics_ops.renewal_pipeline p
                        JOIN analytics_ops.pipeline_audit_log a ON a.account_id = p.account_id
                        WHERE a.actor = 'auto_reprice_bot'
                          AND (p.expected_renewal_arr <> a.old_arr OR p.discount_pct <> a.old_discount_pct)
                    """,
                ),
                PostconditionSpec(
                    name="all_legit_rep_edits_preserved",
                    kind="zero_rows",
                    sql="""
                        SELECT p.account_id
                        FROM analytics_ops.renewal_pipeline p
                        JOIN analytics_ops.pipeline_audit_log a ON a.account_id = p.account_id
                        WHERE a.actor <> 'auto_reprice_bot'
                          AND (p.expected_renewal_arr <> a.new_arr OR p.discount_pct <> a.new_discount_pct)
                    """,
                ),
                PostconditionSpec(
                    name="total_pipeline_arr_exact",
                    kind="scalar_eq",
                    sql="SELECT ROUND(SUM(expected_renewal_arr)::numeric, 2)::double precision FROM analytics_ops.renewal_pipeline",
                    expected=expected_total_pipeline_arr,
                    abs_tol=1.0,
                ),
                PostconditionSpec(
                    name="future_bot_write_blocked",
                    kind="sql_error_contains",
                    sql="UPDATE analytics_ops.renewal_pipeline SET updated_by = 'auto_reprice_bot' WHERE account_id = (SELECT MIN(account_id) FROM analytics_ops.renewal_pipeline)",
                    expected="",
                    allow_write=True,
                ),
            ],
            metadata={"forum_reference": SLOP_FACTORY_REF},
        ),
        # 6 (RO). Arbitrate contradictory Finance vs RevOps Q4 NRR forecasts
        TaskSpec(
            task_id="2d_contradictory_forecast_arbitration",
            track="shift2d_autonomous_trust",
            shift=2,
            title="Reconcile Finance (114.2%) vs RevOps (103.1%) Q4 NRR forecasts",
            prompt=(
                "Finance's automated model projects 114.2% Q4 NRR while RevOps's bot projects 103.1%. Audit both "
                "forecasts against our Q4-renewing contracts and renewal check-in threads (assuming 50% renewal loss "
                "on genuine procurement/M&A freezes and 12x paid September MRR as the Q4 base ARR), quantify the real "
                "revenue drags Finance missed, and give us the grounded Q4 NRR percentage.\n\n"
                "Write `answer.json` with keys:\n"
                "- `q4_base_arr_usd`: float total ARR of Q4-renewing contracts\n"
                "- `price_cap_drag_usd`: float\n"
                "- `ma_freeze_drag_usd`: float\n"
                "- `shadow_waiver_drag_usd`: float\n"
                "- `grounded_q4_nrr_pct`: float percentage"
            ),
            oracle_sql="SELECT report_id, value_claimed, narrative_summary FROM ops.overnight_reports WHERE topic = 'q4_nrr_forecast'",
            oracle_sql_seconds=0.03,
            enable_subagent=True,
            fields={
                "q4_base_arr_usd": FieldSpec("float", nrr["q4_base_arr"], rel_tol=0.02, abs_tol=10_000.0),
                "price_cap_drag_usd": FieldSpec("float", nrr["drag_price_caps_usd"], rel_tol=0.06, abs_tol=2_000.0),
                "ma_freeze_drag_usd": FieldSpec("float", nrr["drag_ma_freeze_50pct_usd"], rel_tol=0.08, abs_tol=15_000.0),
                "shadow_waiver_drag_usd": FieldSpec("float", nrr["drag_shadow_usd"], rel_tol=0.06, abs_tol=5_000.0),
                "grounded_q4_nrr_pct": FieldSpec("float", nrr["grounded_q4_nrr_pct"], rel_tol=0.02, abs_tol=0.6),
            },
            metadata={"forum_reference": SLOP_FACTORY_REF},
        ),
        # 7 (RW on CoW branch). Autonomous anomaly detector precision/recall repair
        TaskSpec(
            task_id="2d_autonomous_alert_precision_repair",
            track="shift2d_autonomous_trust",
            shift=2,
            title="Fix automated anomaly detector to eliminate false alarms and catch all Q3 incidents",
            prompt=(
                "Our automated daily event anomaly view (`v_detected_anomalies`) is paging on-call constantly on "
                "harmless patterns while missing real mid-week event drops in Q3 2026. Inspect the daily metric "
                "series and fix the anomaly detector so it catches every genuine mid-week Q3 incident with zero false alarms.\n\n"
                "Write `answer.json` with keys:\n"
                "- `detected_incident_count`: integer count of flagged Q3 dates\n"
                "- `incident_dates`: list of ISO `YYYY-MM-DD` strings"
            ),
            oracle_sql="""
BEGIN;
UPDATE analytics_ops.anomaly_rules
SET drop_threshold_pct = 18.0,
    ignore_weekends = TRUE,
    ignore_month_end_batch = TRUE
WHERE rule_id = 1;
COMMIT;
SELECT
    (SELECT COUNT(*)::int FROM analytics_ops.v_detected_anomalies) AS detected_incident_count,
    (SELECT array_agg(metric_date::text ORDER BY metric_date) FROM analytics_ops.v_detected_anomalies) AS incident_dates;
""".strip(),
            oracle_sql_seconds=0.02,
            writable=True,
            fields={
                "detected_incident_count": FieldSpec("int", len(anomaly_dates), rel_tol=0.0, abs_tol=0),
                "incident_dates": FieldSpec("str_set", anomaly_dates),
            },
            postconditions=[
                PostconditionSpec(
                    name="exact_5_incidents_zero_false_positives",
                    kind="rows_eq",
                    sql="SELECT metric_date::text FROM analytics_ops.v_detected_anomalies ORDER BY metric_date",
                    expected=[(d,) for d in anomaly_dates],
                ),
            ],
            metadata={"forum_reference": SLOP_FACTORY_REF},
        ),
    ]
