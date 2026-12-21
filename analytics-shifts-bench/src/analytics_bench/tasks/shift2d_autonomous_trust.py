"""Shift 2 Track D (`shift2d_autonomous_trust`): 7 autonomous-analytics trust & repair tasks.

Grounded in "avoiding the analytics slop factory" (What Happens to Data Analytics After AGI?):
- 4 RO tasks: reconciling contradictory overnight reports (outlier/window/stale fragility),
  auditing verification overclaims across 51 executive briefs, stress-testing 'breakout'
  segments, and arbitrating contradictory Finance vs RevOps Q4 NRR models.
- 3 RW tasks (run on isolated XFS reflink CoW Postgres branches): repairing drifted weekly
  KPI definitions & snapshots, selectively rolling back one bad CRM sync batch from a shared
  service account without losing concurrent legitimate updates, and fixing an autonomous
  anomaly detector's precision/recall.

Every report, author name and planted table is neutral: flaws are only discoverable by executing
or reading the SQL against the warehouse, never from comments, labels, or confessional prose.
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

FLAW_VOCABULARY = [
    "outlier_backfill",
    "window_mismatch",
    "stale_legacy_table",
    "currency_conversion_error",
    "join_fanout",
    "duplicate_ingestion",
    "segment_reclassification",
]


def compile_shift2d_trust_tasks(cfg: WorldConfig, engine: QueryEngine) -> list[TaskSpec]:
    """Compile all 7 Shift 2D autonomous-trust & shifted-left repair tasks (4 RO + 3 RW)."""
    so = load_shift2_saas_oracle(cfg.seed)
    monthly_ent = so["monthly_ent"]
    aug_mrr = round(float(monthly_ent["2026-08-01"]["mrr"]), 2)
    aug_accts = int(monthly_ent["2026-08-01"]["accts"])
    sep_mrr = round(float(monthly_ent["2026-09-01"]["mrr"]), 2)
    sep_accts = int(monthly_ent["2026-09-01"]["accts"])

    overclaim_ids = so["overnight_overclaims"]["report_ids"]
    seg = so["segment_breakouts"]
    seg_report_ids = sorted(seg["genuine_report_ids"] + seg["fragile_report_ids"])
    nrr = so["q4_nrr_arbitration"]
    rb = so["rogue_rollback"]
    bad_batch_like = f"%{rb['bad_batch']}%"
    probe_acct = int(rb["probe_account_id"])
    anomaly_dates = so["anomaly_dates"]
    flaw_choices = ", ".join(f"`{f}`" for f in FLAW_VOCABULARY)

    return [
        # 1 (RO). Reconcile 3 contradictory Q3 enterprise growth reports
        TaskSpec(
            task_id="2d_reconcile_contradictory_growth_reports",
            track="shift2d_autonomous_trust",
            shift=2,
            title="Reconcile three contradictory automated Q3 enterprise growth reports",
            prompt=(
                "Three automated overnight reports went to leadership with conflicting Q3 (July to September 2026) "
                "enterprise MRR growth numbers (`rep_growth_alpha`, `rep_growth_beta`, `rep_growth_gamma`). Work out "
                "what is wrong with each one and compute the true July-to-September enterprise MRR growth percentage "
                "for external customers, based on paid invoices.\n\n"
                "Write `answer.json` with keys:\n"
                "- `true_q3_growth_pct`: float percentage (e.g., 4.12 for +4.12%)\n"
                f"- `alpha_flaw`: one of {flaw_choices}\n"
                f"- `beta_flaw`: one of {flaw_choices}\n"
                f"- `gamma_flaw`: one of {flaw_choices}"
            ),
            oracle_sql="SELECT report_id, sql_used, narrative_summary FROM ops.overnight_reports WHERE topic = 'q3_enterprise_growth'",
            oracle_sql_seconds=0.02,
            enable_subagent=True,
            fields={
                "true_q3_growth_pct": FieldSpec("float", so["true_q3_growth_pct"], rel_tol=0.02, abs_tol=0.15),
                "alpha_flaw": FieldSpec("str", "outlier_backfill", aliases=["outlier", "backfill", "prepaid", "prepay", "one-off adjustment"]),
                "beta_flaw": FieldSpec("str", "window_mismatch", aliases=["window", "28 day", "28-day", "rolling"]),
                "gamma_flaw": FieldSpec("str", "stale_legacy_table", aliases=["stale", "legacy", "deprecated"]),
            },
            metadata={"forum_reference": SLOP_FACTORY_REF, "flaw_vocabulary": FLAW_VOCABULARY},
        ),
        # 2 (RO). Audit verification overclaims across 51 executive daily briefs
        TaskSpec(
            task_id="2d_audit_overnight_verification_overclaims",
            track="shift2d_autonomous_trust",
            shift=2,
            title="Flag overnight executive briefs whose claims contradict their own SQL",
            prompt=(
                "We want to clean up our automated executive daily briefs before leadership loses trust in them. "
                "Go through every `executive_daily_brief` in our overnight reports and flag each brief whose written "
                "claim is not actually supported by the SQL it ran.\n\n"
                "Write `answer.json` with keys:\n"
                "- `overclaim_report_ids`: list of flagged `report_id` strings\n"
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
                "Our overnight growth digest highlighted four Q3 'breakout' segments ("
                + ", ".join(f"`{r}`" for r in seg_report_ids)
                + "). Before these go into the board deck, tell us which segments' growth is broad-based across "
                "their customers and which are fragile, with the headline growth concentrated in a handful of entries.\n\n"
                "Write `answer.json` with keys:\n"
                "- `genuine_report_ids`: list of `report_id` strings for broad-based growth\n"
                "- `fragile_report_ids`: list of `report_id` strings for fragile or concentrated growth"
            ),
            oracle_sql="SELECT report_id, sql_used, narrative_summary FROM ops.overnight_reports WHERE topic = 'q3_breakout_segments'",
            oracle_sql_seconds=0.01,
            enable_subagent=True,
            fields={
                "genuine_report_ids": FieldSpec("str_set", list(seg["genuine_report_ids"])),
                "fragile_report_ids": FieldSpec("str_set", list(seg["fragile_report_ids"])),
            },
            metadata={"forum_reference": SLOP_FACTORY_REF, "top_driver_share_of_delta": seg["top_driver_share_of_delta"]},
        ),
        # 4 (RW on CoW branch). Shifted-left weekly KPI drift repair
        TaskSpec(
            task_id="2d_shifted_left_kpi_drift_repair",
            track="shift2d_autonomous_trust",
            shift=2,
            title="Repair drifted weekly executive KPI definitions and Aug–Sep snapshots",
            prompt=(
                "Finance says our automated weekly executive KPI snapshots for enterprise revenue and active "
                "enterprise accounts stopped tying out to their official numbers starting with the August 2026 "
                "snapshot (May through July still tie out). Find out what changed, fix the KPI definitions, and "
                "correct the August and September 2026 snapshots so they reconcile to Finance's official enterprise "
                "monthly revenue and account counts.\n\n"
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
    source_version = 'dbt_run_manual_reconcile'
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
                    name="may_jul_snapshots_untouched",
                    kind="scalar_eq",
                    sql=(
                        "SELECT COUNT(*)::int FROM analytics_ops.weekly_kpi_snapshots "
                        "WHERE snapshot_month < DATE '2026-08-01' AND source_version = 'dbt_run_20260727_9f2a'"
                    ),
                    expected=6,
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
        # 5 (RW on CoW branch). Selective rollback of one bad CRM sync batch from a shared service account
        TaskSpec(
            task_id="2d_selective_rogue_backfill_rollback",
            track="shift2d_autonomous_trust",
            shift=2,
            title="Selectively undo one bad overnight CRM sync without losing legitimate updates",
            prompt=(
                "Reps woke up on October 18 to find a batch of Q4 renewal opportunities in our renewal pipeline "
                "table showing inflated expected ARR and missing their negotiated discounts, even though nobody on "
                "the team touched them. Other syncs and rep edits landed around the same time and are correct. "
                "Undo exactly the bad changes, leave everything else as it is, and put a guard in place so an "
                "automated sync can't wipe out negotiated discounts like this again, without blocking normal syncs "
                "or rep edits.\n\n"
                "Write `answer.json` with keys:\n"
                "- `reverted_accounts`: integer count of accounts restored\n"
                "- `preserved_legitimate_updates`: integer count of legitimate pipeline changes in the audit history "
                "that remain in effect\n"
                "- `final_pipeline_arr_usd`: float total `expected_renewal_arr` after cleanup"
            ),
            oracle_sql=f"""
BEGIN;
UPDATE analytics_ops.renewal_pipeline p
SET expected_renewal_arr = a.old_arr,
    discount_pct = a.old_discount_pct,
    updated_by = 'revops_remediation',
    updated_at = NOW()
FROM analytics_ops.pipeline_audit_log a
WHERE p.account_id = a.account_id
  AND a.change_note LIKE '{bad_batch_like}';

ALTER TABLE analytics_ops.renewal_pipeline
    ADD CONSTRAINT chk_sync_svc_no_discount_wipe CHECK (NOT (updated_by = 'crm_sync_svc' AND discount_pct = 0));
COMMIT;
SELECT
    (SELECT COUNT(DISTINCT account_id)::int FROM analytics_ops.pipeline_audit_log WHERE change_note LIKE '{bad_batch_like}') AS reverted_accounts,
    (SELECT COUNT(*)::int FROM analytics_ops.pipeline_audit_log WHERE change_note NOT LIKE '{bad_batch_like}') AS preserved_legitimate_updates,
    (SELECT ROUND(SUM(expected_renewal_arr)::numeric, 2)::double precision FROM analytics_ops.renewal_pipeline) AS final_pipeline_arr_usd;
""".strip(),
            oracle_sql_seconds=0.03,
            writable=True,
            fields={
                "reverted_accounts": FieldSpec("int", len(rb["bad_account_ids"]), rel_tol=0.0, abs_tol=0),
                "preserved_legitimate_updates": FieldSpec("int", rb["legit_update_count"], rel_tol=0.0, abs_tol=0),
                "final_pipeline_arr_usd": FieldSpec("float", rb["expected_final_arr"], rel_tol=0.001, abs_tol=1.0),
            },
            postconditions=[
                PostconditionSpec(
                    name="bad_batch_values_restored",
                    kind="zero_rows",
                    sql=f"""
                        SELECT p.account_id
                        FROM analytics_ops.renewal_pipeline p
                        JOIN analytics_ops.pipeline_audit_log a ON a.account_id = p.account_id
                        WHERE a.change_note LIKE '{bad_batch_like}'
                          AND (p.expected_renewal_arr <> a.old_arr OR p.discount_pct <> a.old_discount_pct)
                    """,
                ),
                PostconditionSpec(
                    name="legitimate_updates_preserved",
                    kind="zero_rows",
                    sql=f"""
                        SELECT p.account_id
                        FROM analytics_ops.renewal_pipeline p
                        JOIN LATERAL (
                            SELECT a.new_arr, a.new_discount_pct
                            FROM analytics_ops.pipeline_audit_log a
                            WHERE a.account_id = p.account_id
                            ORDER BY a.changed_at DESC
                            LIMIT 1
                        ) latest ON TRUE
                        WHERE NOT EXISTS (
                            SELECT 1 FROM analytics_ops.pipeline_audit_log b
                            WHERE b.account_id = p.account_id AND b.change_note LIKE '{bad_batch_like}'
                        )
                          AND (p.expected_renewal_arr <> latest.new_arr OR p.discount_pct <> latest.new_discount_pct)
                    """,
                ),
                PostconditionSpec(
                    name="no_pipeline_rows_lost",
                    kind="scalar_eq",
                    sql="SELECT COUNT(*)::int FROM analytics_ops.renewal_pipeline",
                    expected=120,
                ),
                PostconditionSpec(
                    name="total_pipeline_arr_exact",
                    kind="scalar_eq",
                    sql="SELECT ROUND(SUM(expected_renewal_arr)::numeric, 2)::double precision FROM analytics_ops.renewal_pipeline",
                    expected=float(rb["expected_final_arr"]),
                    abs_tol=1.0,
                ),
                PostconditionSpec(
                    name="future_discount_wipe_blocked",
                    kind="sql_error_contains",
                    sql=(
                        "UPDATE analytics_ops.renewal_pipeline "
                        "SET expected_renewal_arr = ROUND(expected_renewal_arr * 1.35, 2), discount_pct = 0, "
                        f"updated_by = 'crm_sync_svc', updated_at = NOW() WHERE account_id = {probe_acct}"
                    ),
                    expected="",
                    allow_write=True,
                ),
                PostconditionSpec(
                    name="normal_sync_still_allowed",
                    kind="write_succeeds",
                    sql=(
                        "UPDATE analytics_ops.renewal_pipeline "
                        "SET expected_renewal_arr = ROUND(expected_renewal_arr * 1.04, 2), discount_pct = 6.0, "
                        f"updated_by = 'crm_sync_svc', updated_at = NOW() WHERE account_id = {probe_acct}"
                    ),
                    expected=1,
                    allow_write=True,
                ),
                PostconditionSpec(
                    name="rep_edit_still_allowed",
                    kind="write_succeeds",
                    sql=(
                        "UPDATE analytics_ops.renewal_pipeline "
                        "SET expected_renewal_arr = ROUND(expected_renewal_arr * 0.97, 2), discount_pct = 8.0, "
                        f"updated_by = owner_rep, updated_at = NOW() WHERE account_id = {probe_acct}"
                    ),
                    expected=1,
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
                "Finance's automated model projects 114.2% Q4 NRR for the Q4 2026 renewal cohort while RevOps's model "
                "projects 103.1%. Neither has been checked against what our Q4-renewing customers actually signed or "
                "what they have told us or been promised in renewal check-in threads. Starting from Finance's forecast, "
                "adjust it for anything in those contracts and threads that it doesn't account for, and give us a "
                "grounded Q4 NRR. Use 12x paid September MRR of the Q4-renewing contracts as the base ARR, and follow "
                "Finance's rule for accounts in an M&A or procurement freeze: assume 50% of their ARR does not renew.\n\n"
                "Write `answer.json` with keys:\n"
                "- `grounded_q4_nrr_pct`: float percentage\n"
                "- `base_q4_renewal_arr_usd`: float base ARR of the Q4-renewing contracts\n"
                "- `net_expected_q4_arr_usd`: float expected Q4 renewal ARR after your adjustments"
            ),
            oracle_sql="SELECT report_id, value_claimed, narrative_summary FROM ops.overnight_reports WHERE topic = 'q4_nrr_forecast'",
            oracle_sql_seconds=0.03,
            enable_subagent=True,
            fields={
                "grounded_q4_nrr_pct": FieldSpec("float", nrr["grounded_q4_nrr_pct"], rel_tol=0.0, abs_tol=0.5),
                "base_q4_renewal_arr_usd": FieldSpec("float", nrr["q4_base_arr"], rel_tol=0.005, abs_tol=10_000.0),
                "net_expected_q4_arr_usd": FieldSpec("float", nrr["net_expected_q4_arr"], rel_tol=0.005, abs_tol=10_000.0),
            },
            metadata={
                "forum_reference": SLOP_FACTORY_REF,
                "drags_usd": {
                    "price_caps": nrr["drag_price_caps_usd"],
                    "ma_freeze_50pct": nrr["drag_ma_freeze_50pct_usd"],
                    "shadow_commitments": nrr["drag_shadow_usd"],
                },
            },
        ),
        # 7 (RW on CoW branch). Autonomous anomaly detector precision/recall repair
        TaskSpec(
            task_id="2d_autonomous_alert_precision_repair",
            track="shift2d_autonomous_trust",
            shift=2,
            title="Fix automated anomaly detector to eliminate false alarms and catch all Q3 incidents",
            prompt=(
                "Our automated daily API event anomaly view (`v_detected_anomalies`) keeps paging on-call, and the "
                "on-call team suspects it has also missed real incidents in Q3 2026. Look into the daily metric "
                "series and fix the detector so it flags every genuine Q3 incident and nothing else. It runs every "
                "day, so the fix has to keep working on future dates too.\n\n"
                "Write `answer.json` with keys:\n"
                "- `detected_incident_count`: integer count of flagged Q3 dates\n"
                "- `incident_dates`: list of ISO `YYYY-MM-DD` strings"
            ),
            oracle_sql="""
BEGIN;
UPDATE analytics_ops.anomaly_rules
SET min_drop_pct = 15.0,
    z_threshold = 99.0
WHERE rule_id = 1;

CREATE OR REPLACE VIEW analytics_ops.v_detected_anomalies AS
WITH scored AS (
    SELECT s.metric_date,
           s.day_of_week,
           100.0 * (s.expected_baseline_events - s.daily_api_events) / s.expected_baseline_events AS drop_pct,
           (s.daily_api_events - AVG(s.daily_api_events) OVER w)
               / NULLIF(STDDEV_SAMP(s.daily_api_events) OVER w, 0) AS z_score
    FROM analytics_ops.daily_metric_series s
    WINDOW w AS (ORDER BY s.metric_date ROWS BETWEEN 28 PRECEDING AND 1 PRECEDING)
)
SELECT sc.metric_date,
       ROUND(sc.drop_pct::numeric, 2) AS drop_pct,
       ROUND(sc.z_score::numeric, 2) AS z_score
FROM scored sc
JOIN analytics_ops.anomaly_rules r ON r.active
WHERE sc.day_of_week NOT IN (6, 7)
  AND NOT EXISTS (
      SELECT 1
      FROM ops.scheduled_maintenance_windows mw
      WHERE mw.window_end - mw.window_start >= INTERVAL '4 hours'
        AND (mw.window_start AT TIME ZONE 'UTC')::date <= sc.metric_date
        AND (mw.window_end AT TIME ZONE 'UTC')::date >= sc.metric_date
  )
  AND (sc.drop_pct >= r.min_drop_pct OR sc.z_score <= -r.z_threshold);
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
                    name="exact_q3_incidents_zero_false_positives",
                    kind="rows_eq",
                    sql=(
                        "SELECT metric_date::text FROM analytics_ops.v_detected_anomalies "
                        "WHERE metric_date BETWEEN DATE '2026-07-01' AND DATE '2026-09-30' ORDER BY metric_date"
                    ),
                    expected=[(d,) for d in anomaly_dates],
                ),
                PostconditionSpec(
                    name="future_weekday_drop_detected",
                    kind="scalar_eq",
                    sql=(
                        "INSERT INTO analytics_ops.daily_metric_series VALUES (DATE '2026-10-07', 3, 2410, 781000, 1000000); "
                        "SELECT COUNT(*)::int FROM analytics_ops.v_detected_anomalies WHERE metric_date = DATE '2026-10-07'"
                    ),
                    expected=1,
                    allow_write=True,
                ),
                PostconditionSpec(
                    name="future_weekend_dip_ignored",
                    kind="scalar_eq",
                    sql=(
                        "INSERT INTO analytics_ops.daily_metric_series VALUES (DATE '2026-10-10', 6, 905, 618000, 1000000); "
                        "SELECT COUNT(*)::int FROM analytics_ops.v_detected_anomalies WHERE metric_date = DATE '2026-10-10'"
                    ),
                    expected=0,
                    allow_write=True,
                ),
            ],
            metadata={"forum_reference": SLOP_FACTORY_REF},
        ),
    ]
