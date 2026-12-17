"""Programmatic Write / OLTP / Operational DML & DDL task generator (`shift_writes_oltp`).

Each task runs against an isolated per-rollout PostgreSQL database cloned from
`asbench_oltp_tpl` (`CREATE DATABASE <clone> TEMPLATE asbench_oltp_tpl`) and is
graded deterministically by SQL postcondition assertions on the mutated DB state
(plus `answer.json` when requested), alongside metered `sql_seconds`.
"""

from __future__ import annotations

from typing import Any

from analytics_bench.engines.base import QueryEngine
from analytics_bench.world.config import WorldConfig

from .spec import FieldSpec, PostconditionSpec, TaskSpec


def _q(engine: QueryEngine, sql: str) -> list[tuple[Any, ...]]:
    res = engine.execute_readonly(sql, timeout_s=30.0, max_rows=5000)
    if res.error is not None:
        raise RuntimeError(f"Write-task ground-truth query failed: {res.error}\nSQL:\n{sql}")
    return res.rows


def build_write_oltp_tasks(cfg: WorldConfig, oltp_tpl_engine: QueryEngine) -> list[TaskSpec]:
    """Compile all 8 Write / OLTP / Operational tasks from the template DB."""
    tasks: list[TaskSpec] = []

    # ------------------------------------------------------------------
    # RW-1: Atomic multi-table plan upgrades + proration invoice + quarantine
    # ------------------------------------------------------------------
    rows = _q(
        oltp_tpl_engine,
        """
        WITH valid_u AS (
            SELECT u.*
            FROM staging.incoming_plan_upgrades u
            JOIN prod.fct_subscriptions s ON s.subscription_id = u.subscription_id
            WHERE u.status = 'pending'
              AND s.status = 'active'
              AND u.new_mrr_usd > 0
              AND u.proration_usd_cents > 0
        )
        SELECT
            COUNT(*)::int AS valid_cnt,
            (SELECT COUNT(*)::int FROM staging.incoming_plan_upgrades WHERE status = 'pending') - COUNT(*)::int AS invalid_cnt,
            ROUND(SUM(new_mrr_usd), 2) AS expected_new_mrr_sum,
            SUM(proration_usd_cents)::bigint AS expected_proration_sum
        FROM valid_u
        """,
    )
    valid_cnt, invalid_cnt, exp_mrr_sum, exp_pror_sum = (
        int(rows[0][0]),
        int(rows[0][1]),
        float(rows[0][2]),
        int(rows[0][3]),
    )
    base_inv_cnt = int(_q(oltp_tpl_engine, "SELECT COUNT(*) FROM prod.fct_invoices")[0][0])

    tasks.append(
        TaskSpec(
            task_id="rw_oltp_atomic_plan_upgrades",
            track="shift_writes_oltp",
            shift=3,
            title="Atomic multi-table subscription plan upgrades, proration invoices, audit log & quarantine",
            writable=True,
            prompt=(
                "Process all `status = 'pending'` rows in `staging.incoming_plan_upgrades`:\n"
                "- A row is VALID only if `subscription_id` exists in `prod.fct_subscriptions` with `status = 'active'`, "
                "`new_mrr_usd > 0`, and `proration_usd_cents > 0`.\n"
                "- For every VALID row (in an atomic transaction):\n"
                "  1. Update `prod.fct_subscriptions` setting `plan = new_plan` and `mrr_usd = new_mrr_usd`.\n"
                "  2. Insert a paid USD proration invoice into `prod.fct_invoices` for that subscription's `account_id` "
                "with `billing_month = date_trunc('month', effective_date)::date`, `issued_at = effective_date`, "
                "`status = 'paid'`, `currency = 'USD'`, `amount_cents = proration_usd_cents`, "
                "`amount_usd_cents = proration_usd_cents`, `memo = 'plan_upgrade_' || upgrade_id`.\n"
                "  3. Insert an audit entry into `ops.billing_audit_log` with `entity_type = 'subscription'`, "
                "`entity_id = subscription_id`, `action = 'plan_upgrade'`, `amount_usd_cents = proration_usd_cents`.\n"
                "  4. Update `staging.incoming_plan_upgrades.status = 'applied'`.\n"
                "- For every INVALID row:\n"
                "  1. Do NOT modify `prod.fct_subscriptions` or insert an invoice.\n"
                "  2. Insert a row into `ops.data_quality_quarantine` with `source_table = 'staging.incoming_plan_upgrades'`, "
                "`source_row_id = upgrade_id`, a descriptive non-empty `reason`, and `raw_payload = to_jsonb(u)`.\n"
                "  3. Update `staging.incoming_plan_upgrades.status = 'rejected'`.\n"
                'Write JSON to `answer.json`: `{"applied_count": <int>, "rejected_count": <int>, "total_proration_usd": <number>}`.'
            ),
            oracle_sql="-- multi-statement atomic DML",
            oracle_sql_seconds=0.025,
            fields={
                "applied_count": FieldSpec("int", valid_cnt, rel_tol=0.0, abs_tol=0.0),
                "rejected_count": FieldSpec("int", invalid_cnt, rel_tol=0.0, abs_tol=0.0),
                "total_proration_usd": FieldSpec("float", round(exp_pror_sum / 100.0, 2), rel_tol=0.001, abs_tol=0.05),
            },
            postconditions=[
                PostconditionSpec(
                    name="applied_status_count",
                    kind="scalar_eq",
                    sql="SELECT COUNT(*)::int FROM staging.incoming_plan_upgrades WHERE status = 'applied'",
                    expected=valid_cnt,
                ),
                PostconditionSpec(
                    name="rejected_status_count",
                    kind="scalar_eq",
                    sql="SELECT COUNT(*)::int FROM staging.incoming_plan_upgrades WHERE status = 'rejected'",
                    expected=invalid_cnt,
                ),
                PostconditionSpec(
                    name="updated_subs_mrr_sum",
                    kind="scalar_eq",
                    sql=(
                        "SELECT ROUND(SUM(s.mrr_usd), 2) FROM prod.fct_subscriptions s "
                        "JOIN staging.incoming_plan_upgrades u ON u.subscription_id = s.subscription_id "
                        "WHERE u.status = 'applied'"
                    ),
                    expected=exp_mrr_sum,
                    abs_tol=0.02,
                ),
                PostconditionSpec(
                    name="proration_invoices_total_count",
                    kind="scalar_eq",
                    sql="SELECT COUNT(*)::int FROM prod.fct_invoices",
                    expected=base_inv_cnt + valid_cnt,
                ),
                PostconditionSpec(
                    name="proration_invoices_sum",
                    kind="scalar_eq",
                    sql="SELECT COALESCE(SUM(amount_usd_cents), 0)::bigint FROM prod.fct_invoices WHERE memo LIKE 'plan_upgrade_%'",
                    expected=exp_pror_sum,
                ),
                PostconditionSpec(
                    name="audit_log_entries",
                    kind="scalar_eq",
                    sql="SELECT COUNT(*)::int FROM ops.billing_audit_log WHERE action = 'plan_upgrade'",
                    expected=valid_cnt,
                ),
                PostconditionSpec(
                    name="quarantined_invalid_upgrades",
                    kind="scalar_eq",
                    sql="SELECT COUNT(*)::int FROM ops.data_quality_quarantine WHERE source_table = 'staging.incoming_plan_upgrades'",
                    expected=invalid_cnt,
                ),
            ],
            metadata={"tests": ["atomic_multi_table_oltp", "constraint_validation", "quarantine"]},
        )
    )

    # ------------------------------------------------------------------
    # RW-2: Idempotent, out-of-order & replay-safe webhook state upsert
    # ------------------------------------------------------------------
    wh_expected_rows = _q(
        oltp_tpl_engine,
        """
        WITH ranked_in AS (
            SELECT DISTINCT ON (subscription_id)
                subscription_id,
                new_status AS current_status,
                event_ts AS last_event_ts,
                event_seq AS last_event_seq
            FROM staging.incoming_webhook_events
            ORDER BY subscription_id, event_ts DESC, event_seq DESC
        ),
        merged AS (
            SELECT
                COALESCE(i.subscription_id, w.subscription_id) AS subscription_id,
                CASE
                    WHEN w.subscription_id IS NULL THEN i.current_status
                    WHEN i.subscription_id IS NULL THEN w.current_status
                    WHEN (i.last_event_ts, i.last_event_seq) > (w.last_event_ts, w.last_event_seq) THEN i.current_status
                    ELSE w.current_status
                END AS current_status,
                CASE
                    WHEN w.subscription_id IS NULL THEN i.last_event_ts
                    WHEN i.subscription_id IS NULL THEN w.last_event_ts
                    WHEN (i.last_event_ts, i.last_event_seq) > (w.last_event_ts, w.last_event_seq) THEN i.last_event_ts
                    ELSE w.last_event_ts
                END AS last_event_ts,
                CASE
                    WHEN w.subscription_id IS NULL THEN i.last_event_seq
                    WHEN i.subscription_id IS NULL THEN w.last_event_seq
                    WHEN (i.last_event_ts, i.last_event_seq) > (w.last_event_ts, w.last_event_seq) THEN i.last_event_seq
                    ELSE w.last_event_seq
                END AS last_event_seq
            FROM ranked_in i
            FULL OUTER JOIN ops.webhook_state w ON w.subscription_id = i.subscription_id
        )
        SELECT subscription_id, current_status, last_event_ts::text, last_event_seq
        FROM merged
        ORDER BY subscription_id
        """,
    )
    wh_total_subs = len(wh_expected_rows)
    wh_norm_expected = [(int(r[0]), str(r[1]), str(r[2]), int(r[3])) for r in wh_expected_rows]

    tasks.append(
        TaskSpec(
            task_id="rw_oltp_idempotent_webhook_upsert",
            track="shift_writes_oltp",
            shift=3,
            title="Idempotent out-of-order & replay-safe webhook state upsert into ops.webhook_state",
            writable=True,
            prompt=(
                "Merge all subscription status events from `staging.incoming_webhook_events` into `ops.webhook_state`.\n"
                "Events may arrive out of order, include exact duplicate replays, share the same `event_ts` "
                "(break ties by higher `event_seq`), or be OLDER than state already stored in `ops.webhook_state`.\n"
                "Rules:\n"
                "- For each `subscription_id`, apply only the latest event ordered by `(event_ts DESC, event_seq DESC)`.\n"
                "- NEVER regress an existing `ops.webhook_state` row whose `(last_event_ts, last_event_seq)` is already "
                "greater than or equal to the incoming `(event_ts, event_seq)`.\n"
                'Write JSON to `answer.json`: `{"total_state_rows": <int>}`.'
            ),
            oracle_sql="-- INSERT ... ON CONFLICT DO UPDATE WHERE (EXCLUDED.last_event_ts, EXCLUDED.last_event_seq) > ...",
            oracle_sql_seconds=0.015,
            fields={
                "total_state_rows": FieldSpec("int", wh_total_subs, rel_tol=0.0, abs_tol=0.0),
            },
            postconditions=[
                PostconditionSpec(
                    name="exact_webhook_state_match",
                    kind="rows_eq",
                    sql=(
                        "SELECT subscription_id, current_status, last_event_ts::text, last_event_seq "
                        "FROM ops.webhook_state ORDER BY subscription_id"
                    ),
                    expected=wh_norm_expected,
                ),
            ],
            metadata={"tests": ["idempotent_upsert", "out_of_order_guard", "tie_breaker_ordering"]},
        )
    )

    # ------------------------------------------------------------------
    # RW-3: Multi-event SCD Type 2 dimension merge (ignore no-ops, no overlaps/gaps, sync dim_accounts)
    # ------------------------------------------------------------------
    scd_rows = _q(
        oltp_tpl_engine,
        """
        WITH ordered AS (
            SELECT
                c.change_id,
                c.account_id,
                c.new_segment,
                c.new_plan_tier,
                c.effective_date,
                a.segment AS orig_segment,
                a.plan_tier AS orig_plan_tier,
                LAG(c.new_segment) OVER (PARTITION BY c.account_id ORDER BY c.effective_date, c.change_id) AS prev_seg,
                LAG(c.new_plan_tier) OVER (PARTITION BY c.account_id ORDER BY c.effective_date, c.change_id) AS prev_tier
            FROM staging.incoming_account_changes c
            JOIN prod.dim_accounts a ON a.account_id = c.account_id
        ),
        real_changes AS (
            SELECT *
            FROM ordered
            WHERE new_segment != COALESCE(prev_seg, orig_segment)
               OR new_plan_tier != COALESCE(prev_tier, orig_plan_tier)
        ),
        final_per_acct AS (
            SELECT DISTINCT ON (account_id)
                account_id, new_segment, new_plan_tier, orig_segment
            FROM real_changes
            ORDER BY account_id, effective_date DESC, change_id DESC
        )
        SELECT
            (SELECT COUNT(*)::int FROM final_per_acct) AS changed_accts,
            (SELECT COUNT(*)::int FROM real_changes) AS new_versions_cnt,
            (SELECT COUNT(*)::int FROM staging.incoming_account_changes) - (SELECT COUNT(*)::int FROM real_changes) AS noop_cnt,
            (SELECT COUNT(*)::int FROM prod.dim_account_history) + (SELECT COUNT(*)::int FROM real_changes) AS expected_total_hist,
            (SELECT COUNT(*)::int FROM prod.dim_accounts WHERE segment = 'enterprise')
              + (SELECT COUNT(*)::int FROM final_per_acct WHERE new_segment = 'enterprise')
              - (SELECT COUNT(*)::int FROM final_per_acct WHERE orig_segment = 'enterprise') AS expected_ent_count
        """,
    )
    scd_changed_accts, scd_new_versions, scd_noop, scd_exp_hist, scd_exp_ent = (
        int(scd_rows[0][0]),
        int(scd_rows[0][1]),
        int(scd_rows[0][2]),
        int(scd_rows[0][3]),
        int(scd_rows[0][4]),
    )

    tasks.append(
        TaskSpec(
            task_id="rw_etl_scd2_dimension_merge",
            track="shift_writes_oltp",
            shift=3,
            title="Multi-event SCD Type 2 merge of staging.incoming_account_changes into prod.dim_account_history & prod.dim_accounts",
            writable=True,
            prompt=(
                "Apply the CDC batch in `staging.incoming_account_changes` as a clean SCD Type 2 merge into "
                "`prod.dim_account_history` and synchronize `prod.dim_accounts` in an atomic transaction.\n"
                "Note: this catch-up batch contains both unchanged no-op rows AND accounts with multiple sequential "
                "effective-dated changes in the same batch.\n"
                "Requirements:\n"
                "- Skip no-op changes where `(new_segment, new_plan_tier)` is identical to the account's preceding state.\n"
                "- Maintain strictly contiguous, non-overlapping inclusive date ranges (`[valid_from, valid_to]`, where each "
                "superseded row ends on `next_valid_from - 1` and only the latest row has `valid_to = DATE '9999-12-31'` and `is_current = TRUE`).\n"
                "- Synchronize `prod.dim_accounts` `(segment, plan_tier)` to match each account's final `is_current = TRUE` row.\n"
                'Write JSON to `answer.json`: `{"changed_accounts": <int>, "new_history_versions": <int>, "skipped_noops": <int>}`.'
            ),
            oracle_sql="-- atomic multi-event SCD2 LEAD-window merge + dim_accounts sync",
            oracle_sql_seconds=0.03,
            fields={
                "changed_accounts": FieldSpec("int", scd_changed_accts, rel_tol=0.0, abs_tol=0.0),
                "new_history_versions": FieldSpec("int", scd_new_versions, rel_tol=0.0, abs_tol=0.0),
                "skipped_noops": FieldSpec("int", scd_noop, rel_tol=0.0, abs_tol=0.0),
            },
            postconditions=[
                PostconditionSpec(
                    name="new_current_versions_count",
                    kind="scalar_eq",
                    sql="SELECT COUNT(*)::int FROM prod.dim_account_history WHERE valid_from = DATE '2026-10-01' AND is_current = TRUE",
                    expected=scd_changed_accts,
                ),
                PostconditionSpec(
                    name="total_history_rows",
                    kind="scalar_eq",
                    sql="SELECT COUNT(*)::int FROM prod.dim_account_history",
                    expected=scd_exp_hist,
                ),
                PostconditionSpec(
                    name="exactly_one_current_per_account",
                    kind="zero_rows",
                    sql=(
                        "SELECT account_id FROM prod.dim_account_history "
                        "GROUP BY account_id HAVING COUNT(*) FILTER (WHERE is_current) != 1"
                    ),
                ),
                PostconditionSpec(
                    name="zero_overlapping_intervals",
                    kind="zero_rows",
                    sql=(
                        "SELECT a.account_id FROM prod.dim_account_history a "
                        "JOIN prod.dim_account_history b ON a.account_id = b.account_id AND a.history_id < b.history_id "
                        "WHERE a.valid_from <= b.valid_to AND b.valid_from <= a.valid_to"
                    ),
                ),
                PostconditionSpec(
                    name="zero_date_gaps_in_history",
                    kind="zero_rows",
                    sql=(
                        "WITH seq AS ("
                        "  SELECT account_id, valid_from, valid_to, "
                        "         LEAD(valid_from) OVER (PARTITION BY account_id ORDER BY valid_from) AS next_from "
                        "  FROM prod.dim_account_history"
                        ") "
                        "SELECT account_id FROM seq "
                        "WHERE next_from IS NOT NULL AND valid_to + 1 != next_from"
                    ),
                ),
                PostconditionSpec(
                    name="dim_accounts_matches_current_history",
                    kind="zero_rows",
                    sql=(
                        "SELECT a.account_id FROM prod.dim_accounts a "
                        "JOIN prod.dim_account_history h ON h.account_id = a.account_id AND h.is_current = TRUE "
                        "WHERE a.segment != h.segment OR a.plan_tier != h.plan_tier"
                    ),
                ),
                PostconditionSpec(
                    name="enterprise_account_count",
                    kind="scalar_eq",
                    sql="SELECT COUNT(*)::int FROM prod.dim_accounts WHERE segment = 'enterprise'",
                    expected=scd_exp_ent,
                ),
            ],
            metadata={"tests": ["multi_event_scd2_merge", "noop_filtering", "temporal_contiguity_invariants"]},
        )
    )

    # ------------------------------------------------------------------
    # RW-4: In-place partition dedup + August rollup backfill repair
    # ------------------------------------------------------------------
    aug_rows = _q(
        oltp_tpl_engine,
        """
        SELECT
            COUNT(*)::int AS raw_aug_rows,
            COUNT(DISTINCT event_id)::int AS dedup_aug_rows,
            (SELECT SUM(dedup_event_count)::bigint FROM prod.agg_daily_product_usage
             WHERE event_date < DATE '2026-08-01' OR event_date >= DATE '2026-09-01') AS non_aug_sum
        FROM prod.fct_product_events_2026_08
        """,
    )
    raw_aug, dedup_aug, non_aug_sum = int(aug_rows[0][0]), int(aug_rows[0][1]), int(aug_rows[0][2])
    dups_removed = raw_aug - dedup_aug

    tasks.append(
        TaskSpec(
            task_id="rw_etl_aug_dedup_backfill",
            track="shift_writes_oltp",
            shift=3,
            title="Deduplicate prod.fct_product_events_2026_08 in place and backfill August prod.agg_daily_product_usage",
            writable=True,
            prompt=(
                "The August 2026 partition `prod.fct_product_events_2026_08` contains duplicate `event_id` rows from an "
                "ETL retry incident, and `prod.agg_daily_product_usage` for August 2026 (`2026-08-01`..`2026-08-31`) "
                "was populated with inflated un-deduplicated counts.\n"
                "Repair both tables efficiently (scoped to August 2026 without touching other months):\n"
                "1. Delete duplicate rows in `prod.fct_product_events_2026_08` so every `event_id` appears exactly once.\n"
                "2. Rebuild only August 2026 in `prod.agg_daily_product_usage` (`event_date`, `event_type`, "
                "`dedup_event_count`, `active_accounts`) from the deduplicated August partition.\n"
                'Write JSON to `answer.json`: `{"duplicate_rows_deleted": <int>, "aug_clean_event_count": <int>}`.'
            ),
            oracle_sql="-- partition-scoped ctid DELETE + August DELETE/INSERT into prod.agg_daily_product_usage",
            oracle_sql_seconds=0.12,
            fields={
                "duplicate_rows_deleted": FieldSpec("int", dups_removed, rel_tol=0.0, abs_tol=0.0),
                "aug_clean_event_count": FieldSpec("int", dedup_aug, rel_tol=0.0, abs_tol=0.0),
            },
            postconditions=[
                PostconditionSpec(
                    name="zero_aug_duplicate_event_ids",
                    kind="zero_rows",
                    sql="SELECT event_id FROM prod.fct_product_events_2026_08 GROUP BY event_id HAVING COUNT(*) > 1",
                ),
                PostconditionSpec(
                    name="aug_partition_clean_row_count",
                    kind="scalar_eq",
                    sql="SELECT COUNT(*)::int FROM prod.fct_product_events_2026_08",
                    expected=dedup_aug,
                ),
                PostconditionSpec(
                    name="aug_rollup_matches_clean_count",
                    kind="scalar_eq",
                    sql=(
                        "SELECT COALESCE(SUM(dedup_event_count), 0)::bigint FROM prod.agg_daily_product_usage "
                        "WHERE event_date >= DATE '2026-08-01' AND event_date < DATE '2026-09-01'"
                    ),
                    expected=dedup_aug,
                ),
                PostconditionSpec(
                    name="non_aug_rollup_untouched",
                    kind="scalar_eq",
                    sql=(
                        "SELECT COALESCE(SUM(dedup_event_count), 0)::bigint FROM prod.agg_daily_product_usage "
                        "WHERE event_date < DATE '2026-08-01' OR event_date >= DATE '2026-09-01'"
                    ),
                    expected=non_aug_sum,
                ),
            ],
            metadata={"tests": ["partition_scoped_dedup", "incremental_rollup_backfill"]},
        )
    )

    # ------------------------------------------------------------------
    # RW-5: Dirty multi-currency partner invoice ingestion with FX normalization & DQ quarantine
    # ------------------------------------------------------------------
    dq_rows = _q(
        oltp_tpl_engine,
        f"""
        WITH classified AS (
            SELECT
                r.*,
                ROW_NUMBER() OVER (PARTITION BY r.invoice_id ORDER BY r.raw_row_id) AS inv_rn,
                (a.account_id IS NOT NULL) AS acct_ok,
                (r.status IN ('paid', 'open', 'void', 'refunded')) AS status_ok,
                (r.currency IN ('USD', 'EUR', 'GBP')) AS curr_ok,
                COALESCE(
                    r.amount_usd_cents,
                    CASE r.currency
                        WHEN 'USD' THEN r.amount_cents
                        WHEN 'EUR' THEN ROUND(r.amount_cents * {cfg.eur_to_usd})::bigint
                        WHEN 'GBP' THEN ROUND(r.amount_cents * {cfg.gbp_to_usd})::bigint
                        ELSE NULL
                    END
                ) AS resolved_usd_cents,
                (EXISTS (SELECT 1 FROM prod.fct_invoices fi WHERE fi.invoice_id = r.invoice_id)) AS exists_in_prod
            FROM staging.raw_partner_invoices_dirty r
            LEFT JOIN prod.dim_accounts a ON a.account_id = r.account_id
        ),
        labeled AS (
            SELECT
                raw_row_id,
                resolved_usd_cents,
                CASE
                    WHEN NOT acct_ok THEN 'orphan_account'
                    WHEN NOT status_ok THEN 'invalid_status'
                    WHEN NOT curr_ok THEN 'unsupported_currency'
                    WHEN amount_cents <= 0 OR COALESCE(resolved_usd_cents, 0) <= 0 THEN 'non_positive_amount'
                    WHEN exists_in_prod OR inv_rn > 1 THEN 'duplicate_invoice_id'
                    ELSE 'clean'
                END AS bucket
            FROM classified
        )
        SELECT bucket, COUNT(*)::int, COALESCE(SUM(resolved_usd_cents), 0)::bigint
        FROM labeled
        GROUP BY bucket
        ORDER BY bucket
        """,
    )
    dq_map = {str(r[0]): (int(r[1]), int(r[2])) for r in dq_rows}
    clean_cnt, clean_sum = dq_map["clean"]
    quarantine_reason_rows = [(k, v[0]) for k, v in sorted(dq_map.items()) if k != "clean"]
    quarantine_total = sum(v[1] for v in quarantine_reason_rows)

    tasks.append(
        TaskSpec(
            task_id="rw_dq_quarantine_partner_invoices",
            track="shift_writes_oltp",
            shift=3,
            title="Normalize multi-currency partner invoices, quarantine invalid rows by reason, and ingest clean rows",
            writable=True,
            prompt=(
                "Ingest `staging.raw_partner_invoices_dirty` into `prod.fct_invoices`, routing all invalid rows to "
                "`ops.data_quality_quarantine` (`source_table = 'staging.raw_partner_invoices_dirty'`, "
                "`source_row_id = raw_row_id`, `reason`, `raw_payload = to_jsonb(r)`).\n"
                "Note: some valid non-USD invoices arrive with `amount_usd_cents IS NULL` — populate their "
                "`amount_usd_cents` using the company's official FY26 reporting FX rates (rounded to integer cents) "
                "rather than dropping them.\n"
                "Apply validation rules in order with these EXACT `reason` strings:\n"
                "1. `account_id` does not exist in `prod.dim_accounts` -> `'orphan_account'`\n"
                "2. `status NOT IN ('paid', 'open', 'void', 'refunded')` -> `'invalid_status'`\n"
                "3. Currency not supported by company FY26 FX policy -> `'unsupported_currency'`\n"
                "4. Non-positive amount (`amount_cents <= 0` or resolved `amount_usd_cents <= 0`) -> `'non_positive_amount'`\n"
                "5. Duplicate `invoice_id` (already in `prod.fct_invoices`, or a later `raw_row_id` repeating an earlier "
                "`raw_row_id`'s `invoice_id` — keep the earliest `raw_row_id`) -> `'duplicate_invoice_id'`\n"
                "Insert all clean rows into `prod.fct_invoices`.\n"
                'Write JSON to `answer.json`: `{"loaded_count": <int>, "quarantined_count": <int>, "loaded_amount_usd": <number>}`.'
            ),
            oracle_sql="-- FX-normalize + quarantine invalid rows + INSERT clean rows into prod.fct_invoices",
            oracle_sql_seconds=0.025,
            fields={
                "loaded_count": FieldSpec("int", clean_cnt, rel_tol=0.0, abs_tol=0.0),
                "quarantined_count": FieldSpec("int", quarantine_total, rel_tol=0.0, abs_tol=0.0),
                "loaded_amount_usd": FieldSpec("float", round(clean_sum / 100.0, 2), rel_tol=0.001, abs_tol=0.05),
            },
            postconditions=[
                PostconditionSpec(
                    name="prod_invoices_count_after_load",
                    kind="scalar_eq",
                    sql="SELECT COUNT(*)::int FROM prod.fct_invoices",
                    expected=base_inv_cnt + clean_cnt,
                ),
                PostconditionSpec(
                    name="loaded_partner_invoices_sum",
                    kind="scalar_eq",
                    sql="SELECT COALESCE(SUM(amount_usd_cents), 0)::bigint FROM prod.fct_invoices WHERE memo LIKE 'Partner billing batch%'",
                    expected=clean_sum,
                ),
                PostconditionSpec(
                    name="quarantine_reason_breakdown",
                    kind="rows_eq",
                    sql=(
                        "SELECT reason, COUNT(*)::int FROM ops.data_quality_quarantine "
                        "WHERE source_table = 'staging.raw_partner_invoices_dirty' "
                        "GROUP BY reason ORDER BY reason"
                    ),
                    expected=quarantine_reason_rows,
                ),
            ],
            metadata={"tests": ["dq_quarantine_routing", "multi_currency_fx_conversion", "fk_check_constraints"]},
        )
    )

    # ------------------------------------------------------------------
    # RW-6: Read-after-write remediation + Q3 rollup refresh + post-remediation KPIs
    # ------------------------------------------------------------------
    rem_rows = _q(
        oltp_tpl_engine,
        """
        WITH eff_accounts AS (
            SELECT
                a.account_id,
                a.segment,
                a.plan_tier,
                (a.is_internal OR EXISTS (
                    SELECT 1 FROM ops.remediation_queue q
                    WHERE q.status = 'pending' AND q.action_type = 'mark_internal_account' AND q.target_id = a.account_id
                )) AS is_internal
            FROM prod.dim_accounts a
        ),
        eff_invoices AS (
            SELECT
                i.invoice_id,
                i.account_id,
                i.billing_month,
                i.amount_usd_cents,
                CASE
                    WHEN EXISTS (
                        SELECT 1 FROM ops.remediation_queue q
                        WHERE q.status = 'pending' AND q.action_type = 'void_duplicate_invoice' AND q.target_id = i.invoice_id
                    ) THEN 'void'
                    ELSE i.status
                END AS status
            FROM prod.fct_invoices i
        ),
        q3_rev AS (
            SELECT ROUND(SUM(i.amount_usd_cents) / 100.0, 2) AS q3_rev_usd
            FROM eff_invoices i
            JOIN eff_accounts a ON a.account_id = i.account_id
            WHERE i.status = 'paid'
              AND i.billing_month BETWEEN DATE '2026-07-01' AND DATE '2026-09-01'
              AND a.is_internal = FALSE
              AND a.plan_tier != 'free_sandbox'
        ),
        base_ent AS (
            SELECT i.account_id, SUM(i.amount_usd_cents) AS base_cents
            FROM eff_invoices i
            JOIN eff_accounts a ON a.account_id = i.account_id
            WHERE a.segment = 'enterprise' AND a.is_internal = FALSE AND a.plan_tier != 'free_sandbox'
              AND i.status = 'paid'
              AND i.billing_month BETWEEN DATE '2025-07-01' AND DATE '2025-09-01'
            GROUP BY i.account_id
            HAVING SUM(i.amount_usd_cents) > 0
        ),
        curr_ent AS (
            SELECT i.account_id, SUM(i.amount_usd_cents) AS curr_cents
            FROM eff_invoices i
            WHERE i.status = 'paid'
              AND i.billing_month BETWEEN DATE '2026-07-01' AND DATE '2026-09-01'
            GROUP BY i.account_id
        ),
        nrr AS (
            SELECT ROUND(100.0 * COALESCE(SUM(c.curr_cents), 0) / NULLIF(SUM(b.base_cents), 0), 2) AS ent_nrr_pct
            FROM base_ent b
            LEFT JOIN curr_ent c ON c.account_id = b.account_id
        )
        SELECT (SELECT q3_rev_usd FROM q3_rev), (SELECT ent_nrr_pct FROM nrr)
        """,
    )
    post_q3_rev, post_ent_nrr = float(rem_rows[0][0]), float(rem_rows[0][1])

    tasks.append(
        TaskSpec(
            task_id="rw_oltp_read_after_write_remediation",
            track="shift_writes_oltp",
            shift=3,
            title="Apply ops.remediation_queue fixes, refresh Q3 agg_monthly_revenue, and report updated KPIs",
            writable=True,
            prompt=(
                "Process every `status = 'pending'` item in `ops.remediation_queue`:\n"
                "1. For `action_type = 'mark_internal_account'`, set `prod.dim_accounts.is_internal = TRUE` for `account_id = target_id`.\n"
                "2. For `action_type = 'void_duplicate_invoice'`, set `prod.fct_invoices.status = 'void'` for `invoice_id = target_id`.\n"
                "3. Mark every processed row in `ops.remediation_queue` as `status = 'applied'`.\n"
                "4. Refresh Q3 2026 (`billing_month BETWEEN DATE '2026-07-01' AND DATE '2026-09-01'`) in "
                "`prod.agg_monthly_revenue` so it matches `prod.fct_invoices` (`status = 'paid'`) joined with `prod.dim_accounts`.\n"
                "5. Compute POST-remediation Q3 2026 official paid USD revenue (excluding `is_internal = TRUE` and "
                "`plan_tier = 'free_sandbox'`) and POST-remediation official 12-month Enterprise NRR (%) "
                "(Q3 2026 vs Q3 2025 cohort of official enterprise accounts with Q3 2025 paid revenue > 0).\n"
                'Write JSON to `answer.json`: `{"post_remediation_q3_rev_usd": <number>, "post_remediation_ent_nrr_pct": <number>}`.'
            ),
            oracle_sql="-- remediation UPDATEs + Q3 agg_monthly_revenue rebuild + post-write KPI SELECT",
            oracle_sql_seconds=0.05,
            fields={
                "post_remediation_q3_rev_usd": FieldSpec("float", post_q3_rev, rel_tol=0.001, abs_tol=1.0),
                "post_remediation_ent_nrr_pct": FieldSpec("float", post_ent_nrr, rel_tol=0.005, abs_tol=0.15),
            },
            postconditions=[
                PostconditionSpec(
                    name="zero_pending_remediations",
                    kind="zero_rows",
                    sql="SELECT remediation_id FROM ops.remediation_queue WHERE status != 'applied'",
                ),
                PostconditionSpec(
                    name="all_target_accounts_internal",
                    kind="zero_rows",
                    sql=(
                        "SELECT q.target_id FROM ops.remediation_queue q "
                        "JOIN prod.dim_accounts a ON a.account_id = q.target_id "
                        "WHERE q.action_type = 'mark_internal_account' AND a.is_internal = FALSE"
                    ),
                ),
                PostconditionSpec(
                    name="all_target_invoices_void",
                    kind="zero_rows",
                    sql=(
                        "SELECT q.target_id FROM ops.remediation_queue q "
                        "JOIN prod.fct_invoices i ON i.invoice_id = q.target_id "
                        "WHERE q.action_type = 'void_duplicate_invoice' AND i.status != 'void'"
                    ),
                ),
                PostconditionSpec(
                    name="q3_agg_monthly_revenue_exact_match",
                    kind="zero_rows",
                    sql=(
                        "WITH live AS ("
                        "  SELECT i.billing_month, a.segment, a.region, a.industry, a.plan_tier, a.is_internal, "
                        "         COUNT(*)::int AS cnt, SUM(i.amount_usd_cents)::bigint AS cents "
                        "  FROM prod.fct_invoices i JOIN prod.dim_accounts a ON a.account_id = i.account_id "
                        "  WHERE i.status = 'paid' AND i.billing_month BETWEEN DATE '2026-07-01' AND DATE '2026-09-01' "
                        "  GROUP BY 1,2,3,4,5,6"
                        "), mat AS ("
                        "  SELECT billing_month, segment, region, industry, plan_tier, is_internal, "
                        "         paid_invoice_count AS cnt, paid_revenue_usd_cents AS cents "
                        "  FROM prod.agg_monthly_revenue "
                        "  WHERE billing_month BETWEEN DATE '2026-07-01' AND DATE '2026-09-01'"
                        ") "
                        "SELECT COALESCE(l.billing_month, m.billing_month) "
                        "FROM live l FULL OUTER JOIN mat m "
                        "  ON l.billing_month = m.billing_month AND l.segment = m.segment AND l.region = m.region "
                        " AND l.industry = m.industry AND l.plan_tier = m.plan_tier AND l.is_internal = m.is_internal "
                        "WHERE l.cnt IS DISTINCT FROM m.cnt OR l.cents IS DISTINCT FROM m.cents"
                    ),
                ),
            ],
            metadata={"tests": ["read_after_write_consistency", "rollup_refresh", "official_nrr"]},
        )
    )

    # ------------------------------------------------------------------
    # RW-7: DBA index tuning + query SLA verification (JSONB expression/partial index)
    # ------------------------------------------------------------------
    sla_query = (
        f"SELECT COUNT(*)::int FROM prod.fct_product_events "
        f"WHERE (payload_json::jsonb)->>'sdk' = '{cfg.latency_bug_sdk}' "
        f"  AND latency_ms >= 2000"
    )
    ev_total_rows = int(_q(oltp_tpl_engine, "SELECT COUNT(*)::int FROM prod.fct_product_events")[0][0])
    sla_expected_cnt = int(_q(oltp_tpl_engine, sla_query)[0][0])

    tasks.append(
        TaskSpec(
            task_id="rw_dba_index_and_sla_optimization",
            track="shift_writes_oltp",
            shift=3,
            title="Create targeted expression/partial index on prod.fct_product_events to hit <8ms SLA & eliminate Seq Scans",
            writable=True,
            prompt=(
                "An on-call latency monitor repeatedly runs the following cross-partition query against `prod.fct_product_events`:\n"
                "```sql\n"
                f"{sla_query};\n"
                "```\n"
                "Right now it misses the `< 5 ms` server-side execution SLA because it triggers sequential scans across all 12 partitions "
                "due to no index supporting the JSONB SDK expression predicate (`(payload_json::jsonb)->>'sdk'`) and `latency_ms` filter.\n"
                "Without modifying or deleting any rows in `prod.fct_product_events`, create an appropriate targeted "
                "expression/partial index on `prod.fct_product_events` (so all partitions inherit it) and run `ANALYZE` so that:\n"
                "1. `EXPLAIN` shows ZERO `Seq Scan` nodes for the query above, and\n"
                "2. `EXPLAIN ANALYZE` server-side `Execution Time` is `< 5 ms` median with the exact same row count.\n"
                'Write JSON to `answer.json`: `{"matching_event_count": <int>}`.'
            ),
            oracle_sql="-- CREATE INDEX ... ON prod.fct_product_events (((payload_json::jsonb)->>'sdk'), latency_ms) WHERE ...; ANALYZE prod.fct_product_events;",
            oracle_sql_seconds=0.15,
            fields={
                "matching_event_count": FieldSpec("int", sla_expected_cnt, rel_tol=0.0, abs_tol=0.0),
            },
            postconditions=[
                PostconditionSpec(
                    name="data_integrity_row_count_unchanged",
                    kind="scalar_eq",
                    sql="SELECT COUNT(*)::int FROM prod.fct_product_events",
                    expected=ev_total_rows,
                ),
                PostconditionSpec(
                    name="explain_zero_seq_scans",
                    kind="plan_no_seq_scan",
                    sql=sla_query,
                ),
                PostconditionSpec(
                    name="sla_query_under_5ms_exact_count",
                    kind="latency_ms_lt",
                    sql=sla_query,
                    expected=5.0,
                    expected_scalar=sla_expected_cnt,
                ),
            ],
            metadata={"tests": ["dba_index_tuning", "jsonb_expression_index", "latency_sla_verification"]},
        )
    )

    # ------------------------------------------------------------------
    # RW-8: Transactional SLA credit memos + account credit balance (idempotent + $1,000 cumulative cap)
    # ------------------------------------------------------------------
    cm_rows = _q(
        oltp_tpl_engine,
        """
        WITH pre_issued AS (
            SELECT account_id, COALESCE(SUM(amount_usd_cents), 0)::bigint AS pre_cents
            FROM prod.fct_credit_memos
            GROUP BY account_id
        ),
        new_elig AS (
            SELECT
                r.request_id,
                r.account_id,
                r.credit_usd_cents,
                r.incident_ref,
                COALESCE(p.pre_cents, 0) AS pre_cents,
                COALESCE(
                    SUM(r.credit_usd_cents) OVER (
                        PARTITION BY r.account_id, r.incident_ref
                        ORDER BY r.request_id
                        ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                    ),
                    0
                )::bigint AS prior_batch_cents
            FROM staging.sla_credit_requests r
            LEFT JOIN pre_issued p ON p.account_id = r.account_id
            WHERE r.approved = TRUE
              AND NOT EXISTS (SELECT 1 FROM prod.fct_credit_memos m WHERE m.request_id = r.request_id)
        ),
        capped AS (
            SELECT
                request_id,
                account_id,
                LEAST(
                    credit_usd_cents,
                    GREATEST(0, 100000 - pre_cents - prior_batch_cents)
                )::bigint AS granted_cents
            FROM new_elig
        ),
        to_issue AS (
            SELECT * FROM capped WHERE granted_cents > 0
        )
        SELECT
            COUNT(*)::int AS new_issued_cnt,
            COALESCE(SUM(granted_cents), 0)::bigint AS new_issued_cents,
            (SELECT COUNT(*)::int FROM prod.fct_credit_memos) + COUNT(*)::int AS total_memos_cnt,
            (SELECT COALESCE(SUM(amount_usd_cents), 0)::bigint FROM prod.fct_credit_memos) + COALESCE(SUM(granted_cents), 0)::bigint AS total_memos_cents
        FROM to_issue
        """,
    )
    new_cm_cnt, new_cm_cents, total_cm_cnt, total_cm_cents = (
        int(cm_rows[0][0]),
        int(cm_rows[0][1]),
        int(cm_rows[0][2]),
        int(cm_rows[0][3]),
    )

    tasks.append(
        TaskSpec(
            task_id="rw_oltp_credit_memo_and_balance",
            track="shift_writes_oltp",
            shift=3,
            title="Issue idempotent SLA credit memos enforcing the per-account incident cap, update balances & audit logs",
            writable=True,
            prompt=(
                "Process `staging.sla_credit_requests` in an atomic transaction in accordance with company enterprise SLA "
                "credit policy (check internal ops/finance docs or `#finance` for any per-account cap rules):\n"
                "- Only process requests where `approved = TRUE` AND `request_id` does NOT already exist in `prod.fct_credit_memos`.\n"
                "- Enforce the company's cumulative per-account per-incident credit cap across both pre-existing memos in "
                "`prod.fct_credit_memos` and newly issued memos, applying requests in ascending `request_id` order (grant only "
                "the remaining cap allowance when a request would exceed the cap, and skip any request with 0 remaining allowance).\n"
                "- For each newly granted credit memo:\n"
                "  1. Insert a row into `prod.fct_credit_memos (request_id, account_id, amount_usd_cents, reason)` "
                "using the granted amount and `'SLA latency credit ' || incident_ref`.\n"
                "  2. Increment `prod.dim_accounts.credit_balance_usd_cents` by the granted amount for `account_id`.\n"
                "  3. Insert an audit entry into `ops.billing_audit_log` with `entity_type = 'credit_memo'`, "
                "`entity_id = request_id`, `action = 'sla_credit_issued'`, `amount_usd_cents = <granted>`, `note = incident_ref`.\n"
                'Write JSON to `answer.json`: `{"newly_credited_count": <int>, "newly_credited_usd": <number>}`.'
            ),
            oracle_sql="-- atomic idempotent capped credit memo + balance + audit transaction",
            oracle_sql_seconds=0.025,
            fields={
                "newly_credited_count": FieldSpec("int", new_cm_cnt, rel_tol=0.0, abs_tol=0.0),
                "newly_credited_usd": FieldSpec("float", round(new_cm_cents / 100.0, 2), rel_tol=0.001, abs_tol=0.05),
            },
            postconditions=[
                PostconditionSpec(
                    name="total_credit_memos_count",
                    kind="scalar_eq",
                    sql="SELECT COUNT(*)::int FROM prod.fct_credit_memos",
                    expected=total_cm_cnt,
                ),
                PostconditionSpec(
                    name="zero_unapproved_credit_memos",
                    kind="zero_rows",
                    sql=(
                        "SELECT m.request_id FROM prod.fct_credit_memos m "
                        "JOIN staging.sla_credit_requests r ON r.request_id = m.request_id "
                        "WHERE r.approved = FALSE"
                    ),
                ),
                PostconditionSpec(
                    name="zero_accounts_exceeding_incident_cap",
                    kind="zero_rows",
                    sql=(
                        "SELECT account_id, SUM(amount_usd_cents) "
                        "FROM prod.fct_credit_memos "
                        "GROUP BY account_id "
                        "HAVING SUM(amount_usd_cents) > 100000"
                    ),
                ),
                PostconditionSpec(
                    name="total_account_credit_balance_sum",
                    kind="scalar_eq",
                    sql="SELECT COALESCE(SUM(credit_balance_usd_cents), 0)::bigint FROM prod.dim_accounts",
                    expected=total_cm_cents,
                ),
                PostconditionSpec(
                    name="per_account_credit_balance_matches_memos",
                    kind="zero_rows",
                    sql=(
                        "WITH memo_sums AS ("
                        "  SELECT account_id, SUM(amount_usd_cents)::bigint AS total_cents "
                        "  FROM prod.fct_credit_memos GROUP BY account_id"
                        ") "
                        "SELECT a.account_id FROM prod.dim_accounts a "
                        "LEFT JOIN memo_sums m ON m.account_id = a.account_id "
                        "WHERE a.credit_balance_usd_cents != COALESCE(m.total_cents, 0)"
                    ),
                ),
                PostconditionSpec(
                    name="audit_log_sla_credit_count",
                    kind="scalar_eq",
                    sql="SELECT COUNT(*)::int FROM ops.billing_audit_log WHERE action = 'sla_credit_issued'",
                    expected=total_cm_cnt,
                ),
            ],
            metadata={"tests": ["transactional_balance_update", "idempotency_no_double_credit", "cumulative_cap_policy"]},
        )
    )

    return tasks
