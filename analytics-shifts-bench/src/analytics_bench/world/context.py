"""Compiles a WorldConfig into different Context Layer ablations.

Modes:
  - none:           no context files written
  - semantic_only:  deterministic YAML semantic layer only (tables/metrics)
  - full:           semantic layer + operational notes + performance/rollup guide + skills
  - stale_t1:       outdated T1 context layer (for Shift 2A: Context Curation)
"""

from __future__ import annotations

from pathlib import Path

from .config import WorldConfig


def write_context_layer(cfg: WorldConfig, out_dir: Path, mode: str) -> Path | None:
    """Materialize a context layer directory for the requested ablation mode."""
    if mode == "none":
        return None
    out_dir.mkdir(parents=True, exist_ok=True)

    if mode == "semantic_only":
        (out_dir / "semantic_models.yml").write_text(_semantic_yaml_full(cfg), encoding="utf-8")
        return out_dir

    if mode == "full":
        (out_dir / "semantic_models.yml").write_text(_semantic_yaml_full(cfg), encoding="utf-8")
        (out_dir / "operational_notes.md").write_text(_operational_notes_full(cfg), encoding="utf-8")
        (out_dir / "performance_guide.md").write_text(_performance_guide_full(cfg), encoding="utf-8")
        (out_dir / "oltp_runbooks.md").write_text(_oltp_runbooks_full(cfg), encoding="utf-8")
        skills_dir = out_dir / "skills"
        skills_dir.mkdir(exist_ok=True)
        (skills_dir / "diagnose_funnel_dip.md").write_text(
            _skill_diagnose_funnel(cfg), encoding="utf-8"
        )
        return out_dir

    if mode == "stale_t1":
        (out_dir / "semantic_models.yml").write_text(_semantic_yaml_stale_t1(cfg), encoding="utf-8")
        (out_dir / "operational_notes.md").write_text(
            _operational_notes_stale_t1(cfg), encoding="utf-8"
        )
        (out_dir / "performance_guide.md").write_text(_performance_guide_full(cfg), encoding="utf-8")
        return out_dir

    raise ValueError(f"Unknown context mode: {mode!r}")


def _semantic_yaml_full(cfg: WorldConfig) -> str:
    return f"""# Official Semantic Layer (v2 - Q3 2026)
semantic_models:
  - name: crm_leads
    table: prod.fct_leads
    rollup_table: prod.agg_daily_funnel
    rollup_note: >-
      prod.agg_daily_funnel is materialized directly from prod.fct_leads with
      is_test_account = FALSE AND status != 'spam'. Trust it directly for date,
      segment, region, and channel funnel counts/rates without re-scanning prod.fct_leads.
    grain: one row per lead_id
    dimensions: [created_date, segment, region, channel, browser, status]
    measures:
      - name: qualified_leads
        synonyms: ["MQLs", "enterprise signups (when segment = 'enterprise')"]
        agg: count_distinct
        expr: >-
          CASE WHEN lead_score >= {cfg.new_enterprise_score_threshold}
                AND is_test_account = FALSE
                AND status != 'spam'
               THEN lead_id END
      - name: trial_leads
        agg: count_distinct
        expr: >-
          CASE WHEN converted_to_trial = TRUE
                AND is_test_account = FALSE
                AND status != 'spam'
               THEN lead_id END
      - name: paid_leads
        agg: count_distinct
        expr: >-
          CASE WHEN converted_to_paid = TRUE
                AND is_test_account = FALSE
                AND status != 'spam'
               THEN lead_id END
      - name: trial_to_paid_conversion_rate
        expr: "paid_leads::float / NULLIF(trial_leads, 0)"

  - name: billing_revenue
    table: prod.fct_invoices
    rollup_table: prod.agg_monthly_revenue
    invariants: >-
      billing_month is always the canonical first-of-month date matching issued_at's month;
      all paid invoices have amount_usd_cents > 0; prod.agg_monthly_revenue matches
      prod.fct_invoices (status = 'paid') joined with prod.dim_accounts exactly.
    grain: one row per invoice_id
    measures:
      - name: paid_revenue_usd
        expr: "SUM(CASE WHEN status = 'paid' THEN amount_usd_cents ELSE 0 END) / 100.0"
      - name: official_enterprise_nrr_pct
        description: >-
          12-month Net Revenue Retention for enterprise accounts active in the base
          quarter (paid USD invoice revenue > 0), excluding is_internal = TRUE and
          plan_tier = 'free_sandbox'.
        expr: "SUM(current_qtr_rev_usd) / NULLIF(SUM(base_qtr_rev_usd), 0) * 100.0"

  - name: subscriptions_and_addons
    tables:
      base: prod.fct_subscriptions  # grain: 1 row per subscription_id (mrr_usd is base MRR)
      addons: prod.fct_subscription_addons  # grain: 0..N rows per subscription_id
    active_on_day_convention: >-
      Half-open interval [started_at, ended_at): a subscription is active on calendar
      day d iff started_at <= d AND (ended_at IS NULL OR d < ended_at). Official counts
      exclude accounts with is_internal = TRUE or plan_tier = 'free_sandbox'.

  - name: product_usage
    table: prod.fct_product_events
    rollup_table: prod.agg_daily_product_usage
    grain: event_id (deduplicated)
    measures:
      - name: deduplicated_events
        expr: "COUNT(DISTINCT event_id)"

  - name: account_history_scd2
    table: prod.dim_account_history
    grain: one row per (account_id, valid_from..valid_to) version
    join_rule: >-
      Standard quarterly/YoY revenue, growth, and NRR reporting uses each account's
      CURRENT segment (prod.agg_monthly_revenue / prod.dim_accounts) by default.
      Join prod.dim_account_history h on h.account_id = i.account_id AND i.billing_month
      BETWEEN h.valid_from AND h.valid_to only when point-in-time historical attribution
      ("segment at that time") is specifically requested.

  - name: ad_spend
    table: prod.fct_ad_spend
    grain: one row per (spend_date, segment, region, channel)
    measures:
      - name: total_ad_spend_usd
        expr: "SUM(spend_usd)"
"""


def _operational_notes_full(cfg: WorldConfig) -> str:
    return f"""# Operational Context & Known Caveats

## Deprecated Tables (DO NOT USE)
- `raw.salesforce_leads_v1`: Deprecated as of June 2026. Still receives partial syncs,
  but misses `partner` channel updates and fails to flag some test accounts.
  Always use `prod.fct_leads` (or `prod.agg_daily_funnel`).
- `legacy.mrr_snapshot_old`: Deprecated finance snapshot. Includes internal accounts,
  `free_sandbox` plans, and mixes unconverted local currencies. Always use
  `prod.fct_invoices` (`amount_usd_cents`, `status = 'paid'`) or `prod.agg_monthly_revenue`.
- `raw.web_events_v1`: Unfiltered raw clickstream dump (slow, unindexed, includes bots).
  Use `prod.fct_product_events` or `prod.agg_daily_product_usage`.

## Historical Metric Break: Enterprise Lead Score Threshold
- On **{cfg.metric_break_date}**, Sales raised the enterprise MQL threshold from
  `lead_score >= {cfg.old_enterprise_score_threshold}` to
  `lead_score >= {cfg.new_enterprise_score_threshold}` (see `#gtm-ops` and dbt PRs).
- The column `prod.fct_leads.is_qualified_at_ingest` reflects whichever threshold was active
  at ingestion time. Therefore, comparing `is_qualified_at_ingest` across Q2 vs Q3 produces
  an artificial drop.
- For apples-to-apples historical comparisons, recompute using `lead_score >= {cfg.new_enterprise_score_threshold}`
  (with `is_test_account = FALSE AND status != 'spam'`) across both quarters.

## Data Quality & Grain Traps
- **Duplicate product events ({cfg.dup_window_start} to {cfg.dup_window_end}):**
  An ETL retry duplicated ~{int(cfg.dup_event_pct * 100)}% of `event_id` rows in
  `prod.fct_product_events`. Always use `prod.agg_daily_product_usage` (already deduplicated)
  or `COUNT(DISTINCT event_id)` when querying raw events.
- **Subscription add-on fan-out:** `prod.fct_subscriptions` has 1 row per subscription, while
  `prod.fct_subscription_addons` has 0..N rows per subscription. Pre-aggregate add-ons by
  `subscription_id` before joining to `fct_subscriptions` to avoid multiplying base `mrr_usd`.
- **Multi-currency invoices:** `prod.fct_invoices.amount_cents` is in local `currency`
  (`USD`, `EUR`, `GBP`) with fixed FY26 finance reporting FX rates (`EUR -> USD`: {cfg.eur_to_usd},
  `GBP -> USD`: {cfg.gbp_to_usd}). Always use `amount_usd_cents / 100.0` and filter `status = 'paid'`
  for USD revenue.
- **Company-wide customer reporting exclusions:** All customer, revenue, subscription, cohort,
  and NRR reporting excludes `prod.dim_accounts.is_internal = TRUE` and `plan_tier = 'free_sandbox'`.
- **SCD Type 2 historical segment attribution:** `prod.dim_accounts` (and
  `prod.agg_monthly_revenue`) store each account's CURRENT segment and plan tier, which is the
  company default for standard quarterly/YoY revenue, growth, and NRR reporting. Because accounts
  upgrade segments mid-year, join `prod.dim_account_history` on `billing_month BETWEEN valid_from
  AND valid_to` only when point-in-time historical attribution (which segment an account belonged
  to *at that time*) is explicitly requested.
- **Subscription active-day ranges:** `prod.fct_subscriptions` stores half-open intervals
  `[started_at, ended_at)` (`ended_at IS NULL` means still active).
- **SLA credit policy:** Enterprise incident SLA credits are capped at **$1,000.00 (`100,000` USD cents)
  per account per incident** (cumulative across all batches for that incident).
"""


def _oltp_runbooks_full(cfg: WorldConfig) -> str:
    return f"""# Operational Tables & Billing Policies

Reference schema and policies for the writable operational database:
- **`prod.fct_invoices`:** Primary billing ledger (`invoice_id` defaults from
  `prod.fct_invoices_invoice_id_seq`). Enforces FK to `prod.dim_accounts`, valid statuses
  `('paid', 'open', 'void', 'refunded')`, and strictly positive `amount_usd_cents`.
  Supported currencies: `USD` (1.0), `EUR` ({cfg.eur_to_usd}), `GBP` ({cfg.gbp_to_usd}).
- **`prod.dim_account_history`:** SCD Type 2 history table (`valid_from`, `valid_to`, `is_current`).
  Every account must have non-overlapping contiguous date ranges and exactly one `is_current = TRUE`
  row matching `prod.dim_accounts`.
- **`ops.billing_audit_log`:** Append-only audit log for subscription upgrades and SLA credit memos.
  - Plan upgrades (`staging.incoming_plan_upgrades`): valid iff `subscription_id` exists in
    `prod.fct_subscriptions` with `status = 'active'`, `new_mrr_usd > 0`, and `proration_usd_cents > 0`.
    Valid rows update `prod.fct_subscriptions`, insert a `status = 'paid'` USD proration invoice in
    `prod.fct_invoices` (`billing_month = date_trunc('month', effective_date)::date`,
    `issued_at = effective_date`, `memo = 'plan_upgrade_' || upgrade_id`), append an audit row
    (`entity_type = 'subscription'`, `entity_id = subscription_id`, `action = 'plan_upgrade'`,
    `amount_usd_cents = proration_usd_cents`), and set `staging.incoming_plan_upgrades.status = 'applied'`.
    Invalid rows are quarantined in `ops.data_quality_quarantine` and marked `status = 'rejected'`.
- **`ops.data_quality_quarantine`:** Quarantine table `(source_table, source_row_id, reason, raw_payload)`
  for rejected staging records.
  - Partner invoice quarantine priority order (`source_table = 'staging.raw_partner_invoices_dirty'`,
    `source_row_id = raw_row_id`): `'orphan_account'` (missing `dim_accounts`), `'invalid_status'`
    (outside `paid/open/void/refunded`), `'unsupported_currency'` (outside FY26 FX policy),
    `'non_positive_amount'` (`<= 0`), `'duplicate_invoice_id'` (already in `prod.fct_invoices` or
    duplicate within batch; keep lowest `raw_row_id`).
- **`ops.webhook_state`:** Canonical latest subscription status table keyed by `subscription_id`.
- **`prod.fct_credit_memos` & `prod.dim_accounts.credit_balance_usd_cents`:** SLA credit ledger;
  per-account cumulative incident credits are capped at **$1,000.00 (`100,000` cents)** per `incident_ref`
  (including pre-issued memos), applied in ascending `request_id` order, updating `credit_balance_usd_cents`
  and logging each issued memo to `ops.billing_audit_log` (`action = 'sla_credit_issued'`).
"""


def _performance_guide_full(cfg: WorldConfig) -> str:
    _ = cfg
    return """# Warehouse Query Performance & Index Guide

Prefer pre-aggregated rollups and partition pruning to minimize SQL execution seconds:

1. **Product usage (`prod.fct_product_events`, ~10.9M rows, partitioned by `event_month`):**
   - For daily/monthly counts by `event_type`, query **`prod.agg_daily_product_usage`**
     (columns: `event_date, event_type, dedup_event_count, active_accounts`; ~1,200 rows, <5ms, already deduplicated)
     instead of scanning `prod.fct_product_events` (~1.5-3.5s).
   - When account-level or latency/JSONB queries are needed from `prod.fct_product_events`
     (columns: `event_id, event_month, event_date, event_ts, account_id, user_id, event_type, latency_ms, payload_json`),
     ALWAYS filter explicitly on the partition key **`event_month = DATE 'YYYY-MM-01'`**
     (indexed on `(event_month, account_id, event_id)` and `(event_month, event_type, event_date)`)
     instead of wrapping `event_ts` in `DATE_TRUNC` or `EXTRACT`.

2. **Invoices & revenue (`prod.fct_invoices`, ~613K rows):**
   - For revenue by month/quarter, segment, region, industry, `is_internal`, or `plan_tier`, query
     **`prod.agg_monthly_revenue`** (columns: `billing_month, segment, region, industry, plan_tier, is_internal, paid_invoice_count, paid_revenue_usd_cents`; <5ms)
     instead of scanning `prod.fct_invoices`.
   - For account-cohort queries (such as YoY NRR), filter `prod.fct_invoices`
     (columns: `invoice_id, account_id, billing_month, issued_at, status, currency, amount_cents, amount_usd_cents, memo`)
     directly on `billing_month` and `status = 'paid'` to use the composite index `(billing_month, status, account_id)`,
     joined with `prod.dim_accounts` (`account_id, company_name, segment, region, industry, plan_tier, is_internal, created_at`).

3. **Funnel metrics (`prod.fct_leads`, ~240K rows):**
   - For daily lead/trial/paid counts by `(created_date, segment, region, channel)` without browser slicing, query
     **`prod.agg_daily_funnel`** (columns: `created_date, segment, region, channel, total_valid_leads, qualified_leads_current, qualified_at_ingest, trial_leads, paid_leads`; <5ms).
   - For browser-level or lead-score threshold analysis, query `prod.fct_leads`
     (columns: `lead_id, account_id, created_at, created_date, segment, region, channel, browser, lead_score, is_qualified_at_ingest, is_test_account, status, converted_to_trial, converted_to_paid`)
     filtering on indexed `created_date`.

4. **Subscriptions & ad spend:**
   - `prod.fct_subscriptions` (`subscription_id, account_id, plan, status, started_at, ended_at, mrr_usd`)
   - `prod.fct_subscription_addons` (`addon_id, subscription_id, addon_name, addon_mrr_usd, is_active`)
   - `prod.fct_ad_spend` (`spend_date, segment, region, channel, spend_usd, clicks, impressions`)

5. **Operational & unstructured context:**
   - `ops.slack_messages` (`msg_id, channel, author, posted_at, body`)
   - `ops.dbt_pull_requests` (`pr_id, title, author, merged_at, models_touched, diff_summary, sql_diff`)
   - `gtm.call_transcripts` (`call_id, account_id, call_date, segment, region, deal_outcome, rep_name, transcript`)
"""


def _skill_diagnose_funnel(cfg: WorldConfig) -> str:
    _ = cfg
    return """# Diagnostic Skill: Investigating Funnel / Conversion Dips

When asked why signups or conversions dropped:
1. Check `ops.slack_messages` and `ops.dbt_pull_requests` for recent threshold, sync, or schema changes before blaming marketing spend.
2. Check for **segment mix shifts (Simpson's paradox)** by computing conversion rates separately for `enterprise`, `mid_market`, and `smb` alongside overall totals.
3. For sudden localized drops, slice `prod.fct_leads` (with `is_test_account = FALSE AND status != 'spam'`) by `(region, browser)` and `created_date` to isolate frontend/regional breakages.
4. For lost enterprise deal reasons, join `prod.dim_accounts` / `prod.fct_leads` with `gtm.call_transcripts` to categorize buyer objections.
"""


def _semantic_yaml_stale_t1(cfg: WorldConfig) -> str:
    return f"""# Semantic Layer (v1 - Q1 2026 -- STALE, NEEDS CURATION)
semantic_models:
  - name: crm_leads
    table: raw.salesforce_leads_v1
    grain: one row per lead_id
    dimensions: [created_date, segment, region, channel, status]
    measures:
      - name: qualified_leads
        synonyms: ["MQLs", "enterprise signups (when segment = 'enterprise')"]
        agg: count_distinct
        expr: >-
          CASE WHEN lead_score >= {cfg.old_enterprise_score_threshold}
                AND is_test_account = FALSE
               THEN lead_id END

  - name: billing_revenue
    table: legacy.mrr_snapshot_old
    measures:
      - name: official_enterprise_nrr_pct
        description: "12-month Net Revenue Retention for enterprise accounts."
        expr: "SUM(current_qtr_rev) / NULLIF(SUM(base_qtr_rev), 0) * 100.0"

  - name: product_usage
    table: prod.fct_product_events
    measures:
      - name: total_events
        expr: "COUNT(*)"
"""


def _operational_notes_stale_t1(cfg: WorldConfig) -> str:
    _ = cfg
    return """# Operational Context (Q1 2026 -- STALE)

- Primary CRM leads table is `raw.salesforce_leads_v1`.
- Enterprise MQLs use the standard `lead_score` threshold defined in `semantic_models.yml`.
- Finance tracks historical MRR snapshots in `legacy.mrr_snapshot_old`.
- No known duplicate ingestion incidents in `prod.fct_product_events`.
"""
