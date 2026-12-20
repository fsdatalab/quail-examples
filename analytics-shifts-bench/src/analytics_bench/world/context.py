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

  - name: account_history
    table: prod.dim_account_history
    grain: one row per (account_id, valid_from, valid_to)
    note: >-
      Historical account segment/plan_tier versions; prod.dim_accounts and
      prod.agg_monthly_revenue hold current segment (company default).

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
- `prod.fct_leads.is_qualified_at_ingest` records whichever threshold was active at ingestion time.

## Data Incidents & Company Policies
- **Duplicate product events ({cfg.dup_window_start} to {cfg.dup_window_end}):**
  An ETL retry duplicated ~{int(cfg.dup_event_pct * 100)}% of `event_id` rows in
  `prod.fct_product_events`. `prod.agg_daily_product_usage` is already deduplicated.
- **Multi-currency invoices:** `prod.fct_invoices.amount_cents` is in local `currency`
  (`USD`, `EUR`, `GBP`); `amount_usd_cents` uses fixed FY26 finance FX rates
  (`EUR -> USD`: {cfg.eur_to_usd}, `GBP -> USD`: {cfg.gbp_to_usd}).
- **Company-wide reporting exclusions:** Standard customer, revenue, subscription, cohort,
  and NRR reporting excludes `prod.dim_accounts.is_internal = TRUE` and `plan_tier = 'free_sandbox'`.
- **Account segments:** `prod.dim_accounts` and `prod.agg_monthly_revenue` reflect each account's
  current segment (company default); `prod.dim_account_history` stores prior segment versions.
- **Subscription active-day ranges:** `prod.fct_subscriptions` uses half-open intervals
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
    return """# Warehouse Table & Index Catalog

1. **Product usage (`prod.fct_product_events`, ~10.9M rows, partitioned by `event_month`):**
   - Rollup: **`prod.agg_daily_product_usage`** (`event_date, event_type, dedup_event_count, active_accounts`; ~1,200 rows, deduplicated).
   - Raw table: `prod.fct_product_events` (`event_id, event_month, event_date, event_ts, account_id, user_id, event_type, latency_ms, payload_json`); partitioned on `event_month` and indexed on `(event_month, account_id, event_id)` and `(event_month, event_type, event_date)`.

2. **Invoices & revenue (`prod.fct_invoices`, ~613K rows):**
   - Rollup: **`prod.agg_monthly_revenue`** (`billing_month, segment, region, industry, plan_tier, is_internal, paid_invoice_count, paid_revenue_usd_cents`).
   - Raw table: `prod.fct_invoices` (`invoice_id, account_id, billing_month, issued_at, status, currency, amount_cents, amount_usd_cents, memo`); indexed on `(billing_month, status, account_id)`.
   - Accounts: `prod.dim_accounts` (`account_id, company_name, segment, region, industry, plan_tier, is_internal, created_at`).

3. **Funnel metrics (`prod.fct_leads`, ~240K rows):**
   - Rollup: **`prod.agg_daily_funnel`** (`created_date, segment, region, channel, total_valid_leads, qualified_leads_current, qualified_at_ingest, trial_leads, paid_leads`).
   - Raw table: `prod.fct_leads` (`lead_id, account_id, created_at, created_date, segment, region, channel, browser, lead_score, is_qualified_at_ingest, is_test_account, status, converted_to_trial, converted_to_paid`); indexed on `created_date`.

4. **Subscriptions & ad spend:**
   - `prod.fct_subscriptions` (`subscription_id, account_id, plan, status, started_at, ended_at, mrr_usd`)
   - `prod.fct_subscription_addons` (`addon_id, subscription_id, addon_name, addon_mrr_usd, is_active`)
   - `prod.fct_ad_spend` (`spend_date, segment, region, channel, spend_usd, clicks, impressions`)

5. **Operational & unstructured tables:**
   - `ops.slack_messages` (`msg_id, channel, author, posted_at, body`)
   - `ops.dbt_pull_requests` (`pr_id, title, author, merged_at, models_touched, diff_summary, sql_diff`)
   - `gtm.call_transcripts` (`call_id, account_id, call_date, segment, region, deal_outcome, rep_name, transcript`)
"""


def _skill_diagnose_funnel(cfg: WorldConfig) -> str:
    _ = cfg
    return """# Company Sources for Funnel & Conversion Investigations

- Engineering/GTM change logs: `ops.slack_messages` and `ops.dbt_pull_requests`.
- Granular funnel dimensions (including `browser` and `lead_score`): `prod.fct_leads` (excludes `is_test_account = TRUE` and `status = 'spam'`).
- Lost enterprise deal context: `gtm.call_transcripts` (keyed by `account_id`).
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
