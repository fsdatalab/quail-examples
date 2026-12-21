"""Compiles a WorldConfig into different Context Layer ablations.

Modes:
  - none:           no context files written
  - semantic_only:  deterministic YAML semantic layer only (tables/metrics)
  - full:           semantic layer + operational notes + performance/rollup guide + skills
"""

from __future__ import annotations

import datetime as dt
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

    raise ValueError(f"Unknown context mode: {mode!r}")


def _semantic_yaml_full(cfg: WorldConfig) -> str:
    return f"""# Official Semantic Layer (v2 - Q3 2026)
semantic_models:
  - name: crm_leads
    table: prod.fct_leads
    rollup_table: prod.agg_daily_funnel
    rollup_note: >-
      prod.agg_daily_funnel is materialized from prod.fct_leads at (created_date,
      segment, region, channel) grain over leads with is_test_account = FALSE AND
      status != 'spam'; qualified_at_ingest counts the ingest-time qualification flag.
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
    break_prev = (cfg.metric_break_dt - dt.timedelta(days=1)).isoformat()
    return f"""# Operational Context

## Legacy and Retired Tables
- `raw.salesforce_leads_v1`: legacy CRM lead sync, deprecated on 2026-06-15 when CRM reporting
  moved to `prod.fct_leads`. The sync still runs; since the deprecation it has not received
  `partner` channel updates or test-account flag changes.
- `legacy.mrr_snapshot_old`: legacy finance snapshot, retired from board reporting on 2026-07-08.
  It stores local-currency `amount_cents` and includes void, internal, and `free_sandbox` rows.
- `raw.web_events_v1`: raw clickstream dump (unindexed, includes bot traffic).

## Metric Definition History
- Enterprise MQL threshold: `lead_score >= {cfg.old_enterprise_score_threshold}` through {break_prev};
  `lead_score >= {cfg.new_enterprise_score_threshold}` from {cfg.metric_break_date} onward
  (announced in `#gtm-ops`, dbt PR). MQL counts exclude test accounts and spam.
- `prod.fct_leads.is_qualified_at_ingest` is the qualification flag computed at ingestion time.

## Data Incidents
- {cfg.dup_window_start} to {cfg.dup_window_end}: an ETL retry loop duplicated ~{int(cfg.dup_event_pct * 100)}% of
  `event_id` rows in `prod.fct_product_events`. `prod.agg_daily_product_usage` was rebuilt on distinct `event_id`.

## Finance and Reporting Policies
- Currency: `prod.fct_invoices.amount_cents` is in the invoice's local `currency` (`USD`, `EUR`, `GBP`);
  `amount_usd_cents` uses the fixed FY26 finance FX rates (EUR -> USD {cfg.eur_to_usd}, GBP -> USD {cfg.gbp_to_usd}).
- Reporting scope: customer, revenue, subscription, cohort, and NRR reporting covers external paying
  accounts; `is_internal` accounts and the `free_sandbox` plan tier are out of scope.
- Segment attribution: `prod.dim_accounts` and `prod.agg_monthly_revenue` carry each account's current
  segment. `prod.dim_account_history` (live since 2026-04-18) stores prior segment and plan_tier versions.
- Subscriptions: `prod.fct_subscriptions.ended_at` is an exclusive end date; `NULL` while running.
- SLA credits: enterprise incident SLA credits are capped at $1,000.00 (100,000 USD cents) per account
  per incident, cumulative across all credit batches for that incident.
"""


def _oltp_runbooks_full(cfg: WorldConfig) -> str:
    return f"""# Operational Tables & Billing Policies

Reference for the writable operational database.

## Ledgers
- `prod.fct_invoices`: billing ledger. `invoice_id` defaults from `prod.fct_invoices_invoice_id_seq`.
  Constraints: FK to `prod.dim_accounts`, status in (`paid`, `open`, `void`, `refunded`), and
  `amount_usd_cents > 0` for new rows. Supported currencies and FY26 rates: `USD` 1.00,
  `EUR` {cfg.eur_to_usd}, `GBP` {cfg.gbp_to_usd}.
  Memo prefixes by source: `Invoice #` (subscription billing), `Partner billing batch` (partner feed),
  `plan_upgrade_<upgrade_id>` (upgrade proration lines, billed in USD on the upgrade's effective date).
- `prod.dim_account_history`: SCD Type 2 account versions (`valid_from`, `valid_to`, `is_current`).
  Each account has contiguous, non-overlapping ranges and one `is_current` row that matches `prod.dim_accounts`.
- `prod.fct_credit_memos`: SLA credit memos keyed by `request_id`; `prod.dim_accounts.credit_balance_usd_cents`
  equals the sum of an account's memos.
- `ops.billing_audit_log`: one row per billing mutation; `entity_type` and `action` values are fixed by
  table constraints. Existing entries: `credit_memo` / `sla_credit_issued` (entity_id = request_id).
  Plan upgrades are logged as `subscription` / `plan_upgrade` (entity_id = subscription_id,
  amount = proration).

## Staging Feeds
- `staging.incoming_plan_upgrades`: requested plan changes with `status` lifecycle `pending`, `applied`,
  `rejected`. An upgrade is eligible when its subscription exists and is `active` and both `new_mrr_usd`
  and `proration_usd_cents` are positive.
- `staging.incoming_webhook_events`: subscription status webhooks; arrival order (`webhook_id`) is not
  event order. Event order is (`event_ts`, `event_seq`).
- `staging.incoming_account_changes`: CDC feed of account segment / plan_tier changes.
- `staging.raw_partner_invoices_dirty`: partner invoice feed. EUR/GBP lines arrive without
  `amount_usd_cents`.
- `staging.sla_credit_requests`: SLA credit requests per account and `incident_ref`.

## Operational State
- `ops.webhook_state`: latest known status per subscription, with the (`last_event_ts`, `last_event_seq`)
  of the event it reflects.
- `ops.data_quality_quarantine`: rejected staging records keyed by (`source_table`, `source_row_id`) with the
  original row in `raw_payload`. Partner-feed reason codes are fixed by a table constraint:
  `orphan_account`, `invalid_status`, `unsupported_currency`, `non_positive_amount`, `duplicate_invoice_id`.
- `ops.remediation_queue`: pending data fixes (`mark_internal_account`, `void_duplicate_invoice`).
"""


def _performance_guide_full(cfg: WorldConfig) -> str:
    _ = cfg
    return """# Warehouse Table & Index Catalog

1. **Product usage (`prod.fct_product_events`, ~10.9M rows, range-partitioned by `event_month`):**
   - Rollup: `prod.agg_daily_product_usage` (`event_date, event_type, dedup_event_count, active_accounts`; ~1,200 rows).
   - Raw table: `prod.fct_product_events` (`event_id, event_month, event_date, event_ts, account_id, user_id, event_type, latency_ms, payload_json`); indexes on `(event_month, account_id, event_id)` and `(event_month, event_type, event_date)`.

2. **Invoices & revenue (`prod.fct_invoices`, ~613K rows):**
   - Rollup: `prod.agg_monthly_revenue` (`billing_month, segment, region, industry, plan_tier, is_internal, paid_invoice_count, paid_revenue_usd_cents`).
   - Raw table: `prod.fct_invoices` (`invoice_id, account_id, billing_month, issued_at, status, currency, amount_cents, amount_usd_cents, memo`); index on `(billing_month, status, account_id)`.
   - Accounts: `prod.dim_accounts` (`account_id, company_name, segment, region, industry, plan_tier, is_internal, created_at`); history in `prod.dim_account_history`.

3. **Funnel (`prod.fct_leads`, ~240K rows):**
   - Rollup: `prod.agg_daily_funnel` (`created_date, segment, region, channel, total_valid_leads, qualified_at_ingest, trial_leads, paid_leads`).
   - Raw table: `prod.fct_leads` (`lead_id, account_id, created_at, created_date, segment, region, channel, browser, lead_score, is_qualified_at_ingest, is_test_account, status, converted_to_trial, converted_to_paid`); indexes on `(created_date, segment)` and `(created_date, region)`.

4. **Subscriptions & ad spend:**
   - `prod.fct_subscriptions` (`subscription_id, account_id, plan, status, started_at, ended_at, mrr_usd`)
   - `prod.fct_subscription_addons` (`addon_id, subscription_id, addon_name, addon_mrr_usd, is_active`)
   - `prod.fct_ad_spend` (`spend_date, segment, region, channel, spend_usd, clicks, impressions`)

5. **Operational & unstructured tables:**
   - `ops.slack_messages` (`msg_id, channel, author, posted_at, body`; full-text index on `body`)
   - `ops.dbt_pull_requests` (`pr_id, title, author, merged_at, models_touched, diff_summary, sql_diff`)
   - `gtm.call_transcripts` (`call_id, account_id, call_date, segment, region, deal_outcome, rep_name, transcript`)

6. **Agent traces, documents & analytics ops:**
   - Agent audit & production traces: `arena.audit_sessions`, `arena.audit_messages`, `arena.audit_turns`, `arena.prod_sessions`, `arena.prod_messages`, `arena.prod_turns`
   - SaaS operational traces & human overrides: `traces.sessions`, `traces.messages`, `traces.human_overrides`
   - Business documents: `docs.enterprise_contracts`, `docs.support_escalations`
   - Reporting & pipeline ops: `ops.overnight_reports`, `analytics_ops.weekly_kpi_defs`, `analytics_ops.weekly_kpi_snapshots`, `analytics_ops.renewal_pipeline`, `analytics_ops.pipeline_audit_log`, `analytics_ops.daily_metric_series`, `analytics_ops.anomaly_rules`, `analytics_ops.v_detected_anomalies`
   - Billing & operations ledgers: `ops.billing_feed_adjustments` (billing feed corrections), `ops.segment_q3_mrr_ledger` (Q3 MRR by segment), `ops.scheduled_maintenance_windows` (planned maintenance calendar)
"""


def _skill_diagnose_funnel(cfg: WorldConfig) -> str:
    _ = cfg
    return """# Company Sources for Funnel & Conversion Investigations

- Change logs: `ops.slack_messages` (team channels) and `ops.dbt_pull_requests` (model changes).
- Lead-level funnel data: `prod.fct_leads`, one row per lead with acquisition, scoring, device, and conversion attributes.
- Daily funnel rollup: `prod.agg_daily_funnel` (created_date, segment, region, channel grain).
- Acquisition spend: `prod.fct_ad_spend`.
- Lost enterprise deal context: `gtm.call_transcripts` (keyed by `account_id`).
"""
