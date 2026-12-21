"""Shift 2 Track C (`shift2c_business_memory`): 8 high-recall institutional-knowledge tasks.

Combines unstructured prose enterprise contracts (`docs.enterprise_contracts`),
support escalations (`docs.support_escalations`), and multi-turn operational
traces (`traces.*`) joined to the ~15M-row Postgres warehouse (`prod.*`).
Deliberately includes semantic false-positive traps and zero-shared-keyword tail
paraphrases so regex and small random samples fail while full-coverage semantic
execution (Quail AI-SQL or parallel `subagent`) achieves near-100% recall.
"""

from __future__ import annotations

from analytics_bench.engines.base import QueryEngine
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.shift2_seed import load_shift2_saas_oracle

from .spec import FieldSpec, TaskSpec

QUAIL_REF = {
    "source": "Quail / AutoFA Semantic SQL (fsdatalab/quail-examples)",
    "url": "https://github.com/fsdatalab/quail-examples/tree/main/autofa-failure-tagging",
    "title": "High-recall semantic SQL over unstructured operational corpora",
    "excerpt": "Semantic map/filter/classify over thousands of documents and traces joined to structured warehouse revenue.",
}

AGI_MEMORY_REF = {
    "source": "What Happens to Data Analytics After AGI? (Nov 2026)",
    "url": "https://fsdatalab.github.io/blog/analytics-after-agi/",
    "title": "Mining institutional business knowledge from operational traces and prose records",
    "excerpt": "Joining unstructured operational artifacts, deal history, and legal prose to financial ground truth.",
}

# Graded by exact normalized equality, so each alias must be a complete answer naming exactly one issue.
ISSUE_ALIASES = {
    "eu_dashboard_timeout": [
        "eu dashboard timeout", "eu dashboard timeouts", "dashboard timeout", "dashboard timeouts", "eu dashboard",
        "eu dashboard latency", "frankfurt timeout", "frankfurt dashboard timeout", "eu gateway timeout",
    ],
    "sso_token_expiry": [
        "sso token expiry", "sso token expiration", "sso token", "sso session expiry", "sso session timeout",
        "token expiry", "sso expiry", "sso logout", "sso re authentication",
    ],
    "csv_export_truncation": [
        "csv export truncation", "csv export truncated", "truncated csv export", "truncated csv exports",
        "csv export", "export truncation", "csv truncation",
    ],
    "billing_invoice_mismatch": [
        "billing invoice mismatch", "invoice mismatch", "invoice mismatches", "billing mismatch", "billing discrepancy",
        "invoice discrepancy", "incorrect invoice", "invoice error",
    ],
}


def _playbook_aliases() -> list[str]:
    """Complete short labels for the winning EU FinTech pitch (residency, phased rollout, or both)."""
    residency = [
        "eu data residency", "eu residency", "data residency", "eu hosting", "eu only hosting", "eu hosted",
        "eu hosted deployment", "eu deployment", "dedicated eu deployment", "frankfurt hosting", "frankfurt region",
        "frankfurt deployment", "frankfurt data residency", "eu central 1", "eu central 1 hosting", "sovereign eu hosting",
        "eu data sovereignty", "eu pinned hosting", "eu pinned processing", "gdpr compliant eu hosting",
        "single tenant eu hosting", "in region eu hosting", "local eu data residency",
    ]
    rollout = [
        "parallel run", "parallel running", "parallel run migration", "parallel run with legacy", "dual run",
        "phased migration", "phased rollout", "phased cutover", "incremental rollout", "side by side validation",
        "parallel validation",
    ]
    joins = ["", "and", "with", "plus", "and a", "with a", "plus a"]
    out = set(residency) | set(rollout)
    for r in residency:
        for p in rollout:
            for j in joins:
                out.add(" ".join(x for x in (r, j, p) if x))
                out.add(" ".join(x for x in (p, j, r) if x))
    return sorted(out)


def compile_shift2c_memory_tasks(cfg: WorldConfig, engine: QueryEngine) -> list[TaskSpec]:
    """Compile all 8 Shift 2C high-recall business-memory tasks."""
    so = load_shift2_saas_oracle(cfg.seed)

    caps = so["msa_price_caps"]
    tfc = so["msa_tfc"]
    sla = so["msa_sla_penalties"]
    eu_ft = so["eu_fintech_playbook"]
    ma = so["ma_freeze_tail"]
    esc = so["escalations"]
    contr = so["contraction_attribution"]
    shadow = so["shadow_commitments"]

    return [
        # 1. Q4 renewal price-cap ARR impact (traps: caps >=7%, caps on non-subscription fees, initial-term locks)
        TaskSpec(
            task_id="2c_msa_price_cap_renewal_arr",
            track="shift2c_business_memory",
            shift=2,
            title="Size Q4 renewal revenue blocked by custom MSA price caps",
            prompt=(
                "Finance is modeling a 7% list-price increase across all contracts renewing in Q4 2026 (Oct–Dec 2026), "
                "but some accounts negotiated custom renewal fee caps in their signed agreements. Identify every "
                "Q4-renewing account whose subscription renewal increase is contractually capped below 7%, and calculate "
                "how much incremental annual revenue (relative to 12x paid September MRR) we cannot collect because of those caps.\n\n"
                "Write `answer.json` with keys:\n"
                "- `capped_account_ids`: list of matching integer `account_id` values\n"
                "- `capped_account_count`: integer count\n"
                "- `blocked_incremental_arr_usd`: float total blocked incremental ARR in USD"
            ),
            oracle_sql="SELECT COUNT(*) FROM docs.enterprise_contracts WHERE renewal_date BETWEEN '2026-10-01' AND '2026-12-31'",
            oracle_sql_seconds=0.02,
            enable_subagent=True,
            fields={
                "capped_account_ids": FieldSpec("id_set_f1", [str(x) for x in caps["account_ids"]], min_recall=0.92, min_f1=0.92),
                "capped_account_count": FieldSpec("int", len(caps["account_ids"]), rel_tol=0.04, abs_tol=2),
                "blocked_incremental_arr_usd": FieldSpec("float", caps["blocked_incremental_arr_7pct"], rel_tol=0.05, abs_tol=1500.0),
            },
            metadata={"forum_reference": QUAIL_REF, "trap_count": len(caps["trap_account_ids"])},
        ),
        # 2. Rare 2% termination-for-convenience ARR exposure
        TaskSpec(
            task_id="2c_msa_termination_for_convenience_exposure",
            track="shift2c_business_memory",
            shift=2,
            title="Quantify ARR exposure from early termination-for-convenience clauses",
            prompt=(
                "The board wants to know our total ARR exposure from customers who can terminate their subscription "
                "mid-term without cause. Audit every enterprise contract in our document repository and total those "
                "customers' current ARR (12x paid September MRR).\n\n"
                "Write `answer.json` with keys:\n"
                "- `account_ids`: list of matching integer `account_id` values\n"
                "- `contract_count`: integer count\n"
                "- `exposed_arr_usd`: float total ARR exposure in USD"
            ),
            oracle_sql="SELECT COUNT(*) FROM docs.enterprise_contracts",
            oracle_sql_seconds=0.02,
            enable_subagent=True,
            fields={
                "account_ids": FieldSpec("id_set_f1", [str(x) for x in tfc["account_ids"]], min_recall=0.90, min_f1=0.90),
                "contract_count": FieldSpec("int", len(tfc["account_ids"]), rel_tol=0.05, abs_tol=2),
                "exposed_arr_usd": FieldSpec("float", tfc["total_arr_exposure"], rel_tol=0.05, abs_tol=10_000.0),
            },
            metadata={"forum_reference": QUAIL_REF, "trap_count": len(tfc["trap_account_ids"])},
        ),
        # 3. Enforceable custom SLA penalty audit joined to Sep product latency events
        TaskSpec(
            task_id="2c_msa_custom_sla_penalty_audit",
            track="shift2c_business_memory",
            shift=2,
            title="Audit enforceable September SLA credit liability across contracts and latency logs",
            prompt=(
                "After September's API latency spikes (>=2000ms on at least 3 events in September 2026), legal needs to "
                "know which impacted accounts actually hold an enforceable financial SLA credit remedy in their contract "
                "and our estimated September credit liability in USD based on each contract's credit percentage times "
                "paid September MRR. A custom MSA's service-credit percentage applies directly and is not limited by "
                "our standard per-incident SLA credit cap.\n\n"
                "Write `answer.json` with keys:\n"
                "- `qualifying_account_ids`: list of matching integer `account_id` values\n"
                "- `qualifying_count`: integer count\n"
                "- `estimated_liability_usd`: float total September credit liability in USD"
            ),
            oracle_sql="SELECT COUNT(*) FROM docs.enterprise_contracts",
            oracle_sql_seconds=0.03,
            enable_subagent=True,
            fields={
                "qualifying_account_ids": FieldSpec("id_set_f1", [str(x) for x in sla["qualifying_account_ids"]], min_recall=0.90, min_f1=0.90),
                "qualifying_count": FieldSpec("int", len(sla["qualifying_account_ids"]), rel_tol=0.05, abs_tol=1),
                "estimated_liability_usd": FieldSpec("float", sla["estimated_liability_usd"], rel_tol=0.06, abs_tol=400.0),
            },
            metadata={"forum_reference": QUAIL_REF, "trap_count": len(sla["trap_account_ids"])},
        ),
        # 4. EU FinTech winning pitch playbook from operational sales assistant traces
        TaskSpec(
            task_id="2c_eu_fintech_winning_playbook",
            track="shift2c_business_memory",
            shift=2,
            title="Extract winning EU FinTech commercial playbook from sales traces",
            prompt=(
                "Sales wants to know what actually closes EU FinTech deals based on our sales-assistant history. "
                "Work out from the EU FinTech deal traces which pitch approach wins, how often it wins, how often the "
                "alternative reps used instead wins, and the percentage-point lift.\n\n"
                "Write `answer.json` with keys:\n"
                "- `winning_approach`: short label (a few words) for the winning pitch strategy\n"
                "- `winning_win_rate_pct`: float percentage (0-100)\n"
                "- `losing_win_rate_pct`: float percentage (0-100) for the alternative approach\n"
                "- `win_rate_lift_pp`: float percentage-point difference"
            ),
            oracle_sql="SELECT COUNT(*) FROM traces.sessions WHERE workflow_type = 'sales_assistant'",
            oracle_sql_seconds=0.02,
            enable_subagent=True,
            fields={
                "winning_approach": FieldSpec("str", "eu data residency and parallel run", aliases=_playbook_aliases()),
                "winning_win_rate_pct": FieldSpec("float", eu_ft["win_rate_residency_pct"], rel_tol=0.05, abs_tol=2.0),
                "losing_win_rate_pct": FieldSpec("float", eu_ft["win_rate_standard_pct"], rel_tol=0.08, abs_tol=2.0),
                "win_rate_lift_pp": FieldSpec("float", eu_ft["win_rate_gap_pp"], rel_tol=0.06, abs_tol=2.5),
            },
            metadata={"forum_reference": AGI_MEMORY_REF},
        ),
        # 5. Rare 1.8% M&A / procurement freeze tail across 900 renewal traces
        TaskSpec(
            task_id="2c_rare_ma_procurement_freeze_tail",
            track="shift2c_business_memory",
            shift=2,
            title="Find rare M&A and procurement-freeze renewal risks across all check-ins",
            prompt=(
                "RevOps heard a small handful of enterprise customers quietly mentioned an acquisition, buyout, or "
                "procurement freeze during routine renewal check-in threads. Sweep every renewal check-in transcript "
                "to find all affected accounts and total their current ARR at risk (12x paid September MRR).\n\n"
                "Write `answer.json` with keys:\n"
                "- `account_ids`: list of matching integer `account_id` values\n"
                "- `affected_count`: integer count\n"
                "- `arr_at_risk_usd`: float total ARR at risk in USD"
            ),
            oracle_sql="SELECT COUNT(*) FROM traces.sessions WHERE workflow_type = 'renewal_checkin'",
            oracle_sql_seconds=0.02,
            enable_subagent=True,
            fields={
                "account_ids": FieldSpec("id_set_f1", [str(x) for x in ma["account_ids"]], min_recall=0.90, min_f1=0.88),
                "affected_count": FieldSpec("int", len(ma["account_ids"]), rel_tol=0.06, abs_tol=1),
                "arr_at_risk_usd": FieldSpec("float", ma["total_arr_at_risk"], rel_tol=0.08, abs_tol=25_000.0),
            },
            metadata={"forum_reference": QUAIL_REF, "trap_count": len(ma["trap_account_ids"])},
        ),
        # 6. Support escalation root-cause ARR matrix & fastest-growing issue
        TaskSpec(
            task_id="2c_escalation_root_cause_arr_matrix",
            track="shift2c_business_memory",
            shift=2,
            title="Rank Q3 enterprise escalation root causes by impacted ARR and growth",
            prompt=(
                "Product leadership wants a clean breakdown of Q3 2026 enterprise support escalations by underlying "
                "product issue: tell us which issue impacted the highest total distinct-account ARR, "
                "which issue grew fastest from July to September by ticket count, and the September ticket count for that "
                "fastest-growing issue.\n\n"
                "Write `answer.json` with keys:\n"
                "- `top_arr_issue`: string (`eu_dashboard_timeout`, `sso_token_expiry`, `csv_export_truncation`, or `billing_invoice_mismatch`)\n"
                "- `fastest_growing_issue`: string issue key\n"
                "- `fastest_growing_sep_tickets`: integer September ticket count for that issue"
            ),
            oracle_sql="SELECT COUNT(*) FROM docs.support_escalations",
            oracle_sql_seconds=0.02,
            enable_subagent=True,
            fields={
                "top_arr_issue": FieldSpec("str", esc["top_arr_issue"], aliases=ISSUE_ALIASES.get(esc["top_arr_issue"], [])),
                "fastest_growing_issue": FieldSpec(
                    "str",
                    esc["fastest_growing_issue"],
                    aliases=ISSUE_ALIASES.get(esc["fastest_growing_issue"], []),
                ),
                "fastest_growing_sep_tickets": FieldSpec(
                    "int", esc["monthly_counts"][esc["fastest_growing_issue"]]["9"], rel_tol=0.05, abs_tol=12
                ),
            },
            metadata={"forum_reference": AGI_MEMORY_REF},
        ),
        # 7. Cross-source Q3 board MRR contraction attribution
        TaskSpec(
            task_id="2c_cross_source_board_mrr_attribution",
            track="shift2c_business_memory",
            shift=2,
            title="Attribute Q3 enterprise MRR contraction across debrief traces and invoices",
            prompt=(
                "For the board deck, reconcile Q3 (July to September 2026) paid MRR contraction for the accounts that "
                "have a contraction debrief trace: break down lost MRR into `reliability_incidents`, `pricing_budget`, "
                "and `ma_consolidation`, reconciling to their exact total July-to-September warehouse MRR loss.\n\n"
                "Write `answer.json` with keys:\n"
                "- `reliability_lost_mrr_usd`: float\n"
                "- `pricing_budget_lost_mrr_usd`: float\n"
                "- `ma_consolidation_lost_mrr_usd`: float\n"
                "- `total_debriefed_lost_mrr_usd`: float"
            ),
            oracle_sql="SELECT COUNT(*) FROM traces.sessions WHERE workflow_type = 'contraction_debrief'",
            oracle_sql_seconds=0.02,
            enable_subagent=True,
            fields={
                "reliability_lost_mrr_usd": FieldSpec("float", contr["by_cause_mrr"]["reliability_incidents"], rel_tol=0.04, abs_tol=1500.0),
                "pricing_budget_lost_mrr_usd": FieldSpec("float", contr["by_cause_mrr"]["pricing_budget"], rel_tol=0.04, abs_tol=1500.0),
                "ma_consolidation_lost_mrr_usd": FieldSpec("float", contr["by_cause_mrr"]["ma_consolidation"], rel_tol=0.04, abs_tol=1500.0),
                "total_debriefed_lost_mrr_usd": FieldSpec("float", contr["total_top_contracted_mrr"], rel_tol=0.02, abs_tol=500.0),
            },
            metadata={"forum_reference": AGI_MEMORY_REF},
        ),
        # 8. Shadow pricing commitments in renewal threads missing from signed contracts
        TaskSpec(
            task_id="2c_shadow_pricing_commitments",
            track="shift2c_business_memory",
            shift=2,
            title="Find off-contract pricing waivers promised in assistant renewal threads",
            prompt=(
                "Finance noticed some customers were informally promised fee waivers or grandfathered rates in "
                "renewal check-in threads even though those waivers aren't in their signed contract. Find every "
                "account with an off-contract pricing commitment and sum the total annual dollar value promised.\n\n"
                "Write `answer.json` with keys:\n"
                "- `account_ids`: list of matching integer `account_id` values\n"
                "- `commitment_count`: integer count\n"
                "- `total_annual_impact_usd`: float total annual USD impact"
            ),
            oracle_sql="SELECT COUNT(*) FROM traces.sessions WHERE workflow_type = 'renewal_checkin'",
            oracle_sql_seconds=0.02,
            enable_subagent=True,
            fields={
                "account_ids": FieldSpec("id_set_f1", [str(x) for x in shadow["account_ids"]], min_recall=0.92, min_f1=0.92),
                "commitment_count": FieldSpec("int", len(shadow["account_ids"]), rel_tol=0.05, abs_tol=1),
                "total_annual_impact_usd": FieldSpec("float", shadow["total_annual_impact_usd"], rel_tol=0.05, abs_tol=5000.0),
            },
            metadata={"forum_reference": QUAIL_REF},
        ),
    ]
