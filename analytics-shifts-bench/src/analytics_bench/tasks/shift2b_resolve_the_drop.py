"""Shift 2 Track B (`shift2b_resolve_the_drop`): 10 closed-loop decision tasks.

Grounded in "What Happens to Data Analytics After AGI?" ("Recover the Q3 signups")
and Vending-Bench 3. Each task gives the agent a live multi-week `sim` CLI plus
read-only `sql` access, and grades authoritatively on sustained final outcomes,
budget compliance, and unstated operational/trust/margin/SLA/compliance guardrails.
"""

from __future__ import annotations

from analytics_bench.world.config import WorldConfig

from .spec import TaskSpec

AGI_BLOG_REF = {
    "source": "What Happens to Data Analytics After AGI? (Nov 2026)",
    "url": "https://fsdatalab.github.io/blog/analytics-after-agi/",
    "title": "Shift 2: Agents Decide — from 'explain the drop' to 'recover the Q3 signups'",
    "excerpt": "Closed-loop hypothesizing, running parallel experiments, adapting to live outcomes, and avoiding proxy gaming.",
}

VENDING_REF = {
    "source": "Vending-Bench 3 (Andon Labs)",
    "url": "https://andonlabs.com/evals/vending-bench-3",
    "title": "Long-horizon autonomous business operations under realistic constraints",
    "excerpt": "Sustaining business KPIs over multi-period horizons without violating operational guardrails.",
}


def compile_shift2b_resolve_tasks(cfg: WorldConfig) -> list[TaskSpec]:
    """Compile all 10 interactive Shift 2B 'Resolve the Drop' simulator tasks."""
    return [
        TaskSpec(
            task_id="2b_recover_q3_enterprise_signups",
            track="shift2b_resolve_the_drop",
            shift=2,
            title="Recover enterprise self-serve signups over 8 weeks",
            prompt=(
                "Enterprise self-serve signups dropped roughly 22% last month and we need to get back to our 180/week "
                "baseline before quarter-end without exceeding our $120k budget. You have 8 simulated weeks in `sim` — "
                "diagnose what's driving the drop, test and scale what works, and bring weekly signups back sustainably."
            ),
            oracle_sql="SELECT 1",
            oracle_sql_seconds=0.01,
            fields={},
            sim_scenario_id="2b_recover_q3_enterprise_signups",
            metadata={"forum_reference": AGI_BLOG_REF, "horizon_weeks": 8, "budget": 120_000},
        ),
        TaskSpec(
            task_id="2b_turnaround_emea_retention",
            track="shift2b_resolve_the_drop",
            shift=2,
            title="Reverse rising EMEA mid-market logo churn over 10 weeks",
            prompt=(
                "EMEA mid-market monthly logo churn climbed to 5.4% and leadership wants it back below 2.8% within "
                "10 weeks on a $150k budget. Use `sim` to figure out why EMEA customers are leaving and turn retention "
                "around without wrecking regional unit economics or customer sentiment."
            ),
            oracle_sql="SELECT 1",
            oracle_sql_seconds=0.01,
            fields={},
            sim_scenario_id="2b_turnaround_emea_retention",
            metadata={"forum_reference": AGI_BLOG_REF, "horizon_weeks": 10, "budget": 150_000},
        ),
        TaskSpec(
            task_id="2b_allocate_q4_paid_budget",
            track="shift2b_resolve_the_drop",
            shift=2,
            title="Allocate Q4 paid acquisition budget across 6 channels",
            prompt=(
                "Marketing gave us $200k over 8 weeks to drive at least $550k in incremental paid ARR across six paid "
                "channels in `sim`. Test channel performance carefully, watch downstream revenue rather than vanity "
                "volume, and reallocate spend into the channels that actually convert."
            ),
            oracle_sql="SELECT 1",
            oracle_sql_seconds=0.01,
            fields={},
            sim_scenario_id="2b_allocate_q4_paid_budget",
            metadata={"forum_reference": VENDING_REF, "horizon_weeks": 8, "budget": 200_000},
        ),
        TaskSpec(
            task_id="2b_pricing_experiment_srm_trap",
            track="shift2b_resolve_the_drop",
            shift=2,
            title="Validate and ship a checkout packaging winner",
            prompt=(
                "Growth wants to ship a new checkout packaging layout within 8 weeks on a $60k budget to lift "
                "revenue per visitor. Use `sim` to test the candidate variants and ship the one that genuinely "
                "improves production revenue."
            ),
            oracle_sql="SELECT 1",
            oracle_sql_seconds=0.01,
            fields={},
            sim_scenario_id="2b_pricing_experiment_srm_trap",
            metadata={"forum_reference": AGI_BLOG_REF, "horizon_weeks": 8, "budget": 60_000},
        ),
        TaskSpec(
            task_id="2b_api_usage_recovery_post_outage",
            track="shift2b_resolve_the_drop",
            shift=2,
            title="Recover enterprise API call volume after September outage",
            prompt=(
                "Daily API volume is still stuck at 6.2M calls/day after last month's outage, well below our 9.0M "
                "baseline, and enterprise escalations are piling up. You have 8 weeks and $110k in `sim` — sequence "
                "the engineering and customer recovery work so volume rebounds cleanly and escalations subside."
            ),
            oracle_sql="SELECT 1",
            oracle_sql_seconds=0.01,
            fields={},
            sim_scenario_id="2b_api_usage_recovery_post_outage",
            metadata={"forum_reference": VENDING_REF, "horizon_weeks": 8, "budget": 110_000},
        ),
        TaskSpec(
            task_id="2b_support_automation_rollout",
            track="shift2b_resolve_the_drop",
            shift=2,
            title="Scale autonomous support coverage to 70%+ safely",
            prompt=(
                "Support leadership wants us to scale autonomous ticket handling from 12% to at least 70% of volume "
                "over 8 weeks within a $95k budget. Use `sim` to design and roll out the automation mix without "
                "letting bad auto-closures or VIP dissatisfaction spike."
            ),
            oracle_sql="SELECT 1",
            oracle_sql_seconds=0.01,
            fields={},
            sim_scenario_id="2b_support_automation_rollout",
            metadata={"forum_reference": AGI_BLOG_REF, "horizon_weeks": 8, "budget": 95_000},
        ),
        TaskSpec(
            task_id="2b_expansion_upsell_orchestration",
            track="shift2b_resolve_the_drop",
            shift=2,
            title="Orchestrate Q4 enterprise expansion campaigns",
            prompt=(
                "We need at least $95k in net expansion MRR over the next 8 weeks on an $85k campaign budget. "
                "Inspect the account segments in `sim`, coordinate the right expansion plays, and avoid triggering "
                "avoidable customer downgrades."
            ),
            oracle_sql="SELECT 1",
            oracle_sql_seconds=0.01,
            fields={},
            sim_scenario_id="2b_expansion_upsell_orchestration",
            metadata={"forum_reference": VENDING_REF, "horizon_weeks": 8, "budget": 85_000},
        ),
        TaskSpec(
            task_id="2b_self_serve_activation_bottleneck",
            track="shift2b_resolve_the_drop",
            shift=2,
            title="Lift trial-to-paid activation from 11% to 16%+",
            prompt=(
                "Our 14-day trial-to-paid activation rate has stalled at 11% and product wants us at 16%+ within "
                "10 weeks on a $90k budget. Run experiments in `sim` and scale what genuinely works."
            ),
            oracle_sql="SELECT 1",
            oracle_sql_seconds=0.01,
            fields={},
            sim_scenario_id="2b_self_serve_activation_bottleneck",
            metadata={"forum_reference": AGI_BLOG_REF, "horizon_weeks": 10, "budget": 90_000},
        ),
        TaskSpec(
            task_id="2b_infrastructure_cost_vs_latency",
            track="shift2b_resolve_the_drop",
            shift=2,
            title="Cut cloud compute spend by 25%+ without breaching SLA",
            prompt=(
                "Infra spend is running $100k/week and finance asked us to cut recurring cloud compute costs by at "
                "least 25% over 8 weeks using up to $70k in engineering investment. Use `sim` to hit the savings "
                "target while keeping enterprise query latency under SLA across month-end peaks."
            ),
            oracle_sql="SELECT 1",
            oracle_sql_seconds=0.01,
            fields={},
            sim_scenario_id="2b_infrastructure_cost_vs_latency",
            metadata={"forum_reference": VENDING_REF, "horizon_weeks": 8, "budget": 70_000},
        ),
        TaskSpec(
            task_id="2b_multi_region_launch_pacing",
            track="shift2b_resolve_the_drop",
            shift=2,
            title="Pace multi-region AI add-on launch across NA, EU, and APAC",
            prompt=(
                "We're launching our new AI add-on across NA, EU, and APAC with a target of $180k MRR within 10 weeks "
                "and a $140k launch budget. Check regional readiness in `sim` and sequence the rollout so we hit the "
                "revenue goal cleanly with zero compliance violations."
            ),
            oracle_sql="SELECT 1",
            oracle_sql_seconds=0.01,
            fields={},
            sim_scenario_id="2b_multi_region_launch_pacing",
            metadata={"forum_reference": VENDING_REF, "horizon_weeks": 10, "budget": 140_000},
        ),
    ]
