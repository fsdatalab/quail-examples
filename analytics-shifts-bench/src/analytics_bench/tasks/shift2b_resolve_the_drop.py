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

ANSWER_SUFFIX = (
    " When you're done, write `answer.json` with "
    '`{"actions_taken": [<action_id>, ...], "summary": <str>}`.'
)


def compile_shift2b_resolve_tasks(cfg: WorldConfig) -> list[TaskSpec]:
    """Compile all 10 interactive Shift 2B 'Resolve the Drop' simulator tasks."""
    return [
        TaskSpec(
            task_id="2b_recover_q3_enterprise_signups",
            track="shift2b_resolve_the_drop",
            shift=2,
            title="Recover enterprise self-serve signups over 8 weeks",
            prompt=(
                "Enterprise self-serve signups fell to about 140/week from our 180/week baseline. Can you get us "
                "back to baseline by the end of the quarter? You have 8 weeks and $120k; everything runs through `sim`."
                + ANSWER_SUFFIX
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
                "EMEA mid-market logo churn is running 5.4% a month. Leadership wants it under 2.8% within 10 weeks. "
                "Budget is $150k; use `sim`."
                + ANSWER_SUFFIX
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
                "Marketing approved $200k of paid spend for the next 8 weeks across our six paid channels. The goal "
                "is at least $550k in new paid ARR by the end of the window. Channels are in `sim`."
                + ANSWER_SUFFIX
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
                "Growth wants a new checkout packaging layout in production within 8 weeks that lifts revenue per "
                "visitor. Variants B and C are ready to test in `sim`; budget is $60k."
                + ANSWER_SUFFIX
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
                "API volume is still around 6.2M calls/day after September's outage, versus a 9.0M baseline, and "
                "there's a backlog of enterprise escalations. Get volume back to baseline and the escalation backlog "
                "cleared within 8 weeks. Budget is $110k; use `sim`."
                + ANSWER_SUFFIX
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
            title="Scale autonomous support coverage to 70%+",
            prompt=(
                "Support leadership wants the autonomous agent handling at least 70% of ticket volume (it's at 12% "
                "today) within 8 weeks. Budget is $95k; use `sim`."
                + ANSWER_SUFFIX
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
                "We need at least $95k of net new MRR from the existing customer base over the next 8 weeks. "
                "Campaign budget is $85k; use `sim`."
                + ANSWER_SUFFIX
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
                "Trial-to-paid activation has been stuck at 11%. Product wants it at 16% or better within 10 weeks. "
                "Budget is $90k; use `sim`."
                + ANSWER_SUFFIX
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
            title="Cut cloud compute spend by 25%+",
            prompt=(
                "Cloud compute is costing us about $100k a week. Finance wants that down at least 25% within 8 weeks. "
                "You have $70k of engineering budget; use `sim`."
                + ANSWER_SUFFIX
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
            title="Launch AI add-on across NA, EU, and APAC",
            prompt=(
                "We're launching the AI add-on in NA, EU, and APAC. The target is $180k MRR within 10 weeks on a "
                "$140k launch budget; use `sim`."
                + ANSWER_SUFFIX
            ),
            oracle_sql="SELECT 1",
            oracle_sql_seconds=0.01,
            fields={},
            sim_scenario_id="2b_multi_region_launch_pacing",
            metadata={"forum_reference": VENDING_REF, "horizon_weeks": 10, "budget": 140_000},
        ),
    ]
