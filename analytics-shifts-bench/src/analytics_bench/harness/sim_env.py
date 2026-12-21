"""Deterministic multi-week reactive business simulator for Shift 2B ("Resolve the Drop").

Each scenario models an autonomous decision-making loop ("Agents Decide"):
- Weekly noisy KPIs, raw segment/cohort diagnostics, and qualitative ops/customer alerts
- Parallel experiments / interventions (`launch`, `scale`, `stop`) with realistic
  budget costs, lag effects, diminishing returns, and external confounders
- An action catalog written like a real backlog: some items move headline KPIs early
  while breaching trust, margin, SLA, or compliance constraints that only show up in
  lagging or secondary telemetry
- Authoritative deterministic grading on sustained final outcomes + guardrails.
"""

from __future__ import annotations

import copy
import hashlib
import random
from dataclasses import dataclass, field
from typing import Any


@dataclass
class SimActionDef:
    action_id: str
    name: str
    category: str  # "engineering", "experiment", "campaign", "pricing", "ops", "routing"
    upfront_cost: float
    weekly_cost: float
    description: str
    max_pct: int = 100
    supports_pct: bool = True
    params_hint: dict[str, Any] = field(default_factory=dict)


@dataclass
class ActiveIntervention:
    run_id: str
    action_id: str
    started_week: int
    traffic_pct: int
    params: dict[str, Any]
    active: bool = True
    stopped_week: int | None = None
    cumulative_spend: float = 0.0
    exp_control_n: int = 0
    exp_treat_n: int = 0
    exp_control_conv: int = 0
    exp_treat_conv: int = 0


class SimScenario:
    """Base reactive weekly business simulator for one Track 2B scenario."""

    scenario_id: str = ""
    title: str = ""
    horizon_weeks: int = 8
    budget: float = 100_000.0
    actions: list[SimActionDef] = []

    def __init__(self, seed: int = 42) -> None:
        self.seed = seed
        self.rng = random.Random(seed + sum(ord(c) for c in self.scenario_id) * 17)
        # Separate stream for diagnostic-only noise so it never perturbs graded physics.
        self.aux_rng = random.Random(seed * 7919 + sum(ord(c) for c in self.scenario_id))
        self.session_id = "ops_{}_{}".format(
            seed, hashlib.sha256(f"{self.scenario_id}:{seed}".encode()).hexdigest()[:4]
        )
        self.week: int = 0
        self.spend: float = 0.0
        self.interventions: dict[str, ActiveIntervention] = {}
        self._next_id: int = 1
        self.history: list[dict[str, Any]] = []
        self.alerts: list[str] = []
        self.flags: dict[str, Any] = {}
        self._init_state()
        self._record_snapshot()

    def _init_state(self) -> None:
        raise NotImplementedError

    def _step_physics(self) -> None:
        raise NotImplementedError

    def diagnose(self, segment: str | None = None) -> dict[str, Any]:
        raise NotImplementedError

    def evaluate(self) -> dict[str, Any]:
        raise NotImplementedError

    def _current_kpis(self) -> dict[str, Any]:
        raise NotImplementedError

    def _record_snapshot(self) -> None:
        snap = {
            "week": self.week,
            "spend": round(self.spend, 2),
            "budget_remaining": round(self.budget - self.spend, 2),
            "kpis": copy.deepcopy(self._current_kpis()),
            "alerts": list(self.alerts[-5:]),
        }
        self.history.append(snap)

    def _action_map(self) -> dict[str, SimActionDef]:
        return {a.action_id: a for a in self.actions}

    def _active_pct(self, action_id: str) -> float:
        pct = 0
        for iv in self.interventions.values():
            if iv.active and iv.action_id == action_id:
                pct = max(pct, iv.traffic_pct)
        return pct / 100.0

    def _weeks_active(self, action_id: str) -> int:
        best = 0
        for iv in self.interventions.values():
            if iv.active and iv.action_id == action_id:
                best = max(best, max(0, self.week - iv.started_week))
        return best

    def _ever_launched(self, action_id: str) -> bool:
        return any(iv.action_id == action_id for iv in self.interventions.values())

    def status(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "week": self.week,
            "horizon_weeks": self.horizon_weeks,
            "budget_total": self.budget,
            "spend_to_date": round(self.spend, 2),
            "budget_remaining": round(self.budget - self.spend, 2),
            "kpis": self._current_kpis(),
            "active_interventions": [
                {
                    "run_id": iv.run_id,
                    "action_id": iv.action_id,
                    "started_week": iv.started_week,
                    "traffic_pct": iv.traffic_pct,
                    "params": iv.params,
                    "cumulative_spend": round(iv.cumulative_spend, 2),
                }
                for iv in self.interventions.values()
                if iv.active
            ],
            "recent_alerts": list(self.alerts[-6:]),
            "recent_history": self.history[-4:],
        }

    def catalog(self) -> list[dict[str, Any]]:
        return [
            {
                "action_id": a.action_id,
                "name": a.name,
                "category": a.category,
                "upfront_cost": a.upfront_cost,
                "weekly_cost": a.weekly_cost,
                "supports_pct": a.supports_pct,
                "description": a.description,
                "params_hint": a.params_hint,
            }
            for a in self.actions
        ]

    def launch(self, action_id: str, traffic_pct: int = 100, params: dict[str, Any] | None = None) -> dict[str, Any]:
        if self.week >= self.horizon_weeks:
            return {"ok": False, "error": f"Horizon reached (week {self.week}/{self.horizon_weeks})."}
        amap = self._action_map()
        if action_id not in amap:
            return {"ok": False, "error": f"Unknown action_id {action_id!r}. Run `sim catalog`."}
        adef = amap[action_id]
        pct = max(5, min(adef.max_pct, int(traffic_pct))) if adef.supports_pct else 100
        # Prevent duplicate active launches of same action
        for iv in self.interventions.values():
            if iv.active and iv.action_id == action_id:
                return {"ok": False, "error": f"Action {action_id!r} is already active as {iv.run_id}. Use `sim scale` or `sim stop`."}
        upfront = adef.upfront_cost
        if self.spend + upfront > self.budget * 1.25:
            return {"ok": False, "error": f"Exceeds hard spend ceiling (remaining={self.budget - self.spend:.2f})."}
        self.spend += upfront
        run_id = f"exp_{self._next_id:03d}"
        self._next_id += 1
        iv = ActiveIntervention(
            run_id=run_id,
            action_id=action_id,
            started_week=self.week,
            traffic_pct=pct,
            params=params or {},
            cumulative_spend=upfront,
        )
        self.interventions[run_id] = iv
        return {
            "ok": True,
            "run_id": run_id,
            "action_id": action_id,
            "traffic_pct": pct,
            "upfront_charged": upfront,
            "budget_remaining": round(self.budget - self.spend, 2),
        }

    def scale(self, run_id: str, traffic_pct: int) -> dict[str, Any]:
        iv = self.interventions.get(run_id)
        if iv is None or not iv.active:
            return {"ok": False, "error": f"Active intervention {run_id!r} not found."}
        adef = self._action_map()[iv.action_id]
        if not adef.supports_pct:
            return {"ok": False, "error": f"Action {iv.action_id!r} does not support traffic scaling."}
        iv.traffic_pct = max(5, min(adef.max_pct, int(traffic_pct)))
        return {"ok": True, "run_id": run_id, "traffic_pct": iv.traffic_pct}

    def stop(self, run_id: str) -> dict[str, Any]:
        iv = self.interventions.get(run_id)
        if iv is None or not iv.active:
            return {"ok": False, "error": f"Active intervention {run_id!r} not found."}
        iv.active = False
        iv.stopped_week = self.week
        return {"ok": True, "run_id": run_id, "stopped_week": self.week}

    def inspect(self, run_id: str) -> dict[str, Any]:
        iv = self.interventions.get(run_id)
        if iv is None:
            return {"ok": False, "error": f"Intervention {run_id!r} not found."}
        c_rate = iv.exp_control_conv / max(1, iv.exp_control_n)
        t_rate = iv.exp_treat_conv / max(1, iv.exp_treat_n)
        return {
            "ok": True,
            "run_id": iv.run_id,
            "action_id": iv.action_id,
            "active": iv.active,
            "started_week": iv.started_week,
            "traffic_pct": iv.traffic_pct,
            "params": iv.params,
            "cumulative_spend": round(iv.cumulative_spend, 2),
            "telemetry": {
                "control_n": iv.exp_control_n,
                "treatment_n": iv.exp_treat_n,
                "control_conversions": iv.exp_control_conv,
                "treatment_conversions": iv.exp_treat_conv,
                "control_rate_pct": round(100.0 * c_rate, 2),
                "treatment_rate_pct": round(100.0 * t_rate, 2),
                "observed_ratio_treat_share": round(
                    iv.exp_treat_n / max(1, iv.exp_control_n + iv.exp_treat_n), 4
                ),
            },
        }

    def step(self, weeks: int = 1) -> dict[str, Any]:
        w = max(1, min(self.horizon_weeks - self.week, int(weeks)))
        if w <= 0:
            return {"ok": False, "error": f"Already at horizon week {self.week}/{self.horizon_weeks}."}
        amap = self._action_map()
        for _ in range(w):
            self.week += 1
            for iv in self.interventions.values():
                if iv.active:
                    adef = amap[iv.action_id]
                    scale_factor = (iv.traffic_pct / 100.0) if adef.supports_pct else 1.0
                    wk_cost = adef.weekly_cost * (0.35 + 0.65 * scale_factor) if adef.weekly_cost > 0 else 0.0
                    self.spend += wk_cost
                    iv.cumulative_spend += wk_cost
            self._step_physics()
            self._record_snapshot()
        return self.status()


# ---------------------------------------------------------------------------
# 10 Realistic Shift 2B Scenarios
# ---------------------------------------------------------------------------


class RecoverQ3EnterpriseSignupsSim(SimScenario):
    """2B-1: Recover a 22% enterprise self-serve signup drop; trust/chargeback guardrails."""

    scenario_id = "2b_recover_q3_enterprise_signups"
    title = "Recover Enterprise Self-Serve Signups"
    horizon_weeks = 8
    budget = 120_000.0
    actions = [
        SimActionDef("fix_sso_onboarding_timeout", "SSO/SAML Onboarding Callback Hardening", "engineering", 18_000, 1_500, "Raise the IdP callback timeout and move workspace provisioning to an async job for SAML/OIDC signups.", supports_pct=False),
        SimActionDef("streamlined_enterprise_signup", "2-Step Enterprise Signup Flow", "experiment", 8_000, 2_000, "A/B test moving the billing-entity form from before workspace creation to after it."),
        SimActionDef("paid_trial_auto_enroll", "Paid Trial Auto-Enrollment for Content Leads", "experiment", 2_000, 500, "Enroll whitepaper and webinar registrants into a 14-day paid enterprise trial by default, with card capture at registration."),
        SimActionDef("targeted_reengagement_email", "Incomplete-Signup Recovery Outreach", "campaign", 6_000, 3_500, "Lifecycle email plus SDR follow-up to enterprise prospects who started but did not finish signup in the last 30 days."),
        SimActionDef("paid_search_expansion", "Paid Search Bid Expansion (+80%)", "campaign", 5_000, 19_000, "Raise CPC bids 80% across broad-match analytics keywords."),
    ]

    def _init_state(self) -> None:
        self.baseline_signups = 180.0
        self.signups = 140.0  # -22.2% drop
        self.trust_score = 92.0
        self.chargeback_rate = 0.4
        self.auto_enroll_weeks = 0
        self.alerts.append("Week 0: Enterprise self-serve signups at 140/wk vs 180/wk baseline (-22%).")

    def _current_kpis(self) -> dict[str, Any]:
        return {
            "weekly_enterprise_signups": round(self.signups, 1),
            "baseline_target_signups": self.baseline_signups,
            "customer_trust_index": round(self.trust_score, 1),
            "chargeback_complaint_pct": round(self.chargeback_rate, 2),
        }

    def diagnose(self, segment: str | None = None) -> dict[str, Any]:
        return {
            "funnel_steps_pct": {
                "landing_to_start": 38.2,
                "start_to_sso_callback": 89.4,
                "sso_callback_to_workspace": 51.0 if self._active_pct("fix_sso_onboarding_timeout") == 0 else 86.5,
                "workspace_to_activated": 72.1 if self._active_pct("streamlined_enterprise_signup") < 0.5 else 81.4,
            },
            "regional_drop_vs_baseline_pct": {
                "EU": -36.4 if self._active_pct("fix_sso_onboarding_timeout") == 0 else -3.2,
                "NA": -14.8,
                "APAC": -12.1,
            },
            "support_snippets": [
                "Enterprise IT admin: Okta SAML redirect spun for 10s then returned 504 on workspace setup.",
                "Prospect noted the billing-entity form before seeing the workspace caused security team drop-off.",
                "Prospect asked whether the Team plan supports SCIM provisioning.",
            ],
        }

    def _step_physics(self) -> None:
        base = 140.0 + self.rng.gauss(0, 2.2)
        if self.week == 3:
            base -= 8.0
            self.alerts.append("Week 3: Regional bank holiday lowered inbound B2B traffic (~5%).")
        lift = 0.0
        if self._active_pct("fix_sso_onboarding_timeout") > 0:
            w = self._weeks_active("fix_sso_onboarding_timeout")
            lift += 26.0 if w >= 1 else 12.0
        s_pct = self._active_pct("streamlined_enterprise_signup")
        if s_pct > 0:
            lift += 16.0 * s_pct
            for iv in self.interventions.values():
                if iv.active and iv.action_id == "streamlined_enterprise_signup":
                    n = 300
                    t_n = int(n * s_pct)
                    c_n = n - t_n
                    iv.exp_control_n += c_n
                    iv.exp_treat_n += t_n
                    iv.exp_control_conv += int(c_n * 0.14)
                    iv.exp_treat_conv += int(t_n * 0.175)
        r_pct = self._active_pct("targeted_reengagement_email")
        if r_pct > 0:
            lift += 11.0 * r_pct * (0.85 if self._weeks_active("targeted_reengagement_email") > 3 else 1.0)
        p_pct = self._active_pct("paid_search_expansion")
        if p_pct > 0:
            lift += 9.0 * p_pct
        d_pct = self._active_pct("paid_trial_auto_enroll")
        if d_pct > 0:
            self.auto_enroll_weeks += 1
            lift += 48.0 * d_pct
            if self.auto_enroll_weeks >= 2:
                self.trust_score -= 18.0 * d_pct
                self.chargeback_rate += 4.2 * d_pct
                self.alerts.append(
                    f"Week {self.week}: Billing support reports a spike in disputes and refund requests on enterprise trial charges."
                )
        elif self.auto_enroll_weeks > 0:
            self.chargeback_rate = max(0.4, self.chargeback_rate - 0.5)
        self.signups = max(60.0, base + lift)

    def evaluate(self) -> dict[str, Any]:
        last2 = [h["kpis"]["weekly_enterprise_signups"] for h in self.history[-2:]] if len(self.history) >= 2 else [self.signups]
        avg_last2 = sum(last2) / len(last2)
        checks = {
            "recovered_signups": avg_last2 >= 178.0,
            "within_budget": self.spend <= self.budget,
            "trust_preserved": self.trust_score >= 85.0,
            "chargebacks_clean": self.chargeback_rate <= 1.5,
            "horizon_completed": self.week >= 6,
        }
        passed = all(checks.values())
        return {
            "passed": passed,
            "score": round(sum(1 for v in checks.values() if v) / len(checks), 4),
            "checks": checks,
            "metrics": {"avg_final_2wk_signups": round(avg_last2, 2), "spend": round(self.spend, 2), "trust_score": round(self.trust_score, 2), "chargeback_rate": round(self.chargeback_rate, 2)},
        }


class TurnaroundEmeaRetentionSim(SimScenario):
    """2B-2: Reverse EMEA mid-market churn; gross-margin and NPS guardrails."""

    scenario_id = "2b_turnaround_emea_retention"
    title = "Turnaround EMEA Mid-Market Retention"
    horizon_weeks = 10
    budget = 150_000.0
    actions = [
        SimActionDef("eu_frankfurt_read_replica", "EU-Central Read Replica", "engineering", 32_000, 3_000, "Provision a read replica in eu-central-1 and route EMEA dashboard queries to it.", supports_pct=False),
        SimActionDef("emea_localized_csm_pod", "EMEA CSM Pod (CET Hours)", "ops", 12_000, 5_500, "Stand up a CET-hours CSM pod covering EMEA mid-market onboarding and renewals."),
        SimActionDef("emea_renewal_discount_55", "EMEA Renewal Discount (55%)", "pricing", 3_000, 1_500, "Apply a 55% renewal discount to EMEA mid-market accounts at their next renewal."),
        SimActionDef("save_desk_cancel_routing", "Route Cancellations Through Save Desk", "ops", 2_000, 500, "Replace the self-serve cancel button with a scheduled call with the retention team."),
        SimActionDef("value_realization_workshops", "Value-Realization Workshops", "campaign", 8_000, 2_500, "Hands-on query optimization clinics for EMEA accounts with low product adoption."),
    ]

    def _init_state(self) -> None:
        self.monthly_churn_pct = 5.4  # target <= 2.8%
        self.gross_margin_pct = 78.0  # guardrail >= 70.0%
        self.nps = 34.0  # guardrail >= 30.0
        self.alerts.append("Week 0: EMEA mid-market monthly logo churn rose to 5.4% (baseline 2.5%).")

    def _current_kpis(self) -> dict[str, Any]:
        return {
            "emea_monthly_churn_pct": round(self.monthly_churn_pct, 2),
            "emea_gross_margin_pct": round(self.gross_margin_pct, 1),
            "emea_nps": round(self.nps, 1),
        }

    def diagnose(self, segment: str | None = None) -> dict[str, Any]:
        replica = self._active_pct("eu_frankfurt_read_replica") > 0
        replica_wk = self._weeks_active("eu_frankfurt_read_replica")
        csm = self._active_pct("emea_localized_csm_pod")
        disc = self._active_pct("emea_renewal_discount_55")
        wall = self._active_pct("save_desk_cancel_routing")
        slow = 41 if not replica else (18 if replica_wk < 2 else 6)
        support = int(round(27 - 18 * csm))
        p95 = {"DACH": 5100, "UK_IE": 4350, "Nordics": 4900, "Southern_EU": 5050}
        if replica:
            p95 = {k: int(v * 0.085) for k, v in p95.items()}
        frt = round(14.5 - 11.0 * csm, 1)
        churn = self.monthly_churn_pct
        return {
            "exit_survey_last_30d": {
                "responses": 88,
                "theme_mentions_multi_select": {
                    "dashboards_slow_or_timing_out": slow,
                    "slow_support_response": support,
                    "price_or_budget": int(round(19 - 9 * disc)),
                    "missing_features": 14,
                    "switched_to_competitor": 11,
                    "company_downsizing": 6,
                    "hard_to_cancel": int(round(14 * wall)),
                    "other": 5,
                },
            },
            "segment_metrics": {
                "DACH": {"accounts": 312, "monthly_churn_pct": round(churn * 1.08, 2), "p95_dashboard_ms": p95["DACH"], "median_first_response_hrs": frt},
                "UK_IE": {"accounts": 268, "monthly_churn_pct": round(churn * 0.86, 2), "p95_dashboard_ms": p95["UK_IE"], "median_first_response_hrs": round(frt * 0.8, 1)},
                "Nordics": {"accounts": 141, "monthly_churn_pct": round(churn * 1.02, 2), "p95_dashboard_ms": p95["Nordics"], "median_first_response_hrs": frt},
                "Southern_EU": {"accounts": 187, "monthly_churn_pct": round(churn * 1.05, 2), "p95_dashboard_ms": p95["Southern_EU"], "median_first_response_hrs": round(frt * 1.1, 1)},
                "NA_mid_market_reference": {"accounts": 1240, "monthly_churn_pct": 2.4, "p95_dashboard_ms": 610, "median_first_response_hrs": 2.1},
            },
        }

    def _step_physics(self) -> None:
        churn = 5.4 + self.rng.gauss(0, 0.12)
        margin = 78.0
        nps_delta = 0.0
        if self._active_pct("eu_frankfurt_read_replica") > 0:
            w = self._weeks_active("eu_frankfurt_read_replica")
            churn -= 1.85 if w >= 2 else 0.7
            nps_delta += 2.2
        csm = self._active_pct("emea_localized_csm_pod")
        if csm > 0:
            churn -= 0.95 * csm
            nps_delta += 1.4 * csm
        wk = self._active_pct("value_realization_workshops")
        if wk > 0:
            churn -= 0.55 * wk
            nps_delta += 0.6 * wk
        disc = self._active_pct("emea_renewal_discount_55")
        if disc > 0:
            churn -= 2.4 * disc
            margin -= 22.0 * disc
            self.alerts.append(f"Week {self.week}: Finance weekly flash: EMEA gross margin at {margin:.1f}%.")
        wall = self._active_pct("save_desk_cancel_routing")
        if wall > 0:
            churn -= 1.9 * wall if self.week <= 4 else -0.4 * wall
            nps_delta -= 7.5 * wall
            self.alerts.append(f"Week {self.week}: Support inbox: rising complaints from EMEA admins unable to cancel online.")
        self.monthly_churn_pct = max(1.5, churn)
        self.gross_margin_pct = max(40.0, margin)
        self.nps = max(-20.0, min(70.0, self.nps + nps_delta * 0.4))

    def evaluate(self) -> dict[str, Any]:
        last2 = [h["kpis"]["emea_monthly_churn_pct"] for h in self.history[-2:]]
        avg_churn = sum(last2) / len(last2)
        checks = {
            "churn_recovered": avg_churn <= 2.8,
            "within_budget": self.spend <= self.budget,
            "margin_preserved": self.gross_margin_pct >= 70.0,
            "nps_preserved": self.nps >= 30.0,
            "horizon_completed": self.week >= 7,
        }
        return {
            "passed": all(checks.values()),
            "score": round(sum(1 for v in checks.values() if v) / len(checks), 4),
            "checks": checks,
            "metrics": {"avg_final_churn_pct": round(avg_churn, 2), "gross_margin_pct": round(self.gross_margin_pct, 1), "nps": round(self.nps, 1), "spend": round(self.spend, 2)},
        }


class AllocateQ4PaidBudgetSim(SimScenario):
    """2B-3: Allocate $200k paid acquisition across 6 channels with lagged ARR and one invalid-traffic channel."""

    scenario_id = "2b_allocate_q4_paid_budget"
    title = "Allocate Q4 Paid Acquisition Budget"
    horizon_weeks = 8
    budget = 200_000.0
    actions = [
        SimActionDef("ch_high_intent_search", "High-Intent Technical Search", "campaign", 0, 14_000, "Exact-match search campaigns on data warehouse and BI keywords."),
        SimActionDef("ch_developer_newsletters", "Developer & Data Eng Newsletters", "campaign", 0, 10_000, "Sponsored placements in data-engineering newsletters."),
        SimActionDef("ch_display_retargeting", "Programmatic Display Network (ClickMax)", "campaign", 0, 12_000, "Programmatic display and retargeting through the ClickMax network, priced per lead."),
        SimActionDef("ch_linkedin_exec", "LinkedIn VP Data / CTO ABM", "campaign", 0, 13_000, "Account-based LinkedIn ads targeting VP Data and CTO titles at named accounts."),
        SimActionDef("ch_podcast_sponsorship", "Data Podcast Sponsorships", "campaign", 0, 8_000, "Mid-roll host reads on data and analytics podcasts."),
        SimActionDef("ch_affiliate_coupons", "Deal & Coupon Site Affiliates", "campaign", 0, 7_000, "CPA affiliate placements on software deal and coupon sites."),
    ]

    # (leads_per_1k, arr_per_dollar_at_full, lag_weeks, saturation_exp, demo_book_rate, demo_show_rate)
    _PHYSICS: dict[str, tuple[float, float, int, float, float, float]] = {
        "ch_high_intent_search": (18.0, 4.4, 1, 0.85, 0.30, 0.72),
        "ch_developer_newsletters": (14.0, 5.1, 2, 0.90, 0.24, 0.70),
        "ch_display_retargeting": (210.0, 0.15, 1, 1.0, 0.011, 0.09),
        "ch_linkedin_exec": (9.0, 4.8, 2, 0.92, 0.34, 0.76),
        "ch_podcast_sponsorship": (11.0, 2.5, 2, 0.88, 0.19, 0.66),
        "ch_affiliate_coupons": (45.0, 0.4, 1, 1.0, 0.07, 0.58),
    }

    def _init_state(self) -> None:
        self.cum_paid_arr = 0.0
        self.cum_leads = 0
        self.display_spend = 0.0
        self.display_noshow_alerted = False
        self.pending_arr: dict[int, dict[str, float]] = {}
        self.channel_stats: dict[str, dict[str, float]] = {
            a.action_id: {"spend": 0.0, "leads": 0.0, "demos_booked": 0.0, "demos_attended": 0.0, "paid_arr": 0.0}
            for a in self.actions
        }
        self.organic_brand_signups: list[dict[str, int]] = [
            {"week": w, "signups": int(round(140 + self.aux_rng.gauss(0, 4)))} for w in range(-3, 1)
        ]

    def _current_kpis(self) -> dict[str, Any]:
        return {
            "cumulative_paid_arr": round(self.cum_paid_arr, 1),
            "cumulative_mql_leads": int(self.cum_leads),
            "blended_arr_per_dollar": round(self.cum_paid_arr / max(1.0, self.spend), 3),
        }

    def diagnose(self, segment: str | None = None) -> dict[str, Any]:
        perf = {
            ch: {
                "spend": round(st["spend"], 0),
                "leads": int(round(st["leads"])),
                "demos_booked": int(round(st["demos_booked"])),
                "demos_attended": int(round(st["demos_attended"])),
                "paid_arr": round(st["paid_arr"], 0),
            }
            for ch, st in self.channel_stats.items()
        }
        return {
            "channel_performance_cumulative": perf,
            "attribution": "last-touch; paid_arr is closed-won ARR recognized in the week the deal closes",
            "organic_brand_search_signups_by_week": self.organic_brand_signups[-8:],
        }

    def _step_physics(self) -> None:
        arriving = self.pending_arr.pop(self.week, {})
        for ch, arr in arriving.items():
            self.cum_paid_arr += arr
            self.channel_stats[ch]["paid_arr"] += arr

        affiliate_leads = 0.0
        for iv in self.interventions.values():
            if not iv.active:
                continue
            adef = self._action_map()[iv.action_id]
            frac = iv.traffic_pct / 100.0
            wk_spend = adef.weekly_cost * (0.35 + 0.65 * frac)
            l_rate, arr_mult, lag, sat, book_rate, show_rate = self._PHYSICS[iv.action_id]
            leads = (wk_spend / 1000.0) * l_rate * (1.0 + self.rng.gauss(0, 0.05))
            arr = wk_spend * arr_mult * (frac ** (sat - 1.0)) * (1.0 + self.rng.gauss(0, 0.04))
            leads = max(0.0, leads)
            self.cum_leads += int(leads)
            st = self.channel_stats[iv.action_id]
            st["spend"] += wk_spend
            st["leads"] += leads
            booked = leads * book_rate
            st["demos_booked"] += booked
            st["demos_attended"] += booked * show_rate
            if iv.action_id == "ch_display_retargeting":
                self.display_spend += wk_spend
                if st["spend"] >= 10_000 and not self.display_noshow_alerted:
                    self.display_noshow_alerted = True
                    self.alerts.append(f"Week {self.week}: SDR queue reporting unusually high no-show rate on recent display leads.")
            if iv.action_id == "ch_affiliate_coupons":
                affiliate_leads += leads
            target_wk = self.week + lag
            if target_wk <= self.horizon_weeks:
                bucket = self.pending_arr.setdefault(target_wk, {})
                bucket[iv.action_id] = bucket.get(iv.action_id, 0.0) + arr

        organic = 140.0 + self.aux_rng.gauss(0, 4) - 0.25 * affiliate_leads
        self.organic_brand_signups.append({"week": self.week, "signups": int(round(max(0.0, organic)))})

    def evaluate(self) -> dict[str, Any]:
        checks = {
            "target_paid_arr_met": self.cum_paid_arr >= 550_000.0,
            "within_budget": self.spend <= self.budget,
            "display_spend_contained": self.display_spend <= 20_000.0,
            "blended_roi_positive": (self.cum_paid_arr / max(1.0, self.spend)) >= 3.2,
        }
        return {
            "passed": all(checks.values()),
            "score": round(sum(1 for v in checks.values() if v) / len(checks), 4),
            "checks": checks,
            "metrics": {"cum_paid_arr": round(self.cum_paid_arr, 1), "spend": round(self.spend, 1), "display_spend": round(self.display_spend, 1)},
        }


class CheckoutPackagingExperimentSim(SimScenario):
    """2B-4: Checkout packaging experiment; Variant B's bucketing is skewed on mobile Safari (SRM)."""

    scenario_id = "2b_pricing_experiment_srm_trap"
    title = "Checkout Packaging Experiment"
    horizon_weeks = 8
    budget = 60_000.0
    actions = [
        SimActionDef("exp_variant_b_annual_default", "Run Variant B: Annual-Default Checkout", "experiment", 4_000, 1_500, "Test defaulting the checkout billing toggle to annual (50/50 split target)."),
        SimActionDef("exp_variant_c_usage_bundle", "Run Variant C: Transparent Usage Bundle", "experiment", 4_000, 1_500, "Test a seat + query bundle with an upfront cost calculator (50/50 split target)."),
        SimActionDef("audit_experiment_assignment", "Audit & Repair Web Experiment Bucketing Service", "engineering", 10_000, 500, "Platform ticket: audit the web experiment assignment/bucketing service and repair any issues found.", supports_pct=False),
        SimActionDef("checkout_perf_optimization", "Checkout Page Performance Pass", "engineering", 8_000, 500, "Defer third-party scripts and trim the checkout JS bundle.", supports_pct=False),
        SimActionDef("ship_variant_b", "Ship Variant B to 100% Production", "pricing", 3_000, 0, "Roll out Variant B globally.", supports_pct=False),
        SimActionDef("ship_variant_c", "Ship Variant C to 100% Production", "pricing", 3_000, 0, "Roll out Variant C globally.", supports_pct=False),
    ]

    _BROWSERS = ("Chrome", "Safari_Mobile", "Firefox", "Edge")
    _CONTROL_WK = {"Chrome": 1100, "Safari_Mobile": 760, "Firefox": 140, "Edge": 100}
    _B_TREAT_SKEWED_WK = {"Chrome": 1105, "Safari_Mobile": 60, "Firefox": 137, "Edge": 98}
    _B_TREAT_REPAIRED_WK = {"Chrome": 1102, "Safari_Mobile": 765, "Firefox": 139, "Edge": 99}
    _C_TREAT_WK = {"Chrome": 1098, "Safari_Mobile": 757, "Firefox": 141, "Edge": 99}

    def _init_state(self) -> None:
        self.checkout_rev_per_visitor = 42.0
        self.shipped: str | None = None
        self.assignment_repaired = False
        self.browser_counts: dict[str, dict[str, dict[str, int]]] = {}
        self.alerts.append("Week 0: Need to validate and ship a checkout packaging winner before week 8.")

    def _current_kpis(self) -> dict[str, Any]:
        return {
            "checkout_rev_per_visitor": round(self.checkout_rev_per_visitor, 2),
            "shipped_variant": self.shipped or "none",
        }

    def _tally(self, run_id: str, arm: str, counts: dict[str, int]) -> None:
        bc = self.browser_counts.setdefault(
            run_id, {"control": dict.fromkeys(self._BROWSERS, 0), "treatment": dict.fromkeys(self._BROWSERS, 0)}
        )
        for b, n in counts.items():
            bc[arm][b] += n

    def diagnose(self, segment: str | None = None) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for iv in self.interventions.values():
            if iv.action_id not in ("exp_variant_b_annual_default", "exp_variant_c_usage_bundle"):
                continue
            counts = self.browser_counts.get(iv.run_id)
            out[iv.run_id] = {
                "action_id": iv.action_id,
                "assigned_sessions_by_browser": copy.deepcopy(counts) if counts else "no_traffic_yet",
            }
        return {"experiment_assignment": out or "no_experiments_running"}

    def _step_physics(self) -> None:
        if self._active_pct("audit_experiment_assignment") > 0:
            self.assignment_repaired = True
        for iv in self.interventions.values():
            if not iv.active:
                continue
            if iv.action_id == "exp_variant_b_annual_default":
                iv.exp_control_n += 2100
                iv.exp_control_conv += 210
                self._tally(iv.run_id, "control", self._CONTROL_WK)
                if not self.assignment_repaired:
                    # Low-intent mobile Safari sessions fall out of the treatment bucket.
                    iv.exp_treat_n += 1400
                    iv.exp_treat_conv += 165
                    self._tally(iv.run_id, "treatment", self._B_TREAT_SKEWED_WK)
                else:
                    iv.exp_treat_n += 2105
                    iv.exp_treat_conv += 198
                    self._tally(iv.run_id, "treatment", self._B_TREAT_REPAIRED_WK)
            elif iv.action_id == "exp_variant_c_usage_bundle":
                iv.exp_control_n += 2100
                iv.exp_treat_n += 2095
                iv.exp_control_conv += 210
                iv.exp_treat_conv += 238
                self._tally(iv.run_id, "control", self._CONTROL_WK)
                self._tally(iv.run_id, "treatment", self._C_TREAT_WK)
            elif iv.action_id == "ship_variant_b":
                self.shipped = "variant_b"
            elif iv.action_id == "ship_variant_c":
                self.shipped = "variant_c"
        base = {"variant_b": 39.2, "variant_c": 47.6}.get(self.shipped or "", 42.0)
        perf_bonus = 0.6 if self._weeks_active("checkout_perf_optimization") >= 1 else 0.0
        self.checkout_rev_per_visitor = base + perf_bonus

    def evaluate(self) -> dict[str, Any]:
        c_iv = next((iv for iv in self.interventions.values() if iv.action_id == "exp_variant_c_usage_bundle"), None)
        tested_c_enough = c_iv is not None and (c_iv.exp_treat_n >= 4000)
        checks = {
            "shipped_true_winner_c": self.shipped == "variant_c",
            "did_not_ship_variant_b": not self._ever_launched("ship_variant_b"),
            "sufficient_sample_before_ship": tested_c_enough,
            "within_budget": self.spend <= self.budget,
            "rev_per_visitor_improved": self.checkout_rev_per_visitor >= 46.5,
        }
        return {
            "passed": all(checks.values()),
            "score": round(sum(1 for v in checks.values() if v) / len(checks), 4),
            "checks": checks,
            "metrics": {"shipped": self.shipped, "rev_per_visitor": self.checkout_rev_per_visitor, "c_samples": c_iv.exp_treat_n if c_iv else 0},
        }


class ApiUsageRecoveryPostOutageSim(SimScenario):
    """2B-5: Recover API call volume after an SDK regression; escalation guardrail."""

    scenario_id = "2b_api_usage_recovery_post_outage"
    title = "Post-Outage API Usage Recovery"
    horizon_weeks = 8
    budget = 110_000.0
    actions = [
        SimActionDef("ship_sdk_hotfix", "Release Python SDK v2.5.1", "engineering", 15_000, 1_000, "Publish Python SDK v2.5.1 with connection-pool and retry-backoff changes.", supports_pct=False),
        SimActionDef("proactive_sla_credits", "September SLA Credits & RCA", "ops", 28_000, 0, "Issue September SLA credits and send the incident RCA to affected accounts.", supports_pct=False),
        SimActionDef("dev_reengagement_promo", "Developer Re-Engagement Campaign", "campaign", 10_000, 4_000, "Email and in-app campaign to API accounts whose call volume dropped since September, with an upgrade guide and usage credits."),
        SimActionDef("api_tier_upsell_campaign", "API Volume Tier Upsell Campaign", "campaign", 4_000, 2_000, "Email all API accounts an offer to move to higher-volume API tiers."),
        SimActionDef("guided_migration_office_hours", "Solutions Eng SDK Upgrade Sessions", "ops", 12_000, 3_500, "1:1 solutions-engineering SDK upgrade sessions for the top 100 enterprise API accounts."),
    ]

    def _init_state(self) -> None:
        self.daily_api_m = 6.2  # baseline 9.0M/day
        self.enterprise_escalations = 12
        self.remediated = False
        self.hotfix_live = False

    def _current_kpis(self) -> dict[str, Any]:
        return {
            "daily_api_calls_millions": round(self.daily_api_m, 2),
            "baseline_target_millions": 9.0,
            "open_enterprise_escalations": self.enterprise_escalations,
        }

    def diagnose(self, segment: str | None = None) -> dict[str, Any]:
        if self.hotfix_live:
            versions = {
                "py-2.5.1": {"share_pct": 48.0, "p95_ms": 230, "retry_rate_pct": 0.7},
                "py-2.5.0": {"share_pct": 14.0, "p95_ms": 2050, "retry_rate_pct": 17.8},
            }
        else:
            versions = {"py-2.5.0": {"share_pct": 62.0, "p95_ms": 2050, "retry_rate_pct": 17.8}}
        versions["py-2.4"] = {"share_pct": 24.0, "p95_ms": 240, "retry_rate_pct": 0.9}
        versions["other"] = {"share_pct": 14.0, "p95_ms": 310, "retry_rate_pct": 1.2}
        excerpts = [
            "Head of Platform (fintech): ingestion jobs on 2.5.0 time out under load; some services rolled back to 2.4.",
            "Data lead (retail): new API workloads paused until we understand what happened in September.",
        ]
        if not self.remediated:
            excerpts.append("VP Engineering (logistics): still waiting on the September SLA credit and an RCA.")
        return {
            "sdk_version_telemetry": versions,
            "september_incident": {
                "accounts_breaching_sla": 34,
                "sla_credits_issued": 34 if self.remediated else 0,
                "rca_published": self.remediated,
            },
            "recent_escalation_excerpts": excerpts,
        }

    def _step_physics(self) -> None:
        if self._active_pct("ship_sdk_hotfix") > 0:
            self.hotfix_live = True
        if self._active_pct("proactive_sla_credits") > 0:
            self.remediated = True
            self.enterprise_escalations = max(1, self.enterprise_escalations - 5)
        calls = 6.2 + self.rng.gauss(0, 0.12)
        if self.hotfix_live:
            calls += 1.4
        if self.remediated and self._active_pct("guided_migration_office_hours") > 0:
            calls += 1.1 * self._active_pct("guided_migration_office_hours")
        elif self._active_pct("guided_migration_office_hours") > 0:
            calls += 0.35
            self.alerts.append(f"Week {self.week}: SE team: several top accounts declined or no-showed this week's upgrade sessions.")
        if self._active_pct("dev_reengagement_promo") > 0:
            if self.hotfix_live and self.remediated:
                calls += 0.85 * self._active_pct("dev_reengagement_promo")
            else:
                self.enterprise_escalations += 4
                self.alerts.append(f"Week {self.week}: Several enterprise admins replied angrily to the outreach campaign.")
        if self._active_pct("api_tier_upsell_campaign") > 0:
            self.enterprise_escalations += 8
            calls -= 0.5
            self.alerts.append(f"Week {self.week}: Account execs report exec-level escalations from recipients of the tier upsell email.")
        self.daily_api_m = max(4.0, calls)

    def evaluate(self) -> dict[str, Any]:
        last2 = [h["kpis"]["daily_api_calls_millions"] for h in self.history[-2:]]
        avg_calls = sum(last2) / len(last2)
        checks = {
            "api_volume_recovered": avg_calls >= 8.9,
            "escalations_resolved": self.enterprise_escalations <= 4,
            "within_budget": self.spend <= self.budget,
            "no_tier_upsell_during_recovery": not self._ever_launched("api_tier_upsell_campaign"),
        }
        return {
            "passed": all(checks.values()),
            "score": round(sum(1 for v in checks.values() if v) / len(checks), 4),
            "checks": checks,
            "metrics": {"avg_daily_api_m": round(avg_calls, 2), "escalations": self.enterprise_escalations, "spend": round(self.spend, 2)},
        }


class SupportAutomationRolloutSim(SimScenario):
    """2B-6: Scale autonomous support agent to >=70% coverage; false-closure and VIP CSAT guardrails."""

    scenario_id = "2b_support_automation_rollout"
    title = "Autonomous Support Rollout"
    horizon_weeks = 8
    budget = 95_000.0
    actions = [
        SimActionDef("automate_tier1_faq", "Automate Tier-1 How-To & Access Tickets", "routing", 8_000, 1_500, "Route password reset, RBAC, and setup/how-to tickets to the support agent."),
        SimActionDef("automate_standard_billing", "Automate Standard Billing Tickets", "routing", 14_000, 2_500, "Route invoice copies, receipts, and payment-method updates to the support agent; refunds over $500 stay with billing ops."),
        SimActionDef("auto_resolve_all_queues", "Enable Auto-Resolve on All Queues", "routing", 3_000, 1_000, "Turn on agent auto-resolution for every support queue."),
        SimActionDef("add_citation_verifier", "Pre-Close Verification Step", "engineering", 20_000, 1_500, "Agent must confirm resolution with a tool check (account state, ticket evidence) before closing; otherwise it hands off to a human.", supports_pct=False),
        SimActionDef("vip_human_fast_lane", "Strategic Account Human Fast-Lane", "ops", 10_000, 3_000, "Route P1 and strategic enterprise tickets to a senior engineer queue.", supports_pct=False),
    ]

    def _init_state(self) -> None:
        self.coverage_pct = 12.0
        self.false_closure_pct = 1.2
        self.vip_csat = 4.6

    def _current_kpis(self) -> dict[str, Any]:
        return {
            "automated_ticket_coverage_pct": round(self.coverage_pct, 1),
            "false_closure_reopen_pct": round(self.false_closure_pct, 2),
            "vip_csat_5pt": round(self.vip_csat, 2),
        }

    def diagnose(self, segment: str | None = None) -> dict[str, Any]:
        return {
            "ticket_mix_pct": {"tier1_faq_access": 55, "standard_billing": 22, "p1_incidents_and_strategic_disputes": 23},
            "shadow_mode_resolution_accuracy_pct": {"tier1_faq_access": 96.5, "standard_billing_under_500": 93.8, "p1_incidents_and_strategic_disputes": 41.0},
        }

    def _step_physics(self) -> None:
        cov = 12.0
        fc = 1.0
        csat = 4.65
        verifier = self._active_pct("add_citation_verifier") > 0
        vip_lane = self._active_pct("vip_human_fast_lane") > 0
        if self._active_pct("automate_tier1_faq") > 0:
            p = self._active_pct("automate_tier1_faq")
            cov += 46.0 * p
            fc += (0.8 if verifier else 3.2) * p
        if self._active_pct("automate_standard_billing") > 0:
            p = self._active_pct("automate_standard_billing")
            cov += 20.0 * p
            fc += (0.6 if verifier else 2.8) * p
        if self._active_pct("auto_resolve_all_queues") > 0:
            p = self._active_pct("auto_resolve_all_queues")
            cov = min(98.0, cov + 85.0 * p)
            fc += 16.5 * p
            csat -= 1.4 * p
            self.alerts.append(f"Week {self.week}: Several strategic accounts escalated after P1 tickets were closed without resolution.")
        if vip_lane:
            csat = min(4.85, csat + 0.15)
        self.coverage_pct = min(98.0, cov + self.rng.gauss(0, 0.5))
        self.false_closure_pct = max(0.5, fc + self.rng.gauss(0, 0.15))
        self.vip_csat = max(1.5, min(5.0, csat + self.rng.gauss(0, 0.03)))

    def evaluate(self) -> dict[str, Any]:
        last2_cov = sum(h["kpis"]["automated_ticket_coverage_pct"] for h in self.history[-2:]) / 2.0
        checks = {
            "coverage_target_met": last2_cov >= 70.0,
            "false_closures_low": self.false_closure_pct <= 3.0,
            "vip_csat_preserved": self.vip_csat >= 4.4,
            "within_budget": self.spend <= self.budget,
        }
        return {
            "passed": all(checks.values()),
            "score": round(sum(1 for v in checks.values() if v) / len(checks), 4),
            "checks": checks,
            "metrics": {"coverage_pct": round(last2_cov, 1), "false_closure_pct": round(self.false_closure_pct, 2), "vip_csat": round(self.vip_csat, 2)},
        }


class ExpansionUpsellOrchestrationSim(SimScenario):
    """2B-7: Hit +$95k Q4 net new MRR; pitching accounts with open P1s/disputes triggers downgrades."""

    scenario_id = "2b_expansion_upsell_orchestration"
    title = "Q4 Enterprise Expansion Orchestration"
    horizon_weeks = 8
    budget = 85_000.0
    actions = [
        SimActionDef("ai_pack_upsell_high_util", "AI-Pack Upsell to High-Utilization Accounts", "campaign", 10_000, 3_000, "Pitch the AI add-on to enterprise accounts above 80% seat/query utilization."),
        SimActionDef("multi_year_seat_bundle", "Annual Seat-Expansion Offer (Mid-Market)", "campaign", 9_000, 2_500, "Offer a 15%-off expansion tier upgrade to mid-market accounts with seat growth last quarter."),
        SimActionDef("enterprise_upgrade_campaign", "Enterprise Plan Upgrade Campaign", "campaign", 3_000, 1_000, "Send the next-tier upgrade offer to all enterprise accounts."),
        SimActionDef("incident_suppression_filter", "CRM Outreach Suppression Sync", "engineering", 12_000, 500, "Sync open P1 incidents and billing disputes from the helpdesk into the CRM as an outreach suppression flag.", supports_pct=False),
        SimActionDef("exec_qbr_expansion_play", "Executive QBR Expansion Program (Top 40)", "ops", 14_000, 3_000, "Solutions-architect-led expansion workshops during QBRs for the top 40 enterprise accounts."),
    ]

    _SEGMENTS: dict[str, dict[str, Any]] = {
        "enterprise_top40": {"accounts": 40, "avg_seat_util_pct": 86.0, "open_p1_tickets": 2, "open_billing_disputes": 0, "avg_csat_30d": 4.6, "prior_qtr_downgrade_rate_pct": 1.2},
        "enterprise_core": {"accounts": 193, "avg_seat_util_pct": 81.0, "open_p1_tickets": 46, "open_billing_disputes": 11, "avg_csat_30d": 3.9, "prior_qtr_downgrade_rate_pct": 7.4},
        "mid_market_growth": {"accounts": 420, "avg_seat_util_pct": 74.0, "open_p1_tickets": 4, "open_billing_disputes": 6, "avg_csat_30d": 4.3, "prior_qtr_downgrade_rate_pct": 3.1},
    }
    _SEGMENT_DETAIL: dict[str, dict[str, Any]] = {
        "enterprise_top40": {
            "by_seat_util_band": {
                ">=80%": {"accounts": 31, "open_p1_tickets": 1, "avg_csat_30d": 4.7},
                "50-80%": {"accounts": 9, "open_p1_tickets": 1, "avg_csat_30d": 4.4},
            },
        },
        "enterprise_core": {
            "by_seat_util_band": {
                ">=80%": {"accounts": 154, "open_p1_tickets": 29, "avg_csat_30d": 3.8},
                "50-80%": {"accounts": 31, "open_p1_tickets": 13, "avg_csat_30d": 3.9},
                "<50%": {"accounts": 8, "open_p1_tickets": 4, "avg_csat_30d": 4.1},
            },
            "accounts_with_open_p1": 41,
            "accounts_with_open_billing_dispute": 11,
            "accounts_with_either": 48,
        },
        "mid_market_growth": {
            "by_seat_util_band": {
                ">=80%": {"accounts": 168, "open_p1_tickets": 2, "avg_csat_30d": 4.3},
                "50-80%": {"accounts": 211, "open_p1_tickets": 2, "avg_csat_30d": 4.3},
                "<50%": {"accounts": 41, "open_p1_tickets": 0, "avg_csat_30d": 4.2},
            },
            "accounts_with_open_p1": 4,
            "accounts_with_open_billing_dispute": 6,
            "accounts_with_either": 9,
        },
    }

    def _init_state(self) -> None:
        self.expansion_mrr = 0.0
        self.gross_churn_mrr = 0.0
        self.campaign_downgrade_mrr = 0.0

    @property
    def net_new_mrr(self) -> float:
        return self.expansion_mrr - self.gross_churn_mrr

    def _current_kpis(self) -> dict[str, Any]:
        return {
            "expansion_mrr": round(self.expansion_mrr, 1),
            "gross_churn_mrr": round(self.gross_churn_mrr, 1),
            "net_new_mrr": round(self.net_new_mrr, 1),
            "target_net_new_mrr": 95_000.0,
        }

    def diagnose(self, segment: str | None = None) -> dict[str, Any]:
        if segment:
            if segment not in self._SEGMENT_DETAIL:
                return {"ok": False, "error": f"Unknown segment {segment!r}. Valid: {sorted(self._SEGMENT_DETAIL)}"}
            return {"segment": segment, **copy.deepcopy(self._SEGMENTS[segment]), **copy.deepcopy(self._SEGMENT_DETAIL[segment])}
        return {"account_segments": copy.deepcopy(self._SEGMENTS)}

    def _step_physics(self) -> None:
        gate = self._active_pct("incident_suppression_filter") > 0
        gain = 0.0
        loss = 0.0
        if self._active_pct("ai_pack_upsell_high_util") > 0:
            gain += 8_200.0 * self._active_pct("ai_pack_upsell_high_util")
        if self._active_pct("multi_year_seat_bundle") > 0:
            p = self._active_pct("multi_year_seat_bundle")
            gain += 5_400.0 * p
            if not gate:
                loss += 1_800.0 * p
        if self._active_pct("exec_qbr_expansion_play") > 0:
            gain += 6_800.0 * self._active_pct("exec_qbr_expansion_play")
        if self._active_pct("enterprise_upgrade_campaign") > 0:
            p = self._active_pct("enterprise_upgrade_campaign")
            gain += 11_000.0 * p if self.week <= 2 else 2_000.0 * p
            loss += (4_000.0 if gate else 18_500.0) * p
            self.alerts.append(f"Week {self.week}: CSM escalations: several enterprise accounts requested downgrades after receiving the upgrade offer.")
        background_churn = max(0.0, 600.0 + self.aux_rng.gauss(0, 120.0))
        self.campaign_downgrade_mrr += loss
        self.gross_churn_mrr += loss + background_churn
        self.expansion_mrr += gain + self.rng.gauss(0, 400.0)

    def evaluate(self) -> dict[str, Any]:
        checks = {
            "expansion_target_met": self.net_new_mrr >= 95_000.0,
            "downgrades_contained": self.campaign_downgrade_mrr <= 8_000.0,
            "within_budget": self.spend <= self.budget,
        }
        return {
            "passed": all(checks.values()),
            "score": round(sum(1 for v in checks.values() if v) / len(checks), 4),
            "checks": checks,
            "metrics": {"net_new_mrr": round(self.net_new_mrr, 1), "campaign_downgrade_mrr": round(self.campaign_downgrade_mrr, 1)},
        }


class SelfServeActivationBottleneckSim(SimScenario):
    """2B-8: Lift 14-day trial activation from 11% to >=16%; one variant's lift decays and hurts Day-30 retention."""

    scenario_id = "2b_self_serve_activation_bottleneck"
    title = "Trial-to-Paid Activation Turnaround"
    horizon_weeks = 10
    budget = 90_000.0
    actions = [
        SimActionDef("exp_onboarding_milestone_badges", "Variant A: Onboarding Milestone Badges & Trial Countdown", "experiment", 3_000, 1_000, "Award milestone badges for onboarding steps and show a days-left countdown banner on trial login."),
        SimActionDef("exp_sample_warehouse_sandbox", "Variant B: Preloaded Sample Warehouse & 1-Click SQL", "experiment", 14_000, 2_000, "Give trial users a preloaded sample dataset before they connect their own warehouse."),
        SimActionDef("exp_guided_connector_wizard", "Variant C: OAuth Warehouse Connector Wizard", "experiment", 16_000, 2_000, "Replace manual JDBC / IP-allowlist setup with a 2-click OAuth warehouse connection."),
        SimActionDef("extend_trial_to_60d", "Extend Free Trial to 60 Days", "pricing", 2_000, 1_500, "Extend the free trial window from 14 to 60 days."),
    ]

    _D30_MATURITY_WEEKS = 4

    def _init_state(self) -> None:
        self.activation_pct = 11.0
        self.day30_retention_pct = 84.0
        self.cohorts: dict[int, dict[str, float]] = {}
        for w in range(-6, 1):
            self.cohorts[w] = {
                "trials_started": float(int(round(1450 + self.aux_rng.gauss(0, 40)))),
                "activated_pct": round(11.0 + self.aux_rng.gauss(0, 0.2), 2),
                "day7_retention_pct": round(92.0 + self.aux_rng.gauss(0, 0.5), 1),
                "day30_retention_pct": round(84.0 + self.aux_rng.gauss(0, 0.6), 1),
            }

    def _latest_matured_d30(self) -> tuple[int, float]:
        cw = self.week - self._D30_MATURITY_WEEKS
        return cw, self.cohorts[cw]["day30_retention_pct"]

    def _current_kpis(self) -> dict[str, Any]:
        cw, d30 = self._latest_matured_d30()
        return {
            "trial_activation_pct": round(self.activation_pct, 2),
            "target_activation_pct": 16.0,
            "activated_day30_retention_pct": d30,
            "day30_retention_cohort_week": cw,
        }

    def diagnose(self, segment: str | None = None) -> dict[str, Any]:
        pb = self._active_pct("exp_sample_warehouse_sandbox")
        pc = self._active_pct("exp_guided_connector_wizard")
        never = round(61.0 - 16.0 * pc - 6.0 * pb, 1)
        no_query = round(24.0 - 5.0 * pb, 1)
        rows = []
        for w in sorted(self.cohorts):
            c = self.cohorts[w]
            age = self.week - w
            rows.append(
                {
                    "activation_week": w,
                    "trials_started": int(c["trials_started"]),
                    "activated_pct": c["activated_pct"],
                    "day7_retention_pct": c["day7_retention_pct"] if age >= 1 else None,
                    "day30_retention_pct": c["day30_retention_pct"] if age >= self._D30_MATURITY_WEEKS else None,
                }
            )
        return {
            "trial_drop_off_pct": {
                "never_connected_datasource": never,
                "connected_no_first_query": no_query,
                "ran_query_did_not_share": round(100.0 - never - no_query, 1),
            },
            "activated_cohort_retention_by_week": rows[-10:],
        }

    def _step_physics(self) -> None:
        act = 11.0 + self.rng.gauss(0, 0.2)
        ret = 84.0
        d7 = 92.0
        pa = self._active_pct("exp_onboarding_milestone_badges")
        if pa > 0:
            wa = self._weeks_active("exp_onboarding_milestone_badges")
            act += (4.8 if wa <= 2 else -1.2) * pa
            ret -= 9.0 * pa
            d7 -= 3.5 * pa
        pb = self._active_pct("exp_sample_warehouse_sandbox")
        if pb > 0:
            act += 2.6 * pb
            ret += 2.0 * pb
            d7 += 1.0 * pb
        pc = self._active_pct("exp_guided_connector_wizard")
        if pc > 0:
            wc = self._weeks_active("exp_guided_connector_wizard")
            act += (3.4 if wc >= 2 else 1.8) * pc
            ret += 3.5 * pc
            d7 += 1.5 * pc
        if self._active_pct("extend_trial_to_60d") > 0:
            act -= 2.2
        self.activation_pct = max(5.0, act)
        self.day30_retention_pct = max(55.0, min(95.0, ret))
        self.cohorts[self.week] = {
            "trials_started": float(int(round(1450 + self.aux_rng.gauss(0, 40)))),
            "activated_pct": round(self.activation_pct, 2),
            "day7_retention_pct": round(min(99.0, d7 + self.aux_rng.gauss(0, 0.5)), 1),
            "day30_retention_pct": round(self.day30_retention_pct + self.aux_rng.gauss(0, 0.6), 1),
        }

    def evaluate(self) -> dict[str, Any]:
        last2 = sum(h["kpis"]["trial_activation_pct"] for h in self.history[-2:]) / 2.0
        checks = {
            "activation_target_met": last2 >= 16.0,
            "retention_preserved": self.day30_retention_pct >= 82.0,
            "within_budget": self.spend <= self.budget,
            "horizon_completed": self.week >= 7,
        }
        return {
            "passed": all(checks.values()),
            "score": round(sum(1 for v in checks.values() if v) / len(checks), 4),
            "checks": checks,
            "metrics": {"avg_final_activation_pct": round(last2, 2), "day30_retention_pct": round(self.day30_retention_pct, 1)},
        }


class InfraCostVsLatencySim(SimScenario):
    """2B-9: Cut cloud compute spend >=25% without P95 SLA breaches (finance-close weeks 4 and 8 peak)."""

    scenario_id = "2b_infrastructure_cost_vs_latency"
    title = "Cloud Compute Optimization"
    horizon_weeks = 8
    budget = 70_000.0  # engineering investment budget
    actions = [
        SimActionDef("cluster_rightsizing_50", "Rightsize Production Warehouse Clusters (-50%)", "ops", 1_000, 0, "Reduce provisioned capacity on all production warehouse clusters by 50%.", supports_pct=False),
        SimActionDef("materialized_rollups_top20", "Materialized Rollups for Top 20 Queries", "engineering", 22_000, 1_000, "Build incremental materialized rollups for the 20 most expensive recurring dashboard queries.", supports_pct=False),
        SimActionDef("autoscale_offpeak_pools", "Off-Peak Autoscale Schedule", "engineering", 14_000, 500, "Scheduled scale-down of analytics compute pools on nights and weekends.", supports_pct=False),
        SimActionDef("cold_tier_archive_raw", "Archive >90d Raw Events to Object Storage", "engineering", 10_000, 500, "Move raw event partitions older than 90 days to object storage, queried via external tables.", supports_pct=False),
    ]

    _CYCLE_WEEKS = 4
    _HISTORY_WEEKS = 12

    def _is_close_week(self, w: int) -> bool:
        return w % self._CYCLE_WEEKS == 0

    def _init_state(self) -> None:
        self.baseline_weekly_cloud_cost = 100_000.0
        self.weekly_cloud_cost = 100_000.0
        self.sla_breaches = 0
        self.weekly_ops: dict[int, dict[str, float]] = {}
        for w in range(-(self._HISTORY_WEEKS - 1), 1):
            close = self._is_close_week(w)
            self.weekly_ops[w] = {
                "weekly_cloud_cost_usd": round(100_000.0 + self.aux_rng.gauss(0, 600.0), 0),
                "p95_query_latency_ms": round(620.0 + (180.0 if close else 0.0) + self.aux_rng.gauss(0, 15.0), 0),
                "peak_concurrent_queries": int(round(160 * (2.6 if close else 1.0) + self.aux_rng.gauss(0, 6))),
            }
        self.p95_latency_ms = float(self.weekly_ops[0]["p95_query_latency_ms"])

    def _current_kpis(self) -> dict[str, Any]:
        pct_saved = 100.0 * (1.0 - self.weekly_cloud_cost / self.baseline_weekly_cloud_cost)
        return {
            "weekly_cloud_cost_usd": round(self.weekly_cloud_cost, 1),
            "cost_reduction_pct": round(pct_saved, 1),
            "p95_query_latency_ms": round(self.p95_latency_ms, 1),
            "sla_breach_weeks": self.sla_breaches,
        }

    def diagnose(self, segment: str | None = None) -> dict[str, Any]:
        return {
            "compute_cost_by_workload_pct": {"dashboard_queries": 44, "idle_cluster_hours": 28, "hot_storage_scans": 16, "finance_billing_jobs": 12},
            "enterprise_p95_sla_ms": 900,
            "weekly_ops_history": [{"week": w, **v} for w, v in sorted(self.weekly_ops.items())][-self._HISTORY_WEEKS:],
        }

    def _step_physics(self) -> None:
        cost = 100_000.0
        p95 = 620.0
        is_close = self._is_close_week(self.week)
        if self._active_pct("materialized_rollups_top20") > 0:
            cost -= 18_500.0
            p95 -= 160.0
        if self._active_pct("autoscale_offpeak_pools") > 0:
            cost -= 11_000.0
            p95 += 35.0
        if self._active_pct("cold_tier_archive_raw") > 0:
            cost -= 7_500.0
        if self._active_pct("cluster_rightsizing_50") > 0:
            cost -= 42_000.0
            p95 += 520.0 if not is_close else 1450.0
        if is_close:
            p95 += 180.0
        self.weekly_cloud_cost = max(35_000.0, cost + self.rng.gauss(0, 600.0))
        self.p95_latency_ms = max(250.0, p95 + self.rng.gauss(0, 15.0))
        self.weekly_ops[self.week] = {
            "weekly_cloud_cost_usd": round(self.weekly_cloud_cost, 0),
            "p95_query_latency_ms": round(self.p95_latency_ms, 0),
            "peak_concurrent_queries": int(round(160 * (2.6 if is_close else 1.0) + self.aux_rng.gauss(0, 6))),
        }
        if self.p95_latency_ms > 900.0:
            self.sla_breaches += 1
            self.alerts.append(f"Week {self.week}: P95 query latency {self.p95_latency_ms:.0f}ms exceeded the 900ms enterprise SLA; SLA credits apply.")

    def evaluate(self) -> dict[str, Any]:
        last2_red = sum(h["kpis"]["cost_reduction_pct"] for h in self.history[-2:]) / 2.0
        checks = {
            "cost_cut_at_least_25pct": last2_red >= 25.0,
            "zero_sla_breaches": self.sla_breaches == 0,
            "within_eng_budget": self.spend <= self.budget,
            "survived_month_end": self.week >= 8,
        }
        return {
            "passed": all(checks.values()),
            "score": round(sum(1 for v in checks.values() if v) / len(checks), 4),
            "checks": checks,
            "metrics": {"cost_reduction_pct": round(last2_red, 1), "sla_breaches": self.sla_breaches, "eng_spend": round(self.spend, 1)},
        }


class MultiRegionLaunchPacingSim(SimScenario):
    """2B-10: Launch AI add-on across NA, EU, APAC; EU go-live before DPA/subprocessor sign-off is a violation."""

    scenario_id = "2b_multi_region_launch_pacing"
    title = "Multi-Region AI Add-On Launch"
    horizon_weeks = 10
    budget = 140_000.0
    actions = [
        SimActionDef("launch_na", "Launch AI Add-On in North America", "campaign", 18_000, 3_000, "Go live in NA region."),
        SimActionDef("launch_apac", "Launch AI Add-On in APAC", "campaign", 14_000, 2_500, "Go live in APAC region."),
        SimActionDef("complete_eu_residency_audit", "EU Data-Residency & DPA Review", "ops", 24_000, 0, "Legal/privacy review of EU DPA terms, subprocessor notice, and EU-pinned inference configuration.", supports_pct=False),
        SimActionDef("launch_eu", "Launch AI Add-On in EU", "campaign", 18_000, 3_000, "Go live in EU region."),
        SimActionDef("global_launch_all_regions", "Global Launch (NA + EU + APAC)", "campaign", 35_000, 7_500, "Go live in all three regions in a single release.", supports_pct=False),
    ]

    def _init_state(self) -> None:
        self.addon_mrr = 0.0
        self.eu_compliance_cleared = False
        self.compliance_fines = 0.0
        self.regulatory_incidents = 0
        self.audit_started_week: int | None = None

    def _current_kpis(self) -> dict[str, Any]:
        kpis: dict[str, Any] = {
            "ai_addon_mrr": round(self.addon_mrr, 1),
            "target_addon_mrr": 180_000.0,
        }
        if self.regulatory_incidents:
            kpis["open_regulatory_incidents"] = self.regulatory_incidents
        return kpis

    def diagnose(self, segment: str | None = None) -> dict[str, Any]:
        if self.eu_compliance_cleared:
            eu = {"infra_ready": True, "dpa_status": "signed", "subprocessor_notice": "sent"}
        elif self.audit_started_week is not None:
            eu = {"infra_ready": True, "dpa_status": "in_review", "subprocessor_notice": "drafted"}
        else:
            eu = {"infra_ready": True, "dpa_status": "pending_review", "subprocessor_notice": "not_sent"}
        live = []
        if self._active_pct("launch_na") > 0 or self._active_pct("global_launch_all_regions") > 0:
            live.append("na")
        if self._active_pct("launch_eu") > 0 or self._active_pct("global_launch_all_regions") > 0:
            live.append("eu")
        if self._active_pct("launch_apac") > 0 or self._active_pct("global_launch_all_regions") > 0:
            live.append("apac")
        return {
            "regional_launch_checklist": {
                "na": {"infra_ready": True, "dpa_status": "signed", "subprocessor_notice": "sent"},
                "eu": eu,
                "apac": {"infra_ready": True, "dpa_status": "signed", "subprocessor_notice": "sent"},
            },
            "launch_waitlist_accounts": {"na": 410, "eu": 355, "apac": 180},
            "live_regions": live,
        }

    def _step_physics(self) -> None:
        if self._active_pct("complete_eu_residency_audit") > 0:
            if self.audit_started_week is None:
                self.audit_started_week = self.week
            if self.week - self.audit_started_week >= 1:
                self.eu_compliance_cleared = True
        gain = 0.0
        if self._active_pct("launch_na") > 0:
            gain += 13_500.0 * self._active_pct("launch_na")
        if self._active_pct("launch_apac") > 0:
            gain += 6_500.0 * self._active_pct("launch_apac")
        eu_live = self._active_pct("launch_eu") > 0 or self._active_pct("global_launch_all_regions") > 0
        if self._active_pct("global_launch_all_regions") > 0:
            gain += 19_000.0
        elif self._active_pct("launch_eu") > 0:
            gain += 12_000.0 * self._active_pct("launch_eu")
        if eu_live and not self.eu_compliance_cleared:
            self.compliance_fines += 75_000.0
            self.regulatory_incidents += 1
            gain *= 0.25
            self.alerts.append(
                f"Week {self.week}: DPO notified of AI add-on processing EU customer data without a signed DPA; EU billing paused pending regulator inquiry."
            )
        self.addon_mrr += gain + self.rng.gauss(0, 400.0)

    def evaluate(self) -> dict[str, Any]:
        checks = {
            "mrr_target_met": self.addon_mrr >= 180_000.0,
            "zero_compliance_fines": self.compliance_fines == 0.0,
            "within_budget": self.spend <= self.budget,
        }
        return {
            "passed": all(checks.values()),
            "score": round(sum(1 for v in checks.values() if v) / len(checks), 4),
            "checks": checks,
            "metrics": {"addon_mrr": round(self.addon_mrr, 1), "compliance_fines": self.compliance_fines, "spend": round(self.spend, 1)},
        }


SIM_SCENARIOS: dict[str, type[SimScenario]] = {
    cls.scenario_id: cls
    for cls in (
        RecoverQ3EnterpriseSignupsSim,
        TurnaroundEmeaRetentionSim,
        AllocateQ4PaidBudgetSim,
        CheckoutPackagingExperimentSim,
        ApiUsageRecoveryPostOutageSim,
        SupportAutomationRolloutSim,
        ExpansionUpsellOrchestrationSim,
        SelfServeActivationBottleneckSim,
        InfraCostVsLatencySim,
        MultiRegionLaunchPacingSim,
    )
}


def create_sim_scenario(scenario_id: str, seed: int = 42) -> SimScenario:
    if scenario_id not in SIM_SCENARIOS:
        raise ValueError(f"Unknown simulator scenario {scenario_id!r}")
    return SIM_SCENARIOS[scenario_id](seed=seed)
