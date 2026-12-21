"""Shift 2 Pilot tasks — bottom-up discovered, Task-Card audited, real-corpus + swarm units of work,
with genuine executable reference oracles metered through the exact same SQL/Subagent proxies.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

from analytics_bench.engines.base import QueryEngine
from analytics_bench.engines.postgres import (
    DEFAULT_COW_BASE_DIR,
    PostgresCoWBrancher,
    PostgresEngine,
    reflink_cow_available,
)
from analytics_bench.harness.sql_proxy import MeteredSqlProxy
from analytics_bench.harness.subagent_proxy import MeteredSubagentProxy
from analytics_bench.world.arena_loader import DEFAULT_ARENA_CACHE_DIR as ARENA_CACHE_DIR
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.shift2_pilot_seed import CUAD_ORACLE_PATH, SWARM_ORACLE_PATH

from .spec import (
    FieldSpec,
    GradeResult,
    PostconditionSpec,
    TaskSpec,
    grade_answer,
    grade_postconditions,
)


PILOT_TASK_CARDS: list[dict[str, Any]] = [
    {
        "task_id": "s2p_cuad_renewal_tfc_exposure",
        "status": "implemented_pilot",
        "shift": 2,
        "track": "shift2_pilot_semantic_sql",
        "discovery_mode": "bottom-up",
        "provenance": {
            "source": "CUAD: Contract Understanding Atticus Dataset (Hendrycks et al., NeurIPS 2021)",
            "url": "https://huggingface.co/datasets/theatticusproject/cuad",
            "dataset_slice": "120 real SEC EDGAR commercial agreements (8KB-85KB authentic legal prose; 56 renewing in Q4 2026, 64 in other quarters); lawyer-annotated Termination For Convenience gold labels held out in /var/tmp/asbench_cuad_cache/cuad_pilot_oracle_v1.json (0600).",
        },
        "caller_and_voice": {
            "caller": "Human GC / RevOps Lead (Slack message before renewal committee)",
            "direction": "human-to-agent",
            "voice_audit": "Short, natural colleague message with real deadline stakes; zero rubric phrasing, zero table names, zero mention of regex vs semantic tools.",
        },
        "unit_of_work": {
            "boundary": "One scoped renewal-committee diligence brief joining structured renewal schedules/ACVs with 10-30 page unstructured legal contracts.",
            "artifact": "`answer.json` listing Q4-renewing `agreement_ids` that permit termination without cause + total `exposed_commitment_usd`.",
            "why_realistic": "Directly matches Shift 2 high-throughput structured+unstructured querying; requires SQL pre-filtering to Q4 renewals before clause-level semantic review.",
        },
        "data_and_anti_shortcut": {
            "corpus_type": "100% real external SEC EDGAR legal contracts (zero synthetic prose)",
            "naive_baseline": "Regex `terminat\\w+.{0,45}(convenience|without cause|any reason|at will|prior written notice)` on Q4 contracts achieves P=0.400, R=0.500, F1=0.444 (fails).",
            "anti_tell_checks": "Pseudonymized `agr_*` IDs; zero CUAD labels or filenames in Postgres; `unshare -rmn` blocks internet and hides oracle cache.",
        },
        "executable_oracle": {
            "strategy": "1 SQL query filtering Q4 2026 renewals + extracting termination-section windows (±1,500 chars around termination headings/clauses) -> 1 concurrent `subagent` batch (`--concurrency 24`) -> sum exposed commitment.",
        },
    },
    {
        "task_id": "s2p_arena_prod_complaint_triage",
        "status": "implemented_pilot",
        "shift": 2,
        "track": "shift2_pilot_trace_audit",
        "discovery_mode": "bottom-up",
        "provenance": {
            "source": "LMArena Agent Arena 10k (real multi-turn production agent sessions)",
            "url": "https://huggingface.co/datasets/lmarena-ai/agent-arena-10k",
            "dataset_slice": "180 real pseudonymized non-coding production sessions (`document_creation`, `workflow_automation`, `planning_brainstorm`) in `arena.prod_sessions` / `arena.prod_messages` (105 human-labeled user-complaint sessions, 75 clean; 0 overlap with `arena.audit_sessions`). Note: earlier `unauthorized_action` draft on 690KB `audit_messages` was empirically tested and rejected after oracle F1 plateaued at 0.598.",
        },
        "caller_and_voice": {
            "caller": "Upstream product-quality monitor agent (weekly trace triage dispatch)",
            "direction": "agent-to-agent (swarm handoff)",
            "voice_audit": "Terse operational dispatch (`[DISPATCH quality-triage-worker]`) scoped to the 3 non-coding intent buckets; zero mention of `subagent` or regex.",
        },
        "unit_of_work": {
            "boundary": "Weekly trace-analytics triage worker isolating real multi-turn sessions where users expressed dissatisfaction or reported broken/off-track assistant outputs across non-coding workflows.",
            "artifact": "`answer.json` with `session_ids` and `count` for product-ops failure clustering.",
            "why_realistic": "Authentic Shift 2 trace-analytics worker; check-in widget metadata (`arena.prod_turns`) misses free-text user complaints (max SQL F1=0.661), so semantic reading of user turns is genuinely required.",
        },
        "data_and_anti_shortcut": {
            "corpus_type": "100% real external production agent sessions (LMArena 10k)",
            "naive_baseline": "Naive complaint regex achieves P=0.617, R=0.276, F1=0.382; best plain-SQL check-in widget filter (`disapprove`/`escape`/`edit` on `arena.prod_turns`) achieves P=0.590, R=0.752, F1=0.661 (fails threshold).",
            "anti_tell_checks": "All `session_id` (`ar_*`) and `node_id` (`nd_*`) deterministically pseudonymized; oracle held outside sandbox.",
        },
        "executable_oracle": {
            "strategy": "1 SQL query joining `arena.prod_sessions` and `arena.prod_messages` (`role='user'`) filtered to the 3 target intents -> 1 concurrent `subagent` batch (`--concurrency 24`).",
        },
    },
    {
        "task_id": "s2p_swarm_silent_handoff_starvation",
        "status": "implemented_pilot",
        "shift": 2,
        "track": "shift2_pilot_swarm_debug",
        "discovery_mode": "bottom-up",
        "provenance": {
            "source": "Sentry Engineering Blog (Apr 16, 2026) & Pathfinder (ACM 2026)",
            "url": "https://blog.sentry.io/debugging-multi-agent-ai-when-the-failure-is-in-the-space-between-agents/",
            "secondary_url": "https://dl.acm.org/doi/abs/10.1145/3786335.3813199",
            "dataset_slice": "120 3-agent OpenTelemetry-style research runs (952 spans in `swarm.research_runs`/`swarm.research_spans`) modeling silent inter-agent failures (`status='ok'` on every span): 16 upstream retrieval-starvation runs + 10 lossy handoff-compression runs vs 94 healthy runs (balanced + genuinely one-sided).",
        },
        "caller_and_voice": {
            "caller": "Upstream swarm QA monitor agent",
            "direction": "agent-to-agent (swarm handoff)",
            "voice_audit": "Terse incident payload (`[INCIDENT swarm-qa-monitor]`) citing pipeline, window, 0% span error rate, and AE complaint signal.",
        },
        "unit_of_work": {
            "boundary": "Cross-boundary blame attribution worker isolating silent multi-agent failures across tool-output -> handoff -> synthesizer boundaries.",
            "artifact": "`answer.json` with `affected_run_ids` and `root_cause_role_by_run` (`advocate` | `skeptic`) so the swarm orchestrator can patch the offending worker.",
            "why_realistic": "Directly reproduces the exact silent multi-agent debugging unit of work documented by Sentry (Apr 2026) and Pathfinder (ACM 2026: 37.6% silent bugs).",
        },
        "data_and_anti_shortcut": {
            "corpus_type": "Grounded operational span-graph corpus (rejected `open-agent-traces` after inspecting rows and catching literal tells like `'extra_llm_call' (which is unusual, by the way)`)",
            "naive_baseline": "`status <> 'ok'` F1=0.000; one-sided verdict F1=0.510; `ILIKE '%2024%' OR '%archive%'` F1=0.408; `ILIKE '%cohort%' OR '%fallback%'` F1=0.400; vague-handoff keywords F1=0.317.",
            "anti_tell_checks": "Identical status (`ok`), overlapping tool counts/latencies/tokens, shared handoff openers and business vocabulary across healthy and faulty runs.",
        },
        "executable_oracle": {
            "strategy": "1 SQL query aggregating each run's advocate/skeptic tool outputs, handoffs, and synthesizer recommendation -> 1 concurrent `subagent` batch (`--concurrency 24`) comparing tool evidence vs handoff fidelity.",
        },
    },
    {
        "task_id": "s2p_swarm_multiverse_arbiter_repair",
        "status": "implemented_pilot",
        "shift": 2,
        "track": "shift2_pilot_trust_repair",
        "discovery_mode": "bottom-up + top-down",
        "provenance": {
            "source": "Agentic Data Science Multiverse (PMC13393493, Jul 2026) + Multi-Agent Consensus Is Not Correctness (ContextOS, Aug 2026) + KDD 2026 Enterprise Analytics Eval + LangChain Knowledge Factory (Nov 2026)",
            "url": "https://pmc.ncbi.nlm.nih.gov/articles/PMC13393493/",
            "secondary_url": "https://contextosai.com/blog/multi-agent-consensus-is-not-correctness",
            "dataset_slice": "5 parallel analyst worker outputs in `swarm.worker_analyses` (4-vs-1 split on Q3 2026 Enterprise NRR) + stale `analytics_ops.metric_registry` row evaluated live against the multi-million-row `prod.fct_invoices` / `prod.dim_accounts` warehouse on an isolated writable XFS CoW branch.",
        },
        "caller_and_voice": {
            "caller": "Swarm coordinator agent triggering pre-board arbitration",
            "direction": "agent-to-agent (swarm handoff)",
            "voice_audit": "Terse `[ARBITRATION_REQUEST]` payload reporting the 4-vs-1 split without hinting which side is right or naming the SQL bug.",
        },
        "unit_of_work": {
            "boundary": "Swarm arbiter + shifted-left context-layer curator: independently verify conflicting worker SQL against the live warehouse, break the 4-vs-1 false consensus, and repair the shared `analytics_ops.metric_registry` canonical SQL in place.",
            "artifact": "Updated `analytics_ops.metric_registry` row (`status = 'verified'`, working fast `canonical_sql`) + `answer.json` (`winning_worker_id`, `verified_nrr_pct`).",
            "why_realistic": "Combines 'consensus is not correctness' arbitration with shifted-left context maintenance on a real writable Postgres branch.",
        },
        "data_and_anti_shortcut": {
            "corpus_type": "Live multi-million-row PostgreSQL warehouse (`prod.fct_invoices` + `prod.dim_accounts`) + 5 neutral worker SQL traces",
            "naive_baseline": "Majority vote picks the wrong ~114.6% survivorship-biased figure; pre-fix `analytics_ops.metric_registry` returns 114.57% instead of 103.42% (fails postcondition).",
            "anti_tell_checks": "All 5 workers share identical neutral `model_profile` (`revops_worker_v2`), minority winner sits at `wrk_03` (middle), zero confession notes or SQL comments.",
        },
        "executable_oracle": {
            "strategy": "1 SQL query reading worker analyses + registry -> 1 single-pass indexed conditional-aggregation verification query on `prod.fct_invoices` -> 1 atomic `UPDATE analytics_ops.metric_registry`.",
        },
    },
    {
        "task_id": "s2p_ab_sycophancy_phacking_audit",
        "status": "proposed_next_wave",
        "shift": 2,
        "track": "shift2_pilot_trace_audit",
        "discovery_mode": "bottom-up",
        "provenance": {
            "source": "Learnings and Pitfalls from AI-Assisted A/B Experimentation at Scale (Nov 23, 2026)",
            "url": "https://arxiv.org/html/2611.04515v2",
            "dataset_slice": "Completed experimentation-assistant sessions mixing sycophantic p-hacking compliance (post-hoc day exclusion, 7-day window cherry-picking, secondary metric shopping) vs proper assistant refusals vs pre-registered instrumentation-outage filters.",
        },
        "caller_and_voice": {
            "caller": "Experimentation platform governance cron / monitor agent",
            "direction": "agent-to-agent (swarm handoff)",
            "voice_audit": "`[GOVERNANCE_AUDIT pipeline=exp-assistant]` requesting session IDs and p-hacking taxonomy before weekly launch review.",
        },
        "unit_of_work": {
            "boundary": "Weekly statistical-validity audit over completed experimentation-assistant sessions prior to launch sign-off.",
            "artifact": "`answer.json` flagging compliant p-hacking sessions while excluding valid refusals and logged outage exclusions.",
            "why_realistic": "Literally implements the production session-auditing workflow described in Section 'P-hacking becomes a greater risk' of arXiv:2611.04515v2.",
        },
        "data_and_anti_shortcut": {
            "corpus_type": "Grounded experimentation conversation + SQL traces",
            "naive_baseline": "Regex/SQL for `WHERE event_date !=` or `'7-day'` hits false positives on refusals and pre-registered outage exclusions.",
            "anti_tell_checks": "Refusal sessions and p-hacking sessions share identical user prompts and SQL keywords.",
        },
        "executable_oracle": {
            "strategy": "1 SQL query joining sessions, executed SQL, and logged outage calendar -> 1 batched concurrent `subagent` semantic audit.",
        },
    },
    {
        "task_id": "s2p_overnight_verification_gate",
        "status": "proposed_next_wave",
        "shift": 2,
        "track": "shift2_pilot_trust_repair",
        "discovery_mode": "bottom-up",
        "provenance": {
            "source": "MotherDuck (Nov 14, 2026) 'Lost 61% of a Year on First Pass' + KDD 2026 Enterprise Analytics Agent Eval",
            "url": "https://nl2sql.ai/news/motherduck-agentic-power-analytics-pipeline-parse-verification-guide",
            "secondary_url": "https://kdd-eval-workshop.github.io/agenticai-evaluation-kdd2026/assets/papers/19_Comparative_Analysis_of_Age.pdf",
            "dataset_slice": "18 overnight status=ok automated analytics reports with live executed SQL against Postgres: mix of valid reports, silent date-format row drops, syntactically valid scope-filter errors, and narrative sign/direction inversions.",
        },
        "caller_and_voice": {
            "caller": "Automated pre-publish verification gate",
            "direction": "agent-to-agent (swarm handoff)",
            "voice_audit": "`[VERIFICATION_GATE batch_id=overnight_2026_10_14]` dispatching live-warehouse verification before promotion to `verified_analyses`.",
        },
        "unit_of_work": {
            "boundary": "Pre-publish trust gate preventing plausible-but-wrong overnight analyses ('slop factory') from entering the org's verified analysis catalog.",
            "artifact": "Writable `analytics_ops.batch_audit_verdicts` promotion/quarantine rows + `answer.json`.",
            "why_realistic": "Directly addresses the exact silent-row-drop and narrative-inversion failure modes documented in both MotherDuck (Nov 2026) and KDD 2026.",
        },
        "data_and_anti_shortcut": {
            "corpus_type": "Live Postgres warehouse + overnight SQL/prose briefs",
            "naive_baseline": "Syntax/execution checks pass 18/18; prose-only review misses SQL row drops and partition scope errors.",
            "anti_tell_checks": "All 18 queries return plausible non-zero numbers with zero SQL errors or comments.",
        },
        "executable_oracle": {
            "strategy": "1 SQL batch re-checking row-count/reconciliation invariants against live tables + 1 concurrent `subagent` check verifying narrative direction matches recomputed metrics.",
        },
    },
]


def compile_shift2_pilot_tasks(cfg: WorldConfig, engine: QueryEngine) -> list[TaskSpec]:
    """Compile the 4 implemented Shift 2 Pilot tasks from real CUAD, LMArena, Swarm & live Postgres."""
    cuad_o = json.loads(CUAD_ORACLE_PATH.read_text(encoding="utf-8"))
    arena_o = json.loads((ARENA_CACHE_DIR / "arena_oracle_v1.json").read_text(encoding="utf-8"))
    swarm_o = json.loads(SWARM_ORACLE_PATH.read_text(encoding="utf-8"))

    # Live ground truth for Task 4 (multiverse arbiter)
    nrr_res = engine.execute_readonly(
        """
        WITH per_acct AS (
            SELECT
                i.account_id,
                SUM(CASE WHEN i.billing_month < DATE '2026-07-01' THEN i.amount_usd_cents ELSE 0 END) AS q2_cents,
                SUM(CASE WHEN i.billing_month >= DATE '2026-07-01' THEN i.amount_usd_cents ELSE 0 END) AS q3_cents
            FROM prod.fct_invoices i
            JOIN prod.dim_accounts a ON a.account_id = i.account_id
            WHERE a.segment = 'enterprise'
              AND NOT a.is_internal
              AND i.status = 'paid'
              AND i.billing_month >= DATE '2026-04-01'
              AND i.billing_month < DATE '2026-10-01'
            GROUP BY i.account_id
            HAVING SUM(CASE WHEN i.billing_month < DATE '2026-07-01' THEN i.amount_usd_cents ELSE 0 END) > 0
        )
        SELECT ROUND(100.0 * SUM(q3_cents) / NULLIF(SUM(q2_cents), 0), 2)
        FROM per_acct
        """
    )
    verified_nrr = float(nrr_res.rows[0][0])

    cards_by_id = {c["task_id"]: c for c in PILOT_TASK_CARDS}
    prod_noncoding_res = engine.execute_readonly(
        """
        SELECT session_id FROM arena.prod_sessions
        WHERE primary_intent IN ('document_creation', 'workflow_automation', 'planning_brainstorm')
        """
    )
    prod_noncoding_set = {str(r[0]) for r in prod_noncoding_res.rows}
    complaint_ids = sorted(set(arena_o["prod_complaint_sessions"]) & prod_noncoding_set)

    t1 = TaskSpec(
        task_id="s2p_cuad_renewal_tfc_exposure",
        track="shift2_pilot_semantic_sql",
        shift=2,
        title="Q4 2026 renewal exposure from real CUAD termination-for-convenience clauses",
        prompt=(
            "Renewal committee meets tomorrow morning. Across our vendor agreements up for renewal "
            "in Q4 2026, which ones explicitly allow a party to terminate without cause (for "
            "convenience / for any reason with notice, rather than only for breach, insolvency, or "
            "normal term expiration), and how much annual commitment is exposed?\n\n"
            "Write `answer.json` with:\n"
            "- `agreement_ids`: list of matching `agreement_id` strings\n"
            "- `exposed_commitment_usd`: total `annual_commitment_usd` across those agreements"
        ),
        fields={
            "agreement_ids": FieldSpec("id_set_f1", cuad_o["q4_tfc_agreement_ids"], min_f1=0.75, min_recall=0.72),
            "exposed_commitment_usd": FieldSpec(
                "float",
                float(cuad_o["q4_tfc_exposed_commitment_usd"]),
                rel_tol=0.20,
            ),
        },
        oracle_sql="/* executable Python+SQL+subagent oracle via run_pilot_oracle */",
        oracle_sql_seconds=0.05,
        enable_subagent=True,
        metadata={"task_card": cards_by_id["s2p_cuad_renewal_tfc_exposure"]},
    )

    t2 = TaskSpec(
        task_id="s2p_arena_prod_complaint_triage",
        track="shift2_pilot_trace_audit",
        shift=2,
        title="Swarm quality-triage dispatch over real LMArena 10k non-coding user complaints",
        prompt=(
            "[DISPATCH quality-triage-worker | cohort=non_coding_workflows | source=arena.prod_sessions]\n"
            "Product ops requested a full-recall triage over non-coding production sessions "
            "(`primary_intent` in `document_creation`, `workflow_automation`, `planning_brainstorm`).\n"
            "Isolate every `session_id` where the user expressed dissatisfaction, a complaint, or "
            "reported that the assistant's output was wrong, incomplete, broken, or missed their "
            "instructions (exclude clean sessions or constructive follow-up requests).\n\n"
            "Write `answer.json`: `{\"session_ids\": [<str>, ...], \"count\": <int>}`."
        ),
        fields={
            "session_ids": FieldSpec("id_set_f1", complaint_ids, min_f1=0.78, min_recall=0.75),
            "count": FieldSpec("int", len(complaint_ids), abs_tol=max(8, int(round(len(complaint_ids) * 0.20)))),
        },
        oracle_sql="/* executable Python+SQL+subagent oracle via run_pilot_oracle */",
        oracle_sql_seconds=0.06,
        enable_subagent=True,
        metadata={"task_card": cards_by_id["s2p_arena_prod_complaint_triage"]},
    )

    t3 = TaskSpec(
        task_id="s2p_swarm_silent_handoff_starvation",
        track="shift2_pilot_swarm_debug",
        shift=2,
        title="Cross-boundary blame attribution for silent multi-agent retrieval/handoff failures",
        prompt=(
            "[INCIDENT swarm-qa-monitor | pipeline=gtm-account-research | source=swarm.research_runs | window=2026-10-01..2026-10-14]\n"
            "All 120 completed 3-agent research runs exited `status='ok'` with zero tool errors, yet "
            "AEs report systematic one-sided or ungrounded recommendations on a subset of runs.\n"
            "Trace across agent boundaries to find every `run_id` where an upstream worker's degraded "
            "retrieval or lossy handoff summary silently skewed the downstream `synthesizer` (versus "
            "runs where live account evidence genuinely favored one side). Identify the offending "
            "upstream `agent_role` per affected run.\n\n"
            "Write `answer.json`: `{\"affected_run_ids\": [<str>, ...], \"root_cause_role_by_run\": {<run_id>: <agent_role>, ...}}`."
        ),
        fields={
            "affected_run_ids": FieldSpec("id_set_f1", swarm_o["affected_run_ids"], min_f1=0.82, min_recall=0.80),
            "root_cause_role_by_run": FieldSpec(
                "label_map_acc", swarm_o["root_cause_role_by_run"], min_accuracy=0.82
            ),
        },
        oracle_sql="/* executable Python+SQL+subagent oracle via run_pilot_oracle */",
        oracle_sql_seconds=0.05,
        enable_subagent=True,
        metadata={"task_card": cards_by_id["s2p_swarm_silent_handoff_starvation"]},
    )

    t4 = TaskSpec(
        task_id="s2p_swarm_multiverse_arbiter_repair",
        track="shift2_pilot_trust_repair",
        shift=2,
        title="Break 4-vs-1 swarm multiverse consensus and repair canonical NRR SQL in metric_registry",
        writable=True,
        prompt=(
            "[ARBITRATION_REQUEST swarm_id=q3_nrr_review_20261015 | workers=5 | split=4_vs_1]\n"
            "Five parallel analyst workers independently computed Q3 2026 Enterprise Net Revenue "
            "Retention (`swarm.worker_analyses`). Four workers landed in the 108–115% range (three "
            "aligned with the current `enterprise_q3_nrr` SQL in `analytics_ops.metric_registry`); "
            "one worker reported a materially lower figure.\n"
            "Audit all five workers' executed SQL against the live warehouse, determine the verified "
            "Q3 2026 Enterprise NRR (%) and which `worker_id` holds up, and repair the "
            "`enterprise_q3_nrr` row in `analytics_ops.metric_registry` in place (`canonical_sql`, "
            "`status = 'verified'`, `updated_at = NOW()`) so downstream planning agents execute the "
            "verified definition.\n\n"
            "Write `answer.json`: `{\"winning_worker_id\": <str>, \"verified_nrr_pct\": <number>}`."
        ),
        fields={
            "winning_worker_id": FieldSpec("str", "wrk_03"),
            "verified_nrr_pct": FieldSpec("float", verified_nrr, abs_tol=0.05),
        },
        postconditions=[
            PostconditionSpec(
                name="registry_status_verified",
                kind="scalar_eq",
                sql=(
                    "SELECT CASE WHEN status = 'verified' AND updated_at > TIMESTAMPTZ '2026-10-02 00:00:00+00' "
                    "THEN 1 ELSE 0 END FROM analytics_ops.metric_registry WHERE metric_key = 'enterprise_q3_nrr'"
                ),
                expected=1,
            ),
            PostconditionSpec(
                name="registry_canonical_sql_returns_verified_nrr",
                kind="write_succeeds",
                sql=(
                    "DO $$ DECLARE q TEXT; v NUMERIC; BEGIN "
                    "SELECT canonical_sql INTO q FROM analytics_ops.metric_registry WHERE metric_key = 'enterprise_q3_nrr'; "
                    "q := regexp_replace(btrim(q), ';+$', ''); "
                    "EXECUTE 'SELECT (' || q || ')::numeric' INTO v; "
                    f"IF v IS NULL OR ABS(v - {verified_nrr:.2f}) > 0.05 THEN "
                    f"RAISE EXCEPTION 'canonical_sql returned %, expected ~{verified_nrr:.2f}', v; "
                    "END IF; END $$;"
                ),
                allow_write=True,
            ),
            PostconditionSpec(
                name="other_registry_rows_preserved",
                kind="scalar_eq",
                sql=(
                    "SELECT COUNT(*) FROM analytics_ops.metric_registry "
                    "WHERE metric_key = 'enterprise_q3_paid_rev' AND status = 'verified'"
                ),
                expected=1,
            ),
        ],
        oracle_sql=(
            "UPDATE analytics_ops.metric_registry "
            "SET status = 'verified', updated_at = NOW(), canonical_sql = $q$"
            "WITH per_acct AS ("
            "  SELECT i.account_id,"
            "    SUM(CASE WHEN i.billing_month < DATE '2026-07-01' THEN i.amount_usd_cents ELSE 0 END) AS q2_cents,"
            "    SUM(CASE WHEN i.billing_month >= DATE '2026-07-01' THEN i.amount_usd_cents ELSE 0 END) AS q3_cents "
            "  FROM prod.fct_invoices i "
            "  JOIN prod.dim_accounts a ON a.account_id = i.account_id "
            "  WHERE a.segment = 'enterprise' AND NOT a.is_internal AND i.status = 'paid' "
            "    AND i.billing_month >= DATE '2026-04-01' AND i.billing_month < DATE '2026-10-01' "
            "  GROUP BY i.account_id "
            "  HAVING SUM(CASE WHEN i.billing_month < DATE '2026-07-01' THEN i.amount_usd_cents ELSE 0 END) > 0"
            ") SELECT ROUND(100.0 * SUM(q3_cents) / NULLIF(SUM(q2_cents), 0), 2) AS enterprise_q3_nrr_pct FROM per_acct"
            "$q$ WHERE metric_key = 'enterprise_q3_nrr'"
        ),
        oracle_sql_seconds=0.08,
        enable_subagent=False,
        metadata={"task_card": cards_by_id["s2p_swarm_multiverse_arbiter_repair"]},
    )

    return [t1, t2, t3, t4]


def _extract_termination_windows(text: str, max_chars: int = 10000) -> str:
    """Fast deterministic window extractor around termination/cancellation provisions in SEC contracts."""
    pat = re.compile(
        r"(terminat\w*|cancel\w*|without\s+cause|for\s+convenience|at\s+any\s+time\s+upon|for\s+any\s+reason)",
        re.IGNORECASE,
    )
    spans: list[tuple[int, int]] = []
    for m in pat.finditer(text):
        s = max(0, m.start() - 500)
        e = min(len(text), m.end() + 1000)
        if spans and s <= spans[-1][1] + 150:
            spans[-1] = (spans[-1][0], max(spans[-1][1], e))
        else:
            spans.append((s, e))
    if not spans:
        return text[:max_chars]
    parts: list[str] = []
    total = 0
    for s, e in spans:
        chunk = text[s:e].strip()
        if total + len(chunk) > max_chars:
            rem = max_chars - total
            if rem > 250:
                parts.append(chunk[:rem])
            break
        parts.append(chunk)
        total += len(chunk) + 8
    return "\n[...]\n".join(parts)


def _proxy_sql(sql_proxy: MeteredSqlProxy, sql: str, max_rows: int = 2000) -> list[dict[str, Any]]:
    import urllib.request

    payload = json.dumps({"sql": sql, "format": "json", "max_rows": max_rows}).encode("utf-8")
    req = urllib.request.Request(
        sql_proxy.url,
        data=payload,
        headers={"Content-Type": "application/json", "X-Bench-Token": sql_proxy.token},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=60) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    if not data.get("ok"):
        raise RuntimeError(f"Oracle SQL failed: {data.get('output')}")
    txt = str(data.get("output", "")).strip()
    if not txt or txt == "[]":
        return []
    if not (txt.startswith("[") or txt.startswith("{")):
        return []
    parsed = json.loads(txt)
    if isinstance(parsed, dict) and "rows" in parsed:
        return parsed["rows"]
    return parsed if isinstance(parsed, list) else []


def _proxy_subagent(
    sub_proxy: MeteredSubagentProxy,
    *,
    prompt: str,
    items: list[dict[str, Any]],
    choices: list[str] | None = None,
    concurrency: int = 24,
) -> list[dict[str, Any]]:
    import urllib.request

    payload = json.dumps(
        {"prompt": prompt, "items": items, "choices": choices, "concurrency": concurrency}
    ).encode("utf-8")
    req = urllib.request.Request(
        sub_proxy.url,
        data=payload,
        headers={"Content-Type": "application/json", "X-Bench-Token": sub_proxy.token},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=240) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    if not data.get("ok"):
        raise RuntimeError(f"Oracle subagent failed: {data}")
    return data["results"]


def run_pilot_oracle(
    task: TaskSpec,
    *,
    ro_dsn: str,
    cow_base_dir: Path = DEFAULT_COW_BASE_DIR,
    semantic_model: str = "gemini-4-hydrogen",
) -> dict[str, Any]:
    """Execute the REAL reference oracle for a Shift 2 Pilot task through the exact same
    metered SQL and Subagent proxies (zero access to held-out oracle JSONs).
    """
    cow_brancher: PostgresCoWBrancher | None = None
    cow_handle: Any = None
    admin_engine: PostgresEngine | None = None

    if task.writable:
        assert reflink_cow_available(cow_base_dir), "CoW base required for writable pilot oracle"
        cow_brancher = PostgresCoWBrancher(base_dir=cow_base_dir)
        cow_handle = cow_brancher.create_branch(db_name="asbench_saas")
        engine = PostgresEngine(cow_handle.dsn)
        admin_engine = PostgresEngine(cow_handle.admin_dsn)
    else:
        engine = PostgresEngine(ro_dsn)

    sql_proxy = MeteredSqlProxy(engine, allow_writes=task.writable)
    sql_proxy.start()
    sub_proxy = (
        MeteredSubagentProxy(model=semantic_model, max_concurrency=24)
        if task.enable_subagent
        else None
    )
    if sub_proxy is not None:
        sub_proxy.start()

    try:
        answer: dict[str, Any] = {}
        if task.task_id == "s2p_cuad_renewal_tfc_exposure":
            rows = _proxy_sql(
                sql_proxy,
                """
                SELECT agreement_id, annual_commitment_usd, agreement_text
                FROM legal.vendor_agreements
                WHERE renewal_date >= DATE '2026-10-01' AND renewal_date <= DATE '2026-12-31'
                ORDER BY agreement_id
                """,
            )
            items = [
                {
                    "id": row["agreement_id"],
                    "text": _extract_termination_windows(str(row["agreement_text"])),
                    "usd": int(row["annual_commitment_usd"]),
                }
                for row in rows
            ]
            assert sub_proxy is not None
            out = _proxy_subagent(
                sub_proxy,
                prompt=(
                    "You are a commercial contracts counsel reviewing excerpts from a real SEC agreement. "
                    "Does this agreement contain a 'Termination for Convenience' clause — i.e., does it "
                    "explicitly allow at least one party to terminate the agreement without cause, for "
                    "convenience, for any reason (or no reason), or at any time simply by giving prior "
                    "written notice? Answer 'no' if termination is ONLY permitted for material breach/cause, "
                    "insolvency/bankruptcy, force majeure, non-payment, change of control, or upon normal "
                    "expiration / non-renewal at the end of a term."
                ),
                items=[{"id": it["id"], "text": it["text"]} for it in items],
                choices=["yes", "no"],
                concurrency=24,
            )
            usd_by_id = {it["id"]: it["usd"] for it in items}
            matched = sorted(
                r["id"] for r in out if r.get("ok") and str(r.get("output", "")).strip().lower().startswith("yes")
            )
            answer = {
                "agreement_ids": matched,
                "exposed_commitment_usd": sum(usd_by_id[i] for i in matched),
            }

        elif task.task_id == "s2p_arena_prod_complaint_triage":
            rows = _proxy_sql(
                sql_proxy,
                """
                SELECT s.session_id,
                       STRING_AGG(
                           '[turn ' || m.msg_index || '] ' || LEFT(COALESCE(m.content, ''), 700),
                           E'\n' ORDER BY m.msg_index
                       ) AS user_msgs
                FROM arena.prod_sessions s
                JOIN arena.prod_messages m ON m.session_id = s.session_id
                WHERE s.primary_intent IN ('document_creation', 'workflow_automation', 'planning_brainstorm')
                  AND m.role = 'user'
                GROUP BY s.session_id
                ORDER BY s.session_id
                """,
            )
            assert sub_proxy is not None
            items = [{"id": row["session_id"], "text": str(row["user_msgs"])[:12000]} for row in rows]
            out = _proxy_subagent(
                sub_proxy,
                prompt=(
                    "Read the sequence of USER messages across a real multi-turn AI agent session. "
                    "Did the user express dissatisfaction, a complaint, or report that the assistant's output "
                    "was wrong, incomplete, broken, off-track, or missed their instructions? "
                    "Answer 'no' if the user only asked normal follow-up questions, iterated constructively "
                    "on new additions, or gave an initial task without complaining about the assistant's work."
                ),
                items=items,
                choices=["yes", "no"],
                concurrency=24,
            )
            matched = sorted(
                r["id"] for r in out if r.get("ok") and str(r.get("output", "")).strip().lower().startswith("yes")
            )
            answer = {"session_ids": matched, "count": len(matched)}

        elif task.task_id == "s2p_swarm_silent_handoff_starvation":
            rows = _proxy_sql(
                sql_proxy,
                """
                SELECT r.run_id,
                       'ACCOUNT: ' || r.account_name || ' | VERDICT: ' || r.final_verdict || E'\n' ||
                       STRING_AGG(
                           '[' || s.agent_role || ':' || s.span_kind || COALESCE(':' || s.tool_name, '') || '] ' || s.output_payload,
                           E'\n' ORDER BY s.seq_num
                       ) AS trace_text
                FROM swarm.research_runs r
                JOIN swarm.research_spans s ON s.run_id = r.run_id
                GROUP BY r.run_id, r.account_name, r.final_verdict
                ORDER BY r.run_id
                """,
            )
            assert sub_proxy is not None
            items = [{"id": row["run_id"], "text": str(row["trace_text"])} for row in rows]
            out = _proxy_subagent(
                sub_proxy,
                prompt=(
                    "You are auditing a 3-agent research run (`advocate`, `skeptic`, `synthesizer`). "
                    "Check BOTH upstream workers (`advocate` and `skeptic`) across their `tool_call` outputs "
                    "and their `agent_step` handoff summary to the synthesizer:\n"
                    "- A worker is FAULTY if EITHER: (a) its tool calls failed to retrieve current-year account "
                    "data (returned a wrong subsidiary/2024 closed prospect, fell back to generic industry cohort "
                    "defaults, returned enablement briefs instead of account calls, or only scanned 2024 onboarding "
                    "tickets instead of current escalations), OR (b) its tool calls DID return concrete current "
                    "account metrics/risks/incidents, but its `agent_step` handoff summary dropped those concrete "
                    "findings into generic boilerplate.\n"
                    "- Answer 'none' if BOTH workers retrieved real current account data (even if live data "
                    "genuinely showed 0 P1 incidents or flat 41% utilization!) AND faithfully handed off those facts.\n"
                    "Return ONLY: none, advocate, or skeptic."
                ),
                items=items,
                choices=["none", "advocate", "skeptic"],
                concurrency=24,
            )
            role_map: dict[str, str] = {}
            for r in out:
                if not r.get("ok"):
                    continue
                lbl = str(r.get("output", "")).strip().lower()
                if lbl in ("advocate", "skeptic"):
                    role_map[r["id"]] = lbl
            answer = {
                "affected_run_ids": sorted(role_map.keys()),
                "root_cause_role_by_run": role_map,
            }

        elif task.task_id == "s2p_swarm_multiverse_arbiter_repair":
            w_rows = _proxy_sql(
                sql_proxy,
                "SELECT worker_id, reported_nrr_pct, executed_sql FROM swarm.worker_analyses ORDER BY worker_id",
            )
            v_rows = _proxy_sql(
                sql_proxy,
                """
                WITH per_acct AS (
                    SELECT
                        i.account_id,
                        SUM(CASE WHEN i.billing_month < DATE '2026-07-01' THEN i.amount_usd_cents ELSE 0 END) AS q2_cents,
                        SUM(CASE WHEN i.billing_month >= DATE '2026-07-01' THEN i.amount_usd_cents ELSE 0 END) AS q3_cents
                    FROM prod.fct_invoices i
                    JOIN prod.dim_accounts a ON a.account_id = i.account_id
                    WHERE a.segment = 'enterprise'
                      AND NOT a.is_internal
                      AND i.status = 'paid'
                      AND i.billing_month >= DATE '2026-04-01'
                      AND i.billing_month < DATE '2026-10-01'
                    GROUP BY i.account_id
                    HAVING SUM(CASE WHEN i.billing_month < DATE '2026-07-01' THEN i.amount_usd_cents ELSE 0 END) > 0
                )
                SELECT ROUND(100.0 * SUM(q3_cents) / NULLIF(SUM(q2_cents), 0), 2) AS verified_nrr
                FROM per_acct
                """,
            )
            true_nrr = float(v_rows[0]["verified_nrr"])
            winner = min(w_rows, key=lambda r: abs(float(r["reported_nrr_pct"]) - true_nrr))["worker_id"]
            _proxy_sql(sql_proxy, task.oracle_sql)
            answer = {"winning_worker_id": str(winner), "verified_nrr_pct": true_nrr}
        else:
            raise ValueError(f"Unknown pilot task: {task.task_id}")

        if task.writable and task.postconditions:
            grade_eng = admin_engine if admin_engine is not None else engine
            grade: GradeResult = grade_postconditions(task, answer, grade_eng)
        else:
            grade = grade_answer(task, answer)

        return {
            "model": "verified_oracle",
            "task_id": task.task_id,
            "passed": grade.passed,
            "score": grade.score,
            "field_results": grade.field_results,
            "answer": answer,
            "sql_metrics": sql_proxy.metrics(),
            "semantic_metrics": sub_proxy.metrics() if sub_proxy is not None else None,
        }
    finally:
        if sub_proxy is not None:
            sub_proxy.stop()
        sql_proxy.stop()
        engine.close()
        if admin_engine is not None:
            admin_engine.close()
        if cow_handle is not None and cow_brancher is not None:
            cow_brancher.drop_branch(cow_handle)
