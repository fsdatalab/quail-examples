"""Four Track 2A tasks that join real LMArena traces to `ent_t2a` runtime telemetry (about 13M spans).

  s2_2060_t2a_lmarena_corrected_turns        find every agent turn the user had to correct, price those turns
                                             from telemetry, then work out the service credit owed
  s2_2060_t2a_lmarena_cascading_regression   complaint and failed-recovery audit of a telemetry cohort
  s2_2060_t2a_lmarena_false_approvals        find the turns users approved and then sent back, and say how far an
                                             approval can be trusted
  s2_2060_t2a_lmarena_praise_sessions        find the sessions where the user praised the agent, and check them
                                             against failed tool calls and disapprovals

The conversations and labels are real and published; only the telemetry is generated. All oracles run through the metered SQL and subagent proxies an evaluated agent uses. They read no
held-out file and never shorten source text: a long conversation is judged in windows of complete messages.

Published steerability labels put every agent turn the user replied to in one of two groups: the reply
corrected the agent (`success`, `failure`, `ambiguous`) or it did not (`not_needed`). `failure` means the
next reply corrected it again, `success` that it did not, and `ambiguous` that there was no next reply. The
first three oracles ask a model whether each message is a correction. The second also checks, for each
correction, whether the user's next message corrects the agent again. The fourth uses a different published
signal: `praise_complaint` on whole sessions, where `success` is praise.
The labels come from Arena's panel of LLM judges, not from human annotators.

Gates marked PROVISIONAL were not set from a metered oracle run.
"""

from __future__ import annotations

import json
import re
import threading
import time
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

from analytics_bench.engines.base import QueryEngine
from analytics_bench.engines.postgres import PostgresEngine
from analytics_bench.harness.sql_proxy import MeteredSqlProxy
from analytics_bench.harness.subagent_proxy import MeteredSubagentProxy
from analytics_bench.tasks.shift2_track2a import _ask, _model_aliases, _proxy_subagent, _retrieval_stats, _steerability_gold
from analytics_bench.tasks.spec import FieldSpec, TaskSpec, grade_answer
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.shift2_2060_t2a_seed import (
    APPROVAL_TIERS,
    COHORT_TIER,
    MIN_COHORT_GROUP,
    MIN_INTENT_TURNS,
    SCHEMA,
    T2A_2060_ORACLE_PATH,
)

TRACK = "shift2a_trace_auditing"
CORRECTED_TASK = "s2_2060_t2a_lmarena_corrected_turns"
REGRESSION_TASK = "s2_2060_t2a_lmarena_cascading_regression"
APPROVAL_TASK = "s2_2060_t2a_lmarena_false_approvals"
PRAISE_TASK = "s2_2060_t2a_lmarena_praise_sessions"
ALIGNMENT_URL = "https://huggingface.co/datasets/lmarena-ai/agent-arena-alignment"
ARENA_10K_URL = "https://huggingface.co/datasets/lmarena-ai/agent-arena-10k"

# PROVISIONAL. Flagging every answered turn scores F1 0.39; the best keyword search tried scores 0.45.
CORRECTED_GATE = {"min_f1": 0.65, "min_recall": 0.60, "min_precision": 0.55}
# Flagging the whole cohort scores P 0.75, F1 0.86. A metered oracle run scored P 0.89, R 0.93, F1 0.91.
COMPLAINT_GATE = {"min_f1": 0.87, "min_recall": 0.85, "min_precision": 0.82}

# Tolerances of the approval task. The oracle's correction prompt with flash-lite, run earlier on these sessions,
# scored P 0.70, R 0.66, F1 0.68 on the list and was 3.0, 6.5, 0.3 and 1.6 points off on the four percentages.
# Part of that gap is label noise: 81 of the 1,518 answered turns have no label, 34 of them approved. They are left
# out of the expected list and percentages, so a right answer still lists about 10 turns that count as wrong here.
# Every shortcut stays below the F1 gate: flagging all approved turns scores 0.43, a word list tuned on the labels
# 0.53, and a text classifier trained on the labels 0.59.
APPROVAL_GATE = {"min_f1": 0.60, "min_recall": 0.55, "min_precision": 0.55}
APPROVAL_POINTS = 7.0
# Only 158 turns were disapproved, so this percentage moves more.
DISAPPROVAL_POINTS = 10.0

# A first metered run, with one pass over each session, scored P 0.63, R 0.81, F1 0.71. The check of each remark was
# added after reading that run's errors, so later runs on these sessions are not an independent test.
# PROVISIONAL until the version with the check has been metered. The F1 gate sits above the best pattern found by
# searching over 500 combinations with the labels in hand (0.695); the best ordinary keyword search scores 0.46 and
# flagging every session 0.17.
PRAISE_GATE = {"min_f1": 0.72, "min_recall": 0.65, "min_precision": 0.65}
PRAISE_RATE_POINTS = 3.0
# Shares of 59 sessions. In simulated runs that just pass the F1 gate, they stay within these limits about 97% of
# the time. The figures for all sessions, 73% and 41%, fall outside them.
PRAISE_FAILED_CALL_POINTS = 11.0
PRAISE_DISAPPROVED_POINTS = 12.0

# A session earns a service credit if the user corrected the agent this often and this many tool calls failed.
CREDIT_MIN_CORRECTIONS = 2
CREDIT_MIN_FAILED_CALLS = 3
CREDIT_SHARE = {"enterprise": 1.0, "business": 0.5, "starter": 0.25}
# Leaving out any one condition of the credit is off by at least 28%. With the correction step's measured error
# rates, the credit stays within 25% in about 95% of simulated runs.
CREDIT_REL_TOL = 0.25

SHIFT2_2060_T2A_TASK_CARDS: dict[str, dict[str, Any]] = {
    CORRECTED_TASK: {
        "task_id": CORRECTED_TASK,
        "title": "Turns the User Had to Send Back",
        "source_thread": "LMArena Agent Arena (alignment and production sessions)",
        "schemas": ["arena", SCHEMA],
        "writable_cow": False,
        "parametric_hops": [
            "Take the sessions in the window from telemetry",
            "Read every user follow-up next to the agent turn it answers",
            "Map each correction to the agent turn it is about",
            "Price those turns from telemetry and rank the intents",
            "Find the sessions with repeated corrections and enough failed tool calls, and credit them by tier",
        ],
        "deliverable_keys": [
            "corrected_turns", "corrected_turn_count", "corrected_turn_rate_pct",
            "worst_intent_by_corrected_rate", "corrected_turn_cost_usd", "service_credit_usd",
        ],
        "provenance": {"source": "LMArena Agent Arena Alignment and Agent Arena 10k", "url": ALIGNMENT_URL, "prompt_origin": "Original wording; real traces, generated telemetry."},
        "caller_voice": {"caller": "Agent quality lead", "voice_audit": "Defines a correction, the key format and which clock to use, because each changes the answer. No method hints."},
        "unit_of_work": {"boundary": "182 sessions, 1,194 agent turns with a user reply.", "why_swarm_sized": "Most corrections are short, polite or a pasted error, so each message has to be read against the reply before it."},
        "anti_shortcut_audit": {
            "naive_baseline": "Flag every answered turn F1 0.39; keyword search F1 0.45.",
            "anti_tell_checks": "No label columns; a session's month depends on whether its turns are labelled, never on the labels.",
        },
        "oracle_spec": {
            "strategy": "Telemetry scope in SQL; one pass per conversation that says for each user message whether it corrects the agent; then telemetry cost, tier and failed calls over the corrected turns and their sessions.",
            "ground_truth": "Published steerability labels, which cover both answers. Every answered turn in the window is labelled; sessions with an unlabelled one run in July. The labels come from Arena's LLM judge panel.",
        },
    },
    REGRESSION_TASK: {
        "task_id": REGRESSION_TASK,
        "title": "Enterprise Sessions That Went Wrong and Didn't Recover",
        "source_thread": "LMArena Agent Arena 10k (production sessions)",
        "schemas": ["arena", SCHEMA],
        "writable_cow": False,
        "parametric_hops": [
            "Resolve the cohort from telemetry",
            "Find complaints in the conversation",
            "Find each correction and whether the next message corrects the agent again",
            "Rank intents and models, and price the complaint sessions",
        ],
        "deliverable_keys": [
            "complaint_session_ids", "cohort_complaint_rate_pct", "failed_steerability_rate_pct",
            "worst_intent_by_complaint_rate", "best_model_by_steerability", "cohort_wasted_telemetry_usd",
        ],
        "provenance": {"source": "LMArena Agent Arena 10k", "url": ARENA_10K_URL, "prompt_origin": "Original wording; real traces, generated telemetry."},
        "caller_voice": {"caller": "Enterprise account lead", "voice_audit": "States the cohort, the minimum group size and what counts as a failed correction. No method hints."},
        "unit_of_work": {"boundary": "195 of 638 production sessions.", "why_swarm_sized": "Over a thousand user messages have to be read next to the replies around them."},
        "anti_shortcut_audit": {
            "naive_baseline": "Flag the whole cohort F1 0.86, precision 0.75; reading all 638 sessions gives the wrong list and about three times the semantic work.",
            "anti_tell_checks": "Tier, region and month are assigned by hash and model, never by label.",
        },
        "oracle_spec": {
            "strategy": "Cohort in SQL; session-level complaint screen and check, alongside one pass per conversation that finds every correction, then one check per correction of whether the next user message corrects the agent again.",
            "ground_truth": "Held-out complaint and steerability labels restricted to the cohort.",
        },
    },
    APPROVAL_TASK: {
        "task_id": APPROVAL_TASK,
        "title": "Approved, Then Sent Back",
        "source_thread": "LMArena Agent Arena 10k (production sessions)",
        "schemas": ["arena", SCHEMA],
        "writable_cow": False,
        "parametric_hops": [
            "Take the sessions of two tiers in the window from telemetry",
            "Read every user follow-up next to the agent turn it answers",
            "Set each correction against the check-in answer on the same turn",
            "Compare approved with disapproved turns, rank the intents and weigh by telemetry cost",
        ],
        "deliverable_keys": [
            "approved_then_sent_back", "approved_sent_back_pct", "disapproved_sent_back_pct",
            "approved_share_of_sent_back_pct", "worst_intent_for_approvals", "approved_spend_sent_back_pct",
        ],
        "provenance": {"source": "LMArena Agent Arena 10k", "url": ARENA_10K_URL, "prompt_origin": "Original wording; real traces, generated telemetry."},
        "caller_voice": {"caller": "Agent analytics lead", "voice_audit": "Says where the check-in answer is stored, defines sending work back, and gives each percentage its denominator. No method hints."},
        "unit_of_work": {"boundary": "272 sessions, 1,518 agent turns with a user reply, 698 of them approved.", "why_swarm_sized": "The approval flag says nothing about the next message, so every follow-up has to be read against the reply before it."},
        "anti_shortcut_audit": {
            "naive_baseline": "Flag every approved turn F1 0.43; word list tuned on the labels F1 0.53; text classifier trained on the labels F1 0.59. The gate is 0.60.",
            "anti_tell_checks": "No label columns. The check-in answer is the user's own click, not a label, and 29% of approved turns were still sent back.",
        },
        "label_noise": {
            "coverage": "1,437 of 1,518 answered turns are labelled. Unlabelled turns are unknown, not negative, and stay out of the expected list and percentages.",
            "tolerance_basis": "Measured error of the correction prompt with flash-lite on these sessions, which also served to tune that prompt.",
        },
        "oracle_spec": {
            "strategy": "Scope, check-in answers and turn cost in SQL; one pass per conversation that says for each user message whether it corrects the agent; then rates by check-in answer and intent.",
            "ground_truth": "Published steerability labels for each answered turn, from Arena's LLM judge panel.",
        },
    },
    PRAISE_TASK: {
        "task_id": PRAISE_TASK,
        "title": "Sessions Where the User Praised the Agent",
        "source_thread": "LMArena Agent Arena 10k (production sessions)",
        "schemas": ["arena", SCHEMA],
        "writable_cow": False,
        "parametric_hops": [
            "Read what each user wrote over the whole session",
            "Tell praise for the agent's work from politeness, go-aheads and quality wishes",
            "Count failed tool calls per session in telemetry",
            "Compare the praise sessions with the rest",
        ],
        "deliverable_keys": [
            "praise_session_ids", "praise_rate_pct", "praise_with_failed_call_pct",
            "other_with_failed_call_pct", "praise_with_disapproval_pct",
        ],
        "provenance": {"source": "LMArena Agent Arena 10k", "url": ARENA_10K_URL, "prompt_origin": "Original wording; real traces, generated telemetry."},
        "caller_voice": {"caller": "Customer marketing lead", "voice_audit": "Says what counts as praise and what to do with mixed sessions, because both change the answer. No method hints."},
        "unit_of_work": {"boundary": "638 production sessions, 59 with praise.", "why_swarm_sized": "Praise is rare, short and often in slang or another language, while words such as 'perfect' and 'good' mostly appear in requests."},
        "anti_shortcut_audit": {
            "naive_baseline": "Flag all F1 0.17; best keyword search F1 0.46; text classifier trained on the labels F1 0.38; best of 500 patterns picked with the labels F1 0.695. The gate is 0.72.",
            "anti_tell_checks": "No label columns; check-in answers and telemetry together predict praise with F1 0.25.",
        },
        "label_noise": {
            "coverage": "One session-level signal: 59 sessions praise, 448 complaint, 133 neither, 2 of them both.",
            "tolerance_basis": "First metered run, one pass per session: P 0.63, R 0.81, F1 0.71. The remark check was added after reading its errors on these same sessions and has not been metered yet. Percentages from simulated errors.",
        },
        "oracle_spec": {
            "strategy": "Failed calls and disapprovals in SQL; one call per session over all of the user's messages, asking for the praise, the complaints and which of them prevails; then one check of the remarks behind each praise verdict.",
            "ground_truth": "Published praise_complaint labels with the value success, from Arena's LLM judge panel.",
        },
    },
}


def _load_ground_truth(path: Path = T2A_2060_ORACLE_PATH) -> dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(f"Ground truth missing: {path}. Run `seed_shift2_2060_t2a` first.")
    truth = json.loads(path.read_text(encoding="utf-8"))
    if "production_sessions" not in truth:
        raise RuntimeError(f"{path} is out of date. Run `python -m analytics_bench.world.shift2_2060_t2a_seed --truth-only`.")
    return truth


def _usd(rows: list[dict[str, Any]]) -> float:
    return round(sum(int(r["cost_micros"]) for r in rows) / 1e6, 2)


def _top_rate(hits: Counter[str], totals: Counter[str], min_group: int = MIN_COHORT_GROUP) -> str:
    rates = sorted((hits[k] / n, k) for k, n in totals.items() if n >= min_group)
    return rates[-1][1] if rates else ""


def _service_credit_usd(corrected: list[str], sessions: dict[str, dict[str, Any]]) -> float:
    """Return the credit owed, given `session_id:turn_index` keys and each session's tier, cost and failed calls."""
    corrections = Counter(key.split(":")[0] for key in corrected)
    owed = sum(
        sessions[sid]["cost_micros"] * CREDIT_SHARE[sessions[sid]["tier"]]
        for sid, n in corrections.items()
        if n >= CREDIT_MIN_CORRECTIONS and sessions[sid]["failed_calls"] >= CREDIT_MIN_FAILED_CALLS
    )
    return round(owed / 1e6, 2)


def _pct(part: float, whole: float) -> float:
    return round(100.0 * part / max(1, whole), 2)


def _approval_answer(turns: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """Return the approval deliverable for answered turns, given each one's feedback, intent, cost and verdict."""
    approved = {key: t for key, t in turns.items() if t["feedback"] == "approve"}
    sent_back = sorted(key for key, t in approved.items() if t["corrected"])
    disapproved = [t["corrected"] for t in turns.values() if t["feedback"] == "disapprove"]
    return {
        "approved_then_sent_back": sent_back,
        "approved_sent_back_pct": _pct(len(sent_back), len(approved)),
        "disapproved_sent_back_pct": _pct(sum(disapproved), len(disapproved)),
        "approved_share_of_sent_back_pct": _pct(len(sent_back), sum(t["corrected"] for t in turns.values())),
        "worst_intent_for_approvals": _top_rate(
            Counter(approved[key]["intent"] for key in sent_back), Counter(t["intent"] for t in approved.values()), MIN_INTENT_TURNS
        ),
        "approved_spend_sent_back_pct": _pct(
            sum(approved[key]["cost_micros"] for key in sent_back), sum(t["cost_micros"] for t in approved.values())
        ),
    }


def _praise_answer(sessions: dict[str, dict[str, Any]], praised: set[str]) -> dict[str, Any]:
    """Return the praise deliverable, given each session's failed calls and whether a turn was disapproved."""
    failed = {sid for sid, s in sessions.items() if s["failed_calls"]}
    return {
        "praise_session_ids": sorted(praised),
        "praise_rate_pct": _pct(len(praised), len(sessions)),
        "praise_with_failed_call_pct": _pct(len(praised & failed), len(praised)),
        "other_with_failed_call_pct": _pct(len(failed - praised), len(sessions) - len(praised)),
        "praise_with_disapproval_pct": _pct(sum(sessions[sid]["disapproved"] for sid in praised), len(praised)),
    }


def _build_tasks(truth: dict[str, Any], model_names: list[str]) -> list[TaskSpec]:
    answered = truth["answered_turns"]
    corrected = sorted(key for key, turn in answered.items() if turn["corrected"])
    cohort = truth["cohort_sessions"]
    complaints = truth["cohort_complaint_session_ids"]

    by_model: dict[str, dict[str, int]] = defaultdict(lambda: {"success": 0, "failure": 0})
    for s in cohort.values():
        by_model[s["model"]]["success"] += s["success"]
        by_model[s["model"]]["failure"] += s["failure"]
    model_sizes = Counter(s["model"] for s in cohort.values())
    steer = _steerability_gold(by_model, {m for m, n in model_sizes.items() if n >= MIN_COHORT_GROUP})
    failed = sum(d["failure"] for d in by_model.values())
    judged = failed + sum(d["success"] for d in by_model.values())

    approval = _approval_answer({key: t for key, t in truth["approval_turns"].items() if t["corrected"] is not None})
    production = truth["production_sessions"]
    praise = _praise_answer(production, {sid for sid, s in production.items() if s["praised"]})

    def spec(task_id: str, url: str, prompt: str, fields: dict[str, FieldSpec], sql_s: float, semantic_s: float) -> TaskSpec:
        card = SHIFT2_2060_T2A_TASK_CARDS[task_id]
        return TaskSpec(
            task_id=task_id,
            track=TRACK,
            shift=2,
            title=card["title"],
            prompt=prompt,
            fields=fields,
            oracle_sql="/* executable oracle via run_shift2_2060_t2a_oracle */",
            oracle_sql_seconds=sql_s,
            oracle_semantic_seconds=semantic_s,
            enable_subagent=True,
            metadata={"task_card": card, "forum_reference": url},
        )

    return [
        spec(
            CORRECTED_TASK,
            ALIGNMENT_URL,
            (
                "We're deciding where to put the agent quality budget next quarter, and I'd like to base it on the "
                "replies people actually had to send back. A turn counts if the user's next message had to put the "
                "agent right: something was wrong, broken, missing or not what they'd asked for, it ignored an "
                "instruction, or they made it undo or redo its work. Moving on to something new doesn't count, and "
                "neither does a follow-up question or a change of taste on a result that was what they asked for.\n\n"
                "Please go through the sessions in `arena.audit_sessions` that ran in August and September 2026. The "
                "conversations are in `arena.audit_messages` and `arena.audit_turns`, and our runtime telemetry is in "
                f"`{SCHEMA}.agent_runtime_telemetry`. Go by the telemetry for when a session ran; `session_date` comes "
                "from another system and doesn't line up with it.\n\n"
                "Write `answer.json` with:\n"
                "- `corrected_turns`: list of all matching agent turns, each as a `session_id:turn_index` string with "
                "the `turn_index` of the assistant turn the user was replying to\n"
                "- `corrected_turn_count`: int\n"
                "- `corrected_turn_rate_pct`: float (percentage 0-100 of the agent turns that got a user reply)\n"
                "- `worst_intent_by_corrected_rate`: string (`primary_intent` with the highest such percentage, among "
                f"intents with at least {MIN_INTENT_TURNS} agent turns that got a user reply)\n"
                "- `corrected_turn_cost_usd`: float (what those turns cost us in total, all spans)\n"
                "- `service_credit_usd`: float (what we owe customers for the sessions that went badly. A session "
                f"qualifies if at least {CREDIT_MIN_CORRECTIONS} of its turns are in `corrected_turns` and at least "
                f"{CREDIT_MIN_FAILED_CALLS} of its tool calls failed, meaning a telemetry `exit_code` other than 0. "
                "For each one we credit part of what the whole session cost us, all turns and spans, depending on its "
                f"`service_tier`: {', '.join(f'{share:.0%} for {tier}' for tier, share in CREDIT_SHARE.items())})"
            ),
            {
                "corrected_turns": FieldSpec("id_set_f1", corrected, **CORRECTED_GATE),
                "corrected_turn_count": FieldSpec("int", len(corrected), rel_tol=0.25),
                "corrected_turn_rate_pct": FieldSpec("float", round(100.0 * len(corrected) / len(answered), 2), abs_tol=6.0, rel_tol=0.0),
                "worst_intent_by_corrected_rate": FieldSpec(
                    "str",
                    _top_rate(
                        Counter(answered[key]["intent"] for key in corrected),
                        Counter(turn["intent"] for turn in answered.values()),
                        MIN_INTENT_TURNS,
                    ),
                ),
                "corrected_turn_cost_usd": FieldSpec("float", _usd([answered[key] for key in corrected]), rel_tol=0.25),
                "service_credit_usd": FieldSpec("float", _service_credit_usd(corrected, truth["audited_sessions"]), rel_tol=CREDIT_REL_TOL),
            },
            0.092,  # Median of 11 runs on a scratch build with the model calls stubbed.
            7.4,  # Metered oracle run. The credit adds no model calls.
        ),
        spec(
            REGRESSION_TASK,
            ARENA_10K_URL,
            (
                "Enterprise renewals start next week and a few accounts say the agent has been going in circles: "
                "something breaks, they point it out, and it still isn't right. We need to know how bad it was over "
                "August and September 2026.\n\n"
                "Take the sessions in `arena.prod_sessions` that our telemetry "
                f"(`{SCHEMA}.agent_runtime_telemetry`) shows on the `{COHORT_TIER}` tier in those two months with at "
                "least one retried tool call (`retry_count` above 0). Go by the telemetry for dates; `session_date` "
                "comes from another system and doesn't line up with it. The conversations are in `arena.prod_messages` "
                "and `arena.prod_turns`.\n\n"
                "A session counts as a complaint if the user said the agent's work was wrong, broken, incomplete or not "
                "what they asked for. Arriving with a problem that already existed doesn't count.\n\n"
                "Separately, look at every correction, meaning each message where the user had to put the agent right: "
                "something was wrong or missing, it ignored an instruction, or they made it undo or redo its work. A "
                "correction failed if the user's next message had to correct the agent again, about anything. Leave out "
                "a correction that was the user's last message.\n\n"
                "Write `answer.json` with:\n"
                "- `complaint_session_ids`: list of all matching `session_id` strings\n"
                "- `cohort_complaint_rate_pct`: float (percentage 0-100 of these sessions with a complaint)\n"
                "- `failed_steerability_rate_pct`: float (percentage 0-100 of those corrections that failed)\n"
                "- `worst_intent_by_complaint_rate`: string (`primary_intent` with the highest complaint rate, among "
                f"intents with at least {MIN_COHORT_GROUP} of these sessions)\n"
                "- `best_model_by_steerability`: string (exact `model` value with the lowest percentage of "
                f"failed corrections, among models with at least {MIN_COHORT_GROUP} of these sessions)\n"
                "- `cohort_wasted_telemetry_usd`: float (total telemetry cost of the complaint sessions, all spans)"
            ),
            {
                "complaint_session_ids": FieldSpec("id_set_f1", complaints, **COMPLAINT_GATE),
                "cohort_complaint_rate_pct": FieldSpec("float", round(100.0 * len(complaints) / len(cohort), 2), abs_tol=6.0),
                "failed_steerability_rate_pct": FieldSpec("float", round(100.0 * failed / judged, 2), abs_tol=7.0, rel_tol=0.0),
                "worst_intent_by_complaint_rate": FieldSpec(
                    "str",
                    _top_rate(Counter(cohort[sid]["intent"] for sid in complaints), Counter(s["intent"] for s in cohort.values())),
                ),
                "best_model_by_steerability": FieldSpec(
                    "str", steer["best"], aliases=_model_aliases(steer["best_tied"], model_names)
                ),
                "cohort_wasted_telemetry_usd": FieldSpec("float", _usd([cohort[sid] for sid in complaints]), rel_tol=0.10),
            },
            0.082,  # Median of 11 runs on a scratch build with the model calls stubbed.
            18.0,  # ESTIMATE. 28.3 s metered before the calls were streamed; simulated latencies give about a third less.
        ),
        spec(
            APPROVAL_TASK,
            ARENA_10K_URL,
            (
                "When the agent checks in at the end of a turn, the user can click approve, and our dashboards count "
                "every approval as a job done. I'm not sure we can: people seem to approve a turn and then write back "
                "that it isn't right. Before we put approval rate in the quarterly numbers I want to know how often that "
                "happens.\n\n"
                "Take the sessions in `arena.prod_sessions` that our telemetry "
                f"(`{SCHEMA}.agent_runtime_telemetry`) shows on the {' and '.join(f'`{tier}`' for tier in APPROVAL_TIERS)} "
                "tiers in August and September 2026. Go by the telemetry for dates; `session_date` comes from another "
                "system and doesn't line up with it. The conversations are in `arena.prod_messages` and "
                "`arena.prod_turns`, and the user's answer to the check-in is `feedback_value` on the assistant turn "
                "(`approve`, `disapprove` and a few others).\n\n"
                "A turn was sent back if the user's next message had to put the agent right: something was wrong, broken, "
                "missing or not what they'd asked for, it ignored an instruction, or they made it undo or redo its work. "
                "Moving on to something new doesn't count, and neither does a follow-up question or a change of taste on "
                "a result that was what they asked for. Go by what they wrote, not by what they clicked. Leave out agent "
                "turns that never got a user reply, here and in every percentage below.\n\n"
                "Write `answer.json` with:\n"
                "- `approved_then_sent_back`: list of all approved agent turns that were sent back, each as a "
                "`session_id:turn_index` string with the `turn_index` of the assistant turn\n"
                "- `approved_sent_back_pct`: float (percentage 0-100 of approved turns that were sent back)\n"
                "- `disapproved_sent_back_pct`: float (the same for turns with `disapprove`)\n"
                "- `approved_share_of_sent_back_pct`: float (of all agent turns that were sent back, whatever the check-in "
                "answer and including turns without one, the percentage 0-100 that had been approved)\n"
                "- `worst_intent_for_approvals`: string (`primary_intent` with the highest percentage of approved turns "
                f"sent back, among intents with at least {MIN_INTENT_TURNS} approved turns)\n"
                "- `approved_spend_sent_back_pct`: float (percentage 0-100 of the telemetry cost of all approved turns, "
                "all spans, that went on the ones sent back)"
            ),
            {
                "approved_then_sent_back": FieldSpec("id_set_f1", approval["approved_then_sent_back"], **APPROVAL_GATE),
                "approved_sent_back_pct": FieldSpec("float", approval["approved_sent_back_pct"], abs_tol=APPROVAL_POINTS, rel_tol=0.0),
                "disapproved_sent_back_pct": FieldSpec("float", approval["disapproved_sent_back_pct"], abs_tol=DISAPPROVAL_POINTS, rel_tol=0.0),
                "approved_share_of_sent_back_pct": FieldSpec("float", approval["approved_share_of_sent_back_pct"], abs_tol=APPROVAL_POINTS, rel_tol=0.0),
                "worst_intent_for_approvals": FieldSpec("str", approval["worst_intent_for_approvals"]),
                "approved_spend_sent_back_pct": FieldSpec("float", approval["approved_spend_sent_back_pct"], abs_tol=APPROVAL_POINTS, rel_tol=0.0),
            },
            0.111,  # Median of 9 runs with the live schema.
            10.0,  # ESTIMATE from the corrected-turns run, which makes about two thirds as many calls.
        ),
        spec(
            PRAISE_TASK,
            ARENA_10K_URL,
            (
                "I'm looking for customers to approach for quotes and case studies, so I need the sessions where people "
                "told the agent it had done well. I'd also like to know if those are simply the sessions where nothing "
                "went wrong.\n\n"
                "Please go through all the sessions in `arena.prod_sessions`; the conversations are in "
                "`arena.prod_messages` and `arena.prod_turns`. A session counts if the user said, in their own words and "
                "in any language, that something the agent did was good, or thanked it for what it had done. A single "
                "short remark is enough, even if a new request or a small fix follows. These don't count: a "
                "thank-you that only closes a new request, a plain yes or go-ahead, saying only that something works now, "
                "saying how good the next version should be, praise for something other than the agent's work, and praise "
                "inside text they pasted. If a user both praised the agent and "
                "complained, go by which of the two stands out over the session as a whole.\n\n"
                f"Our runtime telemetry is in `{SCHEMA}.agent_runtime_telemetry`, and all of these sessions ran between July "
                "and September 2026. A tool call failed if its `exit_code` is anything other than 0; other spans have none. A user disapproved "
                "a turn if `feedback_value` on it is `disapprove`.\n\n"
                "Write `answer.json` with:\n"
                "- `praise_session_ids`: list of all matching `session_id` strings\n"
                "- `praise_rate_pct`: float (percentage 0-100 of all sessions)\n"
                "- `praise_with_failed_call_pct`: float (percentage 0-100 of the praise sessions with at least one failed "
                "tool call)\n"
                "- `other_with_failed_call_pct`: float (the same for all other sessions)\n"
                "- `praise_with_disapproval_pct`: float (percentage 0-100 of the praise sessions in which the user "
                "disapproved at least one turn)"
            ),
            {
                "praise_session_ids": FieldSpec("id_set_f1", praise["praise_session_ids"], **PRAISE_GATE),
                "praise_rate_pct": FieldSpec("float", praise["praise_rate_pct"], abs_tol=PRAISE_RATE_POINTS, rel_tol=0.0),
                "praise_with_failed_call_pct": FieldSpec("float", praise["praise_with_failed_call_pct"], abs_tol=PRAISE_FAILED_CALL_POINTS, rel_tol=0.0),
                "other_with_failed_call_pct": FieldSpec("float", praise["other_with_failed_call_pct"], abs_tol=3.0, rel_tol=0.0),
                "praise_with_disapproval_pct": FieldSpec("float", praise["praise_with_disapproval_pct"], abs_tol=PRAISE_DISAPPROVED_POINTS, rel_tol=0.0),
            },
            0.120,  # Median of 9 runs with the live schema.
            10.0,  # ESTIMATE: 9.0 s metered for the first pass, plus about 80 short checks.
        ),
    ]


def compile_shift2_2060_t2a_tasks(cfg: WorldConfig, engine: QueryEngine) -> list[TaskSpec]:
    """Compile the tasks from the held-out ground truth. `engine` supplies the list of model names."""
    del cfg
    names = [str(r[0]) for r in engine.execute_readonly("SELECT DISTINCT model FROM arena.prod_sessions").rows]
    return _build_tasks(_load_ground_truth(), names)


# ---------------------------------------------------------------------------
# Oracle SQL
# ---------------------------------------------------------------------------

_WINDOW = "t.event_month IN (DATE '2026-08-01', DATE '2026-09-01')"
# Listed rather than given as a range, so that the (event_month, session_id) index serves each session directly.
_QUARTER = "t.event_month IN (DATE '2026-07-01', DATE '2026-08-01', DATE '2026-09-01')"
AUDIT_SHARDS = 3
COHORT_SHARDS = 3
APPROVAL_SHARDS = 3
PRAISE_SHARDS = 2
# Ends every transcript row, so that tabs and line breaks inside a message need no escaping.
ROW_END = "\x1e"


def _shard(column: str, shard: int, shards: int) -> str:
    return f"(hashtext({column}) & 2147483647) % {shards} = {shard}"


def _transcript_sql(kind: str, sessions: str, number: str) -> str:
    """The user's messages and the agent's last text before each of them, whole, for the sessions a query selects.

    The agent's last message before the user wrote again is also returned, with a NULL text if that message
    has none, because its turn is the one the user replied to. `number` is `turn_index` or `msg_index`.
    """
    return f"""
        SELECT s.session_id, {number}, m.role,
               CASE WHEN m.role = 'user' OR m.msg_index = m.last_text THEN m.content END, E'\\x1e' AS row_end
        FROM ({sessions} OFFSET 0) s  -- OFFSET 0 makes Postgres pick the sessions before it reads their messages.
        CROSS JOIN LATERAL (
            SELECT *, MAX(msg_index) FILTER (WHERE role = 'assistant') OVER w AS last_message,
                   MAX(msg_index) FILTER (WHERE role = 'assistant' AND content <> '') OVER w AS last_text
            FROM (
                SELECT msg_index, node_id, role, content, COUNT(*) FILTER (WHERE role = 'user') OVER (ORDER BY msg_index) AS exchange
                FROM arena.{kind}_messages
                WHERE session_id = s.session_id AND role IN ('user', 'assistant')
            ) x
            WINDOW w AS (PARTITION BY exchange)
        ) m
        JOIN arena.{kind}_turns u ON u.session_id = s.session_id AND u.node_id = m.node_id
        WHERE m.role = 'user' OR m.msg_index IN (m.last_message, m.last_text)
        ORDER BY s.session_id, m.msg_index
    """


def _cohort_ids_sql(where: str = "TRUE") -> str:
    return f"""
        SELECT p.session_id, p.primary_intent, p.model FROM arena.prod_sessions p
        WHERE {where} AND EXISTS (
            SELECT 1 FROM {SCHEMA}.agent_runtime_telemetry t
            WHERE t.session_id = p.session_id AND {_WINDOW} AND t.service_tier = '{COHORT_TIER}' AND t.retry_count > 0)
    """


def _cohort_telemetry_sql() -> str:
    return f"""
        SELECT s.session_id, s.primary_intent, s.model, x.cost_micros
        FROM ({_cohort_ids_sql()}) s
        CROSS JOIN LATERAL (
            SELECT SUM(t.cost_micros) AS cost_micros FROM {SCHEMA}.agent_runtime_telemetry t
            WHERE t.session_id = s.session_id AND {_WINDOW}
        ) x
    """


def _audit_ids_sql(where: str) -> str:
    return f"""
        SELECT a.session_id FROM arena.audit_sessions a
        WHERE {where} AND EXISTS (
            SELECT 1 FROM {SCHEMA}.agent_runtime_telemetry t WHERE t.session_id = a.session_id AND {_WINDOW})
    """


def _audit_telemetry_sql() -> str:
    return f"""
        SELECT s.session_id, s.primary_intent, x.*
        FROM arena.audit_sessions s
        CROSS JOIN LATERAL (
            SELECT t.turn_index, MIN(t.service_tier) AS service_tier, SUM(t.cost_micros) AS cost_micros,
                   COUNT(*) FILTER (WHERE t.exit_code <> 0) AS failed_calls
            FROM {SCHEMA}.agent_runtime_telemetry t
            WHERE t.session_id = s.session_id AND {_WINDOW}
            GROUP BY t.turn_index
        ) x
    """


def _approval_ids_sql(where: str = "TRUE") -> str:
    tiers = ", ".join(f"'{tier}'" for tier in APPROVAL_TIERS)
    return f"""
        SELECT p.session_id, p.primary_intent FROM arena.prod_sessions p
        WHERE {where} AND EXISTS (
            SELECT 1 FROM {SCHEMA}.agent_runtime_telemetry t
            WHERE t.session_id = p.session_id AND {_WINDOW} AND t.service_tier IN ({tiers}))
    """


def _approval_telemetry_sql() -> str:
    return f"""
        SELECT s.session_id, s.primary_intent, u.turn_index, u.feedback_value, x.cost_micros
        FROM ({_approval_ids_sql()}) s
        JOIN arena.prod_turns u ON u.session_id = s.session_id AND u.feedback_value IN ('approve', 'disapprove')
        CROSS JOIN LATERAL (
            SELECT SUM(t.cost_micros) AS cost_micros FROM {SCHEMA}.agent_runtime_telemetry t
            WHERE t.session_id = u.session_id AND t.turn_index = u.turn_index AND {_WINDOW}
        ) x
    """


def _praise_telemetry_sql() -> str:
    return f"""
        SELECT s.session_id, x.failed_calls,
               EXISTS (SELECT 1 FROM arena.prod_turns u
                       WHERE u.session_id = s.session_id AND u.feedback_value = 'disapprove')::int AS disapproved
        FROM arena.prod_sessions s
        CROSS JOIN LATERAL (
            SELECT COUNT(*) FILTER (WHERE t.exit_code <> 0) AS failed_calls FROM {SCHEMA}.agent_runtime_telemetry t
            WHERE t.session_id = s.session_id AND {_QUARTER}
        ) x
    """


def _user_messages_sql(where: str) -> str:
    """One row per session with all of the user's messages, whole and numbered."""
    return f"""
        SELECT s.session_id, COUNT(*), 'user',
               string_agg('[message ' || m.n || '] ' || COALESCE(m.content, ''), E'\\n\\n' ORDER BY m.n), E'\\x1e' AS row_end
        FROM arena.prod_sessions s
        CROSS JOIN LATERAL (
            SELECT ROW_NUMBER() OVER (ORDER BY msg_index) - 1 AS n, content FROM arena.prod_messages
            WHERE session_id = s.session_id AND role = 'user'
        ) m
        WHERE {where}
        GROUP BY s.session_id
    """


def _load_scope(
    sql_proxy: MeteredSqlProxy, telemetry: str, transcripts: list[str]
) -> tuple[list[dict[str, str]], dict[str, list[tuple[int, str, str | None]]]]:
    """Run all queries in parallel. Return (telemetry rows, {session id: [(number, role, text)]}).

    Uses the proxy's plain-text format and parses only after every query has returned, because the proxy
    shares this process and parsing here would slow the queries still running.
    """

    # Compiling these short queries would take longer than running them.
    def fetch(sql: str) -> bytes:
        request = urllib.request.Request(
            sql_proxy.url,
            data=json.dumps({"sql": f"SET jit = off; {sql}", "format": "tsv"}).encode("utf-8"),
            headers={"Content-Type": "application/json", "X-Bench-Token": sql_proxy.token},
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=120) as response:
            return response.read()

    with ThreadPoolExecutor(max_workers=1 + len(transcripts)) as pool:
        replies = [json.loads(body) for body in pool.map(fetch, [telemetry, *transcripts])]
    for reply in replies:
        if not reply["ok"] or reply["truncated"]:
            raise RuntimeError(f"Oracle query failed or was cut off: {reply['output'][:500]}")

    header, *lines = replies[0]["output"].splitlines()
    rows = [dict(zip(header.split("\t"), line.split("\t"))) for line in lines]
    messages: dict[str, list[tuple[int, str, str | None]]] = defaultdict(list)
    for reply in replies[1:]:
        records = reply["output"].partition("\n")[2].split(f"\t{ROW_END}\n")[:-1]
        if len(records) != reply["row_count"]:
            raise RuntimeError("A message contains the row separator")
        for record in records:
            sid, number, role, text = record.split("\t", 3)
            # Only agent rows can have no text. A user message that reads "NULL" stays as it is.
            messages[sid].append((int(number), role, None if role == "assistant" and text == "NULL" else text))
    return rows, dict(messages)


# ---------------------------------------------------------------------------
# Corrections, shared by three oracles
# ---------------------------------------------------------------------------

_CORRECTION_KINDS = ("FAULT", "BROKEN", "REPEAT", "REDO", "RECHECK")
_OTHER_KINDS = ("TWEAK", "NEW", "QUESTION", "INPUT", "CONTINUE")
_CORRECTION_CHECK = (
    "Below is a conversation between a user and an AI agent, with numbered user messages and the agent's reply to each. "
    "The last line lists the message numbers to judge. For each of them, decide what the user is doing with the agent's "
    "last reply: sending it back because it was not right, or moving on from a reply they can work with.\n\n"
    "The user is sending it back:\n"
    "FAULT: says or shows that the last reply or result is wrong, bad, incomplete, misunderstood or not what they asked "
    "for. This includes a short refusal, and asking for the thing they had asked for and did not get.\n"
    "BROKEN: reports or pastes an error, crash or symptom from something the agent made or told them to do.\n"
    "REPEAT: repeats or restates an instruction from an earlier message that the agent did not follow.\n"
    "REDO: rejects something the agent did and tells it to undo, remove, replace, redo or limit it, because it goes "
    "against what they had asked for. An order to add, change, clean up, improve, rework or build something is not REDO "
    "by itself.\n"
    "RECHECK: doubts the result and sends it back to be checked or done properly.\n\n"
    "The user is moving on:\n"
    "TWEAK: adjusts the style, size, wording, length, level of detail or format of a result that was what they had "
    "asked for.\n"
    "NEW: asks for a new task, a next step, an extra feature or more content.\n"
    "QUESTION: asks for information, an explanation or an opinion.\n"
    "INPUT: answers the agent's question, picks an option, approves, thanks, or supplies files, text or data to work on. "
    "A message that only attaches a file is INPUT.\n"
    "CONTINUE: tells the agent to go on, start, run or show something.\n\n"
    "Users are often brief, polite, indirect or writing in another language, so go by what the message does, not by its "
    "tone. A message can send the work back without saying that anything is wrong. A test that helps: if the last reply had "
    "done everything the user had asked for so far, and done it properly, would they still have needed to write this? If "
    "not, they are sending it back. To tell REDO from TWEAK, look at what they had asked for: it is REDO if the agent "
    "ignored, misjudged or added something against their wishes, and TWEAK if they are refining a result that did what "
    "they asked. A wish, detail or condition that the user had not mentioned before is NEW or TWEAK, even if it changes "
    "what the agent made or is worded as an order, unless the user also shows that the reply was wrong. Judge the user's "
    "message, not whether you think the reply was good. If a message does several things, any part that sends the work "
    "back decides.\n\n"
    "Judge every message afresh. A user who complained one message ago has often got what they needed since, and their "
    "next message is then a new order, a refinement, a file or a question like any other. Send-backs in a row do happen, "
    "but count the later one only if that message itself shows that the newest reply was wrong too. An earlier complaint "
    "or an annoyed tone is not enough.\n\n"
    "Reply with a JSON array only, one object per listed message, in order. If \"wrong\" is none, the kind is one of the "
    "moving-on kinds: "
    '[{"message": <number>, "wrong": "<what this message shows was wrong with the newest reply, in at most 10 words, or none>", "kind": "<KIND>"}, ...]'
)
# A longer conversation is judged in overlapping windows of complete exchanges. The message limit keeps the
# reply well inside the proxy's output limit.
CONVERSATION_WINDOW_CHARS = 80_000
CONVERSATION_WINDOW_MESSAGES = 25


def _conversation_windows(exchanges: list[tuple[str, str]]) -> list[tuple[str, list[int]]]:
    """Return (text, message numbers to judge) for each window of a conversation. Messages are always complete.

    A window opens with the exchange before its first judged message and closes with the user message after its
    last one, so every judgement sees what the message reacts to and what the user said next.
    """

    def user(i: int) -> str:
        return f"=== USER MESSAGE {i} ===\n{exchanges[i][0]}\n\n"

    def exchange(i: int) -> str:
        return f"{user(i)}=== AGENT REPLY {i} ===\n{exchanges[i][1] or '(no text)'}\n\n"

    windows = []
    first = 1
    while first < len(exchanges):
        text = exchange(first - 1) + exchange(first)
        end = first + 1
        while end < len(exchanges):
            following = user(end + 1) if end + 1 < len(exchanges) else ""
            too_long = len(text) + len(exchange(end)) + len(following) > CONVERSATION_WINDOW_CHARS
            if too_long or end - first >= CONVERSATION_WINDOW_MESSAGES:
                break
            text += exchange(end)
            end += 1
        if end < len(exchanges):
            text += user(end)
        numbers = list(range(first, end))
        windows.append((f"{text}=== JUDGE USER MESSAGES {', '.join(map(str, numbers))} ===", numbers))
        first = end
    return windows


_JUDGEMENT = re.compile(r'"message"\W*(\d+)(?:(?!"message"\W*\d).)*?"kind"\W*([A-Z_]+)', re.IGNORECASE | re.DOTALL)


def _parse_judgements(reply: str) -> dict[int, str]:
    """Return {message number: kind}. Reads the fields directly, so one badly escaped entry does not lose the others."""
    found = {int(n): kind.upper() for n, kind in _JUDGEMENT.findall(reply)}
    return {n: kind for n, kind in found.items() if kind in _CORRECTION_KINDS or kind in _OTHER_KINDS}


def _judge_messages(
    sub_proxy: MeteredSubagentProxy, conversations: dict[str, list[tuple[str, str]]]
) -> tuple[dict[str, dict[int, str]], int]:
    """Return ({session id: {message number: kind}}, unjudged messages) for every user message after the first.

    A conversation is a list of (user message, agent reply) pairs.
    """
    windows = {
        f"{sid}|{w}": window
        for sid, exchanges in conversations.items()
        for w, window in enumerate(_conversation_windows(exchanges))
    }
    judged: dict[str, dict[int, str]] = {sid: {} for sid in conversations}
    pending = sorted(windows, key=lambda k: -len(windows[k][0]))
    for _ in range(2):  # Ask once more about windows whose reply left out a message.
        items = [{"id": k, "text": windows[k][0]} for k in pending]
        replies = _ask(sub_proxy, _CORRECTION_CHECK, items, batch_size=len(items)) if items else {}
        for key, reply in replies.items():
            wanted = windows[key][1]
            judged[key.split("|")[0]].update({n: kind for n, kind in _parse_judgements(reply).items() if n in wanted})
        pending = [k for k in pending if any(n not in judged[k.split("|")[0]] for n in windows[k][1])]
    unjudged = sum(n not in judged[k.split("|")[0]] for k in pending for n in windows[k][1])
    return judged, unjudged


# ---------------------------------------------------------------------------
# Oracle: corrected turns
# ---------------------------------------------------------------------------


def _audit_exchanges(messages: list[tuple[int, str, str | None]]) -> tuple[list[tuple[str, str]], list[int | None]]:
    """Return the conversation as (user message, agent reply) pairs, and the agent turn each message replies to.

    The reply is the agent's last text before the user wrote again. User messages with no agent turn between
    them form one message.
    """
    exchanges: list[tuple[str, str]] = []
    replies_to: list[int | None] = []
    agent_turn: int | None = None
    previous_role = ""
    for turn_index, role, content in messages:
        text = content or ""
        if role == "assistant":
            agent_turn = turn_index
            if exchanges and text.strip():
                exchanges[-1] = (exchanges[-1][0], text)
        elif previous_role == "user":
            exchanges[-1] = (f"{exchanges[-1][0]}\n\n{text}", exchanges[-1][1])
        else:
            exchanges.append((text, ""))
            replies_to.append(agent_turn)
        previous_role = role
    return exchanges, replies_to


def _oracle_corrected_turns(sql_proxy: MeteredSqlProxy, sub_proxy: MeteredSubagentProxy) -> tuple[dict[str, Any], dict[str, Any]]:
    telemetry, transcripts = _load_scope(
        sql_proxy,
        _audit_telemetry_sql(),
        [_transcript_sql("audit", _audit_ids_sql(_shard("a.session_id", i, AUDIT_SHARDS)), "turn_index") for i in range(AUDIT_SHARDS)],
    )
    sessions: dict[str, dict[str, Any]] = {}
    turn_cost: dict[str, int] = {}
    for r in telemetry:
        sid, cost = r["session_id"], int(r["cost_micros"])
        turn_cost[f"{sid}:{r['turn_index']}"] = cost
        session = sessions.setdefault(
            sid, {"intent": r["primary_intent"], "tier": r["service_tier"], "cost_micros": 0, "failed_calls": 0}
        )
        session["cost_micros"] += cost
        session["failed_calls"] += int(r["failed_calls"])
    conversations: dict[str, list[tuple[str, str]]] = {}
    answered: dict[str, dict[str, Any]] = {}
    key_of: dict[tuple[str, int], str] = {}
    for sid in sorted(sessions):
        conversations[sid], replies_to = _audit_exchanges(transcripts[sid])
        for n, turn_index in enumerate(replies_to):
            if turn_index is not None:
                key_of[sid, n] = f"{sid}:{turn_index}"
                answered[f"{sid}:{turn_index}"] = {"intent": sessions[sid]["intent"], "cost_micros": turn_cost[f"{sid}:{turn_index}"]}
    judged, unjudged = _judge_messages(sub_proxy, conversations)
    kinds = {key_of[sid, n]: kind for sid, by_message in judged.items() for n, kind in by_message.items() if (sid, n) in key_of}
    corrected = sorted(key for key, kind in kinds.items() if kind in _CORRECTION_KINDS)
    answer = {
        "corrected_turns": corrected,
        "corrected_turn_count": len(corrected),
        "corrected_turn_rate_pct": round(100.0 * len(corrected) / max(1, len(answered)), 2),
        "worst_intent_by_corrected_rate": _top_rate(
            Counter(answered[key]["intent"] for key in corrected),
            Counter(turn["intent"] for turn in answered.values()),
            MIN_INTENT_TURNS,
        ),
        "corrected_turn_cost_usd": _usd([answered[key] for key in corrected]),
        "service_credit_usd": _service_credit_usd(corrected, sessions),
    }
    return answer, {
        "sessions": len(sessions),
        "answered_turns": len(answered),
        "unjudged_messages": unjudged,
        "kinds": dict(Counter(kinds.values())),
        "kind_by_turn": kinds,
    }


# ---------------------------------------------------------------------------
# Oracle: complaint and failed-recovery cohort
# ---------------------------------------------------------------------------

_COMPLAINT_SCREEN = (
    "Read the sequence of USER messages across a real multi-turn AI agent session. Did the user express "
    "dissatisfaction, complain, or report that something the agent had delivered was wrong, incomplete, broken, "
    "off-track, or missed their instructions?\n"
    "Answer YES if any message after the first does this, even briefly or politely, including pasting an error "
    "that the agent's code produced.\n"
    "Answer NO if the user only gave the initial task, described a problem that existed before the agent did "
    "anything, asked follow-up questions, or requested additions and changes without faulting the agent's work."
)
_COMPLAINT_CHECK = (
    "A first pass suspected the user complained about the AI agent in this session. Verify strictly.\n"
    "Answer YES if any user message AFTER `[message 0]` faults the agent, corrects an agent mistake, says "
    "something is still broken/missing/wrong, or pastes an error/traceback caused by what the agent wrote.\n"
    "Answer NO if the user never faulted the agent, for example when follow-ups only ask for new features, "
    "stylistic tweaks or clarifications, or thank the agent."
)


_OUTCOME_CHECK = (
    "A user corrected an AI agent, the agent replied, and the user wrote again. Say what the USER'S NEXT MESSAGE "
    "shows about that reply. Go only by the user's own words.\n"
    "STILL_WRONG: explicitly says the same problem remains, the fix failed or broke something, or repeats the "
    "same demand because it was not met.\n"
    "NEW_COMPLAINT: does not mention the corrected problem but explicitly complains that something else is wrong.\n"
    "MOVED_ON: accepts the result, says thanks, asks a question, asks for a new feature, change or next step, or "
    "turns to another topic, without saying the reply was wrong.\n"
    "UNCLEAR: gives no indication either way, for example an empty message, a bare file or log, or 'continue'.\n"
    "A request for a further change is MOVED_ON unless the user says the reply got something wrong. If you are "
    "torn between a complaint and MOVED_ON, choose MOVED_ON."
)
_OUTCOMES = ("STILL_WRONG", "NEW_COMPLAINT", "MOVED_ON", "UNCLEAR")
# Two full proxy batches of 48.
CALLS_IN_FLIGHT = 96
# The proxy's listen queue is short, so calls are started a few milliseconds apart.
CALL_SPACING_S = 0.004


class _Stream:
    """Ask the model about one item at a time, so that each answer can start its follow-up question at once.

    Batches make every follow-up wait for the slowest answer of the whole batch. Calls go through the same
    metered proxy and use the same prompts as `_ask`, including its single retry of a failed or empty reply.
    """

    def __init__(self, sub_proxy: MeteredSubagentProxy) -> None:
        self._sub_proxy = sub_proxy
        self._lock = threading.Lock()
        self._origin = time.monotonic()
        self._calls: dict[str, list[tuple[float, float]]] = defaultdict(list)
        self._failed: Counter[str] = Counter()
        self._start_lock = threading.Lock()

    def _post(self, prompt: str, item: dict[str, str], choices: list[str] | None) -> dict[str, Any]:
        """Send one item. A refused or dropped connection never reached the model, so it is simply opened again."""
        for wait in (0.05, 0.2, 0.8, None):
            with self._start_lock:
                time.sleep(CALL_SPACING_S)
            try:
                return _proxy_subagent(self._sub_proxy, prompt=prompt, items=[item], choices=choices, concurrency=1)[0]
            except urllib.error.HTTPError:
                raise
            except (ConnectionError, urllib.error.URLError):
                if wait is None:
                    raise
                time.sleep(wait)
        raise AssertionError("unreachable")

    def ask(self, stage: str, prompt: str, item_id: str, text: str, choices: list[str] | None = None) -> str:
        """Return the reply, or an empty string if both attempts failed."""
        for _ in range(2):
            start = time.monotonic() - self._origin
            reply = self._post(prompt, {"id": item_id, "text": text}, choices)
            with self._lock:
                self._calls[stage].append((start, time.monotonic() - self._origin))
            output = str(reply.get("output") or "").strip()
            if reply.get("ok") and output:
                return output
        with self._lock:
            self._failed[stage] += 1
        return ""

    def finish(self) -> dict[str, dict[str, Any]]:
        """Return the timing of each stage. Raises if a stage lost more than two items and more than 1% of them."""
        timings = {}
        for stage, calls in self._calls.items():
            if self._failed[stage] > max(2, 0.01 * len(calls)):
                raise RuntimeError(f"Oracle subagent failed on {self._failed[stage]} items of stage {stage}")
            seconds = sorted(end - start for start, end in calls)
            timings[stage] = {
                "calls": len(calls),
                "failed_items": self._failed[stage],
                "first_start_s": round(min(start for start, _ in calls), 2),
                "last_end_s": round(max(end for _, end in calls), 2),
                "median_s": round(seconds[len(seconds) // 2], 2),
                "slowest_s": [round(x, 2) for x in seconds[-3:]],
            }
        return timings


def _is_complaint(stream: _Stream, sid: str, messages: list[tuple[int, str, str | None]]) -> bool:
    text = "\n".join(f"[message {i}] {content}" for i, role, content in messages if role == "user")
    return all(
        stream.ask(stage, prompt, sid, text, ["YES", "NO"]).upper().startswith("YES")
        for stage, prompt in (("complaint_screen", _COMPLAINT_SCREEN), ("complaint_check", _COMPLAINT_CHECK))
    )


def _judge_window(stream: _Stream, key: str, text: str, numbers: list[int]) -> dict[int, str]:
    """Return {message number: kind} for one window, asking once more if the reply left out a message."""
    judged: dict[int, str] = {}
    for _ in range(2):
        judged.update(_parse_judgements(stream.ask("corrections", _CORRECTION_CHECK, key, text)))
        if all(n in judged for n in numbers):
            break
    return {n: judged[n] for n in numbers if n in judged}


def _judge_outcome(stream: _Stream, sid: str, n: int, exchanges: list[tuple[str, str]]) -> str:
    """Say what the user message after correction `n` shows about the agent's reply to it."""
    text = (
        f"USER'S CORRECTION:\n{exchanges[n][0]}\n\nAGENT'S REPLY TO IT:\n{exchanges[n][1] or '(no text)'}\n\n"
        f"USER'S NEXT MESSAGE:\n{exchanges[n + 1][0]}"
    )
    return stream.ask("outcomes", _OUTCOME_CHECK, f"{sid}|{n}", text, list(_OUTCOMES)).upper().strip(" .`*\"'\n")


def _judge_cohort(
    sub_proxy: MeteredSubagentProxy,
    transcripts: dict[str, list[tuple[int, str, str | None]]],
    exchanges: dict[str, list[tuple[str, str]]],
) -> tuple[set[str], dict[str, dict[int, str]], dict[str, dict[int, str]], dict[str, dict[str, Any]]]:
    """Return (complaint sessions, kinds by message, outcomes by correction, timing by stage).

    All calls share one pool: the long correction windows go first, and the short outcome checks, queued as soon as
    their correction is found, fill the gaps at the end.
    """
    stream = _Stream(sub_proxy)
    kinds: dict[str, dict[int, str]] = {sid: {} for sid in exchanges}
    outcomes: dict[str, dict[int, str]] = defaultdict(dict)
    windows = [
        (sid, f"{sid}|{w}", text, numbers)
        for sid, conversation in exchanges.items()
        for w, (text, numbers) in enumerate(_conversation_windows(conversation))
    ]
    windows.sort(key=lambda w: -len(w[2]))
    with ThreadPoolExecutor(max_workers=CALLS_IN_FLIGHT) as pool:
        window_jobs = {pool.submit(_judge_window, stream, key, text, numbers): sid for sid, key, text, numbers in windows}
        complaint_jobs = {sid: pool.submit(_is_complaint, stream, sid, messages) for sid, messages in transcripts.items()}
        outcome_jobs = {}
        for job in as_completed(window_jobs):
            sid = window_jobs[job]
            kinds[sid].update(job.result())
            for n, kind in job.result().items():
                if kind in _CORRECTION_KINDS and n + 1 < len(exchanges[sid]):
                    outcome_jobs[sid, n] = pool.submit(_judge_outcome, stream, sid, n, exchanges[sid])
        for (sid, n), outcome_job in outcome_jobs.items():
            outcomes[sid][n] = outcome_job.result()
        complaints = {sid for sid, complaint_job in complaint_jobs.items() if complaint_job.result()}
    return complaints, kinds, dict(outcomes), stream.finish()


def _tally_corrections(kinds: dict[int, str], outcomes: dict[int, str], n_messages: int) -> list[int]:
    """Return [held, failed] over the corrections that another user message follows.

    A correction failed if the next message corrects the agent again, about the same thing or something else. A
    new complaint counts only if the first pass also read that message as a correction, and the first pass
    decides alone where the outcome is unclear.
    """
    tally = [0, 0]
    for n in range(n_messages - 1):
        if kinds.get(n) in _CORRECTION_KINDS:
            outcome = outcomes.get(n)
            corrected_again = kinds.get(n + 1) in _CORRECTION_KINDS
            tally[outcome == "STILL_WRONG" or (outcome != "MOVED_ON" and corrected_again)] += 1
    return tally


def _oracle_cascading_regression(sql_proxy: MeteredSqlProxy, sub_proxy: MeteredSubagentProxy) -> tuple[dict[str, Any], dict[str, Any]]:
    cohort, transcripts = _load_scope(
        sql_proxy,
        _cohort_telemetry_sql(),
        [_transcript_sql("prod", _cohort_ids_sql(_shard("p.session_id", i, COHORT_SHARDS)), "msg_index") for i in range(COHORT_SHARDS)],
    )
    cohort.sort(key=lambda r: r["session_id"])
    meta = {r["session_id"]: r for r in cohort}
    exchanges: dict[str, list[tuple[str, str]]] = {sid: [] for sid in meta}
    for sid, conversation in exchanges.items():
        for _, role, content in transcripts[sid]:
            if role == "user":
                conversation.append((content or "", ""))
            elif conversation and content:
                conversation[-1] = (conversation[-1][0], content)
    complaints, kinds, outcomes, timings = _judge_cohort(sub_proxy, transcripts, exchanges)
    unjudged = sum(max(0, len(exchanges[sid]) - 1) - len(by_message) for sid, by_message in kinds.items())
    tally = {
        sid: _tally_corrections(by_message, outcomes.get(sid, {}), len(exchanges[sid])) for sid, by_message in kinds.items()
    }

    model_sizes = Counter(r["model"] for r in cohort)
    by_model: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    for sid, (held, failed) in tally.items():
        by_model[meta[sid]["model"]][0] += held
        by_model[meta[sid]["model"]][1] += failed
    ranked = sorted((f / (f + b), m) for m, (f, b) in by_model.items() if f + b and model_sizes[m] >= MIN_COHORT_GROUP)
    judged = sum(f + b for f, b in tally.values())
    answer = {
        "complaint_session_ids": sorted(complaints),
        "cohort_complaint_rate_pct": round(100.0 * len(complaints) / max(1, len(cohort)), 2),
        "failed_steerability_rate_pct": round(100.0 * sum(b for _, b in tally.values()) / max(1, judged), 2),
        "worst_intent_by_complaint_rate": _top_rate(
            Counter(meta[sid]["primary_intent"] for sid in complaints), Counter(r["primary_intent"] for r in cohort)
        ),
        "best_model_by_steerability": ranked[-1][1] if ranked else "",
        "cohort_wasted_telemetry_usd": _usd([meta[sid] for sid in complaints]),
    }
    return answer, {
        "sessions": len(cohort),
        "judged_corrections": judged,
        "unjudged_messages": unjudged,
        "by_model": dict(by_model),
        "kinds": dict(Counter(kind for by_message in kinds.values() for kind in by_message.values())),
        "kind_by_message": kinds,
        "outcomes": dict(Counter(outcome for by_message in outcomes.values() for outcome in by_message.values())),
        "outcome_by_message": outcomes,
        "stage_timing": timings,
    }


# ---------------------------------------------------------------------------
# Oracle: approved, then sent back
# ---------------------------------------------------------------------------


def _oracle_false_approvals(sql_proxy: MeteredSqlProxy, sub_proxy: MeteredSubagentProxy) -> tuple[dict[str, Any], dict[str, Any]]:
    telemetry, transcripts = _load_scope(
        sql_proxy,
        _approval_telemetry_sql(),
        [_transcript_sql("prod", _approval_ids_sql(_shard("p.session_id", i, APPROVAL_SHARDS)), "turn_index") for i in range(APPROVAL_SHARDS)],
    )
    checked_in = {f"{r['session_id']}:{r['turn_index']}": r for r in telemetry}
    conversations = {sid: _audit_exchanges(messages) for sid, messages in sorted(transcripts.items())}
    windows = [
        (sid, f"{sid}|{w}", text, numbers)
        for sid, (exchanges, _) in conversations.items()
        for w, (text, numbers) in enumerate(_conversation_windows(exchanges))
    ]
    windows.sort(key=lambda w: -len(w[2]))
    stream = _Stream(sub_proxy)
    kinds: dict[tuple[str, int], str] = {}
    with ThreadPoolExecutor(max_workers=CALLS_IN_FLIGHT) as pool:
        replies = pool.map(lambda w: _judge_window(stream, *w[1:]), windows)
        for (sid, *_), by_message in zip(windows, replies):
            kinds.update({(sid, n): kind for n, kind in by_message.items()})

    turns: dict[str, dict[str, Any]] = {}
    unjudged = 0
    for sid, (_, replies_to) in conversations.items():
        for n, turn_index in enumerate(replies_to):
            if turn_index is None:
                continue
            row = checked_in.get(f"{sid}:{turn_index}", {})
            unjudged += (sid, n) not in kinds
            turns[f"{sid}:{turn_index}"] = {
                "feedback": row.get("feedback_value"),
                "intent": row.get("primary_intent"),
                "cost_micros": int(row.get("cost_micros", 0)),
                "corrected": kinds.get((sid, n)) in _CORRECTION_KINDS,
                "kind": kinds.get((sid, n)),
            }
    return _approval_answer(turns), {
        "sessions": len(conversations),
        "answered_turns": len(turns),
        "approved_turns": sum(t["feedback"] == "approve" for t in turns.values()),
        "unjudged_messages": unjudged,
        "kinds": dict(Counter(kinds.values())),
        "kind_by_turn": {key: t["kind"] for key, t in turns.items()},
        "stage_timing": stream.finish(),
    }


# ---------------------------------------------------------------------------
# Oracle: praise
# ---------------------------------------------------------------------------

_PRAISE_CHECK = (
    "Below are all the messages one user sent to an AI agent during a session, in order. The agent's replies are not "
    "shown. Decide whether the user praised the agent.\n\n"
    "Praise means that the user says, in their own words, that something the agent did is good, or thanks it for what it "
    "did. It can be a single word such as 'great' or 'thanks', be misspelled, in slang or in any language, and be followed "
    "by a new request or a small fix.\n"
    "These are not praise: anything in `[message 0]`, which was written before the agent had done anything; thanks in "
    "advance; a plain yes, ok or go-ahead; saying only that something now runs; saying how good the next result "
    "should be ('make it perfect'); praise for a person, product or idea other than the agent's work; sarcasm; and "
    "praise inside text the user pasted.\n"
    "A complaint means that the user says or shows that something the agent did is wrong, broken, missing or bad.\n\n"
    "Then say which stands out over the whole session. PRAISE: the user praised the agent, and either did not complain or "
    "the praise outweighs the complaints; praise that comes with one request for a fix is still PRAISE. COMPLAINT: the "
    "complaints outweigh any praise, for example a passing 'good' or 'thanks' in a session that is mostly about things "
    "going wrong. NEITHER: no praise and no complaint.\n\n"
    "Reply with one JSON object only, listing message numbers: "
    '{"praise": [<numbers>], "complaints": [<numbers>], "strongest_praise": "<at most 12 words quoted, or none>", '
    '"overall": "PRAISE" or "COMPLAINT" or "NEITHER"}'
)
_OVERALL = re.compile(r'"overall"\W*(PRAISE|COMPLAINT|NEITHER)', re.IGNORECASE)
_PRAISE_LIST = re.compile(r'"praise"\s*:\s*\[([\d,\s]*)\]')
_PRAISE_KINDS = ("LIKED", "THANKED")
_PRAISE_REMARK_CHECK = (
    "A user was working with an AI agent. Below are messages the user sent to it, each starting with its number. A first "
    "pass suspected that each of them praises work the agent had already done. That is often wrong, so check it.\n\n"
    "For each message, copy the words that come closest to praise and say what they are.\n"
    "These are praise:\n"
    "LIKED: the user says that something the agent made, wrote, found or said is good, or that they like it, love it or are "
    "impressed or happy with it. One word such as 'perfect', 'nice', 'cool' or 'great' is enough when it reacts to what the "
    "agent delivered, in any language, slang or spelling, also when a new request or a fix follows.\n"
    "THANKED: the user thanks the agent for what it has done. The message is only a thank-you, or the thanks come first or "
    "react to a result.\n"
    "These are not:\n"
    "COURTESY: thanks or friendly words that close a request, for work still to be done.\n"
    "GO_AHEAD: a yes, an approval, a choice, an instruction or a question, with no word that says the work is good.\n"
    "WORKS: only reports that something runs or is fixed now, without liking it or thanking for it.\n"
    "WISH: says how good a result should become, or asks for something better.\n"
    "PASTED: the words belong to text the user copied in, such as an answer or review by an AI assistant, a document, a "
    "page or a log. Typical signs are an assistant's voice, headings, ratings, bold text and code fences. A long or formal "
    "message that the user addresses to the agent is not pasted.\n"
    "ELSEWHERE: praises something other than this agent's work, such as another tool, a person, a product, an idea or the "
    "user's own work.\n\n"
    "Go by the words alone and do not guess at a mood. If a message has several such remarks and one of them is LIKED or "
    "THANKED, answer with that one. Reply with a JSON array only, one object per message, in order: "
    '[{"message": <number>, "quote": "<the words, at most 12>", "kind": "<KIND>"}, ...]'
)


def _split_messages(text: str, count: int) -> list[str]:
    """Undo the numbering of `_user_messages_sql`. Every message comes back whole."""
    starts = [0]
    for n in range(1, count):
        starts.append(text.index(f"\n\n[message {n}] ", starts[-1]) + 2)
    return [text[start:end].removesuffix("\n\n") for start, end in zip(starts, [*starts[1:], len(text)])]


def _judge_praise(stream: _Stream, sid: str, text: str, count: int) -> dict[str, Any]:
    """Weigh the session as a whole, then check what the remarks behind a praise verdict really are.

    A reply that lists praise but says NEITHER contradicts itself, so it is checked as well. A complaint verdict
    stands. Message 0 cannot be praise, because the agent had not done anything yet.
    """
    verdict = reply = ""
    for _ in range(2):  # Ask once more if the reply has no verdict.
        reply = stream.ask("praise", _PRAISE_CHECK, sid, text)
        if found := _OVERALL.findall(reply):
            verdict = found[-1].upper()
            break
    listed = _PRAISE_LIST.search(reply)
    numbers = sorted({int(n) for n in re.findall(r"\d+", listed[1]) if 0 < int(n) < count}) if listed else []
    judged = {"praised": False, "verdict": verdict, "reply": reply, "remarks": {}}
    if verdict == "PRAISE" or (verdict == "NEITHER" and numbers):
        messages = _split_messages(text, count)
        remarks = stream.ask("praise_check", _PRAISE_REMARK_CHECK, sid, "\n\n".join(messages[n] for n in numbers or range(1, count)))
        judged["remarks"] = {int(n): kind.upper() for n, kind in _JUDGEMENT.findall(remarks)}
        judged["remark_reply"] = remarks
        judged["praised"] = any(kind in _PRAISE_KINDS for kind in judged["remarks"].values())
    return judged


def _oracle_praise_sessions(sql_proxy: MeteredSqlProxy, sub_proxy: MeteredSubagentProxy) -> tuple[dict[str, Any], dict[str, Any]]:
    telemetry, transcripts = _load_scope(
        sql_proxy, _praise_telemetry_sql(), [_user_messages_sql(_shard("s.session_id", i, PRAISE_SHARDS)) for i in range(PRAISE_SHARDS)]
    )
    sessions = {
        r["session_id"]: {"failed_calls": int(r["failed_calls"]), "disapproved": r["disapproved"] == "1"} for r in telemetry
    }
    counts = {sid: rows[0][0] for sid, rows in transcripts.items()}
    texts = {sid: rows[0][2] or "" for sid, rows in transcripts.items()}
    ordered = sorted(texts, key=lambda sid: -len(texts[sid]))
    stream = _Stream(sub_proxy)
    with ThreadPoolExecutor(max_workers=CALLS_IN_FLIGHT) as pool:
        judged = dict(zip(ordered, pool.map(lambda sid: _judge_praise(stream, sid, texts[sid], counts[sid]), ordered)))
    return _praise_answer(sessions, {sid for sid, j in judged.items() if j["praised"]}), {
        "sessions": len(sessions),
        "verdicts": dict(Counter(j["verdict"] for j in judged.values())),
        "checked_sessions": sum("remark_reply" in j for j in judged.values()),
        "remark_kinds": dict(Counter(kind for j in judged.values() for kind in j["remarks"].values())),
        "reply_by_session": {sid: j["reply"] for sid, j in judged.items()},
        "remark_reply_by_session": {sid: j["remark_reply"] for sid, j in judged.items() if "remark_reply" in j},
        "stage_timing": stream.finish(),
    }


_ORACLES: dict[str, Callable[[MeteredSqlProxy, MeteredSubagentProxy], tuple[dict[str, Any], dict[str, Any]]]] = {
    CORRECTED_TASK: _oracle_corrected_turns,
    REGRESSION_TASK: _oracle_cascading_regression,
    APPROVAL_TASK: _oracle_false_approvals,
    PRAISE_TASK: _oracle_praise_sessions,
}


def run_shift2_2060_t2a_oracle(
    task: TaskSpec, *, ro_dsn: str, subagent_model: str = "gemini-3.1-flash-lite"
) -> dict[str, Any]:
    """Run one task's reference pipeline through the metered proxies and grade it."""
    if task.task_id not in _ORACLES:
        raise ValueError(f"Unknown 2060 Track 2A task: {task.task_id}")
    engine = PostgresEngine(ro_dsn)
    sql_proxy = MeteredSqlProxy(engine, allow_writes=False)
    sub_proxy = MeteredSubagentProxy(model=subagent_model, max_concurrency=48)
    sql_proxy.start()
    sub_proxy.start()
    try:
        answer, diagnostics = _ORACLES[task.task_id](sql_proxy, sub_proxy)
        grade = grade_answer(task, answer)
        # Gold enters only here, after the answer is final.
        for name, f in task.fields.items():
            if f.kind == "id_set_f1":
                diagnostics[name] = _retrieval_stats(answer[name], f.expected)
        return {
            "task_id": task.task_id,
            "model": "verified_oracle",
            "passed": grade.passed,
            "score": grade.score,
            "field_results": grade.field_results,
            "answer": answer,
            "diagnostics": diagnostics,
            "sql_metrics": sql_proxy.metrics(),
            "sql_by_query_ms": [round(r.duration_s * 1000, 1) for r in sql_proxy.records],
            "semantic_metrics": sub_proxy.metrics(),
        }
    finally:
        sub_proxy.stop()
        sql_proxy.stop()
        engine.close()
