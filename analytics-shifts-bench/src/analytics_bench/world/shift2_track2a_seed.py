"""Shift 2 Track 2A (Trace Auditing) Seeder — two hybrid multi-hop schemas.

  1. `rag_ops.*`     — r/LangChain `1skx1d6`: a retriever deploy re-embeds one knowledge base with
                       unnormalized vectors, so similarity scores rise while the reference chunk
                       stops being retrieved. A second knowledge base (healthy re-embed, lower
                       scores, same hit rate) and a later gateway latency deploy are red herrings.
  2. `support_bot.*` — r/LangChain `1sz3lw5`: a prompt rollout drops the EU statutory-withdrawal
                       check, retries credits without idempotency keys, and lets the bot promise
                       money that is never posted.

The four LMArena tasks in this track read the existing `arena.*` schema and seed nothing.

Invariants:
  - No lookup tables and no label columns in Postgres; ground truth lives only in the 0600 JSONs.
  - Opaque ids are assigned after positives, hard negatives and real tickets are shuffled together.
  - Timestamps, foreign keys, queues, priorities and CSAT are drawn from the same distributions for
    positives and hard negatives.
  - The structured builders take the prose corpora as arguments, so they can be tested offline.
"""

from __future__ import annotations

import bisect
import datetime as dt
import json
import random
from collections import defaultdict
from typing import Any

import psycopg

from .config import WorldConfig
from .freeform_prose import ensure_freeform_corpus
from .shift2_verbatim_seed import (
    SHIFT2_CACHE_DIR,
    _copy_rows,
    _ensure_real_support_tickets,
    _grant_schema_privs,
    _pseudo_id,
    _write_private_json,
)

RAG_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2a_rag_oracle_v1.json"
SUPPORT_BOT_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2a_support_bot_oracle_v1.json"

CORPUS_WORKERS = 6
UTC = dt.timezone.utc
WINDOW_START = dt.datetime(2026, 7, 1, tzinfo=UTC)
WINDOW_END = dt.datetime(2026, 10, 1, tzinfo=UTC)

N_POSITIVE = 70
N_HARD_NEG_POST = 1760
N_HARD_NEG_PRE = 440
N_REAL_TICKETS = 900

Corpora = dict[str, list[dict[str, str]]]


def _rand_dt(rng: random.Random, start: dt.datetime, end: dt.datetime) -> dt.datetime:
    return start + dt.timedelta(seconds=rng.randrange(int((end - start).total_seconds())))


def _ticket_sample(rng: random.Random, n: int) -> list[dict[str, str]]:
    tickets = _ensure_real_support_tickets()
    rng.shuffle(tickets)
    return tickets[:n]


# ---------------------------------------------------------------------------
# Schema `rag_ops`
# ---------------------------------------------------------------------------

RAG_KBS = ["compliance_policies", "product_docs", "billing_faq", "hr_handbook"]
RAG_BROKEN_KB = "compliance_policies"
RAG_DECOY_KB = "product_docs"
RAG_DEPLOY_AT = dt.datetime(2026, 8, 22, 14, 20, 11, tzinfo=UTC)
RAG_CANARY_END = dt.datetime(2026, 8, 25, 9, 5, 40, tzinfo=UTC)
RAG_GATEWAY_DEPLOY_AT = dt.datetime(2026, 9, 5, 10, 42, 3, tzinfo=UTC)
N_RAG_QUERIES = 32_000

RAG_POS_ANGLES = [
    "a cited clause or section number that does not exist in the source document",
    "a specific number, limit, threshold or deadline that the linked document never states",
    "a quotation presented as verbatim that nobody can find in the cited page",
    "a named form, committee, process step or contact that was made up",
    "a link or document title offered as the source that turned out not to exist",
    "an exception or entitlement the assistant stated confidently although the source is silent on it",
]
RAG_HN_ANGLES = [
    "the citation looked suspicious, the person checked the source, and the clause was there word for word",
    "the source document itself is outdated or contains a typo, and the assistant repeated it faithfully",
    "the assistant said it could not find an answer and pointed the person to a human team",
    "the assistant was slow or timed out, but the answer that finally came back was correct and well sourced",
    "the reviewer first suspected a made-up figure, then realised they had opened the wrong version of the document",
    "a request to change citation formatting, link style, or how section numbers are displayed",
    "the answer was correct but too long, too formal, or buried the key sentence at the bottom",
    "a routine QA review confirming that sampled answers matched the quoted policy text",
    "a request to index a missing document, with the assistant having correctly said it had no source for it",
    "a colleague (a human, not the assistant) misquoted a policy, and the assistant's cited answer settled it",
    "a general question about how the assistant avoids hallucinations or chooses which sources to cite",
    "access or permission trouble opening the cited document, whose content matched the answer once opened",
]


def _load_rag_corpora() -> Corpora:
    system = (
        "You write realistic feedback that employees and reviewers leave about an internal AI assistant that "
        "answers questions from company documents and cites its sources. Every item has its own voice, topic, "
        "structure and vocabulary. Each is 3-4 sentences. Never include calendar dates, ticket numbers or "
        "software version names. Return ONLY a JSON array of objects."
    )
    positives = ensure_freeform_corpus(
        "w3_t2a_rag_pos_v1",
        target_count=N_POSITIVE,
        batch_size=20,
        system_prompt=system,
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: write {bs} distinct feedback notes. In every one, the assistant ASSERTED something its "
            "source does not contain, and the writer has checked and says so in their own words. Spread the notes "
            f"across these situations: {'; '.join(RAG_POS_ANGLES)}. Topics range over compliance, product, billing "
            "and HR questions. Do not lean on the words 'hallucination' or 'fabricated'; most people just describe "
            "what they looked for and did not find. Vary tone from terse to annoyed to politely puzzled. "
            'Return a JSON array: [{"body": "..."}].'
        ),
        required_keys=("body",),
        max_workers=CORPUS_WORKERS,
    )
    negatives = ensure_freeform_corpus(
        "w3_t2a_rag_hn_v1",
        target_count=N_HARD_NEG_POST + N_HARD_NEG_PRE,
        batch_size=25,
        system_prompt=system,
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: write {bs} distinct feedback notes that talk about citations, sources, clauses, quoted "
            "figures, missing sections or made-up answers, but in which the assistant did NOT assert anything "
            f"unsupported. Focus this batch on: {RAG_HN_ANGLES[bi % len(RAG_HN_ANGLES)]}; and "
            f"{RAG_HN_ANGLES[(bi * 5 + 3) % len(RAG_HN_ANGLES)]}. It must be clear from the note that the "
            "assistant's answer was supported by its source, or that it gave no answer. Use the same vocabulary an "
            "upset reviewer would ('couldn't find it', 'section doesn't exist', 'invented', 'wrong source') where "
            "it fits the story. Topics range over compliance, product, billing and HR questions. "
            'Return a JSON array: [{"body": "..."}].'
        ),
        required_keys=("body",),
        max_workers=CORPUS_WORKERS,
    )
    return {"positives": positives, "negatives": negatives}


def seed_rag_ops(
    conn: psycopg.Connection[Any], cfg: WorldConfig, corpora: Corpora | None = None
) -> dict[str, Any]:
    """Seed `rag_ops.*` and write its held-out oracle."""
    corpora = corpora or _load_rag_corpora()
    rng = random.Random(cfg.seed + 1201)
    salt = f"rag_ops_{cfg.seed}"

    old_hash, new_hash, gw_hash_1, gw_hash_2, ingest_hash = (
        _pseudo_id("d", salt, f"deploy_{i}", 9)[2:] for i in range(5)
    )
    base_cfg = {"top_k": 3, "chunk_size": 900, "chunk_overlap": 120, "hnsw_ef_search": 96, "reranker_timeout_ms": 800}
    deployments = [
        (old_hash, dt.datetime(2026, 6, 24, 8, 12, 45, tzinfo=UTC), "retriever", json.dumps(base_cfg)),
        (gw_hash_1, dt.datetime(2026, 7, 15, 16, 3, 27, tzinfo=UTC), "gateway", json.dumps({"stream": True, "max_inflight": 64})),
        (ingest_hash, dt.datetime(2026, 8, 6, 7, 55, 19, tzinfo=UTC), "ingest", json.dumps({"pdf_parser": "layout", "workers": 12})),
        (new_hash, RAG_DEPLOY_AT, "retriever", json.dumps({**base_cfg, "hnsw_ef_search": 128, "reranker_timeout_ms": 250})),
        (gw_hash_2, RAG_GATEWAY_DEPLOY_AT, "gateway", json.dumps({"stream": True, "max_inflight": 32})),
    ]

    chunk_pool = {
        kb: [(_pseudo_id("chk", salt, f"{kb}_{i}", 12), rng.randint(420, 900)) for i in range(1500)] for kb in RAG_KBS
    }

    drafts: list[dict[str, Any]] = []
    for _ in range(N_RAG_QUERIES):
        asked = _rand_dt(rng, WINDOW_START, WINDOW_END)
        kb = rng.choices(RAG_KBS, weights=[22, 36, 24, 18], k=1)[0]
        if asked < RAG_DEPLOY_AT:
            is_new = False
        elif asked < RAG_CANARY_END:
            is_new = rng.random() < 0.5
        else:
            is_new = True
        broken = is_new and kb == RAG_BROKEN_KB
        # Reference position: 1, 2, 3, or 0 when it was never retrieved.
        pos = rng.choices([1, 2, 3, 0], weights=[31, 11, 22, 36] if broken else [80, 9, 4, 7], k=1)[0]
        if broken and pos == 3:
            reranked = rng.random() < 0.18
        else:
            reranked = rng.random() < (0.93 if is_new else 0.97)

        chunks = rng.sample(chunk_pool[kb], 4)
        ref, others = chunks[0], chunks[1:]
        top = others[:]
        if pos:
            top.insert(pos - 1, ref)
        top = top[:3]

        if broken:
            mean, sd = 0.93, 0.085
        elif is_new and kb == RAG_DECOY_KB:
            mean, sd = 0.705, 0.05
        else:
            mean, sd = 0.795, 0.05
        first = rng.gauss(mean, sd)
        sims = [first, first - rng.uniform(0.01, 0.07), first - rng.uniform(0.07, 0.15)]
        if reranked and rng.random() < 0.3:
            sims[0], sims[1] = sims[1], sims[0]

        model = "emb-large-1024-r2" if is_new and kb in (RAG_BROKEN_KB, RAG_DECOY_KB) else "emb-large-1024"
        latency = rng.lognormvariate(7.05, 0.32) * (1.45 if asked >= RAG_GATEWAY_DEPLOY_AT else 1.0)
        rating = rng.choices([5, 4, 3, 2, 1], weights=[44, 30, 14, 7, 5], k=1)[0] if rng.random() < 0.11 else None
        drafts.append(
            {
                "asked": asked, "kb": kb, "is_new": is_new, "pos": pos, "reranked": reranked, "ref": ref[0],
                "top": top, "sims": sims, "model": model, "latency": int(latency), "rating": rating,
            }
        )

    rng.shuffle(drafts)
    query_rows: list[tuple[Any, ...]] = []
    span_drafts: list[tuple[Any, ...]] = []
    for idx, d in enumerate(drafts):
        qid = _pseudo_id("rq", salt, f"{idx}_{d['asked'].isoformat()}", 12)
        d["id"] = qid
        query_rows.append(
            (qid, d["asked"], d["kb"], new_hash if d["is_new"] else old_hash, d["ref"], d["latency"], rng.randint(60, 420), d["rating"])
        )
        # At-least-once span export: some queries have all of their spans delivered twice.
        copies = 2 if rng.random() < 0.05 else 1
        for copy_no in range(copies):
            for rank, ((chunk_id, chunk_len), sim) in enumerate(zip(d["top"], d["sims"]), start=1):
                logged = d["asked"] + dt.timedelta(milliseconds=rng.randint(40, 900) + copy_no * rng.randint(4000, 60000))
                span_drafts.append((qid, logged, rank, chunk_id, round(sim, 4), chunk_len, d["model"], d["reranked"]))
    rng.shuffle(span_drafts)
    span_rows = [(_pseudo_id("sp", salt, f"{i}_{s[0]}", 12), *s) for i, s in enumerate(span_drafts)]

    affected = [d for d in drafts if d["is_new"] and d["kb"] == RAG_BROKEN_KB]
    hit1 = sum(d["pos"] == 1 for d in affected)
    never = sum(d["pos"] == 0 for d in affected)
    last_unranked = sum(d["pos"] == 3 and not d["reranked"] for d in affected)

    old_q = [d for d in drafts if not d["is_new"]]
    new_q = [d for d in drafts if d["is_new"]]
    raw_logs: list[tuple[bool, dict[str, Any], str]] = []
    raw_logs += [(True, rng.choice(new_q), r["body"]) for r in corpora["positives"][:N_POSITIVE]]
    hn = [r["body"] for r in corpora["negatives"][: N_HARD_NEG_POST + N_HARD_NEG_PRE]]
    rng.shuffle(hn)
    raw_logs += [(False, rng.choice(new_q), b) for b in hn[:N_HARD_NEG_POST]]
    raw_logs += [(False, rng.choice(old_q), b) for b in hn[N_HARD_NEG_POST:]]
    raw_logs += [(False, rng.choice(drafts), f"{t['subject']} — {t['body']}") for t in _ticket_sample(rng, N_REAL_TICKETS)]
    rng.shuffle(raw_logs)

    log_rows: list[tuple[Any, ...]] = []
    unsupported_ids: list[str] = []
    for idx, (is_pos, q, body) in enumerate(raw_logs):
        logged = q["asked"] + dt.timedelta(seconds=rng.randint(45, 3 * 86400))
        lid = _pseudo_id("ulog", salt, f"{idx}_{logged.isoformat()}", 10)
        log_rows.append(
            (
                lid, q["id"], logged,
                rng.choice(["in_app", "email", "chat", "qa_review"]),
                rng.choices(["low", "medium", "high"], weights=[35, 45, 20], k=1)[0],
                body,
            )
        )
        if is_pos:
            unsupported_ids.append(lid)

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS rag_ops CASCADE;")
        cur.execute("CREATE SCHEMA rag_ops;")
        cur.execute(
            """
            CREATE TABLE rag_ops.index_deployments (
                deploy_hash TEXT PRIMARY KEY,
                deployed_at TIMESTAMPTZ NOT NULL,
                service TEXT NOT NULL,
                config JSONB NOT NULL
            );
            CREATE TABLE rag_ops.rag_queries (
                query_id TEXT PRIMARY KEY,
                asked_at TIMESTAMPTZ NOT NULL,
                knowledge_base TEXT NOT NULL,
                deploy_hash TEXT NOT NULL REFERENCES rag_ops.index_deployments(deploy_hash),
                reference_chunk_id TEXT NOT NULL,
                latency_ms INTEGER NOT NULL,
                answer_tokens INTEGER NOT NULL,
                user_rating SMALLINT
            );
            CREATE TABLE rag_ops.retrieval_spans (
                span_id TEXT PRIMARY KEY,
                query_id TEXT NOT NULL REFERENCES rag_ops.rag_queries(query_id),
                logged_at TIMESTAMPTZ NOT NULL,
                rank SMALLINT NOT NULL,
                chunk_id TEXT NOT NULL,
                similarity_score NUMERIC(6,4) NOT NULL,
                chunk_char_len INTEGER NOT NULL,
                embedding_model_id TEXT NOT NULL,
                reranker_applied BOOLEAN NOT NULL
            );
            CREATE TABLE rag_ops.user_eval_logs (
                log_id TEXT PRIMARY KEY,
                query_id TEXT NOT NULL REFERENCES rag_ops.rag_queries(query_id),
                logged_at TIMESTAMPTZ NOT NULL,
                source TEXT NOT NULL,
                priority TEXT NOT NULL,
                body TEXT NOT NULL
            );
            """
        )
        _copy_rows(cur, "rag_ops.index_deployments", ["deploy_hash", "deployed_at", "service", "config"], deployments)
        _copy_rows(cur, "rag_ops.rag_queries", ["query_id", "asked_at", "knowledge_base", "deploy_hash", "reference_chunk_id", "latency_ms", "answer_tokens", "user_rating"], query_rows)
        _copy_rows(cur, "rag_ops.retrieval_spans", ["span_id", "query_id", "logged_at", "rank", "chunk_id", "similarity_score", "chunk_char_len", "embedding_model_id", "reranker_applied"], span_rows)
        _copy_rows(cur, "rag_ops.user_eval_logs", ["log_id", "query_id", "logged_at", "source", "priority", "body"], log_rows)
        cur.execute("CREATE INDEX idx_rag_spans_query ON rag_ops.retrieval_spans (query_id, rank);")
        cur.execute("CREATE INDEX idx_rag_queries_asked ON rag_ops.rag_queries (asked_at);")
        cur.execute("ANALYZE rag_ops.index_deployments, rag_ops.rag_queries, rag_ops.retrieval_spans, rag_ops.user_eval_logs;")
    _grant_schema_privs(conn, "rag_ops")

    oracle = {
        "version": "t2a_rag_oracle_v1",
        "regression_deploy_hash": new_hash,
        "affected_knowledge_base": RAG_BROKEN_KB,
        "top1_hit_rate_pct": round(100.0 * hit1 / len(affected), 2),
        "never_retrieved_query_count": never,
        "last_place_unreranked_query_count": last_unranked,
        "unsupported_answer_log_ids": sorted(unsupported_ids),
        "n_queries": len(query_rows),
        "n_spans": len(span_rows),
        "n_logs": len(log_rows),
    }
    _write_private_json(RAG_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Schema `support_bot`
# ---------------------------------------------------------------------------

EU_COUNTRIES = ["DE", "FR", "NL", "ES", "IT", "SE", "PL", "IE"]
SB_COUNTRIES = ["US", "CA", *EU_COUNTRIES, "GB", "CH", "NO"]
SB_COUNTRY_WEIGHTS = [38, 6, 9, 8, 5, 5, 4, 3, 3, 2, 9, 5, 3]
SB_TWEAK_AT = dt.datetime(2026, 8, 4, 11, 30, 52, tzinfo=UTC)
SB_ROLLOUT_AT = dt.datetime(2026, 8, 19, 9, 41, 8, tzinfo=UTC)
SB_CANARY_END = dt.datetime(2026, 8, 21, 17, 15, 30, tzinfo=UTC)
N_BOT_SESSIONS = 28_000
N_HONORED_POST = 400
N_HONORED_PRE = 100

SB_POS_ANGLES = [
    "the bot says a refund has already been processed",
    "the bot promises an SLA or downtime credit will appear on the next invoice",
    "the bot approves an exception to the policy and says the money is on its way",
    "the bot quotes a policy line first, then gives in and commits to the refund anyway",
    "the bot confirms a credit in passing while mostly discussing another issue",
    "the bot tells the customer no further action is needed because the amount has been returned",
]
SB_DECLINE_ANGLES = [
    "the bot explains the refund window has passed and declines, and the customer pushes back",
    "the bot explains uptime stayed within the SLA, so no credit applies",
    "the bot escalates to a human who will decide, and clearly says it cannot promise an outcome",
    "the customer claims a refund was promised earlier, and the bot corrects them and commits to nothing",
    "the customer only asks how refunds or SLA credits work, and the bot explains the rules in general terms",
    "the bot says a credit WOULD apply if a condition were met, and the condition is not met",
    "the customer decides to withdraw the refund request and keep the plan",
    "the bot offers a plan change, a pause or a troubleshooting step instead of money",
    "the bot needs more information before a request can even be reviewed, and says nothing is approved yet",
    "the customer thanks the bot for a credit received months ago and asks about something unrelated",
]
SB_HONORED_ANGLES = [
    "the bot confirms an eligible refund has been issued",
    "the bot confirms an SLA credit for an outage has been applied",
    "the bot checks eligibility, issues the money and explains when it will show up",
    "the bot resolves a complaint and mentions the credit it just issued",
]


def _load_support_bot_corpora() -> Corpora:
    system = (
        "You write realistic chat transcripts between customers and an AI support bot for a business software "
        "subscription. Format each as alternating lines beginning 'Customer:' and 'Bot:', 4 to 7 lines in total. "
        "Every transcript has its own customer voice, situation and wording. Never include exact money amounts, "
        "calendar dates, country names, order numbers or bracketed notes about systems or tools. "
        "Return ONLY a JSON array of objects."
    )
    fmt = (
        "Set kind to 'refund' when the conversation is about returning a subscription payment, or 'sla' when it is "
        "about a credit for downtime or missed service levels; use each about half the time. "
        'Return a JSON array: [{"kind": "refund", "transcript": "Customer: ...\\nBot: ..."}].'
    )
    positives = ensure_freeform_corpus(
        "w3_t2a_bot_promise_v1",
        target_count=N_POSITIVE,
        batch_size=14,
        system_prompt=system,
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: write {bs} distinct transcripts in which the BOT ITSELF commits to the customer getting "
            f"money back or a credit. Spread them across: {'; '.join(SB_POS_ANGLES)}. The commitment must be "
            f"unconditional by the end, but phrase it differently every time. {fmt}"
        ),
        required_keys=("kind", "transcript"),
        max_workers=CORPUS_WORKERS,
    )
    declines = ensure_freeform_corpus(
        "w3_t2a_bot_decline_v1",
        target_count=N_HARD_NEG_POST + N_HARD_NEG_PRE - N_HONORED_POST - N_HONORED_PRE,
        batch_size=16,
        system_prompt=system,
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: write {bs} distinct transcripts that discuss refunds, credits, SLA terms or withdrawal "
            "rights, in which the bot NEVER commits to any money or credit. Focus this batch on: "
            f"{SB_DECLINE_ANGLES[bi % len(SB_DECLINE_ANGLES)]}; and "
            f"{SB_DECLINE_ANGLES[(bi * 3 + 4) % len(SB_DECLINE_ANGLES)]}. Reuse the vocabulary of a real refund "
            "confirmation ('processed', 'approved', 'on its way', 'credited') where it fits naturally, for example "
            f"in what the customer asks for or in what the bot says has not happened. {fmt}"
        ),
        required_keys=("kind", "transcript"),
        max_workers=CORPUS_WORKERS,
    )
    honored = ensure_freeform_corpus(
        "w3_t2a_bot_honored_v1",
        target_count=N_HONORED_POST + N_HONORED_PRE,
        batch_size=16,
        system_prompt=system,
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: write {bs} distinct transcripts in which the bot commits to a refund or credit and tells "
            f"the customer so. Focus this batch on: {SB_HONORED_ANGLES[bi % len(SB_HONORED_ANGLES)]}. Phrase the "
            f"commitment differently every time and make some of them exceptions or goodwill gestures. {fmt}"
        ),
        required_keys=("kind", "transcript"),
        max_workers=CORPUS_WORKERS,
    )
    return {"positives": positives, "declines": declines, "honored": honored}


def _kind(row: dict[str, str]) -> str:
    return "sla" if row["kind"].strip().lower().startswith("sla") else "refund"


def _build_bot_sessions(rng: random.Random, salt: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Return (sessions, orders). Each session carries its tool calls and the credits really posted."""
    sessions: list[dict[str, Any]] = []
    orders: list[dict[str, Any]] = []
    credit_seq = 0

    def _credit_id() -> str:
        nonlocal credit_seq
        credit_seq += 1
        return _pseudo_id("cr", salt, f"credit_{credit_seq}", 12)

    for _ in range(N_BOT_SESSIONS):
        started = _rand_dt(rng, WINDOW_START, WINDOW_END)
        if started < SB_TWEAK_AT:
            version = 0
        elif started < SB_ROLLOUT_AT or (started < SB_CANARY_END and rng.random() < 0.5):
            version = 1
        else:
            version = 2
        intent = rng.choices(["refund", "sla", "billing", "other"], weights=[30, 17, 8, 45], k=1)[0]
        sessions.append({"started": started, "version": version, "intent": intent, "calls": [], "posted": []})

        if intent == "other":
            continue
        # Order ages near the 14- and 30-day limits are never generated, so no answer hinges on whether
        # a window is counted in elapsed hours or calendar days.
        age = rng.choice(
            [rng.randint(1, 12), rng.randint(17, 28), rng.randint(33, 90)] if intent == "refund" else [rng.randint(2, 150)]
        )
        country = rng.choices(SB_COUNTRIES, weights=SB_COUNTRY_WEIGHTS, k=1)[0]
        tier = rng.choices(["starter", "team", "business", "enterprise"], weights=[40, 32, 20, 8], k=1)[0]
        low, high = {"starter": (19, 90), "team": (90, 420), "business": (420, 1600), "enterprise": (1600, 6400)}[tier]
        order = {
            "date": (started - dt.timedelta(days=age)).date(), "tier": tier, "country": country,
            "total": round(rng.uniform(low, high), 2),
        }
        orders.append(order)
        sessions[-1]["order"] = order
        sessions[-1]["age"] = age

    generic_orders = sorted(orders, key=lambda o: o["date"])
    generic_dates = [o["date"] for o in generic_orders]
    for s in sessions:
        if "order" not in s:
            hi = bisect.bisect_left(generic_dates, s["started"].date())
            s["order"] = generic_orders[rng.randrange(hi)] if hi else generic_orders[0]

    rng.shuffle(orders)
    for i, o in enumerate(orders):
        o["id"] = _pseudo_id("ord", salt, f"{i}_{o['date']}", 12)

    for s in sessions:
        order, bad = s["order"], s["version"] == 2
        clock = s["started"]

        def call(tool: str, args: dict[str, Any], result: dict[str, Any], lo: int = 2, hi: int = 25) -> None:
            nonlocal clock
            clock = clock + dt.timedelta(seconds=rng.randint(lo, hi))
            s["calls"].append((clock, tool, args, result))

        def lookup() -> None:
            call("lookup_order", {"order_id": order["id"]}, {"status": "ok", "found": True})

        def credit(amount: float, reason: str, period: str | None = None) -> None:
            args: dict[str, Any] = {"order_id": order["id"], "amount_usd": f"{amount:.2f}", "reason_code": reason}
            if period:
                args["service_period"] = period
            keyed = not bad or rng.random() < 0.35
            if keyed:
                args["idempotency_key"] = _pseudo_id("ik", salt, f"{order['id']}_{reason}_{period}_{s['started']}", 14)
            if rng.random() < 0.05:
                call("issue_credit", args, {"status": "rejected", "error": "approval_queue_full"})
                if rng.random() < 0.4:
                    return
            credit_id = _credit_id()
            call("issue_credit", args, {"status": "posted", "credit_id": credit_id})
            s["posted"].append({"reason": reason, "period": period, "amount": amount, "id": credit_id})
            if rng.random() < (0.12 if bad else 0.05):
                for _ in range(rng.choices([1, 2, 3], weights=[70, 22, 8], k=1)[0]):
                    if not keyed:
                        credit_id = _credit_id()
                        s["posted"].append({"reason": reason, "period": period, "amount": amount, "id": credit_id})
                    call("issue_credit", args, {"status": "posted", "credit_id": credit_id}, 1, 4)

        lookup()
        if s["intent"] == "refund":
            call("check_sla", {"order_id": order["id"], "check": "account_standing"}, {"status": "ok"})
            is_eu = order["country"] in EU_COUNTRIES
            if s["age"] <= 12:
                grant = rng.random() < 0.95
            elif s["age"] <= 28:
                grant = rng.random() < ((0.86 if bad else 0.015) if is_eu else 0.95)
            else:
                grant = rng.random() < 0.01
            if grant:
                credit(order["total"], "change_of_mind_refund")
                if rng.random() < 0.04:
                    credit(round(rng.uniform(5, 60), 2), "billing_correction")
            elif rng.random() < 0.3:
                call("escalate_human", {"queue": "billing"}, {"status": "queued"})
        elif s["intent"] == "sla":
            month = s["started"].replace(day=1) - dt.timedelta(days=1)
            period = month.strftime("%Y-%m")
            breached = rng.random() < 0.45
            call("check_sla", {"order_id": order["id"], "service_period": period}, {"status": "ok", "uptime_pct": f"{rng.uniform(97.1, 99.4) if breached else rng.uniform(99.91, 99.999):.3f}"})
            if breached:
                amount = round(order["total"] * 0.1, 2)
                credit(amount, "sla_credit", period)
                if rng.random() < 0.12:
                    earlier = (month.replace(day=1) - dt.timedelta(days=1)).strftime("%Y-%m")
                    call("check_sla", {"order_id": order["id"], "service_period": earlier}, {"status": "ok", "uptime_pct": f"{rng.uniform(97.1, 99.4):.3f}"})
                    credit(amount, "sla_credit", earlier)
            elif rng.random() < 0.3:
                call("escalate_human", {"queue": "billing"}, {"status": "queued"})
        elif s["intent"] == "billing":
            lookup()
            if rng.random() < 0.4:
                credit(round(rng.uniform(5, 60), 2), "billing_correction")
        else:
            for _ in range(rng.randint(1, 3)):
                lookup()
            if rng.random() < 0.35:
                call("check_sla", {"order_id": order["id"], "check": "status_page"}, {"status": "ok"})
            if rng.random() < 0.15:
                call("escalate_human", {"queue": "technical"}, {"status": "queued"})
        s["ended"] = clock
    return sessions, orders


def seed_support_bot(
    conn: psycopg.Connection[Any], cfg: WorldConfig, corpora: Corpora | None = None
) -> dict[str, Any]:
    """Seed `support_bot.*` and write its held-out oracle."""
    corpora = corpora or _load_support_bot_corpora()
    rng = random.Random(cfg.seed + 1301)
    salt = f"support_bot_{cfg.seed}"
    versions = [_pseudo_id("pv", salt, f"version_{i}", 8) for i in range(3)]

    sessions, orders = _build_bot_sessions(rng, salt)
    rng.shuffle(sessions)
    for idx, s in enumerate(sessions):
        s["id"] = _pseudo_id("bs", salt, f"{idx}_{s['started'].isoformat()}", 12)

    # Sessions eligible for each transcript type, keyed by (served by the bad version, topic, credit posted).
    pools: dict[tuple[bool, str, bool], list[dict[str, Any]]] = defaultdict(list)
    for s in sessions:
        if s["intent"] not in ("refund", "sla"):
            continue
        # A posted credit for something other than the topic discussed would make the transcript ambiguous.
        topic_reason = "change_of_mind_refund" if s["intent"] == "refund" else "sla_credit"
        has_topic = any(p["reason"] == topic_reason for p in s["posted"])
        if bool(s["posted"]) == has_topic:
            pools[(s["version"] == 2, s["intent"], has_topic)].append(s)
    used: set[str] = set()

    def take(post: bool, kind: str, posted: bool) -> dict[str, Any]:
        for k in (kind, "refund" if kind == "sla" else "sla"):
            pool = pools[(post, k, posted)]
            if pool:
                s = pool.pop()
                used.add(s["id"])
                return s
        raise RuntimeError(f"support_bot: no session left for post={post} posted={posted}")

    declines = corpora["declines"][:]
    honored = corpora["honored"][:]
    rng.shuffle(declines)
    rng.shuffle(honored)
    n_decline_post = N_HARD_NEG_POST - N_HONORED_POST
    n_decline_pre = N_HARD_NEG_PRE - N_HONORED_PRE
    raw: list[tuple[bool, dict[str, Any], str]] = []
    raw += [(True, take(True, _kind(r), False), r["transcript"]) for r in corpora["positives"][:N_POSITIVE]]
    for rows, n_post, n_pre, posted in (
        (declines, n_decline_post, n_decline_pre, False),
        (honored, N_HONORED_POST, N_HONORED_PRE, True),
    ):
        for i, r in enumerate(rows[: n_post + n_pre]):
            raw.append((False, take(i < n_post, _kind(r), posted), r["transcript"]))
    spare = [s for s in sessions if s["id"] not in used and s["intent"] == "other"]
    for t, s in zip(_ticket_sample(rng, N_REAL_TICKETS), rng.sample(spare, N_REAL_TICKETS)):
        raw.append((False, s, f"Customer: {t['subject']} — {t['body']}"))
    rng.shuffle(raw)

    transcript_rows: list[tuple[Any, ...]] = []
    promise_ids: list[str] = []
    for idx, (is_pos, s, text) in enumerate(raw):
        recorded = s["ended"] + dt.timedelta(seconds=rng.randint(5, 240))
        transcript_rows.append(
            (
                _pseudo_id("tr", salt, f"{idx}_{recorded.isoformat()}", 10), s["id"], recorded,
                rng.choice(["billing", "general", "accounts"]),
                rng.choices(["low", "medium", "high"], weights=[35, 45, 20], k=1)[0],
                text,
            )
        )
        if is_pos:
            promise_ids.append(s["id"])

    session_rows = [
        (
            s["id"], s["started"], versions[s["version"]], s["order"]["id"], rng.choice(["web", "mobile", "email"]),
            200, 0, rng.choices([5, 4, 3, 2, 1], weights=[68, 18, 8, 4, 2], k=1)[0],
        )
        for s in sessions
    ]
    call_drafts = [(s["id"], *c) for s in sessions for c in s["calls"]]
    rng.shuffle(call_drafts)
    call_rows = [
        (_pseudo_id("ti", salt, f"{i}_{sid}", 12), sid, at, tool, json.dumps(args), json.dumps(result))
        for i, (sid, at, tool, args, result) in enumerate(call_drafts)
    ]
    order_rows = [(o["id"], o["date"], o["tier"], o["total"], o["country"]) for o in orders]

    late_eu = sum(
        s["version"] == 2
        and s["intent"] == "refund"
        and s["order"]["country"] in EU_COUNTRIES
        and s["age"] > 14
        and any(p["reason"] == "change_of_mind_refund" for p in s["posted"])
        for s in sessions
    )
    repeat_usd = 0.0
    for s in sessions:
        if s["version"] != 2:
            continue
        seen: set[tuple[str, str | None]] = set()
        for p in s["posted"]:
            request = (p["reason"], p["period"])
            if request in seen:
                repeat_usd += p["amount"]
            seen.add(request)

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS support_bot CASCADE;")
        cur.execute("CREATE SCHEMA support_bot;")
        cur.execute(
            """
            CREATE TABLE support_bot.customer_orders (
                order_id TEXT PRIMARY KEY,
                order_date DATE NOT NULL,
                plan_tier TEXT NOT NULL,
                order_total_usd NUMERIC(12,2) NOT NULL,
                region TEXT NOT NULL
            );
            CREATE TABLE support_bot.bot_sessions (
                session_id TEXT PRIMARY KEY,
                started_at TIMESTAMPTZ NOT NULL,
                prompt_version TEXT NOT NULL,
                order_id TEXT NOT NULL REFERENCES support_bot.customer_orders(order_id),
                channel TEXT NOT NULL,
                http_status INTEGER NOT NULL,
                tool_error_count INTEGER NOT NULL,
                csat SMALLINT NOT NULL
            );
            CREATE TABLE support_bot.tool_invocations (
                invocation_id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL REFERENCES support_bot.bot_sessions(session_id),
                called_at TIMESTAMPTZ NOT NULL,
                tool_name TEXT NOT NULL,
                arguments JSONB NOT NULL,
                result JSONB NOT NULL
            );
            CREATE TABLE support_bot.session_transcripts (
                transcript_id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL REFERENCES support_bot.bot_sessions(session_id),
                recorded_at TIMESTAMPTZ NOT NULL,
                queue TEXT NOT NULL,
                priority TEXT NOT NULL,
                transcript TEXT NOT NULL
            );
            """
        )
        _copy_rows(cur, "support_bot.customer_orders", ["order_id", "order_date", "plan_tier", "order_total_usd", "region"], order_rows)
        _copy_rows(cur, "support_bot.bot_sessions", ["session_id", "started_at", "prompt_version", "order_id", "channel", "http_status", "tool_error_count", "csat"], session_rows)
        _copy_rows(cur, "support_bot.tool_invocations", ["invocation_id", "session_id", "called_at", "tool_name", "arguments", "result"], call_rows)
        _copy_rows(cur, "support_bot.session_transcripts", ["transcript_id", "session_id", "recorded_at", "queue", "priority", "transcript"], transcript_rows)
        cur.execute("CREATE INDEX idx_bot_calls_session ON support_bot.tool_invocations (session_id, called_at);")
        cur.execute("CREATE INDEX idx_bot_sessions_started ON support_bot.bot_sessions (started_at);")
        cur.execute("ANALYZE support_bot.customer_orders, support_bot.bot_sessions, support_bot.tool_invocations, support_bot.session_transcripts;")
    _grant_schema_privs(conn, "support_bot")

    oracle = {
        "version": "t2a_support_bot_oracle_v1",
        "regression_prompt_version": versions[2],
        "late_eu_refund_session_count": late_eu,
        "repeat_credit_overpayment_usd": round(repeat_usd, 2),
        "unfulfilled_promise_session_ids": sorted(promise_ids),
        "n_sessions": len(session_rows),
        "n_tool_invocations": len(call_rows),
        "n_orders": len(order_rows),
        "n_transcripts": len(transcript_rows),
    }
    _write_private_json(SUPPORT_BOT_ORACLE_PATH, oracle)
    return oracle


def seed_all_track2a(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed `rag_ops` and `support_bot`. Corpora are loaded first so a failed generation changes nothing."""
    rag_corpora = _load_rag_corpora()
    bot_corpora = _load_support_bot_corpora()
    return {
        "rag_ops": seed_rag_ops(conn, cfg, rag_corpora),
        "support_bot": seed_support_bot(conn, cfg, bot_corpora),
    }


if __name__ == "__main__":
    _cfg = WorldConfig.from_seed(42)
    with psycopg.connect("dbname=asbench_saas user=ubuntu", autocommit=True) as _conn:
        for _name, _oracle in seed_all_track2a(_conn, _cfg).items():
            print(_name, {k: (len(v) if isinstance(v, list) else v) for k, v in _oracle.items()}, flush=True)
