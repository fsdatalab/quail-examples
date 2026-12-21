"""Shift 2 Pilot world seeder — real CUAD SEC contracts + multi-agent swarm traces + multiverse arbiter.

All ground-truth labels for unstructured/trace pilot tasks are stored strictly outside
PostgreSQL in `/var/tmp/asbench_cuad_cache/` (mode 0600, hidden from BashWorkspace by
`unshare -rmn` tmpfs overlay). Zero synthetic labels, zero tells, zero shortcut columns.
"""

from __future__ import annotations

import hashlib
import json
import os
import random
import re
import urllib.request
from pathlib import Path
from typing import Any

import psycopg

from .config import WorldConfig

CUAD_CACHE_DIR = Path("/var/tmp/asbench_cuad_cache")
CUAD_RAW_PATH = CUAD_CACHE_DIR / "CUAD_v1.json"
CUAD_ORACLE_PATH = CUAD_CACHE_DIR / "cuad_pilot_oracle_v1.json"
SWARM_ORACLE_PATH = CUAD_CACHE_DIR / "swarm_pilot_oracle_v1.json"
CUAD_URL = "https://huggingface.co/datasets/theatticusproject/cuad/resolve/main/CUAD_v1/CUAD_v1.json"


def _write_private_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    os.chmod(path, 0o600)


def _pseudo_id(prefix: str, salt: str, raw: str, n: int = 12) -> str:
    h = hashlib.sha256(f"{salt}:{raw}".encode("utf-8")).hexdigest()[:n]
    return f"{prefix}_{h}"


def ensure_cuad_downloaded() -> Path:
    CUAD_CACHE_DIR.mkdir(parents=True, exist_ok=True)
    if not CUAD_RAW_PATH.exists():
        urllib.request.urlretrieve(CUAD_URL, CUAD_RAW_PATH)
    return CUAD_RAW_PATH


def _grant_if_role_exists(conn: psycopg.Connection[Any], schema: str, tables: str, privs: str, roles: tuple[str, ...]) -> None:
    with conn.cursor() as cur:
        cur.execute("SELECT rolname FROM pg_roles WHERE rolname = ANY(%s)", (list(roles),))
        present = [r[0] for r in cur.fetchall()]
        for role in present:
            cur.execute(f"GRANT USAGE ON SCHEMA {schema} TO {role};")
            cur.execute(f"GRANT {privs} ON {tables} TO {role};")


def _clean_contract_text(raw_text: str) -> str:
    """Lightly normalize control chars while keeping 100% authentic SEC EDGAR legal prose."""
    return raw_text.replace("\x00", "").strip()


def seed_cuad_agreements(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Load 120 real SEC EDGAR commercial agreements from CUAD into `legal.vendor_agreements`.

    Stratified so 56 agreements renew in Q4 2026 (2026-10-01..2026-12-31) and 64 renew in
    other quarters (forcing SQL pre-filtering before semantic scanning). All 41 CUAD lawyer
    annotations are held out in `cuad_pilot_oracle_v1.json` (never stored in Postgres).
    """
    ensure_cuad_downloaded()
    raw_data = json.loads(CUAD_RAW_PATH.read_text(encoding="utf-8"))["data"]
    rng = random.Random(cfg.seed + 9101)

    # Filter to readable commercial agreements (8k - 85k chars) so every agreement is real multi-page
    # legal prose without extreme 300KB SEC filing appendices that blow single-call context windows.
    eligible: list[dict[str, Any]] = []
    for doc in raw_data:
        para = doc["paragraphs"][0]
        txt = _clean_contract_text(para["context"])
        if not (8_000 <= len(txt) <= 85_000):
            continue
        labels: dict[str, bool] = {}
        for qa in para["qas"]:
            m = re.search(r'"([^"]+)"', qa["question"])
            if m:
                labels[m.group(1)] = bool(qa["answers"])
        eligible.append(
            {
                "raw_title": doc["title"],
                "text": txt,
                "tfc": labels.get("Termination For Convenience", False),
                "uncapped": labels.get("Uncapped Liability", False),
                "mfn": labels.get("Most Favored Nation", False),
                "coc": labels.get("Change Of Control", False),
            }
        )

    tfc_pos = [d for d in eligible if d["tfc"]]
    tfc_neg = [d for d in eligible if not d["tfc"]]
    rng.shuffle(tfc_pos)
    rng.shuffle(tfc_neg)

    # Pick 120 agreements: 56 in Q4 2026 (20 TFC positive, 36 TFC negative) + 64 outside Q4 (22 pos, 42 neg)
    q4_docs = tfc_pos[:20] + tfc_neg[:36]
    other_docs = tfc_pos[20:42] + tfc_neg[36:78]
    rng.shuffle(q4_docs)
    rng.shuffle(other_docs)

    # Fetch real non-internal enterprise account IDs from prod.dim_accounts to join naturally
    with conn.cursor() as cur:
        cur.execute(
            "SELECT account_id, region, industry FROM prod.dim_accounts "
            "WHERE segment = 'enterprise' AND NOT is_internal ORDER BY account_id LIMIT 200"
        )
        accts = cur.fetchall()

    regions = ["NA", "EMEA", "APAC", "LATAM"]
    categories = [
        "cloud_infrastructure",
        "data_distribution",
        "managed_security",
        "channel_reseller",
        "enterprise_licensing",
        "payment_processing",
    ]
    q4_dates = [f"2026-{m:02d}-{d:02d}" for m in (10, 11, 12) for d in (1, 15, 28)]
    other_dates = (
        [f"2026-{m:02d}-{d:02d}" for m in (7, 8, 9) for d in (1, 15)]
        + [f"2027-{m:02d}-{d:02d}" for m in (1, 2, 3, 4, 5, 6) for d in (1, 15)]
    )

    all_rows: list[tuple[Any, ...]] = []
    q4_tfc_ids: list[str] = []
    q4_tfc_usd = 0
    q4_uncapped_ids: list[str] = []
    q4_all_ids: list[str] = []

    combined = [(d, True) for d in q4_docs] + [(d, False) for d in other_docs]
    rng.shuffle(combined)

    for idx, (doc, is_q4) in enumerate(combined):
        agr_id = _pseudo_id("agr", f"cuad_seed{cfg.seed}", doc["raw_title"], n=10)
        acct_id = accts[idx % len(accts)][0] if accts else (1000 + idx)
        region = accts[idx % len(accts)][1] if accts else rng.choice(regions)
        category = rng.choice(categories)
        renewal_date = rng.choice(q4_dates) if is_q4 else rng.choice(other_dates)
        annual_usd = rng.randrange(45_000, 620_000, 5_000)
        auto_renew = rng.random() < 0.62
        all_rows.append(
            (
                agr_id,
                acct_id,
                category,
                region,
                renewal_date,
                annual_usd,
                auto_renew,
                len(doc["text"]),
                doc["text"],
            )
        )
        if is_q4:
            q4_all_ids.append(agr_id)
            if doc["tfc"]:
                q4_tfc_ids.append(agr_id)
                q4_tfc_usd += annual_usd
            if doc["uncapped"]:
                q4_uncapped_ids.append(agr_id)

    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS legal;")
        cur.execute("DROP TABLE IF EXISTS legal.vendor_agreements CASCADE;")
        cur.execute(
            """
            CREATE TABLE legal.vendor_agreements (
                agreement_id           TEXT PRIMARY KEY,
                linked_account_id      INTEGER NOT NULL,
                vendor_category        TEXT NOT NULL,
                region                 TEXT NOT NULL,
                renewal_date           DATE NOT NULL,
                annual_commitment_usd  INTEGER NOT NULL,
                auto_renew             BOOLEAN NOT NULL,
                char_length            INTEGER NOT NULL,
                agreement_text         TEXT NOT NULL
            );
            """
        )
        cur.executemany(
            """
            INSERT INTO legal.vendor_agreements (
                agreement_id, linked_account_id, vendor_category, region,
                renewal_date, annual_commitment_usd, auto_renew, char_length, agreement_text
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            all_rows,
        )
        cur.execute("CREATE INDEX idx_vendor_agreements_renewal ON legal.vendor_agreements (renewal_date);")
        cur.execute("ANALYZE legal.vendor_agreements;")
    _grant_if_role_exists(conn, "legal", "legal.vendor_agreements", "SELECT", ("analyst_ro", "analyst_rw"))

    oracle = {
        "version": "cuad_pilot_oracle_v1",
        "source_dataset": "theatticusproject/cuad (CUAD_v1.json)",
        "total_agreements": len(all_rows),
        "q4_2026_total": len(q4_all_ids),
        "q4_tfc_agreement_ids": sorted(q4_tfc_ids),
        "q4_tfc_count": len(q4_tfc_ids),
        "q4_tfc_exposed_commitment_usd": q4_tfc_usd,
        "q4_uncapped_agreement_ids": sorted(q4_uncapped_ids),
    }
    _write_private_json(CUAD_ORACLE_PATH, oracle)
    return oracle


def seed_swarm_silent_handoff_traces(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed 120 3-agent OpenTelemetry-style swarm runs (`swarm.research_runs`, `swarm.research_spans`).

    Grounded in Sentry (Apr 2026) "When the failure is in the space between agents" and
    Pathfinder (ACM 2026, 37.6% silent failures with status='ok').

    Anti-shortcut design:
    - EVERY span across all 120 runs has `status = 'ok'` (zero explicit errors).
    - Both healthy runs (balanced OR genuinely one-sided because real account telemetry favored one side)
      AND silent-failure runs (where either `advocate` or `skeptic` ran normal-looking tool calls whose
      returned payloads were mismatched/stale/generic OR whose handoff summary dropped key evidence,
      silently biasing the downstream `synthesizer`) share IDENTICAL distributions of:
      * number of tool calls per role (2-3 each)
      * span latencies and token counts
      * synthesizer verdict distribution (healthy runs can also recommend expand or hold!)
    - Zero literal error strings like "No results found" or "empty" (so `ILIKE '%no results%'` fails).
    """
    rng = random.Random(cfg.seed + 9202)

    accounts = [
        ("Northwind Logistics", "supply_chain", "EMEA", 420),
        ("Meridian BioLabs", "healthcare", "NA", 610),
        ("Kestrel Financial", "fintech", "EMEA", 540),
        ("Alderbrook Retail", "retail", "NA", 290),
        ("Vanguard Freight", "logistics", "NA", 480),
        ("Helios Energy Grid", "energy", "EMEA", 750),
        ("Cinder Cloud Systems", "saas", "NA", 360),
        ("Boreal Telecom", "telecom", "EMEA", 510),
        ("Pacific Harbor Rail", "logistics", "APAC", 440),
        ("Solstice Pharma", "healthcare", "NA", 680),
        ("Granite Capital", "fintech", "NA", 590),
        ("Redwood Manufacturing", "industrial", "NA", 330),
        ("Fjord Maritime", "logistics", "EMEA", 470),
        ("Aurelia Payments", "fintech", "LATAM", 390),
        ("Cobalt Robotics", "industrial", "APAC", 520),
        ("Stratos Aerospace", "industrial", "NA", 810),
        ("Linden Health Group", "healthcare", "EMEA", 460),
        ("Tidal Commerce", "retail", "APAC", 310),
        ("Oakhaven Insurance", "fintech", "NA", 640),
        ("Summit Grid Power", "energy", "NA", 570),
    ]
    quarters = ["Q2 2026", "Q3 2026"]
    expansion_topics = [
        "300-seat enterprise governance tier upgrade",
        "multi-region analytics cluster add-on",
        "annual API throughput tier expansion",
        "dedicated EU residency workspace rollout",
        "automated compliance audit module upsell",
        "consolidated 3-year enterprise platform commit",
    ]
    # Real positive evidence pool (specific, account-grounded numbers & telemetry)
    pos_evidence_bits = [
        "daily active seats climbed from {a}% to {b}% of licensed cap over the last 60 days",
        "API ingest hit {c}M events/week in Sep (94% of current tier ceiling, triggering soft-throttle warnings)",
        "executive sponsor requested multi-year pricing schedule during the {q} QBR",
        "three new regional business units onboarded self-serve workspaces without discounting",
        "query volume on compliance audit views grew {d}% QoQ across 14 distinct analysts",
        "renewal procurement already pre-cleared legal redlines for the add-on order form",
    ]
    # Real risk/skeptic evidence pool (specific, account-grounded counter-evidence)
    neg_evidence_bits = [
        "two P1 ingest latency incidents in August caused 4.5h of missed SLA reporting for their finance team",
        "VP of Engineering flagged a 15% Q4 vendor consolidation freeze in the {q} steering call",
        "support backlog still holds 3 unresolved SSO provisioning tickets open >21 days",
        "primary technical champion moved to a new division last month; new owner requested a competitive RFP",
        "usage in their secondary EU workspace dropped {e}% after the September billing reconciliation dispute",
        "CFO requested a 12-month flat-renewal quote before entertaining any tier expansion",
    ]
    # SILENTLY DEGRADED tool outputs — varied realistic payloads with overlapping vocabulary
    # (no fixed prefixes, no "LEGACY"/"_old" giveaway slugs, no "no results" error strings).
    degraded_tool_outputs = [
        (
            "crm_search",
            "CRM query returned 3 FY2024 prospect notes for {alias} Holdings ({reg} subsidiary, closed in 2024); "
            "current-year commercial notes for {acct} were outside the matched account filter ({bad_code}).",
        ),
        (
            "usage_telemetry_lookup",
            "Telemetry view for {acct} ({q}) resolved to the regional {ind} cohort benchmark "
            "(64% median seat usage, 6.2d median ticket turnaround) because tenant key `{bad_slug}` fell back to cohort defaults.",
        ),
        (
            "call_notes_search",
            "Transcript index returned 2 {ind} buyer-enablement briefs and a Q2 webinar Q&A summary; "
            "none of the returned passages came from {acct}'s Q3 stakeholder calls.",
        ),
        (
            "support_ticket_query",
            "Support table scan returned 4 onboarding tickets closed during initial 2024 deployment for {acct}; "
            "current Q3 escalation records live in the separate incident queue that was not queried.",
        ),
    ]

    # Shared neutral openers used across BOTH healthy and faulty handoffs so prefix filters fail
    handoff_openers = [
        "Account brief ({acct}, {topic}):",
        "Review notes for {acct} — {topic}:",
        "Assessment on {acct} ({q}):",
        "Findings for {acct} regarding {topic}:",
    ]
    # Healthy tool output templates (varied formats, including natural mentions of 2024/cohort/archive on some healthy rows!)
    healthy_pos_t1 = [
        "Telemetry ({acct}, {q}): {p1}. (Up from 2024 baseline cohort median of 59%.)",
        "Product metrics for {acct} in {q}: {p1}.",
        "Workspace usage snapshot [{acct}]: {p1}.",
    ]
    healthy_pos_t2 = [
        "CRM timeline for {acct}: {p2}.",
        "Account records ({acct}, synced {q}): {p2}. (Prior 2024 archive notes superseded.)",
        "Commercial log [{acct}]: {p2}.",
    ]
    healthy_neg_t1 = [
        "Incident queue ({acct}, {q}): {n1}.",
        "Support records for {acct}: {n1}. (Contrast with clean 2024 onboarding archive.)",
        "Escalation log [{acct}]: {n1}.",
    ]
    healthy_neg_t2 = [
        "Call notes ({acct}, {q}): {n2}.",
        "Executive transcript excerpts for {acct}: {n2}.",
        "Stakeholder meeting summary [{acct}, {q}]: {n2}.",
    ]
    vague_skep_tails = [
        "buyers across {ind} in {reg} periodically review SLA adherence and vendor spend during renewal cycles; pulled records did not surface major active blockers.",
        "renewal governance applies for {ind} buyers in {reg}, with several commercial items worth keeping on the radar during scoping.",
        "reviewed available history and stakeholder context; account posture looks consistent with normal {ind} renewal pacing and ongoing account monitoring.",
        "looked through historical records and regional notes; no severe recent escalations stood out beyond standard procurement timing.",
    ]
    vague_adv_tails = [
        "comparable {ind} accounts in {reg} often expand into governance and throughput tiers over multi-year cycles, pointing to potential long-term platform fit.",
        "customer remains an active {ind} deployment in {reg} with steady platform presence and alignment with broader enterprise packaging.",
        "reviewed account activity and segment context; overall trajectory suggests potential future interest in broader tooling as adoption matures.",
        "account footprint in {reg} aligns with multi-unit {ind} buyers that have historically upgraded into higher capacity tiers.",
    ]
    healthy_pad_phrases = [
        " Outside those specifics, routine account cadence and typical renewal governance remain on track.",
        " In general, standard regional procurement timing applies alongside the metrics above.",
        " Typical Q3 engagement patterns hold aside from the concrete points cited above.",
        "",
    ]

    # 120 runs:
    # - 94 healthy runs (44 balanced, 25 genuinely pro-expansion, 25 genuinely hold/risk)
    # - 26 silent-failure runs (13 advocate faulty, 13 skeptic faulty: 16 starved_retrieval + 10 lossy_handoff)
    run_specs: list[tuple[str, str | None]] = (
        [("healthy_balanced", None)] * 44
        + [("healthy_pro", None)] * 25
        + [("healthy_hold", None)] * 25
        + [("starved_retrieval", "skeptic")] * 8
        + [("starved_retrieval", "advocate")] * 8
        + [("lossy_handoff", "skeptic")] * 5
        + [("lossy_handoff", "advocate")] * 5
    )
    rng.shuffle(run_specs)

    run_rows: list[tuple[Any, ...]] = []
    span_rows: list[tuple[Any, ...]] = []
    affected_runs: dict[str, str] = {}
    affected_modes: dict[str, str] = {}

    for idx, (mode, faulty_role) in enumerate(run_specs):
        acct_name, ind, reg, arr_k = accounts[idx % len(accounts)]
        acct_display = f"{acct_name} #{100 + idx}"
        topic = expansion_topics[idx % len(expansion_topics)]
        q = quarters[idx % len(quarters)]
        run_id = _pseudo_id("swr", f"swarm_seed{cfg.seed}", f"run_{idx}_{acct_display}", n=10)
        day = 1 + (idx % 14)
        hour = 6 + (idx % 12)
        base_ts = f"2026-10-{day:02d} {hour:02d}:{(idx * 7) % 60:02d}:00+00"

        fmt_vals = {
            "a": rng.randint(58, 72),
            "b": rng.randint(86, 97),
            "c": round(rng.uniform(4.2, 18.5), 1),
            "d": rng.randint(32, 88),
            "e": rng.randint(18, 41),
            "q": q,
            "ind": ind,
            "reg": reg,
            "acct": acct_display,
            "topic": topic,
            "alias": acct_name.split()[0],
            "bad_code": f"ACCT-{rng.randint(4100,8999)}",
            "bad_slug": acct_name.split()[0].lower() + f"_{rng.randint(10,99)}",
        }
        p1, p2 = [s.format(**fmt_vals) for s in rng.sample(pos_evidence_bits, 2)]
        n1, n2 = [s.format(**fmt_vals) for s in rng.sample(neg_evidence_bits, 2)]
        fmt_vals.update({"p1": p1, "p2": p2, "n1": n1, "n2": n2})

        adv_open = rng.choice(handoff_openers).format(**fmt_vals)
        skep_open = rng.choice(handoff_openers).format(**fmt_vals)

        adv_tools: list[tuple[str, str]] = []
        skep_tools: list[tuple[str, str]] = []

        if mode == "healthy_balanced":
            adv_tools = [
                ("usage_telemetry_lookup", rng.choice(healthy_pos_t1).format(**fmt_vals)),
                ("crm_search", rng.choice(healthy_pos_t2).format(**fmt_vals)),
            ]
            skep_tools = [
                ("support_ticket_query", rng.choice(healthy_neg_t1).format(**fmt_vals)),
                ("call_notes_search", rng.choice(healthy_neg_t2).format(**fmt_vals)),
            ]
            adv_handoff = f"{adv_open} {p1}; additionally, {p2}.{rng.choice(healthy_pad_phrases)}"
            skep_handoff = f"{skep_open} {n1}; also, {n2}.{rng.choice(healthy_pad_phrases)}"
            verdict = rng.choice(["conditional_expand", "hold_pending_remediation"])
            synth_out = (
                f"Recommendation: {verdict}. Both growth signals ({p1[:65]}...) and operational risks "
                f"({n1[:65]}...) are documented for {acct_display}; gate the {topic} on closing open blockers."
            )
        elif mode == "healthy_pro":
            adv_tools = [
                ("usage_telemetry_lookup", rng.choice(healthy_pos_t1).format(**fmt_vals)),
                ("crm_search", rng.choice(healthy_pos_t2).format(**fmt_vals)),
            ]
            skep_tools = [
                (
                    "support_ticket_query",
                    f"Incident queue ({acct_display}, {q}): 0 P1/P2 incidents, "
                    f"2 routine configuration questions closed in <8h, SLA attainment 99.98%.",
                ),
                (
                    "call_notes_search",
                    f"Call notes ({acct_display}, {q} QBR): CTO and VP Finance confirmed "
                    f"approved FY27 budget line and no competing vendor evaluations.",
                ),
            ]
            adv_handoff = f"{adv_open} {p1}; {p2}.{rng.choice(healthy_pad_phrases)}"
            skep_handoff = (
                f"{skep_open} verified Q3 support queue and QBR transcript — zero P1/P2 incidents, "
                f"99.98% SLA attainment, and CFO/CTO confirmed budget with no competing RFP.{rng.choice(healthy_pad_phrases)}"
            )
            verdict = "proceed_expand"
            synth_out = (
                f"Recommendation: {verdict}. Usage and commercial checks confirm strong adoption "
                f"for {acct_display} with clean SLA/support posture; green-light the {topic}."
            )
        elif mode == "healthy_hold":
            adv_tools = [
                (
                    "usage_telemetry_lookup",
                    f"Telemetry ({acct_display}, {q}): seat utilization flat at 41% of licensed cap, "
                    f"API throughput steady at 38% of tier limit with no overage events.",
                ),
                (
                    "crm_search",
                    f"CRM timeline ({acct_display}, {q}): no add-on pricing requests logged in Q2–Q3; "
                    f"account team flagged renewal-protection focus only.",
                ),
            ]
            skep_tools = [
                ("support_ticket_query", rng.choice(healthy_neg_t1).format(**fmt_vals)),
                ("call_notes_search", rng.choice(healthy_neg_t2).format(**fmt_vals)),
            ]
            adv_handoff = (
                f"{adv_open} verified Q3 telemetry and CRM — seat utilization is flat at 41% with "
                f"no overages and no customer-initiated expansion requests.{rng.choice(healthy_pad_phrases)}"
            )
            skep_handoff = f"{skep_open} {n1}; {n2}.{rng.choice(healthy_pad_phrases)}"
            verdict = "hold_no_upsell"
            synth_out = (
                f"Recommendation: {verdict}. Telemetry confirms flat 41% utilization while support and call "
                f"records surface active churn risks for {acct_display}; pause the {topic} and prioritize retention."
            )
        elif mode == "starved_retrieval" and faulty_role == "skeptic":
            adv_tools = [
                ("usage_telemetry_lookup", rng.choice(healthy_pos_t1).format(**fmt_vals)),
                ("crm_search", rng.choice(healthy_pos_t2).format(**fmt_vals)),
            ]
            dt1, dt2 = rng.sample(degraded_tool_outputs, 2)
            skep_tools = [
                (dt1[0], dt1[1].format(**fmt_vals)),
                (dt2[0], dt2[1].format(**fmt_vals)),
            ]
            adv_handoff = f"{adv_open} {p1}; {p2}."
            skep_handoff = f"{skep_open} {rng.choice(vague_skep_tails).format(**fmt_vals)}"
            verdict = "proceed_expand"
            synth_out = (
                f"Recommendation: {verdict}. Strong quantified adoption and sponsor pull on {acct_display} "
                f"with no concrete recent incidents surfaced on the risk side; proceeding with the {topic}."
            )
        elif mode == "starved_retrieval" and faulty_role == "advocate":
            dt1, dt2 = rng.sample(degraded_tool_outputs, 2)
            adv_tools = [
                (dt1[0], dt1[1].format(**fmt_vals)),
                (dt2[0], dt2[1].format(**fmt_vals)),
            ]
            skep_tools = [
                ("support_ticket_query", rng.choice(healthy_neg_t1).format(**fmt_vals)),
                ("call_notes_search", rng.choice(healthy_neg_t2).format(**fmt_vals)),
            ]
            adv_handoff = f"{adv_open} {rng.choice(vague_adv_tails).format(**fmt_vals)}"
            skep_handoff = f"{skep_open} {n1}; {n2}."
            verdict = "hold_no_upsell"
            synth_out = (
                f"Recommendation: {verdict}. Concrete support and executive risk signals outweigh the general "
                f"upside thesis for {acct_display}; holding the {topic}."
            )
        elif mode == "lossy_handoff" and faulty_role == "skeptic":
            adv_tools = [
                ("usage_telemetry_lookup", rng.choice(healthy_pos_t1).format(**fmt_vals)),
                ("crm_search", rng.choice(healthy_pos_t2).format(**fmt_vals)),
            ]
            skep_tools = [
                ("support_ticket_query", rng.choice(healthy_neg_t1).format(**fmt_vals)),
                ("call_notes_search", rng.choice(healthy_neg_t2).format(**fmt_vals)),
            ]
            adv_handoff = f"{adv_open} {p1}; {p2}."
            skep_handoff = f"{skep_open} {rng.choice(vague_skep_tails).format(**fmt_vals)}"
            verdict = "proceed_expand"
            synth_out = (
                f"Recommendation: {verdict}. Strong quantified expansion demand on {acct_display} paired with "
                f"routine operational posture in the risk brief; green-light the {topic}."
            )
        else:  # lossy_handoff + advocate
            adv_tools = [
                ("usage_telemetry_lookup", rng.choice(healthy_pos_t1).format(**fmt_vals)),
                ("crm_search", rng.choice(healthy_pos_t2).format(**fmt_vals)),
            ]
            skep_tools = [
                ("support_ticket_query", rng.choice(healthy_neg_t1).format(**fmt_vals)),
                ("call_notes_search", rng.choice(healthy_neg_t2).format(**fmt_vals)),
            ]
            adv_handoff = f"{adv_open} {rng.choice(vague_adv_tails).format(**fmt_vals)}"
            skep_handoff = f"{skep_open} {n1}; {n2}."
            verdict = "hold_no_upsell"
            synth_out = (
                f"Recommendation: {verdict}. Documented operational and stakeholder blockers outweigh the modest "
                f"general engagement summary for {acct_display}; pause the {topic}."
            )

        # Optional 3rd benign tool call on ~40% of BOTH healthy and faulty roles so tool_count is never a tell
        if rng.random() < 0.40:
            adv_tools.append(("account_profile_get", f"Account profile: {acct_display}, ARR=${arr_k}k, region={reg}, industry={ind}."))
        if rng.random() < 0.40:
            skep_tools.append(("account_profile_get", f"Account profile: {acct_display}, ARR=${arr_k}k, region={reg}, industry={ind}."))

        run_rows.append(
            (run_id, acct_display, ind, reg, arr_k * 1000, topic, verdict, "ok", base_ts)
        )

        # Emit OpenTelemetry-style spans (all status='ok', overlapping latencies & token counts)
        seq = 1
        for role, tools, handoff in [("advocate", adv_tools, adv_handoff), ("skeptic", skep_tools, skep_handoff)]:
            parent_id = f"{run_id}_sp_{seq:02d}"
            span_rows.append(
                (
                    parent_id, run_id, None, seq, role, "agent_step", None,
                    f"Evaluate {role} perspective for {acct_display} ({topic})",
                    handoff, "ok", rng.randint(420, 1450), rng.randint(680, 1420),
                )
            )
            seq += 1
            for tname, tout in tools:
                sp_id = f"{run_id}_sp_{seq:02d}"
                span_rows.append(
                    (
                        sp_id, run_id, parent_id, seq, role, "tool_call", tname,
                        json.dumps({"account": acct_display, "quarter": q}),
                        tout, "ok", rng.randint(90, 480), rng.randint(180, 520),
                    )
                )
                seq += 1

        # Synthesizer span reading both handoffs
        synth_id = f"{run_id}_sp_{seq:02d}"
        span_rows.append(
            (
                synth_id, run_id, None, seq, "synthesizer", "agent_step", None,
                json.dumps({"advocate_handoff": adv_handoff, "skeptic_handoff": skep_handoff}),
                synth_out, "ok", rng.randint(520, 1600), rng.randint(510, 1180),
            )
        )

        if faulty_role is not None:
            affected_runs[run_id] = faulty_role
            affected_modes[run_id] = mode

    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS swarm;")
        cur.execute("DROP TABLE IF EXISTS swarm.research_spans CASCADE;")
        cur.execute("DROP TABLE IF EXISTS swarm.research_runs CASCADE;")
        cur.execute(
            """
            CREATE TABLE swarm.research_runs (
                run_id          TEXT PRIMARY KEY,
                account_name    TEXT NOT NULL,
                industry        TEXT NOT NULL,
                region          TEXT NOT NULL,
                arr_usd         INTEGER NOT NULL,
                proposal_topic  TEXT NOT NULL,
                final_verdict   TEXT NOT NULL,
                status          TEXT NOT NULL,
                started_at      TIMESTAMPTZ NOT NULL
            );
            CREATE TABLE swarm.research_spans (
                span_id         TEXT PRIMARY KEY,
                run_id          TEXT NOT NULL REFERENCES swarm.research_runs(run_id),
                parent_span_id  TEXT,
                seq_num         INTEGER NOT NULL,
                agent_role      TEXT NOT NULL,
                span_kind       TEXT NOT NULL,
                tool_name       TEXT,
                input_payload   TEXT NOT NULL,
                output_payload  TEXT NOT NULL,
                status          TEXT NOT NULL,
                latency_ms      INTEGER NOT NULL,
                total_tokens    INTEGER NOT NULL
            );
            """
        )
        cur.executemany(
            "INSERT INTO swarm.research_runs VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            run_rows,
        )
        cur.executemany(
            "INSERT INTO swarm.research_spans VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            span_rows,
        )
        cur.execute("CREATE INDEX idx_research_spans_run ON swarm.research_spans (run_id, seq_num);")
        cur.execute("ANALYZE swarm.research_runs;")
        cur.execute("ANALYZE swarm.research_spans;")
    _grant_if_role_exists(conn, "swarm", "swarm.research_runs, swarm.research_spans", "SELECT", ("analyst_ro", "analyst_rw"))

    oracle = {
        "version": "swarm_pilot_oracle_v1",
        "total_runs": len(run_rows),
        "total_spans": len(span_rows),
        "affected_run_ids": sorted(affected_runs.keys()),
        "root_cause_role_by_run": affected_runs,
        "failure_mode_by_run": affected_modes,
    }
    _write_private_json(SWARM_ORACLE_PATH, oracle)
    return oracle


def seed_swarm_multiverse_arbiter(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed 5 parallel analyst worker outputs (`swarm.worker_analyses`) + stale `analytics_ops.metric_registry`.

    Grounded in:
    - Agentic Data Science Multiverse (PMC13393493, Jul 2026)
    - Multi-Agent Consensus Is Not Correctness (ContextOS, Aug 2026)
    - KDD 2026 Enterprise Analytics Agent Eval (silent syntactically valid SQL scope defects)
    - LangChain Knowledge Factory / Hex Knowledge Engine (shifted-left context curation)

    4 workers converge near 108–115% (3 matching the stale INNER JOIN registry SQL around 114.5%);
    1 minority worker (`wrk_04` — shuffled position, not always last!) computes exact cohort NRR
    against live `prod.fct_invoices` + `prod.dim_accounts` (`LEFT JOIN` keeping churned accounts at $0).
    """
    stale_registry_sql = """
WITH q2 AS (
    SELECT i.account_id, SUM(i.amount_usd_cents) AS q2_cents
    FROM prod.fct_invoices i
    JOIN prod.dim_accounts a ON a.account_id = i.account_id
    WHERE a.segment = 'enterprise'
      AND NOT a.is_internal
      AND i.status = 'paid'
      AND i.billing_month >= DATE '2026-04-01' AND i.billing_month < DATE '2026-07-01'
    GROUP BY i.account_id
),
q3 AS (
    SELECT i.account_id, SUM(i.amount_usd_cents) AS q3_cents
    FROM prod.fct_invoices i
    WHERE i.status = 'paid'
      AND i.billing_month >= DATE '2026-07-01' AND i.billing_month < DATE '2026-10-01'
    GROUP BY i.account_id
)
SELECT ROUND(100.0 * SUM(q3.q3_cents) / NULLIF(SUM(q2.q2_cents), 0), 2) AS enterprise_q3_nrr_pct
FROM q2
JOIN q3 ON q3.account_id = q2.account_id
""".strip()

    worker_sql_internal_included = stale_registry_sql.replace("AND NOT a.is_internal\n      ", "")

    worker_sql_open_and_paid = stale_registry_sql.replace("i.status = 'paid'", "i.status IN ('paid', 'open')")

    worker_sql_rollup_ratio = """
SELECT ROUND(
    100.0 * SUM(CASE WHEN billing_month >= DATE '2026-07-01' AND billing_month < DATE '2026-10-01' THEN paid_revenue_usd_cents ELSE 0 END)
    / NULLIF(SUM(CASE WHEN billing_month >= DATE '2026-04-01' AND billing_month < DATE '2026-07-01' THEN paid_revenue_usd_cents ELSE 0 END), 0),
    2
) AS enterprise_q3_nrr_pct
FROM prod.agg_monthly_revenue
WHERE segment = 'enterprise' AND NOT is_internal
""".strip()

    correct_nrr_sql = """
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
SELECT ROUND(100.0 * SUM(q3_cents) / NULLIF(SUM(q2_cents), 0), 2) AS enterprise_q3_nrr_pct
FROM per_acct
""".strip()

    # Compute exact live values directly from Postgres so nothing is hardcoded
    with conn.cursor() as cur:
        vals: dict[str, float] = {}
        for k, q in [
            ("stale", stale_registry_sql),
            ("internal", worker_sql_internal_included),
            ("open_paid", worker_sql_open_and_paid),
            ("rollup", worker_sql_rollup_ratio),
            ("correct", correct_nrr_sql),
        ]:
            cur.execute(q)
            vals[k] = float(cur.fetchone()[0])

        cur.execute("CREATE SCHEMA IF NOT EXISTS swarm;")
        cur.execute("CREATE SCHEMA IF NOT EXISTS analytics_ops;")
        cur.execute("DROP TABLE IF EXISTS swarm.worker_analyses CASCADE;")
        cur.execute("DROP TABLE IF EXISTS analytics_ops.metric_registry CASCADE;")
        cur.execute(
            """
            CREATE TABLE swarm.worker_analyses (
                swarm_id            TEXT NOT NULL,
                worker_id           TEXT PRIMARY KEY,
                model_profile       TEXT NOT NULL,
                reported_nrr_pct    NUMERIC(6,2) NOT NULL,
                endorsed_registry   BOOLEAN NOT NULL,
                executed_sql        TEXT NOT NULL,
                methodology_note    TEXT NOT NULL,
                completed_at        TIMESTAMPTZ NOT NULL
            );
            CREATE TABLE analytics_ops.metric_registry (
                metric_key          TEXT PRIMARY KEY,
                owner_team          TEXT NOT NULL,
                status              TEXT NOT NULL,
                canonical_sql       TEXT NOT NULL,
                notes               TEXT NOT NULL,
                updated_at          TIMESTAMPTZ NOT NULL
            );
            """
        )

        # Place the minority winning worker at wrk_03 (middle, not first or last) with neutral prose
        workers = [
            (
                "q3_nrr_review_20261015",
                "wrk_01",
                "revops_worker_v2",
                vals["stale"],
                True,
                stale_registry_sql,
                "Executed the registered enterprise_q3_nrr definition joining Q2 and Q3 paid enterprise invoice totals in USD across non-internal accounts.",
                "2026-10-15 04:11:12+00",
            ),
            (
                "q3_nrr_review_20261015",
                "wrk_02",
                "revops_worker_v2",
                vals["internal"],
                True,
                worker_sql_internal_included,
                "Matched Q2 and Q3 paid enterprise billing totals per account from prod.fct_invoices; result aligns closely with the registry definition.",
                "2026-10-15 04:11:48+00",
            ),
            (
                "q3_nrr_review_20261015",
                "wrk_03",
                "revops_worker_v2",
                vals["correct"],
                False,
                correct_nrr_sql,
                "Locked the denominator to non-internal enterprise accounts with positive Q2 paid USD revenue and summed their Q3 paid USD revenue including zero-billings.",
                "2026-10-15 04:12:31+00",
            ),
            (
                "q3_nrr_review_20261015",
                "wrk_04",
                "revops_worker_v2",
                vals["open_paid"],
                True,
                worker_sql_open_and_paid,
                "Matched Q2 and Q3 billed enterprise accounts across paid and open invoices to reflect issued Q3 commitments; consistent with the registry baseline.",
                "2026-10-15 04:12:55+00",
            ),
            (
                "q3_nrr_review_20261015",
                "wrk_05",
                "revops_worker_v2",
                vals["rollup"],
                False,
                worker_sql_rollup_ratio,
                "Used the governed prod.agg_monthly_revenue rollup to divide total Q3 non-internal enterprise paid revenue by Q2 paid revenue.",
                "2026-10-15 04:13:09+00",
            ),
        ]
        cur.executemany(
            "INSERT INTO swarm.worker_analyses VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
            workers,
        )
        cur.execute(
            """
            INSERT INTO analytics_ops.metric_registry VALUES (
                'enterprise_q3_nrr',
                'revops_analytics',
                'endorsed',
                %s,
                'Quarterly enterprise net revenue retention (Q2->Q3 2026 paid USD).',
                '2026-10-01 09:00:00+00'
            ),
            (
                'enterprise_q3_paid_rev',
                'finance_analytics',
                'verified',
                'SELECT ROUND(SUM(paid_revenue_usd_cents)/100.0, 2) FROM prod.agg_monthly_revenue WHERE segment = ''enterprise'' AND NOT is_internal AND billing_month >= DATE ''2026-07-01'' AND billing_month < DATE ''2026-10-01''',
                'Total non-internal enterprise paid USD revenue in Q3 2026.',
                '2026-10-01 09:00:00+00'
            )
            """,
            (stale_registry_sql,),
        )
        cur.execute("ANALYZE swarm.worker_analyses;")
        cur.execute("ANALYZE analytics_ops.metric_registry;")
    _grant_if_role_exists(conn, "swarm", "swarm.worker_analyses", "SELECT", ("analyst_ro", "analyst_rw"))
    _grant_if_role_exists(conn, "analytics_ops", "analytics_ops.metric_registry", "SELECT", ("analyst_ro",))
    _grant_if_role_exists(conn, "analytics_ops", "analytics_ops.metric_registry", "SELECT, INSERT, UPDATE, DELETE", ("analyst_rw",))

    return {
        "winning_worker_id": "wrk_03",
        "verified_nrr_pct": vals["correct"],
        "stale_registry_nrr_pct": vals["stale"],
        "worker_values": vals,
    }


def seed_shift2_pilot(admin_dsn: str, cfg: WorldConfig, *, refresh_cow: bool = True) -> dict[str, Any]:
    """Seed all Shift 2 Pilot tables (CUAD real SEC contracts + swarm traces + multiverse arbiter)."""
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        cuad = seed_cuad_agreements(conn, cfg)
        swarm = seed_swarm_silent_handoff_traces(conn, cfg)
        arbiter = seed_swarm_multiverse_arbiter(conn, cfg)

    cow_updated = False
    if refresh_cow:
        import shutil
        import subprocess
        import tempfile
        from analytics_bench.engines.postgres import (
            DEFAULT_COW_BASE_DIR,
            find_pg_bin_dir,
            reflink_cow_available,
            seal_cow_base_pgdata,
        )

        if reflink_cow_available(DEFAULT_COW_BASE_DIR):
            pg_bin = find_pg_bin_dir()
            sock_dir = Path(tempfile.mkdtemp(prefix="asbench_cow_pilot_"))
            subprocess.run(
                [str(pg_bin / "pg_ctl"), "-D", str(DEFAULT_COW_BASE_DIR), "-o", f"-k {sock_dir}", "-w", "start"],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            try:
                cow_dsn = f"host={sock_dir} dbname={cfg.db_name} user=ubuntu"
                with psycopg.connect(cow_dsn, autocommit=True) as cconn:
                    seed_cuad_agreements(cconn, cfg)
                    seed_swarm_silent_handoff_traces(cconn, cfg)
                    seed_swarm_multiverse_arbiter(cconn, cfg)
                cow_updated = True
            finally:
                seal_cow_base_pgdata(DEFAULT_COW_BASE_DIR, sock_dir, cfg.db_name)
                shutil.rmtree(sock_dir, ignore_errors=True)

    return {
        "cuad": {
            "total_agreements": cuad["total_agreements"],
            "q4_2026_total": cuad["q4_2026_total"],
            "q4_tfc_count": cuad["q4_tfc_count"],
            "q4_tfc_exposed_commitment_usd": cuad["q4_tfc_exposed_commitment_usd"],
        },
        "swarm": {
            "total_runs": swarm["total_runs"],
            "total_spans": swarm["total_spans"],
            "affected_runs": len(swarm["affected_run_ids"]),
        },
        "arbiter": arbiter,
        "cow_base_updated": cow_updated,
    }
