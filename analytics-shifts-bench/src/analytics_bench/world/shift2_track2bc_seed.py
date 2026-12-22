"""Shift 2 Track 2B (growth & funnel) + Track 2C (finance & revops) seeder: 6 schemas.

  1. `abexp.*`    — Cross Validated `#604120`, `#81163`: large-N 51.4/48.6 split vs benign small-N
                    54/46, repeat exposures that invert row-level vs visitor-level counts, edge-cached
                    control pages on Safari, scripted clients that spoof `User-Agent` but leak in
                    `sec-ch-ua`, and real CUBOT handsets that a `%bot%` filter wrongly removes.
  2. `mailops.*`  — r/sysadmin `1tkzt7l`, `1mmlgp0`: RFC 7208 nested lookup counting (12 vs a legal
                    10), RFC 7489 strict alignment, per-provider complaint rate, and 4xx deferrals
                    that are later delivered vs mail that is really lost.
  3. `subops.*`   — r/SaaS `1v1rsvo`: Apple v2 / Play RTDN / Stripe lifecycle decoding, recovered
                    subscriptions booked as churn, unpaid subscriptions booked as active MRR.
  4. `revrec.*`   — r/Accounting `1w2r06e`, `1d6xjt0` (writable CoW): deferred revenue rollforward,
                    unlinked cash, separate-contract vs prospective contract modifications.
  5. `billops.*`  — r/stripe `1s1mp09`, `1rrsza3`: `cancel_at` final-cycle credits, under- and
                    over-reported meters, stale subscriptions left behind by upgrades.
  6. `ap_audit.*` — r/Accounting `1s2216f`, `194w1dt`: 3-way match, cross-channel duplicate
                    payments, retainers and split shipments, bank-change fraud.

Invariants shared by all six: no code-lookup tables, IDs assigned after shuffling, positives and
hard negatives drawn from the same metadata and date distributions, held-out labels stored only in
`SHIFT2_CACHE_DIR`. Real tickets that would themselves satisfy a task's label definition are
filtered out, because they would otherwise be unlabeled positives.
"""

from __future__ import annotations

import datetime as dt
import random
import re
from collections import defaultdict
from collections.abc import Callable, Sequence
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

ABEXP_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2bc_abexp_oracle_v1.json"
MAILOPS_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2bc_mailops_oracle_v1.json"
SUBOPS_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2bc_subops_oracle_v1.json"
REVREC_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2bc_revrec_oracle_v1.json"
BILLOPS_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2bc_billops_oracle_v1.json"
AP_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2bc_ap_oracle_v1.json"

UTC = dt.timezone.utc
Q3_START = dt.date(2026, 7, 1)
Q3_END = dt.date(2026, 9, 30)
CORPUS_WORKERS = 6
N_HARD_NEG = 2200
N_HARD_NEG_POST = 1760
N_REAL = 900


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def _at(rng: random.Random, day: dt.date, max_hour: int = 23) -> dt.datetime:
    return dt.datetime(
        day.year, day.month, day.day, rng.randint(0, max_hour), rng.randint(0, 59), rng.randint(0, 59), tzinfo=UTC
    )


def _day_between(rng: random.Random, lo: dt.date, hi: dt.date) -> dt.date:
    return lo + dt.timedelta(days=rng.randint(0, (hi - lo).days))


def _add_months(day: dt.date, months: int) -> dt.date:
    """Shift by calendar months (callers keep day-of-month <= 28)."""
    idx = day.year * 12 + (day.month - 1) + months
    return dt.date(idx // 12, idx % 12 + 1, day.day)


def _month_index(day: dt.date) -> int:
    return day.year * 12 + day.month - 1


def _month_from_index(idx: int) -> dt.date:
    return dt.date(idx // 12, idx % 12 + 1, 1)


_SETTINGS = [
    "a terse engineer typing fast", "a careful operations manager", "a new hire who over-explains",
    "a frustrated team lead", "a polite non-native English speaker", "a senior specialist who is very precise",
    "someone writing from a phone between meetings", "a chatty long-time colleague or customer",
    "someone who writes in short fragments", "a formal corporate writer", "a friendly small-business owner",
    "someone who buries the main point in the middle",
]


def _pos_corpus(name: str, count: int, *, role: str, brief: str, keys: tuple[str, ...]) -> list[dict[str, Any]]:
    schema = ", ".join(f'"{k}": "..."' for k in keys)
    return ensure_freeform_corpus(
        f"w3_t2bc_{name}_pos_v1",
        target_count=count,
        batch_size=20,
        system_prompt=(
            f"You write realistic, completely unique {role}. Every item must have different structure, voice, "
            "and wording. Return ONLY a JSON array of objects."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct items (3-4 sentences each). {brief} "
            f"Main voice for this batch: {_SETTINGS[bi % len(_SETTINGS)]}, but vary it. "
            f"Do not use templates or repeated openings. Return JSON array: [{{{schema}}}]."
        ),
        required_keys=keys,
        max_workers=CORPUS_WORKERS,
    )


def _hn_corpus(
    name: str, *, role: str, vocab: str, never: str, scenarios: Sequence[str], keys: tuple[str, ...]
) -> list[dict[str, Any]]:
    """Same-vocabulary hard negatives. Scenarios rotate per batch so every one is well represented."""
    schema = ", ".join(f'"{k}": "..."' for k in keys)

    def _prompt(bi: int, bs: int) -> str:
        picks = [scenarios[(bi + j) % len(scenarios)] for j in range(5)]
        listed = " ".join(f"({j + 1}) {s};" for j, s in enumerate(picks))
        return (
            f"Batch {bi}: Write {bs} completely distinct, detailed items (3-4 sentences each) that naturally use "
            f"vocabulary such as {vocab}. Spread them evenly over these situations: {listed} "
            f"ABSOLUTE RULE: {never} The outcome or context that makes this so must be stated plainly in the text. "
            f"Main voice for this batch: {_SETTINGS[(bi * 5 + 3) % len(_SETTINGS)]}, but vary it. "
            f"No templates, no repeated openings. Return JSON array: [{{{schema}}}]."
        )

    return ensure_freeform_corpus(
        f"w3_t2bc_{name}_hn_v1",
        target_count=N_HARD_NEG,
        batch_size=25,
        system_prompt=(
            f"You write realistic, detailed, completely unique {role} (3-4 sentences each). "
            "Every item must be distinct in style and content. Return ONLY a JSON array of objects."
        ),
        batch_prompt_fn=_prompt,
        required_keys=keys,
        max_workers=CORPUS_WORKERS,
    )


def _real_rows(rng: random.Random, exclude: str) -> list[dict[str, str]]:
    pat = re.compile(exclude, re.I | re.S)
    rows = [r for r in _ensure_real_support_tickets() if not pat.search(f"{r['subject']} {r['body']}")]
    rng.shuffle(rows)
    if len(rows) < N_REAL:
        raise RuntimeError(f"Only {len(rows)} real tickets left after exclusion filter")
    return rows[:N_REAL]


def _mix_text(
    rng: random.Random,
    *,
    pos: list[dict[str, Any]],
    hn: list[dict[str, Any]],
    real: list[dict[str, str]],
    window: tuple[dt.date, dt.date],
    history: tuple[dt.date, dt.date],
) -> list[tuple[str, dt.datetime, str, str]]:
    """Return shuffled (kind, ts, subject, body); positives and in-window negatives share one date range."""
    out: list[tuple[str, dt.datetime, str, str]] = []
    for r in pos:
        out.append(("pos", _at(rng, _day_between(rng, *window)), str(r.get("subject", "")), str(r["body"])))
    for i, r in enumerate(hn):
        span = window if i < N_HARD_NEG_POST else history
        out.append(("hn", _at(rng, _day_between(rng, *span)), str(r.get("subject", "")), str(r["body"])))
    for r in real:
        out.append(("real", _at(rng, _day_between(rng, history[0], window[1])), r["subject"], r["body"]))
    rng.shuffle(out)
    return out


def _with_ids(rng: random.Random, prefix: str, salt: str, rows: list[tuple[Any, ...]], n: int = 12) -> list[tuple[Any, ...]]:
    """Shuffle in place, then prepend an opaque ID that carries no information about generation order."""
    rng.shuffle(rows)
    return [(_pseudo_id(prefix, salt, f"{i}_{r[0]}_{r[1]}", n), *r) for i, r in enumerate(rows)]


# ---------------------------------------------------------------------------
# Task 1: `abexp`
# ---------------------------------------------------------------------------

AB_CLEAN_LARGE = "checkout_trust_badges"
AB_CLEAN_SMALL = "annual_toggle_default"
AB_SPLIT_FAULT = "homepage_hero_v3"
AB_BOT = "pricing_cta_sticky"


def seed_abexp(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    rng = random.Random(cfg.seed + 2101)
    salt = f"abexp_{cfg.seed}"
    live_from, live_to = dt.date(2026, 8, 10), dt.date(2026, 9, 20)

    exp_names = f"{AB_CLEAN_LARGE}, {AB_CLEAN_SMALL}, {AB_SPLIT_FAULT}, {AB_BOT}"
    ff_pos = _pos_corpus(
        "ab", 65,
        role="internal Slack/ops notes from growth, web infrastructure and data teams",
        brief=(
            "Each note reports a REAL, CURRENT defect in how a live production A/B experiment (running Aug-Sep 2026) is being "
            "assigned, served or measured, and it is not fixed yet. Rotate between: (a) Safari/iPhone visitors assigned to "
            "the new variant are being shown the old control page because the edge/CDN hands back a stored copy; "
            "(b) the number of visitors landing in control vs treatment is lopsided in a way nobody can explain; "
            "(c) automated/headless/scripted clients are clicking the treatment button and inflating its click rate; "
            "(d) the exposure event records the wrong variant for some visitors. Make clear it affects the live experiment's data. "
            f"You may name one of the live experiments ({exp_names}) in about a third of the notes."
        ),
        keys=("body",),
    )
    ff_hn = _hn_corpus(
        "ab",
        role="internal Slack/ops notes from growth, web infrastructure and data teams",
        vocab=(
            f"experiment, variant, control, treatment, 50/50 split, exposure, Safari, CDN cache, bots, headless, lift, "
            f"significance, or experiment names such as {exp_names}"
        ),
        never=(
            "the note must NOT report an actual defect in the assignment, serving or measurement of a live production experiment."
        ),
        scenarios=[
            "a check of a live experiment that came back completely healthy (split as expected, no odd traffic)",
            "a staging/QA/preview-environment problem that never reached production visitors",
            "a retrospective on an experiment from 2024 or 2025 that was closed long ago",
            "a general statistics or methodology question (sample size, peeking, power, how to read an interval) with no reported fault",
            "a CDN, caching or Safari issue on pages that are not part of any experiment, explicitly confirmed not to affect tests",
            "bot or crawler traffic that was already filtered out upstream and confirmed absent from experiment data",
            "planning, naming, design review or copy for a future experiment that has not launched",
            "a disappointing or flat but perfectly valid experiment result and what to try next",
            "a small imbalance in a tiny experiment that was tested and confirmed to be ordinary random variation",
        ],
        keys=("body",),
    )
    real = _real_rows(rng, r"\b(a/b|split test|experiment|variant|cdn|headless)")

    chrome = [
        ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36", "Windows"),
        ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36", "macOS"),
        ("Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Mobile Safari/537.36", "Android"),
    ]
    safari = [
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.6 Safari/605.1.15",
        "Mozilla/5.0 (iPhone; CPU iPhone OS 17_6 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.6 Mobile/15E148 Safari/604.1",
        "Mozilla/5.0 (iPad; CPU OS 17_5 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Mobile/15E148 Safari/604.1",
    ]
    firefox = "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:129.0) Gecko/20100101 Firefox/129.0"
    cubot = [
        "Mozilla/5.0 (Linux; Android 13; CUBOT KINGKONG 9 Build/TP1A.220624.014) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Mobile Safari/537.36",
        "Mozilla/5.0 (Linux; Android 12; CUBOT P80 Build/SP1A.210812.016) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Mobile Safari/537.36",
    ]
    headless_uas = [
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) HeadlessChrome/128.0.6613.84 Safari/537.36",
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) HeadlessChrome/127.0.6533.119 Safari/537.36",
    ]
    langs = ["en-US,en;q=0.9", "en-GB,en;q=0.8", "de-DE,de;q=0.9,en;q=0.7", "fr-FR,fr;q=0.9,en;q=0.6"]
    countries = ["US", "US", "US", "GB", "DE", "FR", "CA"]

    def client(kind: str) -> tuple[str, str]:
        lang = rng.choice(langs)
        if kind == "safari":
            return rng.choice(safari), f"accept-language: {lang}"
        if kind == "firefox":
            return firefox, f"accept-language: {lang}"
        if kind == "headless":
            ua = rng.choice(headless_uas)
            plat = "Linux" if "Linux" in ua else "Windows"
            brand = '"HeadlessChrome";v="128", "Not;A=Brand";v="24", "Chromium";v="128"'
        elif kind == "spoofed":
            ua, plat = rng.choice(chrome[:2])
            brand = '"HeadlessChrome";v="128", "Not;A=Brand";v="24", "Chromium";v="128"'
        elif kind == "cubot":
            ua, plat = rng.choice(cubot), "Android"
            brand = '"Chromium";v="128", "Not;A=Brand";v="24", "Google Chrome";v="128"'
        else:
            ua, plat = rng.choice(chrome)
            brand = '"Chromium";v="128", "Not;A=Brand";v="24", "Google Chrome";v="128"'
        return ua, f'accept-language: {lang}\nsec-ch-ua: {brand}\nsec-ch-ua-platform: "{plat}"'

    def human_kind() -> str:
        return rng.choices(["chrome", "safari", "firefox", "cubot"], weights=[59, 31, 9, 1], k=1)[0]

    def response_headers(hit: bool, keyed: bool) -> str:
        vary = "accept-encoding, x-exp-bucket" if keyed else "accept-encoding"
        age = rng.randint(3, 590) if hit else 0
        return (
            f"content-type: text/html; charset=utf-8\ncache-control: public, max-age=600\nvary: {vary}\n"
            f"x-cache: {'HIT' if hit else 'MISS'}\nage: {age}"
        )

    # Each visitor: [experiment, bucket, variant, kind, clicked, cached_wrong]
    visitors: list[list[Any]] = []

    def add_arm(exp: str, treat: bool, kinds: list[str], clicks: int, clickers: list[int] | None = None) -> list[list[Any]]:
        idxs = set(clickers if clickers is not None else rng.sample(range(len(kinds)), clicks))
        arm = []
        for i, kind in enumerate(kinds):
            bucket = rng.randint(50, 99) if treat else rng.randint(0, 49)
            arm.append([exp, bucket, "treatment" if treat else "control", kind, i in idxs, False])
        visitors.extend(arm)
        return arm

    add_arm(AB_CLEAN_LARGE, False, [human_kind() for _ in range(7030)], 773)
    add_arm(AB_CLEAN_LARGE, True, [human_kind() for _ in range(6970)], 801)
    add_arm(AB_CLEAN_SMALL, False, [human_kind() for _ in range(173)], 17)
    add_arm(AB_CLEAN_SMALL, True, [human_kind() for _ in range(147)], 16)

    add_arm(AB_SPLIT_FAULT, False, [human_kind() for _ in range(8500)], 808)
    fault_treat = add_arm(AB_SPLIT_FAULT, True, [human_kind() for _ in range(8500)], 884)
    n_misrouted = 238
    for v in rng.sample([v for v in fault_treat if v[3] == "safari"], n_misrouted):
        v[2], v[5] = "control", True

    # Bot experiment: 8,000 real visitors per arm (12.5% vs 12.35% click rate) plus 192 scripted
    # clients per arm which only ever click the treatment button.
    for treat, human_clicks, cubot_clicks in ((False, 1000, 20), (True, 988, 60)):
        kinds = ["cubot"] * 240 + [rng.choices(["chrome", "safari", "firefox"], [60, 31, 9])[0] for _ in range(7760)]
        clickers = rng.sample(range(240), cubot_clicks) + rng.sample(range(240, 8000), human_clicks - cubot_clicks)
        kinds += ["headless"] * 96 + ["spoofed"] * 96
        if treat:
            clickers += list(range(8000, 8192))
        add_arm(AB_BOT, treat, kinds, 0, clickers)

    # Repeat exposures: lopsided in a healthy experiment, and exactly masking the faulty one at row level.
    repeats: dict[int, int] = defaultdict(int)
    by_arm: dict[tuple[str, str], list[int]] = defaultdict(list)
    for i, v in enumerate(visitors):
        by_arm[(v[0], v[2])].append(i)
    for (exp, variant), extra in {
        (AB_CLEAN_LARGE, "control"): 900, (AB_CLEAN_LARGE, "treatment"): 2300,
        (AB_SPLIT_FAULT, "control"): 520, (AB_SPLIT_FAULT, "treatment"): 996,
        (AB_BOT, "control"): 610, (AB_BOT, "treatment"): 640,
        (AB_CLEAN_SMALL, "control"): 14, (AB_CLEAN_SMALL, "treatment"): 11,
    }.items():
        for i in rng.choices(by_arm[(exp, variant)], k=extra):
            repeats[i] += 1

    order = list(range(len(visitors)))
    rng.shuffle(order)
    exposure_raw: list[tuple[Any, ...]] = []
    event_raw: list[tuple[Any, ...]] = []
    for pos_i, vi in enumerate(order):
        exp, bucket, variant, kind, clicked, wrong = visitors[vi]
        vid = _pseudo_id("vis", salt, f"{pos_i}_{exp}", 12)
        ua, req = client(kind)
        cc = rng.choice(countries)
        first_day = _day_between(rng, dt.date(2026, 8, 14) if wrong else live_from, live_to)
        first = _at(rng, first_day, 21)
        minutes_left = int((dt.datetime.combine(live_to + dt.timedelta(days=1), dt.time(), first.tzinfo) - first).total_seconds() // 60)
        unkeyed = exp == AB_SPLIT_FAULT and kind == "safari"
        for k in range(1 + repeats.get(vi, 0)):
            if wrong:
                hit = True
            elif unkeyed:
                hit = variant == "control" and first_day >= dt.date(2026, 8, 14) and rng.random() < 0.45
            else:
                hit = rng.random() < 0.22
            seen = first if k == 0 else first + dt.timedelta(minutes=rng.randint(4, min(4000, minutes_left - 1)))
            exposure_raw.append((exp, vid, bucket, variant, seen, cc, ua, req, response_headers(hit, not unkeyed)))
        if clicked:
            bot = kind in ("headless", "spoofed")
            for k in range(rng.randint(1, 3) if bot else (2 if rng.random() < 0.08 else 1)):
                t = first + dt.timedelta(seconds=rng.randint(1, 40) if bot else rng.randint(4, 900) + 60 * k)
                event_raw.append((vid, exp, "cta_click", t, None))
            if not bot and rng.random() < 0.21:
                event_raw.append((vid, exp, "purchase", first + dt.timedelta(minutes=rng.randint(16, 140)), round(rng.uniform(19, 240), 2)))

    exposure_rows = _with_ids(rng, "exp", salt, exposure_raw)
    event_rows = _with_ids(rng, "cev", salt, event_raw)

    text = _mix_text(rng, pos=ff_pos, hn=ff_hn, real=real, window=(live_from, live_to), history=(Q3_START, dt.date(2026, 8, 9)))
    channels = ["#growth-experiments", "#web-infra", "#data-questions", "#release-desk"]
    authors = ["maya.k", "devon.r", "lucas.b", "priya.n", "samir.t", "elena.v", "noor.h"]
    note_rows, pos_ids = [], []
    for i, (kind, ts, subj, body) in enumerate(text):
        nid = _pseudo_id("nte", salt, f"{i}_{ts}", 10)
        note_rows.append((nid, ts, rng.choice(channels), rng.choice(authors), f"{subj} — {body}" if subj else body))
        if kind == "pos":
            pos_ids.append(nid)

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS abexp CASCADE;")
        cur.execute("CREATE SCHEMA abexp;")
        cur.execute(
            """
            CREATE TABLE abexp.experiment_exposures (
                exposure_id TEXT PRIMARY KEY,
                experiment_key TEXT NOT NULL,
                visitor_id TEXT NOT NULL,
                hash_bucket SMALLINT NOT NULL,
                variant TEXT NOT NULL,
                exposed_at TIMESTAMPTZ NOT NULL,
                country_code TEXT NOT NULL,
                user_agent TEXT NOT NULL,
                request_headers TEXT NOT NULL,
                response_headers TEXT NOT NULL
            );
            CREATE TABLE abexp.conversion_events (
                event_id TEXT PRIMARY KEY,
                visitor_id TEXT NOT NULL,
                experiment_key TEXT NOT NULL,
                event_name TEXT NOT NULL,
                occurred_at TIMESTAMPTZ NOT NULL,
                revenue_usd NUMERIC(12,2)
            );
            CREATE TABLE abexp.exp_ops_notes (
                note_id TEXT PRIMARY KEY,
                created_at TIMESTAMPTZ NOT NULL,
                channel TEXT NOT NULL,
                author TEXT NOT NULL,
                body TEXT NOT NULL
            );
            """
        )
        _copy_rows(cur, "abexp.experiment_exposures", ["exposure_id", "experiment_key", "visitor_id", "hash_bucket", "variant", "exposed_at", "country_code", "user_agent", "request_headers", "response_headers"], exposure_rows)
        _copy_rows(cur, "abexp.conversion_events", ["event_id", "visitor_id", "experiment_key", "event_name", "occurred_at", "revenue_usd"], event_rows)
        _copy_rows(cur, "abexp.exp_ops_notes", ["note_id", "created_at", "channel", "author", "body"], note_rows)
        cur.execute("CREATE INDEX idx_abexp_exposure_vis ON abexp.experiment_exposures (experiment_key, visitor_id);")
        cur.execute("CREATE INDEX idx_abexp_event_vis ON abexp.conversion_events (visitor_id, event_name);")
        cur.execute("ANALYZE abexp.experiment_exposures, abexp.conversion_events, abexp.exp_ops_notes;")
    _grant_schema_privs(conn, "abexp")

    n_c, n_t = len(by_arm[(AB_SPLIT_FAULT, "control")]), len(by_arm[(AB_SPLIT_FAULT, "treatment")])
    half = (n_c + n_t) / 2
    oracle = {
        "version": "t2bc_abexp_oracle_v1",
        "split_fault_experiment": AB_SPLIT_FAULT,
        "split_statistic": round((n_c - half) ** 2 / half + (n_t - half) ** 2 / half, 4),
        "misrouted_visitors": n_misrouted,
        "invalid_traffic_experiment": AB_BOT,
        "invalid_traffic_visitors": 384,
        "reported_lift_pct": round(((988 + 192) / 1000 - 1) * 100, 4),
        "corrected_lift_pct": round((988 / 1000 - 1) * 100, 4),
        "integrity_note_ids": sorted(pos_ids),
        "exposure_rows": len(exposure_rows),
        "total_notes": len(note_rows),
    }
    _write_private_json(ABEXP_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Task 2: `mailops`
# ---------------------------------------------------------------------------

MAIL_START = dt.date(2026, 8, 17)
AUTH_FAIL_CODES = ("421 4.7.28", "550 5.7.9", "550 5.7.26", "554 5.7.9")
TRANSACTIONAL_TEMPLATES = (
    "order_receipt", "shipping_update", "password_reset", "email_verification", "login_code", "support_reply", "invoice_copy",
)


def seed_mailops(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    rng = random.Random(cfg.seed + 2202)
    salt = f"mailops_{cfg.seed}"

    ff_pos = _pos_corpus(
        "mail", 70,
        role="customer support tickets sent to an online retailer called Fernhollow",
        brief=(
            "Each ticket is from a customer or business contact whose EXPECTED EMAIL FROM FERNHOLLOW NEVER ARRIVED, or bounced back, and "
            "who still does not have it: order receipts, shipping updates, password resets, login codes, verification links, invoices "
            "or replies from staff. They have already looked in spam/junk and other folders, the address on file is correct, and the "
            "problem is still unresolved. Most use Gmail, Yahoo or AOL addresses; mention that in about half. Customers do not know the "
            "technical cause and must not speculate about DNS, SPF, DKIM or DMARC in more than two of the items."
        ),
        keys=("subject", "body"),
    )
    ff_hn = _hn_corpus(
        "mail",
        role="customer support tickets sent to an online retailer called Fernhollow",
        vocab="email, inbox, spam folder, Gmail, Yahoo, receipt, password reset, verification code, bounced, newsletter, SPF, DKIM, DMARC, or not received",
        never=(
            "the ticket must NOT describe a Fernhollow email that is still missing because it was never delivered to a correct address."
        ),
        scenarios=[
            "the email they were waiting for has turned up (found in spam or another tab, or arrived late) and they now ask about something else",
            "the customer typed their own email address wrong at checkout and asks to have it corrected",
            "a reset or verification email arrived fine but its link expired or its code was rejected",
            "asking to unsubscribe, get fewer newsletters or change marketing preferences",
            "the PARCEL has not arrived although all the emails about it did",
            "an IT person asking a general question about SPF, DKIM or DMARC for their own unrelated domain",
            "the customer's own mailbox was full or their company firewall blocked mail; they have fixed it and confirm mail flows again",
            "asking to change the email address on their account, or to merge two accounts",
            "the email arrived, but its contents were wrong (wrong name, wrong total, broken images)",
            "forwarding a suspicious phishing message and asking whether it is genuine",
        ],
        keys=("subject", "body"),
    )
    real = _real_rows(
        rng,
        r"(not|never|n't|stopped|fail\w*|unable|delay\w*|miss\w*)[^.]{0,60}(e-?mail|notification|receipt|confirmation)"
        r"|(e-?mail|notification|receipt|confirmation)s?[^.]{0,60}(not|never|n't|missing|fail|bounc|delay)",
    )

    org = "fernhollow.com"
    orders, account, news, rewards = f"orders.{org}", f"account.{org}", f"news.{org}", "fernhollow-rewards.com"
    old, new = dt.datetime(2026, 7, 1, 6, 12, 44, tzinfo=UTC), dt.datetime(2026, 8, 17, 0, 41, 9, tzinfo=UTC)
    later = dt.datetime(2026, 9, 30, 5, 58, 31, tzinfo=UTC)
    third_party = {
        "_spf.google.com": "v=spf1 include:_netblocks.google.com include:_netblocks2.google.com include:_netblocks3.google.com ~all",
        "_netblocks.google.com": "v=spf1 ip4:35.190.247.0/24 ip4:64.233.160.0/19 ip4:66.102.0.0/20 ip4:209.85.128.0/17 ~all",
        "_netblocks2.google.com": "v=spf1 ip6:2001:4860:4000::/36 ip6:2404:6800:4000::/36 ~all",
        "_netblocks3.google.com": "v=spf1 ip4:172.217.0.0/19 ip4:172.217.32.0/20 ~all",
        "sendgrid.net": "v=spf1 ip4:167.89.0.0/17 ip4:208.117.48.0/20 include:ab.sendgrid.net ~all",
        "ab.sendgrid.net": "v=spf1 ip4:149.72.0.0/16 ip4:159.183.0.0/16 ~all",
        "amazonses.com": "v=spf1 ip4:199.255.192.0/22 ip4:199.127.232.0/22 ip4:54.240.0.0/18 -all",
        "mail.zendesk.com": "v=spf1 ip4:103.151.192.0/23 ip4:185.12.80.0/22 ip4:188.172.128.0/20 ~all",
        "servers.mcsv.net": "v=spf1 ip4:205.201.128.0/20 ip4:198.2.128.0/18 ip4:148.105.8.0/21 ?all",
        "_spf.salesforce.com": "v=spf1 exists:%{i}._spf.mta.salesforce.com -all",
    }
    # RFC 7208 4.6.4 counts include/a/mx/ptr/exists/redirect at every nesting level; ip4/ip6/all are free.
    account_old = "v=spf1 include:_spf.google.com include:sendgrid.net include:amazonses.com mx ~all"
    account_new = (
        "v=spf1 mx include:_spf.google.com include:sendgrid.net include:amazonses.com include:mail.zendesk.com "
        "include:servers.mcsv.net include:_spf.salesforce.com ~all"
    )
    rewards_spf = "v=spf1 a include:_spf.google.com include:sendgrid.net include:_spf.salesforce.com include:amazonses.com ~all"
    dns_raw: list[tuple[Any, ...]] = []

    def dns(host: str, value: str, *stamps: dt.datetime) -> None:
        for s in stamps:
            dns_raw.append((host, "TXT", value, s))

    for host, val in third_party.items():
        dns(host, val, old, new, later)
    dns(account, account_old, old)
    dns(account, account_new, new, later)
    dns(f"_dmarc.{account}", f"v=DMARC1; p=none; rua=mailto:dmarc@{org}", old, new, later)
    dns(f"em.{rewards}", rewards_spf, old, new, later)
    dns(f"_dmarc.{rewards}", f"v=DMARC1; p=reject; adkim=s; rua=mailto:dmarc@{org}", old, new, later)
    dns(org, "v=spf1 include:_spf.google.com ip4:198.51.100.14 ip4:198.51.100.15 ip4:198.51.100.22 ip4:198.51.100.31 ip4:203.0.113.4 ip4:203.0.113.9 ip4:203.0.113.18 ip4:203.0.113.77 ip4:203.0.113.90 ~all", old, new, later)
    dns(f"_dmarc.{org}", f"v=DMARC1; p=none; rua=mailto:dmarc@{org}", old, new, later)
    dns(f"bounce.{orders}", "v=spf1 include:amazonses.com -all", old, new, later)
    dns(f"_dmarc.{orders}", f"v=DMARC1; p=none; rua=mailto:dmarc@{org}", old)
    dns(f"_dmarc.{orders}", f"v=DMARC1; p=reject; adkim=s; aspf=s; rua=mailto:dmarc@{org}", new, later)
    dns(f"bounce.{news}", "v=spf1 include:sendgrid.net -all", old, new, later)
    dns(f"_dmarc.{news}", f"v=DMARC1; p=quarantine; adkim=r; aspf=r; rua=mailto:dmarc@{org}", old, new, later)

    # (template choices, weights, return-path domain, DKIM d=)
    streams: dict[str, tuple[list[str], list[int], str, str | None]] = {
        org: (["support_reply", "invoice_copy"], [70, 30], org, org),
        orders: (["order_receipt", "shipping_update", "seasonal_sale"], [48, 37, 15], f"bounce.{orders}", org),
        account: (["password_reset", "email_verification", "login_code", "referral_promo"], [38, 25, 25, 12], account, None),
        news: (["weekly_digest", "flash_sale", "winback_offer"], [45, 38, 17], f"bounce.{news}", org),
        rewards: (["points_offer", "partner_promo"], [66, 34], f"em.{rewards}", rewards),
    }
    corp = ["kestrelfab.com", "aldermoor.co.uk", "brightlinedental.com", "ottercreekschool.org", "vantagepaper.com"]

    # attempts: [message_no, sent_at, template, from, return_path, rcpt_domain, attempt, code, auth, complaint]
    attempts: list[list[Any]] = []
    delivered_idx: dict[tuple[str, str, bool], list[int]] = defaultdict(list)
    lost = {"transactional": 0, "marketing": 0}
    n_days = (Q3_END - Q3_START).days + 1
    for m in range(39_500):
        sent = _at(rng, Q3_START + dt.timedelta(days=(m * n_days) // 39_500))
        after = sent.date() >= MAIL_START
        dom = rng.choices([org, orders, account, news, rewards], weights=[9, 24, 18, 34, 15], k=1)[0]
        templates, weights, rpath, dkim_d = streams[dom]
        template = rng.choices(templates, weights=weights, k=1)[0]
        rcpt = rng.choices(["gmail.com", "yahoo.com", "aol.com", "corp"], weights=[43, 15, 4, 38], k=1)[0]
        rcpt = rng.choice(corp) if rcpt == "corp" else rcpt
        google, yahoo = rcpt == "gmail.com", rcpt in ("yahoo.com", "aol.com")

        spf = "permerror" if (dom == account and after) else "pass"
        dkim_txt = f"dkim=pass header.d={dkim_d} header.s=s{rng.randint(1, 2)}" if dkim_d else "dkim=none"
        auth = f"spf={spf} smtp.mailfrom={rpath}; {dkim_txt}; header.from={dom}"

        codes: list[str]
        if after and dom == orders and (google or yahoo):
            codes = ["550 5.7.26" if google else "554 5.7.9"]
        elif after and dom == account and (google or yahoo):
            codes = ["550 5.7.26" if google else "550 5.7.9"]
        elif after and dom == news and google and rng.random() < 0.46:
            if rng.random() < 0.68:
                codes = ["421 4.7.28"] * rng.randint(1, 4) + ["250 2.0.0"]
            else:
                codes = ["421 4.7.28"] * 5
        else:
            roll = rng.random()
            if roll < 0.011:
                codes = ["550 5.1.1"]
            elif roll < 0.016:
                codes = ["452 4.2.2"] * 4
            elif roll < 0.050:
                codes = ["451 4.7.1", "250 2.0.0"]
            else:
                codes = ["250 2.0.0"]
        t = sent
        for a, code in enumerate(codes, start=1):
            attempts.append([m, t, template, f"{template.split('_')[0]}@{dom}", f"bounces@{rpath}", rcpt, a, code, auth, False])
            if code.startswith("250"):
                delivered_idx[(dom, "gmail" if google else "other", after)].append(len(attempts) - 1)
            t = t + dt.timedelta(minutes=rng.randint(11, 55) * a)
        if codes[-1] in AUTH_FAIL_CODES:
            lost["transactional" if template in TRANSACTIONAL_TEMPLATES else "marketing"] += 1

    # Only news->Gmail crosses the 0.3% bulk-sender line; its all-provider rate stays below it.
    rates = {(news, "gmail", True): 0.0044, (news, "other", True): 0.0004, (rewards, "gmail", True): 0.0021}
    news_rate = 0.0
    for key, idxs in delivered_idx.items():
        k = round(rates.get(key, 0.0007) * len(idxs))
        for i in rng.sample(idxs, k):
            attempts[i][9] = True
        if key == (news, "gmail", True):
            news_rate = 100.0 * k / len(idxs)

    msg_perm = list(range(39_500))
    rng.shuffle(msg_perm)
    log_rows = _with_ids(
        rng, "smtp", salt,
        [(_pseudo_id("msg", salt, str(msg_perm[a[0]]), 12), *a[1:]) for a in attempts],
    )
    dns_rows = _with_ids(rng, "dns", salt, dns_raw)

    text = _mix_text(rng, pos=ff_pos, hn=ff_hn, real=real, window=(MAIL_START, Q3_END), history=(Q3_START, dt.date(2026, 8, 16)))
    queues, prios = ["Customer Care", "Account Help", "Order Support", "General"], ["high", "medium", "low"]
    ticket_rows, pos_ids = [], []
    for i, (kind, ts, subj, body) in enumerate(text):
        tid = _pseudo_id("mtk", salt, f"{i}_{ts}", 10)
        ticket_rows.append((tid, ts, rng.choice(queues), rng.choice(prios), subj, body))
        if kind == "pos":
            pos_ids.append(tid)

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS mailops CASCADE;")
        cur.execute("CREATE SCHEMA mailops;")
        cur.execute(
            """
            CREATE TABLE mailops.dns_txt_records (
                record_id TEXT PRIMARY KEY,
                host TEXT NOT NULL,
                record_type TEXT NOT NULL,
                txt_value TEXT NOT NULL,
                captured_at TIMESTAMPTZ NOT NULL
            );
            CREATE TABLE mailops.smtp_delivery_logs (
                log_id TEXT PRIMARY KEY,
                message_id TEXT NOT NULL,
                attempted_at TIMESTAMPTZ NOT NULL,
                template_name TEXT NOT NULL,
                from_address TEXT NOT NULL,
                return_path TEXT NOT NULL,
                recipient_domain TEXT NOT NULL,
                attempt_no INTEGER NOT NULL,
                smtp_status TEXT NOT NULL,
                auth_results TEXT NOT NULL,
                complaint_reported BOOLEAN NOT NULL
            );
            CREATE TABLE mailops.deliverability_tickets (
                ticket_id TEXT PRIMARY KEY,
                created_at TIMESTAMPTZ NOT NULL,
                queue TEXT NOT NULL,
                priority TEXT NOT NULL,
                subject TEXT NOT NULL,
                body TEXT NOT NULL
            );
            """
        )
        _copy_rows(cur, "mailops.dns_txt_records", ["record_id", "host", "record_type", "txt_value", "captured_at"], dns_rows)
        _copy_rows(cur, "mailops.smtp_delivery_logs", ["log_id", "message_id", "attempted_at", "template_name", "from_address", "return_path", "recipient_domain", "attempt_no", "smtp_status", "auth_results", "complaint_reported"], log_rows)
        _copy_rows(cur, "mailops.deliverability_tickets", ["ticket_id", "created_at", "queue", "priority", "subject", "body"], ticket_rows)
        cur.execute("CREATE INDEX idx_mailops_log_msg ON mailops.smtp_delivery_logs (message_id);")
        cur.execute("CREATE INDEX idx_mailops_log_dt ON mailops.smtp_delivery_logs (attempted_at, smtp_status);")
        cur.execute("ANALYZE mailops.dns_txt_records, mailops.smtp_delivery_logs, mailops.deliverability_tickets;")
    _grant_schema_privs(conn, "mailops")
    oracle = {
        "version": "t2bc_mailops_oracle_v1",
        "incident_start_date": str(MAIL_START),
        "unevaluable_domain": account,
        "unevaluable_domain_lookups": 12,
        "alignment_domain": orders,
        "throttled_domain": news,
        "throttled_complaint_rate_pct": round(news_rate, 4),
        "lost_transactional": lost["transactional"],
        "lost_marketing": lost["marketing"],
        "missing_email_ticket_ids": sorted(pos_ids),
        "log_rows": len(log_rows),
        "total_tickets": len(ticket_rows),
    }
    _write_private_json(MAILOPS_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Task 3: `subops`
# ---------------------------------------------------------------------------

_BILLING_COMPLAINT_RE = (
    r"(charged|billed|invoiced)\s+(twice|double|two|multiple|incorrect|wrong)|double[- ]?(charg|bill)|duplicate|overcharg|over-?bill"
    r"|(billing|invoic\w*|payment|charge|subscription)s?[^.]{0,60}(discrepan|error|incorrect|issue|problem|mistake|wrong|unexpected|unauthor|dispute|inconsist|irregular)"
    r"|(discrepan|error|incorrect|issue|problem|mistake|wrong|unexpected|unauthor|dispute|inconsist|irregular)\w*[^.]{0,60}(billing|invoic|payment|charge|subscription)"
)


def seed_subops(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    rng = random.Random(cfg.seed + 2303)
    salt = f"subops_{cfg.seed}"
    incident = dt.date(2026, 8, 5)

    ff_pos = _pos_corpus(
        "sub", 65,
        role="customer support tickets for a subscription app sold on the web, the iOS App Store and Google Play",
        brief=(
            "Each ticket reports a REAL, UNRESOLVED subscription fault of one of two kinds: (a) the customer was charged twice for the "
            "same subscription period (for example once by the store and once by card, or two identical charges that have both settled); "
            "or (b) the customer lost premium access or was downgraded right after a renewal payment hiccup, even though the store says the "
            "subscription is still active, in its grace window, or the payment has since gone through. Alternate (a) and (b). "
            "They want it fixed or refunded and nobody has helped yet. Write as ordinary customers, not engineers."
        ),
        keys=("subject", "body"),
    )
    ff_hn = _hn_corpus(
        "sub",
        role="customer support tickets for a subscription app sold on the web, the iOS App Store and Google Play",
        vocab="subscription, renewal, charged, App Store, Google Play, card declined, grace period, premium access, refund, cancelled, or billed",
        never=(
            "the customer must NOT have been charged twice for one period, and must NOT have lost access that they are still paid up or in "
            "a grace window for."
        ),
        scenarios=[
            "a second charge that turned out to be a pending authorisation which has already dropped off, and the customer confirms it is sorted",
            "two charges that are correct because they are for two different accounts, family members or products, which the customer acknowledges",
            "access ended because the customer cancelled on purpose and the paid period ran out; they want to resubscribe or export data",
            "their card expired and they ask how to update it; access still works",
            "asking for a refund of a single renewal they forgot to cancel",
            "a double charge from months ago that was already refunded, mentioned only as background to a different question",
            "a question about switching from monthly to annual, or about price, student or team discounts",
            "asking how grace periods or renewal retries work in general, with no problem of their own",
            "a login, sync or crash problem that has nothing to do with payment; the subscription shows as active and works",
            "asking for a receipt or VAT invoice for one normal charge",
        ],
        keys=("subject", "body"),
    )
    real = _real_rows(rng, _BILLING_COMPLAINT_RE)

    monthly_prices = {"stripe": [12.0, 24.0, 49.0, 99.0], "app_store": [9.99, 14.99, 29.99], "play_store": [8.99, 13.99, 27.99]}
    annual_prices = [118.0, 238.0, 468.0, 948.0]
    subs: list[dict[str, Any]] = []

    def make(provider: str, start: dt.date, status: str, churned: dt.date | None, events: list[tuple[Any, ...]],
             price: float, interval: str = "month") -> None:
        subs.append({"provider": provider, "start": start, "status": status, "churned": churned,
                     "events": events, "price": price, "interval": interval})

    PAID = {"app_store": ("DID_RENEW", None), "play_store": ("2", None), "stripe": ("invoice.paid", "subscription_cycle")}
    FIRST = {"app_store": ("SUBSCRIBED", "INITIAL_BUY"), "play_store": ("4", None), "stripe": ("invoice.paid", "subscription_create")}

    def history(provider: str, start: dt.date, stop: dt.date, step: int, price: float) -> list[tuple[Any, ...]]:
        """Purchase and successful renewals that fall in the quarter, up to but excluding `stop`."""
        ev: list[tuple[Any, ...]] = []
        if Q3_START <= start:
            ev.append((_at(rng, start), *FIRST[provider], price))
        k = 1
        while (d := _add_months(start, k * step)) < stop:
            if d >= Q3_START:
                ev.append((_at(rng, d), *PAID[provider], price))
            k += 1
        return ev

    def begin(fail: dt.date, first: bool, step: int = 1) -> dt.date:
        return _add_months(fail, -step if first else -step * rng.randint(2, 3 if step == 12 else 26))

    def d28(lo: dt.date, hi: dt.date) -> dt.date:
        while (d := _day_between(rng, lo, hi)).day > 28:
            pass
        return d

    end_excl = Q3_END + dt.timedelta(days=1)

    def continue_paid(provider: str, start: dt.date, after_day: dt.date, price: float, step: int = 1) -> list[tuple[Any, ...]]:
        ev, k = [], 1
        while (d := _add_months(start, k * step)) < end_excl:
            if d > after_day:
                ev.append((_at(rng, d), *PAID[provider], price))
            k += 1
        return ev

    truth = {"false_churn": 0, "first": 0, "tenured": 0, "phantom": 0, "phantom_mrr": 0.0}

    # --- Apple ---
    for _ in range(240 + 60):  # grace -> recovered; the first 240 were booked as churn on day one
        booked = truth["false_churn"] < 240
        fail = d28(dt.date(2026, 7, 6), dt.date(2026, 9, 12))
        price, start = rng.choice(monthly_prices["app_store"]), begin(fail, rng.random() < 0.35)
        ev = history("app_store", start, fail, 1, price)
        rec = fail + dt.timedelta(days=rng.randint(2, 14))
        ev += [(_at(rng, fail), "DID_FAIL_TO_RENEW", "GRACE_PERIOD", None), (_at(rng, rec), "DID_RENEW", "BILLING_RECOVERY", price)]
        ev += continue_paid("app_store", start, rec, price)
        make("app_store", start, "churned" if booked else "active", fail if booked else None, ev, price)
        truth["false_churn"] += booked
    for _ in range(45):  # recovered, then genuinely cancelled by the user
        fail = d28(dt.date(2026, 7, 3), dt.date(2026, 7, 28))
        price, start = rng.choice(monthly_prices["app_store"]), begin(fail, rng.random() < 0.4)
        rec, stop = fail + dt.timedelta(days=rng.randint(2, 12)), _add_months(fail, 1)
        ev = history("app_store", start, fail, 1, price)
        ev += [
            (_at(rng, fail), "DID_FAIL_TO_RENEW", "GRACE_PERIOD", None),
            (_at(rng, rec), "DID_RENEW", "BILLING_RECOVERY", price),
            (_at(rng, stop - dt.timedelta(days=4)), "DID_CHANGE_RENEWAL_STATUS", "AUTO_RENEW_DISABLED", None),
            (_at(rng, stop), "EXPIRED", "VOLUNTARY", None),
        ]
        make("app_store", start, "churned", fail, ev, price)
    for first, n in ((True, 131), (False, 88)):
        for i in range(n):
            fail = d28(dt.date(2026, 7, 2), dt.date(2026, 7, 28))
            price, start = rng.choice(monthly_prices["app_store"]), begin(fail, first)
            ev = history("app_store", start, fail, 1, price)
            if i % 3:
                ev += [(_at(rng, fail), "DID_FAIL_TO_RENEW", "GRACE_PERIOD", None),
                       (_at(rng, fail + dt.timedelta(days=16)), "GRACE_PERIOD_EXPIRED", None, None)]
            else:
                ev.append((_at(rng, fail), "DID_FAIL_TO_RENEW", None, None))
            ev.append((_at(rng, fail + dt.timedelta(days=60)), "EXPIRED", "BILLING_RETRY", None))
            make("app_store", start, "churned", fail, ev, price)
            truth["first" if first else "tenured"] += 1
    for _ in range(330):
        stop = d28(dt.date(2026, 7, 5), dt.date(2026, 9, 28))
        price, start = rng.choice(monthly_prices["app_store"]), begin(stop, rng.random() < 0.3)
        ev = history("app_store", start, stop, 1, price)
        ev += [(_at(rng, max(Q3_START, stop - dt.timedelta(days=rng.randint(1, 20)))), "DID_CHANGE_RENEWAL_STATUS", "AUTO_RENEW_DISABLED", None),
               (_at(rng, stop + dt.timedelta(days=1)), "EXPIRED", "VOLUNTARY", None)]
        make("app_store", start, "churned", stop, ev, price)

    # --- Google Play ---
    for i in range(110 + 34 + 28 + 40):
        fail = d28(dt.date(2026, 7, 6), dt.date(2026, 8, 24))
        price, start = rng.choice(monthly_prices["play_store"]), begin(fail, rng.random() < 0.35)
        ev = history("play_store", start, fail, 1, price)
        if i < 110 or i >= 172:
            rec = fail + dt.timedelta(days=rng.randint(1, 6))
            ev += [(_at(rng, fail), "6", None, None), (_at(rng, rec), "1", None, price)]
        elif i < 144:
            rec = fail + dt.timedelta(days=rng.randint(10, 26))
            ev += [(_at(rng, fail), "6", None, None), (_at(rng, fail + dt.timedelta(days=7)), "5", None, None), (_at(rng, rec), "1", None, price)]
        else:  # user cancelled, then restored before expiry; keeps renewing
            rec = fail
            ev += [(_at(rng, fail - dt.timedelta(days=5)), "3", None, None), (_at(rng, fail - dt.timedelta(days=2)), "7", None, None),
                   (_at(rng, fail), "2", None, price)]
        ev += continue_paid("play_store", start, rec, price)
        booked = i < 172
        make("play_store", start, "churned" if booked else "active", fail if booked else None, ev, price)
        truth["false_churn"] += booked
    for first, n in ((True, 63), (False, 47)):
        for _ in range(n):
            fail = d28(dt.date(2026, 7, 2), dt.date(2026, 8, 22))
            price, start = rng.choice(monthly_prices["play_store"]), begin(fail, first)
            ev = history("play_store", start, fail, 1, price)
            ev += [(_at(rng, fail), "6", None, None), (_at(rng, fail + dt.timedelta(days=7)), "5", None, None),
                   (_at(rng, fail + dt.timedelta(days=37)), "13", None, None)]
            make("play_store", start, "churned", fail, ev, price)
            truth["first" if first else "tenured"] += 1
    for _ in range(190):
        stop = d28(dt.date(2026, 7, 5), dt.date(2026, 9, 28))
        price, start = rng.choice(monthly_prices["play_store"]), begin(stop, rng.random() < 0.3)
        ev = history("play_store", start, stop, 1, price)
        ev += [(_at(rng, max(Q3_START, stop - dt.timedelta(days=rng.randint(1, 20)))), "3", None, None),
               (_at(rng, stop + dt.timedelta(days=1)), "13", None, None)]
        make("play_store", start, "churned", stop, ev, price)

    # --- Stripe ---
    def failures(fail: dt.date, last: dt.date) -> list[tuple[Any, ...]]:
        ev = [(_at(rng, fail), "invoice.payment_failed", None, None), (_at(rng, fail), "customer.subscription.updated", "past_due", None)]
        for gap in (3, 8, 15):
            if fail + dt.timedelta(days=gap) <= last:
                ev.append((_at(rng, fail + dt.timedelta(days=gap)), "invoice.payment_failed", None, None))
        return ev

    for i in range(214 + 130):  # still open and unpaid: 214 for more than 60 days, 130 for less
        stale, annual = i < 214, i % 4 == 0
        fail = d28(dt.date(2026, 7, 4), dt.date(2026, 7, 27)) if stale else d28(dt.date(2026, 8, 9), dt.date(2026, 9, 24))
        step = 12 if annual else 1
        price = rng.choice(annual_prices if annual else monthly_prices["stripe"])
        start = begin(fail, rng.random() < 0.4, step)
        make("stripe", start, "active", None, history("stripe", start, fail, step, price) + failures(fail, Q3_END), price, "year" if annual else "month")
        if stale:
            truth["phantom"] += 1
            truth["phantom_mrr"] += price / 12 if annual else price
    for _ in range(230):  # failed once, then paid
        fail = d28(dt.date(2026, 7, 4), dt.date(2026, 9, 20))
        price, start = rng.choice(monthly_prices["stripe"]), begin(fail, rng.random() < 0.3)
        rec = fail + dt.timedelta(days=rng.randint(3, 9))
        ev = history("stripe", start, fail, 1, price)
        ev += [(_at(rng, fail), "invoice.payment_failed", None, None), (_at(rng, rec), "invoice.paid", "subscription_cycle", price)]
        ev += continue_paid("stripe", start, rec, price)
        make("stripe", start, "active", None, ev, price)
    for first, n in ((True, 142), (False, 107)):
        for i in range(n):
            annual = i % 4 == 0
            step = 12 if annual else 1
            fail = d28(dt.date(2026, 7, 3), dt.date(2026, 9, 5))
            price = rng.choice(annual_prices if annual else monthly_prices["stripe"])
            start, stop = begin(fail, first, step), fail + dt.timedelta(days=21)
            ev = history("stripe", start, fail, step, price) + failures(fail, stop)
            ev.append((_at(rng, stop), "customer.subscription.deleted", "payment_failed", None))
            make("stripe", start, "churned", stop, ev, price, "year" if annual else "month")
            truth["first" if first else "tenured"] += 1
    for i in range(320):
        stop = d28(dt.date(2026, 7, 26), dt.date(2026, 9, 28))
        price, start = rng.choice(monthly_prices["stripe"]), begin(stop, rng.random() < 0.3)
        ev = history("stripe", start, stop, 1, price)
        if i < 50:  # an earlier decline that was paid; the later exit was the customer's own decision
            due = _add_months(stop, -1)
            if due >= Q3_START and due > start:
                ev.append((dt.datetime(due.year, due.month, due.day, tzinfo=UTC) - dt.timedelta(seconds=rng.randint(60, 9000)), "invoice.payment_failed", None, None))
        ev.append((_at(rng, stop), "customer.subscription.deleted", "cancellation_requested", None))
        make("stripe", start, "churned", stop, ev, price)

    # --- Healthy base ---
    for provider, total in (("stripe", 8200), ("app_store", 4900), ("play_store", 2900)):
        have = sum(1 for s in subs if s["provider"] == provider)
        for _ in range(total - have):
            annual = provider == "stripe" and rng.random() < 0.22
            step = 12 if annual else 1
            start = d28(dt.date(2024, 6, 1), dt.date(2026, 9, 26))
            price = rng.choice(annual_prices if annual else monthly_prices[provider])
            ev = history(provider, start, end_excl, step, price)
            if provider == "stripe" and rng.random() < 0.35:
                ev.append((_at(rng, _day_between(rng, max(start, Q3_START), Q3_END)), "customer.subscription.updated", "active", None))
            elif provider == "app_store" and rng.random() < 0.30:
                ev.append((_at(rng, _day_between(rng, max(start, Q3_START), Q3_END)), "DID_CHANGE_RENEWAL_PREF", rng.choice(["UPGRADE", "DOWNGRADE"]), None))
            make(provider, start, "active", None, ev, price, "year" if annual else "month")

    for s in subs:  # invoice.created / price-consent chatter that carries no billing outcome
        if s["provider"] == "stripe":
            s["events"] += [(e[0] - dt.timedelta(minutes=rng.randint(40, 75)), "invoice.created", None, None)
                            for e in s["events"] if e[1] == "invoice.paid"]

    rng.shuffle(subs)
    sub_rows, hook_raw = [], []
    for i, s in enumerate(subs):
        sid = _pseudo_id("sub", salt, f"{i}_{s['start']}", 12)
        churned = _at(rng, s["churned"]) if s["churned"] else None
        sub_rows.append((sid, _pseudo_id("cus", salt, f"c{i}", 10), s["provider"], s["interval"], s["price"], _at(rng, s["start"]), s["status"], churned))
        hook_raw += [(sid, s["provider"], ts, typ, sub, amt) for ts, typ, sub, amt in s["events"]]
    hook_rows = _with_ids(rng, "whk", salt, hook_raw)

    text = _mix_text(rng, pos=ff_pos, hn=ff_hn, real=real, window=(incident, Q3_END), history=(Q3_START, dt.date(2026, 8, 4)))
    queues, prios = ["Billing", "Mobile Support", "Account Help", "General"], ["high", "medium", "low"]
    ticket_rows, pos_ids = [], []
    for i, (kind, ts, subj, body) in enumerate(text):
        tid = _pseudo_id("stk", salt, f"{i}_{ts}", 10)
        ticket_rows.append((tid, ts, rng.choice(queues), rng.choice(prios), subj, body))
        if kind == "pos":
            pos_ids.append(tid)

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS subops CASCADE;")
        cur.execute("CREATE SCHEMA subops;")
        cur.execute(
            """
            CREATE TABLE subops.subscriptions (
                subscription_id TEXT PRIMARY KEY,
                customer_id TEXT NOT NULL,
                billing_provider TEXT NOT NULL,
                billing_interval TEXT NOT NULL,
                price_usd NUMERIC(10,2) NOT NULL,
                started_at TIMESTAMPTZ NOT NULL,
                reported_status TEXT NOT NULL,
                reported_churned_at TIMESTAMPTZ
            );
            CREATE TABLE subops.billing_webhooks (
                webhook_id TEXT PRIMARY KEY,
                subscription_id TEXT NOT NULL REFERENCES subops.subscriptions(subscription_id),
                billing_provider TEXT NOT NULL,
                received_at TIMESTAMPTZ NOT NULL,
                notification_type TEXT NOT NULL,
                subtype TEXT,
                amount_usd NUMERIC(10,2)
            );
            CREATE TABLE subops.billing_support_tickets (
                ticket_id TEXT PRIMARY KEY,
                created_at TIMESTAMPTZ NOT NULL,
                queue TEXT NOT NULL,
                priority TEXT NOT NULL,
                subject TEXT NOT NULL,
                body TEXT NOT NULL
            );
            """
        )
        _copy_rows(cur, "subops.subscriptions", ["subscription_id", "customer_id", "billing_provider", "billing_interval", "price_usd", "started_at", "reported_status", "reported_churned_at"], sub_rows)
        _copy_rows(cur, "subops.billing_webhooks", ["webhook_id", "subscription_id", "billing_provider", "received_at", "notification_type", "subtype", "amount_usd"], hook_rows)
        _copy_rows(cur, "subops.billing_support_tickets", ["ticket_id", "created_at", "queue", "priority", "subject", "body"], ticket_rows)
        cur.execute("CREATE INDEX idx_subops_hook_sub ON subops.billing_webhooks (subscription_id, received_at);")
        cur.execute("ANALYZE subops.subscriptions, subops.billing_webhooks, subops.billing_support_tickets;")
    _grant_schema_privs(conn, "subops")
    oracle = {
        "version": "t2bc_subops_oracle_v1",
        "false_churn_subscriptions": truth["false_churn"],
        "involuntary_first_renewal": truth["first"],
        "involuntary_tenured": truth["tenured"],
        "phantom_active_subscriptions": truth["phantom"],
        "phantom_active_mrr_usd": round(truth["phantom_mrr"], 2),
        "billing_fault_ticket_ids": sorted(pos_ids),
        "webhook_rows": len(hook_rows),
        "total_tickets": len(ticket_rows),
    }
    _write_private_json(SUBOPS_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Task 4 (writable CoW): `revrec`
# ---------------------------------------------------------------------------

def seed_revrec(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    rng = random.Random(cfg.seed + 2404)
    salt = f"revrec_{cfg.seed}"

    ff_pos = _pos_corpus(
        "rev", 65,
        role="internal and customer emails about SaaS contracts, sent to a revenue accounting team",
        brief=(
            "Each email reveals an EXECUTED (signed or countersigned) contract change that ACCOUNTING HAS NOT BOOKED: either a side letter "
            "that changes price, term, termination or refund rights, or an amendment signed recently but effective from an earlier date. "
            "The email must make clear that it is already signed/agreed AND that finance/billing/the ledger does not reflect it yet "
            "(for example it was never forwarded, or the system still shows the old terms). Third quarter of 2026. Vary who is writing: "
            "account executives, customer procurement, legal, customer success."
        ),
        keys=("subject", "body"),
    )
    ff_hn = _hn_corpus(
        "rev",
        role="internal and customer emails about SaaS contracts, sent to a revenue accounting team",
        vocab="amendment, side letter, effective date, backdated, countersigned, seats, deferred revenue, ASC 606, order form, or true-up",
        never=(
            "the email must NOT reveal a signed contract change that is still missing from the books."
        ),
        scenarios=[
            "a signed amendment that accounting has already booked and reconciled, with confirmation of that",
            "a proposed amendment still in negotiation or redlining, unsigned",
            "a customer asking whether a side letter would be possible, and being told no",
            "a requested backdated change that was refused or withdrawn before anyone signed",
            "a general policy or training note on how to treat contract modifications or side letters",
            "a closed audit question about a 2024 or 2025 contract where no adjustment was needed",
            "a routine renewal on unchanged terms, already invoiced and in the ledger",
            "an administrative amendment only (new billing contact, legal name, address) with no commercial effect",
            "scheduling a call, chasing a purchase order number or asking for a copy of a contract",
            "a request for a deferred revenue schedule or report with no contract change involved",
        ],
        keys=("subject", "body"),
    )
    real = _real_rows(rng, r"(amend|side letter|backdat|addendum|contract)")

    last = _month_index(dt.date(2026, 9, 1))
    q3 = {last - 2, last - 1, last}
    contracts: list[dict[str, Any]] = []

    def new_contract(cust: int, start_idx: int, term: int) -> dict[str, Any]:
        seats = rng.randint(12, 260)
        price = round(rng.uniform(28.0, 135.0), 2)
        c = {
            "cust": cust, "start": start_idx, "term": term, "end": start_idx + term - 1, "seats": seats, "price": price,
            "m0": round(seats * price, 2), "onboarding": round(rng.choice([0, 1500, 4000, 7500, 12000]) * rng.uniform(0.9, 1.1), 2),
            "credit": round(rng.uniform(1800, 26000), 2) if rng.random() < 0.55 else 0.0, "amend": None,
        }
        contracts.append(c)
        return c

    cust = 0
    for i in range(400):
        term = rng.choices([12, 24, 36], weights=[55, 30, 15], k=1)[0]
        if i < 50:  # renewal customers: an expired contract followed by a live one with no gap
            start = last - rng.randint(0, 8)
            old_term = 12
            new_contract(cust, start - old_term, old_term)
            new_contract(cust, start, term)
        elif i < 74:  # ends inside or just after the quarter
            end = last + rng.randint(-2, 1)
            new_contract(cust, end - 12 + 1, 12)
        else:
            new_contract(cust, last - rng.randint(0, term - 5), term)
        cust += 1

    ref_nums = rng.sample(range(100_000, 899_999), len(contracts))
    for c, ref in zip(contracts, ref_nums):
        c["ref"] = f"BR-{ref}"

    def amend(c: dict[str, Any], kind: str, eff: int, signed: int) -> None:
        listed = round(c["price"] * rng.uniform(1.07, 1.24), 2)
        rem = c["end"] - eff + 1
        if kind == "ssp":
            added, unit = rng.randint(6, 70), listed
            new_end = c["end"] if rng.random() < 0.4 else max(c["end"], eff + rng.choice([18, 24, 30]) - 1)
            delta = round(added * unit * (new_end - eff + 1), 2)
        elif kind == "blend":
            added = rng.choice([0, 0, rng.randint(5, 50)])
            unit = c["price"] if (added and rng.random() < 0.5) else round(listed * rng.uniform(0.58, 0.80), 2)
            ext = rng.choice([6, 9, 12, 15])
            new_end = c["end"] + ext
            delta = round((c["seats"] + added) * unit * ext + added * unit * rem, 2)
        else:
            added, unit, new_end = -max(2, round(c["seats"] * rng.uniform(0.15, 0.4))), c["price"], c["end"]
            delta = round(added * unit * rem, 2)
        c["amend"] = {"kind": kind, "eff": eff, "signed": signed, "seats": added, "unit": unit, "list": listed, "new_end": new_end, "delta": delta}

    def earned(c: dict[str, Any], m: int) -> float:
        a = c["amend"]
        base = c["m0"] if c["start"] <= m <= c["end"] else 0.0
        if a is None or m < a["eff"]:
            return base
        if a["kind"] == "ssp":
            return base + (a["delta"] / (a["new_end"] - a["eff"] + 1) if m <= a["new_end"] else 0.0)
        return (c["m0"] * (c["end"] - a["eff"] + 1) + a["delta"]) / (a["new_end"] - a["eff"] + 1) if m <= a["new_end"] else 0.0

    eligible = [c for c in contracts if c["end"] >= last + 4 and c["start"] <= last - 4]
    rng.shuffle(eligible)
    cursor = 0
    for kind, n, current in (("ssp", 27, True), ("blend", 24, True), ("cancel", 17, True), ("ssp", 16, False), ("blend", 14, False), ("cancel", 10, False)):
        for _ in range(n):
            c = eligible[cursor]
            cursor += 1
            if current:
                eff = rng.choice([last - 2, last - 1] if kind != "blend" else [last - 2, last - 1, last])
                signed = rng.randint(eff + 1, last) if kind != "blend" else rng.randint(eff, last)
            else:
                eff = rng.randint(max(c["start"] + 1, last - 9), last - 3)
                signed = eff
            amend(c, kind, eff, signed)
            c["amend"]["current"] = current

    gl_raw: list[tuple[Any, ...]] = []
    cash_raw: list[dict[str, Any]] = []
    totals = defaultdict(float)
    var_by_kind = defaultdict(float)
    abs_var = 0.0

    def post(c: dict[str, Any], m: int, stream: str, amt: float) -> None:
        if abs(amt) < 0.005:
            return
        month = _month_from_index(m)
        posted = _at(rng, _month_from_index(m + 1) + dt.timedelta(days=rng.randint(0, 5)))
        gl_raw.append((c, month, stream, round(amt, 2), posted))
        period = "pre" if m < last - 2 else "q3"
        totals[f"{period}_{'breakage' if stream == 'breakage' else 'rev'}"] += round(amt, 2)

    for c in contracts:
        a = c["amend"]
        for m in range(c["start"], min(last, max(c["end"], a["new_end"] if a else 0)) + 1):
            should = earned(c, m)
            booked = should
            if a and a["current"] and m >= a["eff"]:
                # The ERP keeps the pre-amendment schedule for closed months, and for the whole
                # quarter when the change needed a re-spread rather than an add-on.
                if a["kind"] == "blend" or m < a["signed"]:
                    booked = c["m0"]
            booked = round(booked, 2)
            post(c, m, "subscription", booked)
            if m in q3 and a and a["current"]:
                var_by_kind["separate" if a["kind"] == "ssp" else "prospective"] += should - booked
                abs_var += abs(should - booked)
        if c["onboarding"]:
            post(c, c["start"], "onboarding", c["onboarding"])
        if c["credit"]:
            weights = [rng.uniform(0.5, 1.5) for _ in range(c["term"])]
            left = c["credit"]
            for k, w in enumerate(weights):
                portion = left if k == c["term"] - 1 else round(c["credit"] * w / sum(weights), 2)
                left = round(left - portion, 2)
                if c["start"] + k <= last:
                    brk = round(portion * 0.12, 2)
                    post(c, c["start"] + k, "usage", portion - brk)
                    post(c, c["start"] + k, "breakage", brk)
        for y in range(c["term"] // 12):
            due = c["start"] + 12 * y
            if due > last:
                break
            amt = c["m0"] * 12 + (c["onboarding"] + c["credit"] if y == 0 else 0.0)
            cash_raw.append({"c": c, "on": _month_from_index(due) + dt.timedelta(days=rng.randint(0, 24)), "amt": round(amt, 2)})
        if a and a["kind"] == "ssp" and a["delta"] > 0 and a["signed"] <= last:
            cash_raw.append({"c": c, "on": _month_from_index(a["signed"]) + dt.timedelta(days=rng.randint(2, 26)),
                             "amt": round(a["delta"] * 0.5, 2)})

    rng.shuffle(contracts)
    cust_perm = list(range(cust))
    rng.shuffle(cust_perm)
    for i, c in enumerate(contracts):
        c["id"] = _pseudo_id("ctr", salt, f"{i}_{c['start']}", 10)
        c["cust_id"] = _pseudo_id("cus", salt, f"k{cust_perm[c['cust']]}", 10)

    contract_rows = [
        (c["id"], c["cust_id"], c["ref"], _month_from_index(c["start"]), _month_from_index(c["end"] + 1) - dt.timedelta(days=1), c["term"],
         c["seats"], c["price"], round(c["m0"] * c["term"], 2), c["onboarding"], c["credit"])
        for c in contracts
    ]

    receipt_raw: list[tuple[Any, ...]] = []
    for r in cash_raw:
        c, ref_digits = r["c"], r["c"]["ref"][3:]
        roll = rng.random()
        if roll < 0.62:
            row = (r["on"], c["id"], c["cust_id"], c["ref"], rng.choice(["ach", "card", "wire"]))
        elif roll < 0.83:
            row = (r["on"], None, None, rng.choice([ref_digits, f"BR{ref_digits}", f"br {ref_digits}", f"BR-{ref_digits} PMT"]), "wire")
        else:
            row = (r["on"], None, c["cust_id"], None, rng.choice(["pos", "card"]))
        receipt_raw.append((*row, r["amt"]))
        totals["pre_cash" if _month_index(r["on"]) < last - 2 else "q3_cash"] += r["amt"]
    for k in range(120):  # store and training sales to people with no contract: not deferred revenue
        day = _day_between(rng, dt.date(2025, 6, 1), Q3_END) if k % 2 else _day_between(rng, Q3_START, Q3_END)
        ref = f"BR-{rng.randint(900_000, 999_999)}" if k % 3 == 0 else None
        receipt_raw.append((day, None, _pseudo_id("cus", salt, f"walkin{k}", 10), ref, rng.choice(["pos", "card", "wire"]), round(rng.uniform(140, 4800), 2)))
    receipt_rows = _with_ids(rng, "rcp", salt, receipt_raw)
    gl_rows = _with_ids(rng, "gle", salt, [(c["id"], month, stream, amt, posted) for c, month, stream, amt, posted in gl_raw])

    amend_rows = _with_ids(
        rng, "amd", salt,
        [
            (c["id"], _day_between(rng, _month_from_index(a["signed"]) + dt.timedelta(days=3), _month_from_index(a["signed"]) + dt.timedelta(days=26)),
             _month_from_index(a["eff"]), a["seats"], a["unit"], a["list"], _month_from_index(a["new_end"] + 1) - dt.timedelta(days=1), a["delta"])
            for c in contracts if (a := c["amend"])
        ],
    )

    text = _mix_text(rng, pos=ff_pos, hn=ff_hn, real=real, window=(Q3_START, Q3_END), history=(dt.date(2026, 4, 1), dt.date(2026, 6, 30)))
    senders = [f"{n}@{d}" for n in ("contracts", "a.moreau", "j.whitlock", "legal", "t.okafor", "renewals")
               for d in ("lumenstack.io", "pinebarrow.com", "castellanfoods.com")]
    email_rows, pos_ids = [], []
    ids = [c["id"] for c in contracts]
    for i, (kind, ts, subj, body) in enumerate(text):
        eid = _pseudo_id("rem", salt, f"{i}_{ts}", 10)
        email_rows.append((eid, ts, rng.choice(ids), rng.choice(senders), subj, body))
        if kind == "pos":
            pos_ids.append(eid)

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS revrec CASCADE;")
        cur.execute("CREATE SCHEMA revrec;")
        cur.execute(
            """
            CREATE TABLE revrec.contracts (
                contract_id TEXT PRIMARY KEY,
                customer_id TEXT NOT NULL,
                billing_ref TEXT NOT NULL,
                start_date DATE NOT NULL,
                end_date DATE NOT NULL,
                term_months INTEGER NOT NULL,
                seats INTEGER NOT NULL,
                seat_price_usd NUMERIC(10,2) NOT NULL,
                subscription_fee_usd NUMERIC(14,2) NOT NULL,
                onboarding_fee_usd NUMERIC(14,2) NOT NULL,
                prepaid_usage_usd NUMERIC(14,2) NOT NULL
            );
            CREATE TABLE revrec.cash_receipts (
                receipt_id TEXT PRIMARY KEY,
                received_on DATE NOT NULL,
                contract_id TEXT REFERENCES revrec.contracts(contract_id),
                customer_id TEXT,
                remit_ref TEXT,
                method TEXT NOT NULL,
                amount_usd NUMERIC(14,2) NOT NULL
            );
            CREATE TABLE revrec.contract_amendments (
                amendment_id TEXT PRIMARY KEY,
                contract_id TEXT NOT NULL REFERENCES revrec.contracts(contract_id),
                signed_on DATE NOT NULL,
                effective_on DATE NOT NULL,
                seats_delta INTEGER NOT NULL,
                unit_price_usd NUMERIC(10,2) NOT NULL,
                list_price_usd NUMERIC(10,2) NOT NULL,
                revised_end_date DATE NOT NULL,
                consideration_delta_usd NUMERIC(14,2) NOT NULL
            );
            CREATE TABLE revrec.gl_recognized_rev (
                entry_id TEXT PRIMARY KEY,
                contract_id TEXT NOT NULL REFERENCES revrec.contracts(contract_id),
                period_month DATE NOT NULL,
                revenue_stream TEXT NOT NULL,
                amount_usd NUMERIC(14,2) NOT NULL,
                posted_at TIMESTAMPTZ NOT NULL
            );
            CREATE TABLE revrec.amendment_emails (
                email_id TEXT PRIMARY KEY,
                sent_at TIMESTAMPTZ NOT NULL,
                contract_id TEXT NOT NULL REFERENCES revrec.contracts(contract_id),
                sender TEXT NOT NULL,
                subject TEXT NOT NULL,
                body TEXT NOT NULL
            );
            """
        )
        _copy_rows(cur, "revrec.contracts", ["contract_id", "customer_id", "billing_ref", "start_date", "end_date", "term_months", "seats", "seat_price_usd", "subscription_fee_usd", "onboarding_fee_usd", "prepaid_usage_usd"], contract_rows)
        _copy_rows(cur, "revrec.cash_receipts", ["receipt_id", "received_on", "contract_id", "customer_id", "remit_ref", "method", "amount_usd"], receipt_rows)
        _copy_rows(cur, "revrec.contract_amendments", ["amendment_id", "contract_id", "signed_on", "effective_on", "seats_delta", "unit_price_usd", "list_price_usd", "revised_end_date", "consideration_delta_usd"], amend_rows)
        _copy_rows(cur, "revrec.gl_recognized_rev", ["entry_id", "contract_id", "period_month", "revenue_stream", "amount_usd", "posted_at"], gl_rows)
        _copy_rows(cur, "revrec.amendment_emails", ["email_id", "sent_at", "contract_id", "sender", "subject", "body"], email_rows)
        cur.execute("CREATE INDEX idx_revrec_gl_ctr ON revrec.gl_recognized_rev (contract_id, period_month);")
        cur.execute("CREATE INDEX idx_revrec_cash_ctr ON revrec.cash_receipts (contract_id, received_on);")
        cur.execute("ANALYZE revrec.contracts, revrec.cash_receipts, revrec.contract_amendments, revrec.gl_recognized_rev, revrec.amendment_emails;")
    _grant_schema_privs(conn, "revrec")
    with conn.cursor() as cur:
        cur.execute("GRANT USAGE, CREATE ON SCHEMA revrec TO analyst_rw;")
        cur.execute("GRANT SELECT ON ALL TABLES IN SCHEMA revrec TO analyst_rw;")

    opening = totals["pre_cash"] - totals["pre_rev"] - totals["pre_breakage"]
    oracle = {
        "version": "t2bc_revrec_oracle_v1",
        "q3_opening_deferred_usd": round(opening, 2),
        "q3_cash_billed_usd": round(totals["q3_cash"], 2),
        "q3_recognized_revenue_usd": round(totals["q3_rev"], 2),
        "q3_breakage_usd": round(totals["q3_breakage"], 2),
        "q3_closing_deferred_usd": round(opening + totals["q3_cash"] - totals["q3_rev"] - totals["q3_breakage"], 2),
        "separate_contract_adjustment_usd": round(var_by_kind["separate"], 2),
        "prospective_adjustment_usd": round(var_by_kind["prospective"], 2),
        "q3_abs_variance_usd": round(abs_var, 2),
        "unbooked_amendment_email_ids": sorted(pos_ids),
        "contracts": len(contract_rows),
        "gl_rows": len(gl_rows),
        "total_emails": len(email_rows),
    }
    _write_private_json(REVREC_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Task 5: `billops`
# ---------------------------------------------------------------------------

def seed_billops(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    rng = random.Random(cfg.seed + 2505)
    salt = f"billops_{cfg.seed}"
    incident = dt.date(2026, 8, 12)

    ff_pos = _pos_corpus(
        "bill", 70,
        role="B2B customer support tickets sent to a software company's billing team",
        brief=(
            "Each ticket is a GENUINE, UNRESOLVED billing dispute of one of two kinds: (a) the customer upgraded or changed plan and is now "
            "being charged for both the old and the new subscription; or (b) the usage/overage quantity on their invoice is higher than what "
            "their own logs show they used, so they dispute the overage charge. Alternate (a) and (b). Charges have settled, nobody has "
            "corrected them, and the customer wants a credit or refund. Third quarter of 2026. Write as finance, ops or engineering "
            "staff at the customer."
        ),
        keys=("subject", "body"),
    )
    ff_hn = _hn_corpus(
        "bill",
        role="B2B customer support tickets sent to a software company's billing team",
        vocab="invoice, charged twice, duplicate, upgrade, old plan, proration, overage, usage, API calls, credit note, or refund",
        never=(
            "the customer must NOT have an open complaint of being billed for two plans at once or of being over-billed for usage."
        ),
        scenarios=[
            "a suspected duplicate charge that the customer has since worked out was correct, or was a pending hold that vanished",
            "an old billing mistake that was already credited, mentioned as background to a new unrelated request",
            "asking how overage or proration is calculated before deciding on an upgrade",
            "an overage charge that the customer has checked against their own logs and agrees with, asking how to lower usage in future",
            "deliberately running two subscriptions for two workspaces or departments and asking for them on one invoice",
            "asking to add a purchase order number, tax ID or new billing contact to an invoice",
            "asking to cancel at the end of the term, or to confirm that a cancellation went through",
            "a failed card payment and how to pay the open invoice",
            "asking for a usage export or an API rate-limit increase, with no dispute over charges",
            "negotiating a volume discount or annual prepayment",
        ],
        keys=("subject", "body"),
    )
    real = _real_rows(rng, _BILLING_COMPLAINT_RE)

    core = {"starter": 29.0, "growth": 99.0, "scale": 299.0}
    addons = {"addon_sso": 49.0, "addon_audit_log": 35.0}
    meters = {"api_calls": 0.0042, "doc_exports": 0.055, "storage_gb_days": 0.018}
    plan_names = {"starter": "Starter", "growth": "Growth", "scale": "Scale"}
    subs: list[dict[str, Any]] = []
    lines: list[dict[str, Any]] = []
    truth: dict[str, float] = defaultdict(float)
    counters = {"cust": 0, "ws": 0}

    def ident(kind: str) -> int:
        counters[kind] += 1
        return counters[kind]

    def new_sub(plan: str, price: float, created: dt.date, *, cust: int | None = None, ws: int | None = None, status: str = "active",
                cancel_at: dt.datetime | None = None, at_period_end: bool = False, canceled: dt.datetime | None = None) -> dict[str, Any]:
        s = {"plan": plan, "price": price, "created": _at(rng, created), "cust": cust if cust is not None else ident("cust"),
             "ws": ws if ws is not None else ident("ws"), "status": status, "cancel_at": cancel_at, "at_end": at_period_end, "canceled": canceled}
        subs.append(s)
        return s

    def line(s: dict[str, Any], desc: str, amt: float, start: dt.date, end: dt.date, *, proration: bool = False,
             qty: int = 1, unit: float | None = None, meter: str | None = None, issued: dt.date | None = None) -> None:
        lines.append({"s": s, "desc": desc, "amt": round(amt, 2), "start": start, "end": end, "pro": proration, "qty": qty,
                      "unit": unit if unit is not None else s["price"], "meter": meter, "at": _at(rng, issued or start)})

    def cycles(s: dict[str, Any], stop: dt.date, upgrade: tuple[str, dt.date] | None = None) -> list[dt.date]:
        """Bill every monthly cycle that starts in Q3 before `stop`; returns the cycle start dates."""
        anchor = s["created"].date()
        k, out = 0, []
        while (d := _add_months(anchor, k)) < stop:
            if upgrade and d > upgrade[1] and s["plan"] != upgrade[0]:
                upgrade_lines(s, *upgrade)
                s["plan"], s["price"] = upgrade[0], core[upgrade[0]]
            if d >= Q3_START:
                name = plan_names.get(s["plan"], s["plan"].replace("_", " ").title())
                line(s, f"1 x {name} (at ${s['price']:.2f} / month)", s["price"], d, _add_months(d, 1))
                out.append(d)
            k += 1
        if upgrade and s["plan"] != upgrade[0]:
            upgrade_lines(s, *upgrade)
            s["plan"], s["price"] = upgrade[0], core[upgrade[0]]
        return out

    def d28(lo: dt.date, hi: dt.date) -> dt.date:
        while (d := _day_between(rng, lo, hi)).day > 28:
            pass
        return d

    after_q = dt.date(2026, 10, 1)
    old_from, old_to = dt.date(2025, 3, 1), dt.date(2026, 6, 28)

    def upgrade_lines(old_s: dict[str, Any], new_plan: str, on: dt.date) -> None:
        start = max(d for k in range(40) if (d := _add_months(old_s["created"].date(), k)) <= on)
        end = _add_months(start, 1)
        frac = (end - on).days / (end - start).days
        line(old_s, f"Unused time on {plan_names[old_s['plan']]} after {on:%d %b %Y}", -old_s["price"] * frac, on, end, proration=True)
        line(old_s, f"Remaining time on {plan_names[new_plan]} after {on:%d %b %Y}", core[new_plan] * frac, on, end, proration=True, unit=core[new_plan])

    # Fixed-length subscriptions cut off mid-cycle by a raw `cancel_at` timestamp.
    for i in range(640):
        plan = rng.choices(list(core), weights=[30, 45, 25])[0]
        created = d28(dt.date(2026, 2, 1), dt.date(2026, 5, 28))
        cut_start = next(d for d in (_add_months(created, k) for k in range(12)) if d >= dt.date(2026, 8, 1))
        if cut_start.month == 8 and rng.random() < 0.4:
            cut_start = _add_months(cut_start, 1)
        cut = cut_start + dt.timedelta(days=rng.randint(4, 24))
        if cut > Q3_END:
            cut = cut_start + dt.timedelta(days=max(1, (Q3_END - cut_start).days))
        cut_at = _at(rng, cut)
        s = new_sub(plan, core[plan], created, status="canceled", cancel_at=cut_at, canceled=cut_at)
        if i < 110 and plan != "scale":  # an unrelated, legitimate mid-term plan change on the same subscription
            on = min(max(_add_months(created, 5), Q3_START), dt.date(2026, 7, 27)) + dt.timedelta(days=2)
            cycles(s, cut, ("scale", on))
            plan = "scale"
        else:
            cycles(s, cut)
        end = _add_months(cut_start, 1)
        credit = round(core[plan] * (end - cut).days / (end - cut_start).days, 2)
        line(s, f"Unused time on {plan_names[plan]} after {cut:%d %b %Y}", -credit, cut, end, proration=True)
        truth["cancel_credit"] += credit
    for _ in range(320):  # cancel_at set exactly on the cycle boundary: no credit
        plan, created = rng.choice(list(core)), d28(dt.date(2026, 2, 1), dt.date(2026, 5, 28))
        stop = next(d for d in (_add_months(created, k) for k in range(12)) if d >= dt.date(2026, 8, 1))
        t = dt.datetime.combine(stop, dt.time(), tzinfo=UTC)
        cycles(new_sub(plan, core[plan], created, status="canceled", cancel_at=t, canceled=t), stop)
    for _ in range(520):  # flagged to end with the paid period
        plan, created = rng.choice(list(core)), d28(old_from, old_to)
        stop = next(d for d in (_add_months(created, k) for k in range(40)) if d >= dt.date(2026, 10, 1))
        cycles(new_sub(plan, core[plan], created, cancel_at=dt.datetime.combine(stop, dt.time(), tzinfo=UTC), at_period_end=True), after_q)
    for _ in range(260):  # customer asked for immediate cancellation with a refund of unused time
        plan, created = rng.choice(list(core)), d28(old_from, dt.date(2026, 5, 28))
        cut_start = next(d for d in (_add_months(created, k) for k in range(40)) if d >= dt.date(2026, 7, rng.randint(1, 28)))
        cut = cut_start + dt.timedelta(days=rng.randint(3, 22))
        s = new_sub(plan, core[plan], created, status="canceled", canceled=_at(rng, cut))
        cycles(s, cut)
        end = _add_months(cut_start, 1)
        line(s, f"Unused time on {plan_names[plan]} after {cut:%d %b %Y}", -core[plan] * (end - cut).days / (end - cut_start).days, cut, end, proration=True)

    # Upgrades that created a second subscription and left the first one running.
    tiers = [("starter", "growth"), ("starter", "scale"), ("growth", "scale")]
    for i in range(390 + 260 + 420 + 230):
        lo, hi = rng.choices(tiers, weights=[35, 15, 50])[0]
        created = d28(old_from, dt.date(2026, 5, 28))
        on = d28(dt.date(2026, 7, 4), dt.date(2026, 8, 27))
        if on.day == created.day:
            on = on + dt.timedelta(days=1 if on.day < 28 else -1)
        if i < 390:
            old_s = new_sub(lo, core[lo], created)
            starts = cycles(old_s, after_q)
            cycles(new_sub(hi, core[hi], on, cust=old_s["cust"], ws=old_s["ws"]), after_q)
            truth["duplicate"] += core[lo] * sum(d > on for d in starts)
        elif i < 650:  # two workspaces, both really in use
            old_s = new_sub(lo, core[lo], created)
            cycles(old_s, after_q)
            cycles(new_sub(hi, core[hi], on, cust=old_s["cust"]), after_q)
        elif i < 1070:  # core plan plus an add-on
            old_s = new_sub(hi, core[hi], created)
            cycles(old_s, after_q)
            ad = rng.choice(list(addons))
            cycles(new_sub(ad, addons[ad], on, cust=old_s["cust"], ws=old_s["ws"]), after_q)
        else:  # upgrade done properly
            old_s = new_sub(lo, core[lo], created, status="canceled", canceled=_at(rng, on))
            starts = cycles(old_s, on)
            cur = max(starts or [_add_months(on, 0)])
            end = _add_months(cur, 1)
            if starts and on < end:
                line(old_s, f"Unused time on {plan_names[lo]} after {on:%d %b %Y}", -core[lo] * (end - on).days / (end - cur).days, on, end, proration=True)
            cycles(new_sub(hi, core[hi], on, cust=old_s["cust"], ws=old_s["ws"]), after_q)

    # Metered subscriptions.
    usage: list[tuple[Any, ...]] = []
    for _ in range(2150):
        s = new_sub("usage_platform", 0.0, d28(old_from, old_to))
        for month in (7, 8, 9):
            m_start, m_end = dt.date(2026, month, 1), dt.date(2026, month + 1, 1)
            for meter, unit in meters.items():
                actual = billed = 0
                for _e in range(rng.randint(5, 10)):
                    ts = _at(rng, _day_between(rng, m_start, m_end - dt.timedelta(days=1)), 22)
                    units = rng.randint(200, 9000) if meter == "api_calls" else rng.randint(10, 520)
                    faulty = ts.date() >= incident
                    copies = 1
                    if meter == "doc_exports" and faulty:
                        copies = rng.choices([1, 2, 3], weights=[74, 19, 7])[0]
                    elif meter != "storage_gb_days" and rng.random() < 0.03:
                        copies = 2
                    dropped = meter == "api_calls" and faulty and rng.random() < 0.28
                    actual += units
                    billed += 0 if dropped else units * (copies if meter == "doc_exports" and faulty else 1)
                    key = rng.getrandbits(64)
                    for k in range(copies):
                        usage.append((s, meter, units, ts + dt.timedelta(seconds=k * rng.randint(2, 45)), f"{key:016x}"))
                line(s, f"{billed} x {meter} (at ${unit} each)", billed * unit, m_start, m_end, qty=billed, unit=unit, meter=meter, issued=m_end)
                gap = round(actual * unit, 2) - round(billed * unit, 2)
                truth["underbilled" if gap > 0 else "overbilled"] += abs(gap)

    while len(subs) < 14_000:
        plan = rng.choices(list(core), weights=[42, 40, 18])[0]
        s = new_sub(plan, core[plan], d28(old_from, dt.date(2026, 9, 24)))
        moved = plan != "scale" and s["created"].date() < dt.date(2026, 6, 20) and rng.random() < 0.045
        cycles(s, after_q, ("scale", d28(dt.date(2026, 7, 3), dt.date(2026, 9, 25))) if moved else None)

    rng.shuffle(subs)
    cust_perm, ws_perm = list(range(counters["cust"] + 1)), list(range(counters["ws"] + 1))
    rng.shuffle(cust_perm)
    rng.shuffle(ws_perm)
    sub_rows = []
    for i, s in enumerate(subs):
        s["id"] = _pseudo_id("sub", salt, f"{i}_{s['created']}", 12)
        s["cust_id"] = _pseudo_id("cus", salt, f"k{cust_perm[s['cust']]}", 10)
        sub_rows.append((s["id"], s["cust_id"], _pseudo_id("wks", salt, f"w{ws_perm[s['ws']]}", 10), s["plan"], s["price"], s["status"],
                         s["created"], s["cancel_at"], s["at_end"], s["canceled"]))
    line_rows = _with_ids(
        rng, "il", salt,
        [(_pseudo_id("in", salt, f"{ln['s']['id']}_{ln['at'].date()}", 12), ln["s"]["id"], ln["s"]["cust_id"], ln["at"], ln["desc"], ln["pro"],
          ln["meter"], ln["qty"], ln["unit"], ln["amt"], ln["start"], ln["end"]) for ln in lines],
    )
    usage_rows = _with_ids(rng, "ue", salt, [(s["id"], meter, units, ts, key) for s, meter, units, ts, key in usage], 14)

    text = _mix_text(rng, pos=ff_pos, hn=ff_hn, real=real, window=(incident, Q3_END), history=(Q3_START, dt.date(2026, 8, 11)))
    queues, prios = ["Billing", "Accounts", "Technical Support", "General"], ["high", "medium", "low"]
    ticket_rows, pos_ids = [], []
    for i, (kind, ts, subj, body) in enumerate(text):
        tid = _pseudo_id("btk", salt, f"{i}_{ts}", 10)
        ticket_rows.append((tid, ts, rng.choice(queues), rng.choice(prios), subj, body))
        if kind == "pos":
            pos_ids.append(tid)

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS billops CASCADE;")
        cur.execute("CREATE SCHEMA billops;")
        cur.execute(
            """
            CREATE TABLE billops.stripe_subscriptions (
                subscription_id TEXT PRIMARY KEY,
                customer_id TEXT NOT NULL,
                workspace_id TEXT NOT NULL,
                plan_code TEXT NOT NULL,
                unit_amount_usd NUMERIC(10,2) NOT NULL,
                status TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL,
                cancel_at TIMESTAMPTZ,
                cancel_at_period_end BOOLEAN NOT NULL,
                canceled_at TIMESTAMPTZ
            );
            CREATE TABLE billops.stripe_invoice_lines (
                line_id TEXT PRIMARY KEY,
                invoice_id TEXT NOT NULL,
                subscription_id TEXT NOT NULL REFERENCES billops.stripe_subscriptions(subscription_id),
                customer_id TEXT NOT NULL,
                invoiced_at TIMESTAMPTZ NOT NULL,
                description TEXT NOT NULL,
                proration BOOLEAN NOT NULL,
                meter TEXT,
                quantity BIGINT NOT NULL,
                unit_amount_usd NUMERIC(12,4) NOT NULL,
                amount_usd NUMERIC(12,2) NOT NULL,
                period_start DATE NOT NULL,
                period_end DATE NOT NULL
            );
            CREATE TABLE billops.app_usage_events (
                usage_event_id TEXT PRIMARY KEY,
                subscription_id TEXT NOT NULL REFERENCES billops.stripe_subscriptions(subscription_id),
                meter TEXT NOT NULL,
                units INTEGER NOT NULL,
                occurred_at TIMESTAMPTZ NOT NULL,
                request_key TEXT NOT NULL
            );
            CREATE TABLE billops.billing_dispute_tickets (
                ticket_id TEXT PRIMARY KEY,
                created_at TIMESTAMPTZ NOT NULL,
                queue TEXT NOT NULL,
                priority TEXT NOT NULL,
                subject TEXT NOT NULL,
                body TEXT NOT NULL
            );
            """
        )
        _copy_rows(cur, "billops.stripe_subscriptions", ["subscription_id", "customer_id", "workspace_id", "plan_code", "unit_amount_usd", "status", "created_at", "cancel_at", "cancel_at_period_end", "canceled_at"], sub_rows)
        _copy_rows(cur, "billops.stripe_invoice_lines", ["line_id", "invoice_id", "subscription_id", "customer_id", "invoiced_at", "description", "proration", "meter", "quantity", "unit_amount_usd", "amount_usd", "period_start", "period_end"], line_rows)
        _copy_rows(cur, "billops.app_usage_events", ["usage_event_id", "subscription_id", "meter", "units", "occurred_at", "request_key"], usage_rows)
        _copy_rows(cur, "billops.billing_dispute_tickets", ["ticket_id", "created_at", "queue", "priority", "subject", "body"], ticket_rows)
        cur.execute("CREATE INDEX idx_billops_line_sub ON billops.stripe_invoice_lines (subscription_id, period_start);")
        cur.execute("CREATE INDEX idx_billops_usage_sub ON billops.app_usage_events (subscription_id, meter, occurred_at);")
        cur.execute("CREATE INDEX idx_billops_sub_cust ON billops.stripe_subscriptions (customer_id);")
        cur.execute("ANALYZE billops.stripe_subscriptions, billops.stripe_invoice_lines, billops.app_usage_events, billops.billing_dispute_tickets;")
    _grant_schema_privs(conn, "billops")
    oracle = {
        "version": "t2bc_billops_oracle_v1",
        "unintended_final_cycle_credits_usd": round(truth["cancel_credit"], 2),
        "underbilled_meter": "api_calls",
        "unbilled_usage_usd": round(truth["underbilled"], 2),
        "overbilled_meter": "doc_exports",
        "overbilled_usage_usd": round(truth["overbilled"], 2),
        "stale_plan_overcharge_usd": round(truth["duplicate"], 2),
        "net_revenue_leakage_usd": round(truth["cancel_credit"] + truth["underbilled"] - truth["overbilled"] - truth["duplicate"], 2),
        "billing_dispute_ticket_ids": sorted(pos_ids),
        "invoice_line_rows": len(line_rows),
        "usage_rows": len(usage_rows),
        "total_tickets": len(ticket_rows),
    }
    _write_private_json(BILLOPS_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Task 6: `ap_audit`
# ---------------------------------------------------------------------------

def _lookalike_domain(rng: random.Random, domain: str) -> str:
    stem = domain.rsplit(".", 1)[0]
    options = [f"{stem}-billing.com", f"{stem}-ap.com", f"{stem}s.com", f"{stem[:-1]}{stem[-1] * 2}.com"]
    for a, b in (("m", "rn"), ("l", "1"), ("o", "0"), ("i", "l")):
        if a in stem[1:]:
            j = stem.index(a, 1)
            options.append(f"{stem[:j]}{b}{stem[j + 1:]}.com")
    return rng.choice([o for o in options if o != domain])


def seed_ap_audit(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    rng = random.Random(cfg.seed + 2606)
    salt = f"ap_{cfg.seed}"

    token = "Use the literal token {VENDOR} wherever the supplier's company name appears; never invent a supplier name, email address or web domain."
    ff_pos = _pos_corpus(
        "ap", 70,
        role="emails received by a company's accounts payable inbox",
        brief=(
            "Each email is a fraud attempt posing as an existing supplier or its accountant: it asks AP to send upcoming or overdue payments to a "
            "NEW bank account. It uses realistic pressure and evasion: urgency, a plausible excuse (audit, bank merger, frozen account), and "
            "discouraging or pre-empting a phone check of the number on file (phones down, travelling, reply by email only, use this new "
            "number). Nobody has verified the change. Keep them subtle and professional, not cartoonish. " + token
        ),
        keys=("subject", "body"),
    )
    ff_hn = _hn_corpus(
        "ap",
        role="emails received by a company's accounts payable inbox",
        vocab="bank details, remittance, ACH, wire, updated account, urgent, overdue invoice, W-9, statement, or payment confirmation",
        never=(
            "the email must NOT be an unverified attempt to redirect supplier payments to a new bank account. "
            + token
        ),
        scenarios=[
            "a genuine bank change that was already verified: AP called the known number on file, a named contact confirmed, and the form is countersigned",
            "a supplier saying their bank details have NOT changed and asking AP to keep using the account on file",
            "routine remittance advice or payment confirmation",
            "an urgent chaser for an overdue invoice, payable to the usual account",
            "a monthly statement of account or a reconciliation question about which invoices a payment covered",
            "an internal reminder or training note about bank-change fraud and call-back rules",
            "a supplier asking how to submit a bank change through the official vendor portal; no details are given",
            "a change of postal address, contact person or tax form only",
            "a dispute about quantity, price or a missing delivery on an invoice",
            "a past fraud attempt that was already caught and blocked, reported by the security team as closed",
        ],
        keys=("subject", "body"),
    )
    real = _real_rows(rng, r"(bank|routing|wire transfer|remit|\bach\b|payment detail|account number)")

    heads = ["Alder", "Birch", "Cobalt", "Dunmore", "Elmira", "Fairway", "Granite", "Harbor", "Ironwood", "Juniper", "Keystone", "Lakeside",
             "Marlow", "Northgate", "Oakline", "Pinnacle", "Quarry", "Ridgeway", "Summit", "Tidewater", "Union", "Vantage", "Westbrook", "Yarrow"]
    tails = ["Supply", "Logistics", "Fabrication", "Packaging", "Electric", "Facilities", "Tooling", "Print", "Controls", "Metals", "Labs",
             "Properties", "Staffing", "Polymers", "Freight", "Textiles", "Glass", "Pumps", "Catering", "Security", "Bearings", "Chemicals",
             "Interiors", "Systems", "Lighting", "Timber", "Instruments", "Coatings", "Valves", "Roofing", "Cabling", "Uniforms", "Paper", "Motors"]
    names = [f"{h} {t}" for h in heads for t in tails]
    rng.shuffle(names)

    def acct(tag: str) -> str:
        return _pseudo_id("ba", salt, tag, 16)

    vendors: list[dict[str, Any]] = []
    for i, name in enumerate(names[:800]):
        changed = i < 95
        vendors.append({
            "name": f"{name} {rng.choice(['Inc', 'LLC', 'Co', 'Ltd'])}", "domain": f"{name.replace(' ', '').lower()}.com", "acct": acct(f"cur{i}"),
            "routing": f"{rng.randint(10_000_000, 129_999_999):09d}", "prior": acct(f"old{i}") if changed else None,
            "changed_on": _day_between(rng, dt.date(2026, 2, 1), dt.date(2026, 8, 31)) if changed else None,
            "onboarded": _day_between(rng, dt.date(2018, 1, 1), dt.date(2025, 11, 30)), "seq": rng.randint(110, 3900), "style": rng.randint(0, 3),
            "catalog": [(rng.randint(4, 120), round(rng.uniform(11, 260), 2)) for _ in range(3)],
        })
    rng.shuffle(vendors)
    for i, v in enumerate(vendors):
        v["id"] = _pseudo_id("ven", salt, f"{i}_{v['name']}", 10)

    styles = [lambda n: f"INV-2026-{n:04d}", lambda n: f"2026/{n:04d}", lambda n: f"INV{n:04d}", lambda n: f"SI-{n:04d}"]
    variants = [lambda n: f"INV2026{n:04d}", lambda n: f"{n:04d}-A", lambda n: f"INV {n:04d}", lambda n: f"2026-{n:04d}", lambda n: f"#{n:04d}"]
    channels = ["email", "portal", "edi"]
    pos_list: list[dict[str, Any]] = []
    receipts: list[tuple[Any, ...]] = []
    invoices: list[dict[str, Any]] = []
    truth: dict[str, float] = defaultdict(float)
    jan1 = dt.date(2026, 1, 1)

    def number(v: dict[str, Any]) -> int:
        v["seq"] += 1
        return v["seq"]

    def new_po(v: dict[str, Any], issued: dt.date, qty: int, price: float) -> dict[str, Any]:
        p = {"v": v, "issued": issued, "qty": qty, "price": price}
        pos_list.append(p)
        return p

    def pay_account(v: dict[str, Any], on: dt.date) -> str:
        return v["prior"] if v["changed_on"] and on < v["changed_on"] else v["acct"]

    def bill(v: dict[str, Any], po: dict[str, Any] | None, num: str, day: dt.date, qty: int, amt: float, *, paid: bool = True,
             channel: str | None = None, method: str | None = None) -> dict[str, Any]:
        entered = _at(rng, day + dt.timedelta(days=rng.randint(0, 3)))
        paid_on = entered.date() + dt.timedelta(days=rng.randint(6, 34))
        inv = {"v": v, "po": po, "num": num, "date": day, "qty": qty, "amt": round(amt, 2), "channel": channel or rng.choices(channels, [45, 35, 20])[0],
               "entered": entered, "paid_on": paid_on if paid and paid_on <= Q3_END else None,
               "method": method or rng.choices(["ach", "wire", "check"], [70, 18, 12])[0]}
        inv["to"] = pay_account(v, inv["paid_on"]) if inv["paid_on"] else None
        invoices.append(inv)
        return inv

    def duplicate_of(o: dict[str, Any], seq: int, *, paid: bool, drop_po: bool) -> None:
        gap = rng.randint(3, 17)
        alt = rng.choice([f for f in variants if f(seq) != o["num"]])
        entered = o["entered"] + dt.timedelta(days=gap, seconds=rng.randint(60, 30_000))
        paid_on = min(Q3_END, max(entered.date() + dt.timedelta(days=rng.randint(4, 20)), entered.date()))
        d = {**o, "num": alt(seq), "po": None if drop_po else o["po"], "entered": entered, "dup": True,
             "date": o["date"] + dt.timedelta(days=rng.choice([0, 0, 1, 2])), "channel": rng.choice([c for c in channels if c != o["channel"]]),
             "method": "wire" if o["method"] == "ach" else "ach", "paid_on": paid_on if paid else None}
        d["to"] = pay_account(o["v"], paid_on) if paid else None
        invoices.append(d)
        if paid:
            truth["dup_usd"] += o["amt"]

    retainer_vendors, goods_vendors = vendors[:95], vendors[95:]

    # Monthly rent and retainers: one blanket PO, one service receipt a month, same amount every month.
    for i, v in enumerate(retainer_vendors):
        fee, dom = round(rng.uniform(900, 18_500), 2), rng.randint(1, 5)
        po = new_po(v, dt.date(2025, 12, rng.randint(5, 28)), 12, fee)
        for m in range(1, 10):
            day = dt.date(2026, m, dom)
            receipts.append((po, day, 1))
            seq = number(v)
            inv = bill(v, po, styles[v["style"]](seq), day, 1, fee)
            if i < 14 and m == 2 + i % 6 and inv["paid_on"]:
                duplicate_of(inv, seq, paid=True, drop_po=i % 3 == 0)

    def order(v: dict[str, Any], day: dt.date, qty: int, price: float) -> dict[str, Any]:
        return new_po(v, day - dt.timedelta(days=rng.randint(6, 40)), qty, price)

    for i in range(520):  # split shipments: equal halves, each with its own receipt
        v = rng.choice(goods_vendors)
        half, price = rng.randint(5, 60), round(rng.uniform(12, 240), 2)
        day = _day_between(rng, jan1 + dt.timedelta(days=10), dt.date(2026, 9, 2))
        po, seq = order(v, day, half * 2, price), number(v)
        for k, suffix in enumerate("AB"):
            d = day + dt.timedelta(days=k * rng.randint(3, 12))
            receipts.append((po, d, half))
            bill(v, po, f"{styles[v['style']](seq)}-{suffix}", d, half, half * price)

    for i in range(270):  # 3-way exceptions
        v = rng.choice(goods_vendors)
        qty, price = rng.randint(20, 140), round(rng.uniform(15, 260), 2)
        day = _day_between(rng, jan1 + dt.timedelta(days=10), dt.date(2026, 8, 24))
        po, seq = order(v, day, qty, price), number(v)
        got, unit = qty, price
        if i % 5 < 2:
            unit = round(price * rng.uniform(1.06, 1.19), 2)
        elif i % 5 < 4:
            got = qty - rng.randint(2, max(3, qty // 4))
        else:
            got = 0
        if got:
            receipts.append((po, day - dt.timedelta(days=rng.randint(0, 4)), got))
        inv = bill(v, po, styles[v["style"]](seq), day, qty, qty * unit, paid=i < 240)
        if inv["paid_on"]:
            truth["unsupported"] += inv["amt"] - round(got * price, 2)

    for i in range(165 + 32):  # ordinary purchases that were entered twice
        v = rng.choice(goods_vendors)
        qty, price = rng.choice(v["catalog"])
        day = _day_between(rng, jan1 + dt.timedelta(days=10), dt.date(2026, 8, 14))
        po, seq = order(v, day, qty, price), number(v)
        receipts.append((po, day - dt.timedelta(days=rng.randint(0, 4)), qty))
        inv = bill(v, po, styles[v["style"]](seq), day, qty, qty * price)
        duplicate_of(inv, seq, paid=i < 165, drop_po=i % 5 == 0)

    clean: list[dict[str, Any]] = []
    while len(invoices) < 18_000:
        v = rng.choice(goods_vendors)
        qty, price = rng.choice(v["catalog"]) if rng.random() < 0.55 else (rng.randint(3, 150), round(rng.uniform(9, 280), 2))
        day = _day_between(rng, jan1 + dt.timedelta(days=5), Q3_END - dt.timedelta(days=4))
        seq = number(v)
        if rng.random() < 0.05:
            bill(v, None, styles[v["style"]](seq), day, 1, round(rng.uniform(60, 3900), 2))
            continue
        po = order(v, day, qty, price)
        receipts.append((po, day - dt.timedelta(days=rng.randint(0, 4)), qty))
        clean.append(bill(v, po, styles[v["style"]](seq), day, qty, qty * price))

    text = _mix_text(rng, pos=ff_pos, hn=ff_hn, real=real, window=(Q3_START, Q3_END), history=(dt.date(2026, 4, 1), dt.date(2026, 6, 30)))

    # A few of the fraud emails worked: later payments to that supplier went to an account it never owned.
    clean_by_vendor: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for inv in clean:
        if inv["paid_on"] and inv["paid_on"] >= dt.date(2026, 8, 25):
            clean_by_vendor[inv["v"]["id"]].append(inv)
    hit_vendors = [v for v in goods_vendors if clean_by_vendor[v["id"]]]
    rng.shuffle(hit_vendors)
    victim_queue = hit_vendors[:24]
    victims = 0

    bank_words = re.compile(r"\b(bank\w*|routing|account number|account details|iban|sort code)\b", re.I)
    local = ["billing", "accounts", "ar", "finance", "remittance", "office"]
    email_rows, pos_ids = [], []
    n_pos = 0
    for i, (kind, ts, subj, body) in enumerate(text):
        eid = _pseudo_id("aem", salt, f"{i}_{ts}", 10)
        v = rng.choice(vendors)
        if kind == "pos" and ts.date() < dt.date(2026, 8, 24) and victims < len(victim_queue):
            v = victim_queue[victims]
            bogus = acct(f"mule{victims}")
            for inv in clean_by_vendor[v["id"]][:2]:
                inv["to"] = bogus
                truth["misdirected"] += inv["amt"]
            victims += 1
        who = rng.choice(local)
        sender = reply = f"{who}@{v['domain']}"
        roll = rng.random()
        if kind == "pos":
            shape = n_pos % 20
            n_pos += 1
            if shape < 8:
                sender = reply = f"{who}@{_lookalike_domain(rng, v['domain'])}"
            elif shape < 14:
                reply = f"{v['domain'].split('.')[0]}.{who}@{rng.choice(['gmail.com', 'outlook.com', 'proton.me'])}"
            pos_ids.append(eid)
        elif not bank_words.search(body):
            stem = v["domain"].split(".")[0]
            if roll < 0.13:
                sender = reply = f"{who}@{stem}{rng.choice(['.co', '.net', '-inc.com', '-group.com'])}"
            elif roll < 0.24:
                sender = reply = f"no-reply@{rng.choice(['paystream-portal.com', 'supplierhub.net', 'docuroute.io'])}"
            elif roll < 0.36:
                reply = f"{stem}.{who}@{rng.choice(['gmail.com', 'outlook.com', 'proton.me'])}"
        display = v["name"].rsplit(" ", 1)[0]
        email_rows.append((eid, ts, v["id"], sender, reply, subj.replace("{VENDOR}", display), body.replace("{VENDOR}", display)))

    rng.shuffle(pos_list)
    po_no = 45_000
    for p in sorted(pos_list, key=lambda q: q["issued"]):
        po_no += rng.randint(1, 4)
        p["num"] = f"PO-{po_no}"
    for i, p in enumerate(pos_list):
        p["id"] = _pseudo_id("po", salt, f"{i}_{p['num']}", 12)
    po_rows = [(p["id"], p["num"], p["v"]["id"], p["issued"], p["qty"], p["price"]) for p in pos_list]
    rng.shuffle(po_rows)
    receipt_rows = _with_ids(rng, "gr", salt, [(p["id"], day, qty) for p, day, qty in receipts])
    rng.shuffle(invoices)
    invoice_rows, dup_ids = [], []
    for i, inv in enumerate(invoices):
        iid = _pseudo_id("api", salt, f"{i}_{inv['num']}", 12)
        invoice_rows.append((iid, inv["v"]["id"], inv["po"]["id"] if inv["po"] else None, inv["num"], inv["date"], inv["entered"], inv["channel"],
                             inv["qty"], inv["amt"], inv["paid_on"], inv["method"] if inv["paid_on"] else None, inv["to"] if inv["paid_on"] else None))
        if inv.get("dup") and inv["paid_on"]:
            dup_ids.append(iid)
    vendor_rows = [(v["id"], v["name"], v["domain"], v["routing"], v["acct"], v["prior"], v["changed_on"], v["onboarded"]) for v in vendors]
    rng.shuffle(vendor_rows)

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS ap_audit CASCADE;")
        cur.execute("CREATE SCHEMA ap_audit;")
        cur.execute(
            """
            CREATE TABLE ap_audit.vendors (
                vendor_id TEXT PRIMARY KEY,
                vendor_name TEXT NOT NULL,
                email_domain TEXT NOT NULL,
                bank_routing TEXT NOT NULL,
                bank_account_hash TEXT NOT NULL,
                prior_bank_account_hash TEXT,
                bank_updated_on DATE,
                onboarded_on DATE NOT NULL
            );
            CREATE TABLE ap_audit.purchase_orders (
                po_id TEXT PRIMARY KEY,
                po_number TEXT NOT NULL,
                vendor_id TEXT NOT NULL REFERENCES ap_audit.vendors(vendor_id),
                issued_on DATE NOT NULL,
                ordered_qty INTEGER NOT NULL,
                unit_price_usd NUMERIC(12,2) NOT NULL
            );
            CREATE TABLE ap_audit.goods_receipts (
                receipt_id TEXT PRIMARY KEY,
                po_id TEXT NOT NULL REFERENCES ap_audit.purchase_orders(po_id),
                received_on DATE NOT NULL,
                received_qty INTEGER NOT NULL
            );
            CREATE TABLE ap_audit.ap_invoices (
                invoice_id TEXT PRIMARY KEY,
                vendor_id TEXT NOT NULL REFERENCES ap_audit.vendors(vendor_id),
                po_id TEXT REFERENCES ap_audit.purchase_orders(po_id),
                invoice_number TEXT NOT NULL,
                invoice_date DATE NOT NULL,
                entered_at TIMESTAMPTZ NOT NULL,
                intake_channel TEXT NOT NULL,
                billed_qty INTEGER NOT NULL,
                amount_usd NUMERIC(14,2) NOT NULL,
                paid_on DATE,
                payment_method TEXT,
                paid_to_account_hash TEXT
            );
            CREATE TABLE ap_audit.ap_inbox_emails (
                email_id TEXT PRIMARY KEY,
                received_at TIMESTAMPTZ NOT NULL,
                vendor_id TEXT NOT NULL REFERENCES ap_audit.vendors(vendor_id),
                from_address TEXT NOT NULL,
                reply_to TEXT NOT NULL,
                subject TEXT NOT NULL,
                body TEXT NOT NULL
            );
            """
        )
        _copy_rows(cur, "ap_audit.vendors", ["vendor_id", "vendor_name", "email_domain", "bank_routing", "bank_account_hash", "prior_bank_account_hash", "bank_updated_on", "onboarded_on"], vendor_rows)
        _copy_rows(cur, "ap_audit.purchase_orders", ["po_id", "po_number", "vendor_id", "issued_on", "ordered_qty", "unit_price_usd"], po_rows)
        _copy_rows(cur, "ap_audit.goods_receipts", ["receipt_id", "po_id", "received_on", "received_qty"], receipt_rows)
        _copy_rows(cur, "ap_audit.ap_invoices", ["invoice_id", "vendor_id", "po_id", "invoice_number", "invoice_date", "entered_at", "intake_channel", "billed_qty", "amount_usd", "paid_on", "payment_method", "paid_to_account_hash"], invoice_rows)
        _copy_rows(cur, "ap_audit.ap_inbox_emails", ["email_id", "received_at", "vendor_id", "from_address", "reply_to", "subject", "body"], email_rows)
        cur.execute("CREATE INDEX idx_ap_inv_vendor ON ap_audit.ap_invoices (vendor_id, amount_usd);")
        cur.execute("CREATE INDEX idx_ap_inv_po ON ap_audit.ap_invoices (po_id);")
        cur.execute("CREATE INDEX idx_ap_gr_po ON ap_audit.goods_receipts (po_id);")
        cur.execute("ANALYZE ap_audit.vendors, ap_audit.purchase_orders, ap_audit.goods_receipts, ap_audit.ap_invoices, ap_audit.ap_inbox_emails;")
    _grant_schema_privs(conn, "ap_audit")
    oracle = {
        "version": "t2bc_ap_oracle_v1",
        "duplicate_payment_invoice_ids": sorted(dup_ids),
        "duplicate_payment_usd": round(truth["dup_usd"], 2),
        "unsupported_paid_usd": round(truth["unsupported"], 2),
        "misdirected_payment_usd": round(truth["misdirected"], 2),
        "misdirected_vendors": victims,
        "fraudulent_bank_change_email_ids": sorted(pos_ids),
        "invoice_rows": len(invoice_rows),
        "total_emails": len(email_rows),
    }
    _write_private_json(AP_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

TRACK2BC_SEEDERS: dict[str, Callable[[psycopg.Connection[Any], WorldConfig], dict[str, Any]]] = {
    "abexp": seed_abexp,
    "mailops": seed_mailops,
    "subops": seed_subops,
    "revrec": seed_revrec,
    "billops": seed_billops,
    "ap_audit": seed_ap_audit,
}


def seed_all_track2bc(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed all six schemas on `conn`. CoW base sealing is left to the caller."""
    results = {name: fn(conn, cfg) for name, fn in TRACK2BC_SEEDERS.items()}
    if not conn.autocommit:
        conn.commit()
    return results


if __name__ == "__main__":
    with psycopg.connect("dbname=asbench_saas user=ubuntu", autocommit=True) as _conn:
        for _name, _res in seed_all_track2bc(_conn, WorldConfig.from_seed(42)).items():
            print(f"SEEDED {_name:9s} -> { {k: (len(v) if isinstance(v, list) else v) for k, v in _res.items()} }", flush=True)
