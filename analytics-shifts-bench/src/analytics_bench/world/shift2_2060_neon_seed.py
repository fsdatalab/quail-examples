"""Shared isolated enterprise warehouse (`ent_neon.*`) behind three original 2060 tasks (Tracks 2B, 2C, 2E).

One self-contained schema (`ent_neon`, parameterizable for scratch testing) serves three flagship
closed-loop tasks completely disjoint from `ent`, `ent_t2a`, and `pg_live`:

  1. Track 2B (RO):  `s2_2060_t2b_experiment_srm_trigger_spillover`
     Causal / experimental inference over Q3 `checkout_v3` A/B assignments & payment events
     (~6.6M partitioned rows): sliced SRM hidden behind a balanced pooled split, treatment-crash
     `triggered_at` collider bias (ITT vs triggered), B2B workspace cross-arm spillover, account-filed
     Sales force-enrollment emails (under pre/post-merge account IDs, with reversals), duplicate
     `apple_pay` webhooks, bitemporal chargeback cutoffs, ISO 4217 minor units, and exact CUPED lift.

  2. Track 2C (RW CoW): `s2_2060_t2c_intercompany_fx_waterfall_close`
     Multi-subsidiary Q3 consolidated close (~3.25M partitioned journal lines): IAS 21 / ASC 830
     three-rate FX split (monthly average for P&L, quarter-end closing for monetary BS, historical
     transaction-date FX for non-monetary `deferred_revenue`), undisclosed mid-quarter subsidiary
     acquisition in account-filed M&A emails, retroactive post-close acquisition trap, asymmetric
     in-transit intercompany cutoff, cross-border withholding-tax treaty certificates, bitemporal
     supersession with voided replacements, and a reusable `v_consolidated_trial_balance` view.

  3. Track 2E (RW CoW): `s2_2060_t2e_cdc_outoforder_backfill_mv_incident`
     Live PostgreSQL 16 streaming CDC & incremental mart reliability (~3.3M partitioned inbox rows +
     ~320k mart rows): out-of-order LSN vs `ingested_at` backfills, tombstone resurrection prevention,
     key-changing `UPDATE` rollup drift, duplicate batch idempotency, genuine `indisvalid = false`
     aborted `CONCURRENTLY` index, per-row trigger write-amplification vs statement-level transition-
     table triggers, and closed-loop ops incident threads identifying corrupted backfill batches.

Anti-exploit comms design:
  - Every held-out answer is computed directly from the Python generator state, never from oracle SQL.
  - All background noise threads come from unmodified cached freeform corpora and sample senders from
    the EXACT same company roster and frequency distribution as signal threads (zero sender-pool tell).
  - All Slack threads have `subject = NULL` and 180-220 Q3 noise threads INSIDE each relevant room,
    plus sibling cross-functional rooms where superseding plain-prose memos land.
  - Email subjects are checked against a spoiler regex so no subject leaks an outcome or policy.
  - Built-in lexical ceiling audit checks 5-fold CV bag-of-words / keyword F1 on every semantic set.

Run: `python3 -m analytics_bench.world.shift2_2060_neon_seed --schema ent_neon`
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import math
import random
import re
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Iterable

import psycopg

from .config import WorldConfig
from .freeform_prose import CACHE_DIR
from .shift2_verbatim_seed import (
    SHIFT2_CACHE_DIR,
    _copy_rows,
    _ensure_real_support_tickets,
    _write_private_json,
)
from analytics_bench.engines.postgres import (
    DEFAULT_COW_BASE_DIR,
    DEFAULT_COW_MOUNT_DIR,
    find_pg_bin_dir,
    reflink_cow_available,
    seal_cow_base_pgdata,
)

DEFAULT_SCHEMA = "ent_neon"
DEFAULT_NEON_COW_BASE_DIR = DEFAULT_COW_MOUNT_DIR / "base_2060_neon"
NEON_ORACLE_PATH = SHIFT2_CACHE_DIR / "neon_2060_oracle_v2.json"

UTC = dt.timezone.utc
MONTHS = [dt.date(y, m, 1) for y in (2025, 2026) for m in range(1, 13)]
CDC_MONTHS = [dt.date(y, m, 1) for y, m in [(2025, m) for m in range(7, 13)] + [(2026, m) for m in range(1, 13)]]
Q3_MONTHS = [dt.date(2026, 7, 1), dt.date(2026, 8, 1), dt.date(2026, 9, 1)]
Q3_START = dt.datetime(2026, 7, 1, tzinfo=UTC)
Q3_END = dt.datetime(2026, 10, 1, tzinfo=UTC)
DATA_END = dt.datetime(2026, 12, 20, tzinfo=UTC)

EXP_BULK_ASSIGN_PER_MONTH = 120_000
EXP_BULK_ORDERS_PER_MONTH = 145_000
GL_BULK_LINES_PER_MONTH = 130_000
CDC_BULK_INBOX_PER_MONTH = 175_000
LOAD_WORKERS = 4

N_ACCOUNTS = 12_000
CURRENCY_EXPONENT = {"USD": 2, "EUR": 2, "GBP": 2, "JPY": 0, "KWD": 3, "BHD": 3}

# Unified company roster — shared across BOTH signal and noise threads with matching frequencies.
COMPANY_ROSTER = [
    "Claire Donovan", "Rajesh Kulkarni", "Maren Lindholm", "Victor Alvarez",
    "Tessa Osei", "benjamin.hart@acme-ops.internal", "Sonia Park", "Daniela Rossi",
    "Owen Gallagher", "Nadia Benali", "Liam Callahan", "Priya Subramanian",
    "Henrik Solberg", "Amina Diallo", "Gavin Brooks", "Keiko Watanabe",
    "Tomasz Zielinski", "Rachel Friedman", "Carlos Mendoza", "Fiona MacLeod",
    "Yusuf Demir", "Hannah Cho", "Peter Lindner", "Camille Laurent",
    "Samuel Adeyemi", "Mei-Ling Zhou", "Arthur Pendelton", "Eleanor Vance",
]
# Clean display names only (no email-style outlier telling signal from noise)
ROSTER_NAMES = [
    "Claire Donovan", "Rajesh Kulkarni", "Maren Lindholm", "Victor Alvarez",
    "Tessa Osei", "Benjamin Hart", "Sonia Park", "Daniela Rossi",
    "Owen Gallagher", "Nadia Benali", "Liam Callahan", "Priya Subramanian",
    "Henrik Solberg", "Amina Diallo", "Gavin Brooks", "Keiko Watanabe",
    "Tomasz Zielinski", "Rachel Friedman", "Carlos Mendoza", "Fiona MacLeod",
    "Yusuf Demir", "Hannah Cho", "Peter Lindner", "Camille Laurent",
    "Samuel Adeyemi", "Mei-Ling Zhou", "Arthur Pendelton", "Eleanor Vance",
]

_SUBJECT_SPOILERS = re.compile(
    r"\b(approv|declin|reject|cancel|overrul|force[- ]?enroll|override|treaty|valid|invalid|"
    r"acquir|subsidiar|intercompany|quarantin|corrupt|policy|rule|srm|cuped|spillover)\b",
    re.I,
)
_PLACEHOLDER = re.compile(r"\{[^}]*\}|\[[A-Za-z _/]+\]|<[A-Za-z_]+>")

# ---------------------------------------------------------------------------
# Semantic prompts & parsers (shared with shift2_2060_neon.py metered oracle)
# ---------------------------------------------------------------------------

EXP_POLICY_PROMPT = """You are reading a batch of internal Slack threads, each under a header like [1].
Judge each thread independently. Look for a binding company decision or update about how to evaluate
online product experiments:
- sample-ratio / assignment-balance cutoff per platform and app build ("srm_p_cutoff", e.g. 0.001)
- excluding internal QA and manually force-enrolled customer accounts ("exclude_forced_and_qa": true/false)
- excluding multi-seat workspaces that ended up with users in both arms ("exclude_mixed_workspaces": true/false)
- pre-period variance adjustment baseline ("cuped_denominator": "control_raw" or "control_adjusted")

Return ONLY a JSON array with EXACTLY ONE object per numbered thread (idx 1..N).
NEVER emit two objects for the same idx — if a single thread sets multiple rules, populate all applicable fields on that one object:
[{"idx": 1, "is_policy": false, "srm_p_cutoff": null, "exclude_forced_and_qa": null, "exclude_mixed_workspaces": null, "cuped_denominator": null}, ...]

Ignore casual discussion, questions, proposals not yet adopted, or unrelated chatter.
Go by the final decision at the end of the thread."""

EXP_ACCOUNT_PROMPT = """You are reading an email thread filed under a customer account.
Decide whether this thread confirms that the customer was manually placed onto the new checkout flow
outside normal random assignment, OR reverses/cancels an earlier manual placement, OR is unrelated
routine business (billing, support, renewals, demos, training, generic product feedback).

Return ONLY a JSON object:
{"status": "forced_on" | "reverted" | "none", "account_name": "<company name or null>"}

Go by the LAST message in the thread. If the manual placement was never turned on, cancelled, or rolled
back before the customer used it, return "reverted". If the thread is about anything else, return "none"."""

FIN_POLICY_PROMPT = """You are reading a batch of internal Slack threads, each under a header like [1].
Judge each thread independently. Look for a binding accounting-close policy decision about:
- how foreign-currency accounts are translated for consolidated close (specifically whether unearned / deferred
  revenue stays at historical transaction-date FX rather than quarter-end closing FX: "deferred_uses_historical_fx")
- how in-transit intercompany billings at quarter-end are handled ("eliminate_unmatched_intransit": true/false)

Return ONLY a JSON array with EXACTLY ONE object per numbered thread (idx 1..N).
NEVER emit two objects for the same idx — if one thread sets multiple rules, populate all fields on that single object:
[{"idx": 1, "is_policy": false, "deferred_uses_historical_fx": null, "eliminate_unmatched_intransit": null}, ...]

Ignore casual chat, auditor scheduling, or unrelated ops chatter."""

FIN_ACCOUNT_PROMPT = """You are reading an email thread filed under a company account.
Determine whether the thread settles EITHER:
(A) An M&A acquisition making this company a consolidated subsidiary (with its closing/effective date), OR
(B) Whether a valid cross-border tax-residency / treaty certificate is accepted and on file for this customer
    as of the Q3 close (making withheld source tax recoverable rather than a revenue reduction), OR
(C) Neither (routine commercial, support, renewal, billing, or unrelated correspondence).

Return ONLY a JSON object:
{
  "kind": "ma_acquisition" | "wht_treaty" | "none",
  "acquired_date": "YYYY-MM-DD" or null,
  "recorded_after_q3": true or false,
  "treaty_valid": true or false or null
}

Rules:
- Go by the LAST message in the thread. Later messages overrule earlier ones.
- For "ma_acquisition": set "acquired_date" to the date legal control took effect. Set "recorded_after_q3" to
  true ONLY if legal closing/settlement did not complete by September 30, 2026 (e.g. scheduled/settled in October
  or cancelled).
- For "wht_treaty": ONLY use "wht_treaty" when the thread is about cross-border withholding-tax / tax-treaty
  recoverability for withheld source tax; return "kind": "none" for routine KYC, local business address, or
  domestic W-9 checks where no withholding deduction or recoverable tax applies. Set "treaty_valid" to true ONLY
  if a valid cross-border tax-residency / treaty certificate was accepted and on file by September 30, 2026; false
  if missing, expired, rejected, or withdrawn."""

CDC_QUARANTINE_PROMPT = """You are reading a batch of internal engineering Slack threads, each under a header like [1].
Judge each thread independently. Look for threads that discuss a specific historical backfill batch ID
(format like `bf_2026_...`) suspected of carrying bad/corrupted order payloads.

Go strictly by where the thread LANDS at the end:
- If the thread concludes that the batch IS corrupted and must be blocked / held out from the orders mart,
  return "action": "quarantine" with the exact "batch_id".
- If the thread concludes the batch was a false alarm / valid and should stay applied, return
  "action": "cleared" with the "batch_id".
- If the thread is a routine backfill completion notice or unrelated chatter (not a payload-corruption incident),
  return "action": "none" and "batch_id": null.

Return ONLY a JSON array with EXACTLY ONE object per numbered thread (idx 1..N):
[{"idx": 1, "action": "none", "batch_id": null}, ...]"""


def _json_extract(raw: str) -> Any:
    txt = (raw or "").strip()
    try:
        return json.loads(txt)
    except Exception:
        pass
    m = re.search(r"(\[[\s\S]*\]|\{[\s\S]*\})", txt)
    if m:
        try:
            return json.loads(m.group(1))
        except Exception:
            return None
    return None


def parse_batch_json(raw: str, expected_n: int) -> list[dict[str, Any]] | None:
    """Parse a numbered JSON array of batch readings, cleanly merging duplicate idx objects if emitted."""
    obj = _json_extract(raw)
    if not isinstance(obj, list) or not obj:
        return None
    if not all(isinstance(x, dict) and "idx" in x for x in obj):
        return None
    merged: dict[int, dict[str, Any]] = {}
    for item in obj:
        try:
            idx = int(item["idx"])
        except Exception:
            return None
        if idx < 1 or idx > expected_n:
            return None
        if idx not in merged:
            merged[idx] = dict(item)
            merged[idx]["idx"] = idx
        else:
            cur = merged[idx]
            for k, v in item.items():
                if k == "idx":
                    continue
                if k == "is_policy":
                    cur[k] = bool(cur.get(k)) or bool(v)
                elif v is not None and (cur.get(k) is None or cur.get(k) in (False, "none", "")):
                    cur[k] = v
    if len(merged) != expected_n:
        return None
    return [merged[i] for i in range(1, expected_n + 1)]


def parse_exp_account(raw: str) -> dict[str, Any] | None:
    obj = _json_extract(raw)
    if not isinstance(obj, dict) or obj.get("status") not in ("forced_on", "reverted", "none"):
        return None
    return {"status": obj["status"]}


def parse_fin_account(raw: str) -> dict[str, Any] | None:
    obj = _json_extract(raw)
    if not isinstance(obj, dict) or obj.get("kind") not in ("ma_acquisition", "wht_treaty", "none"):
        return None
    return {
        "kind": obj["kind"],
        "acquired_date": obj.get("acquired_date"),
        "recorded_after_q3": bool(obj.get("recorded_after_q3", False)),
        "treaty_valid": obj.get("treaty_valid"),
    }


def format_thread(messages: Iterable[dict[str, Any]]) -> str:
    lines: list[str] = []
    for m in messages:
        subj = f" | Subject: {m['subject']}" if m.get("subject") else ""
        lines.append(f"[{m['sent_at']} UTC] {m['sender']}{subj}\n{m['body']}")
    return "\n\n".join(lines)


# ---------------------------------------------------------------------------
# Deterministic helpers
# ---------------------------------------------------------------------------

def _digest(raw: str, n: int = 10) -> str:
    return hashlib.md5(raw.encode("utf-8")).hexdigest()[:n]


def _acct(index: int) -> str:
    return f"acct_{_digest(f'ent_neon:acct:{index}')}"


def _month(value: dt.datetime | dt.date) -> dt.date:
    return dt.date(value.year, value.month, 1)


def _next_month(month: dt.date) -> dt.date:
    return dt.date(month.year + (month.month == 12), 1 if month.month == 12 else month.month + 1, 1)


def _midnight(day: dt.date) -> dt.datetime:
    return dt.datetime(day.year, day.month, day.day, tzinfo=UTC)


def _round2(value: Decimal | float) -> float:
    return float(Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def _minor_divisor(currency: str) -> Decimal:
    return Decimal(10) ** CURRENCY_EXPONENT[currency]


def _to_usd(amount_minor: int, currency: str, fx_rate: Decimal) -> Decimal:
    return Decimal(amount_minor) / _minor_divisor(currency) * fx_rate


def _send_times(rng: random.Random, opened: dt.datetime, end: dt.datetime, n: int) -> list[dt.datetime]:
    opened = opened.replace(microsecond=0)
    end = end.replace(microsecond=0)
    span = max(3600.0, min((end - opened).total_seconds(), 4 * 86400.0))
    offsets = sorted(rng.uniform(300.0, span) for _ in range(n))
    offsets[0] = 0.0
    return [(opened + dt.timedelta(seconds=int(s))).replace(microsecond=0) for s in offsets]


def _random_ts(rng: random.Random, start: dt.datetime, end: dt.datetime) -> dt.datetime:
    secs = max(1, int((end - start).total_seconds()))
    return (start + dt.timedelta(seconds=rng.randrange(secs))).replace(microsecond=0)


def _biz_ts(rng: random.Random, day: dt.date, *, min_hour: int = 8, max_hour: int = 19) -> dt.datetime:
    """Random business-hour timestamp on `day` with random whole minute & second (never microsecond or :00 tell)."""
    hr = rng.randint(min_hour, max_hour)
    mn = rng.randint(0, 59)
    sec = rng.randint(0, 59)
    return dt.datetime(day.year, day.month, day.day, hr, mn, sec, tzinfo=UTC)


class _Merges:
    """Bitemporal account merge tracker: supports both effective_date and recorded_at cutoffs."""

    def __init__(self) -> None:
        self.rows: list[tuple[str, str, dt.date, dt.datetime]] = []
        self._by_prior: dict[str, tuple[str, dt.date, dt.datetime]] = {}

    def add(self, prior: str, current: str, effective: dt.date, recorded: dt.datetime) -> None:
        assert prior != current and prior not in self._by_prior
        self.rows.append((prior, current, effective, recorded))
        self._by_prior[prior] = (current, effective, recorded)

    def resolve(self, account: str, *, as_of_day: dt.date | None = None, as_of_recorded: dt.datetime | None = None) -> str:
        seen = {account}
        cur = account
        while cur in self._by_prior:
            nxt, eff, rec = self._by_prior[cur]
            if as_of_day is not None and eff >= as_of_day:
                break
            if as_of_recorded is not None and rec >= as_of_recorded:
                break
            if nxt in seen:
                break
            seen.add(nxt)
            cur = nxt
        return cur


# ---------------------------------------------------------------------------
# Accounts & company names
# ---------------------------------------------------------------------------

_NAME_LEFT = (
    "Northstar", "Vanguard", "Kestrel", "Alder", "Meridian", "Halcyon", "Solstice", "Cobalt",
    "Redwood", "Beacon", "Harbor", "Cinder", "Stratos", "Veridian", "Summit", "Crestline",
    "Oakhaven", "Ironwood", "Bluecrest", "Clearwater", "Granite", "Silverline", "Bridgewater",
    "Pinecrest", "Caldera", "Lumen", "Monarch", "Zephyr", "Aurelia", "Valence",
)
_NAME_RIGHT = (
    "Logistics", "Systems", "Industries", "Holdings", "Digital", "Commerce", "Dynamics",
    "Solutions", "Technologies", "Partners", "Ventures", "Labs", "Group", "Global",
    "Supply", "Networks", "Retail", "Cloud", "Manufacturing", "Analytics",
)
_NAME_SUFFIX = ("Inc", "Ltd", "GmbH", "Corp", "LLC", "SAS", "BV", "KK")


def _build_accounts(rng: random.Random) -> tuple[list[tuple[Any, ...]], dict[str, str]]:
    rows: list[tuple[Any, ...]] = []
    names: dict[str, str] = {}
    used_names: set[str] = set()
    geos = ("US", "DE", "GB", "FR", "JP", "NL", "KW", "CA", "SG", "AU")
    curr_of_geo = {"US": "USD", "DE": "EUR", "GB": "GBP", "FR": "EUR", "JP": "JPY", "NL": "EUR", "KW": "KWD", "CA": "USD", "SG": "USD", "AU": "USD"}
    segs = ("enterprise", "mid_market", "smb")
    for idx in range(N_ACCOUNTS):
        aid = _acct(idx)
        for attempt in range(50):
            base = f"{rng.choice(_NAME_LEFT)} {rng.choice(_NAME_RIGHT)} {rng.choice(_NAME_SUFFIX)}"
            name = base if attempt == 0 else f"{base} {idx}"
            if name not in used_names:
                used_names.add(name)
                break
        geo = rng.choice(geos)
        seg = "enterprise" if idx < 1_500 else rng.choice(segs)
        created = _random_ts(rng, dt.datetime(2023, 1, 1, tzinfo=UTC), dt.datetime(2026, 6, 15, tzinfo=UTC))
        rows.append((aid, name, seg, geo, curr_of_geo[geo], created))
        names[aid] = name
    return rows, names


# ---------------------------------------------------------------------------
# Task 1 (Track 2B): Experimentation — SRM + Collider Bias + Spillover + CUPED
# ---------------------------------------------------------------------------

def _build_exp_world(
    rng: random.Random, merges: _Merges, names: dict[str, str]
) -> dict[str, Any]:
    """Generate `checkout_v3` Q3 assignments, orders, reversals, force-enrolled accounts & comms."""
    assign_by_month: dict[dt.date, list[tuple[Any, ...]]] = {m: [] for m in MONTHS}
    order_by_month: dict[dt.date, list[tuple[Any, ...]]] = {m: [] for m in MONTHS}

    # Enterprise accounts for Sales force-enrollment overrides (indices 100..135)
    # 8 truly force-enrolled (3 filed under pre-merge prior_account_id!), 2 reverted, 4 routine distractors
    # Plus 1 retroactive-merge account (effective Sept 25, recorded Oct 4 — NOT merged as of Q3 close!)
    ent_indices = list(range(100, 175))
    forced_live_specs: list[dict[str, Any]] = []
    reverted_specs: list[dict[str, Any]] = []
    distractor_specs: list[dict[str, Any]] = []
    decoy_specs: list[dict[str, Any]] = []

    cursor = 0
    for i in range(8):
        cur_acct = _acct(ent_indices[cursor]); cursor += 1
        filed_acct = cur_acct
        merged_prior = None
        if i < 3:
            prior = _acct(ent_indices[cursor]); cursor += 1
            eff = dt.date(2026, 7, 10 + i * 7)
            rec = _biz_ts(rng, eff)
            merges.add(prior, cur_acct, eff, rec)
            filed_acct = prior
            merged_prior = prior
        forced_live_specs.append({
            "surviving": cur_acct,
            "filed": filed_acct,
            "prior": merged_prior,
            "name": names[filed_acct],
            "surviving_name": names[cur_acct],
        })

    for i in range(2):
        cur_acct = _acct(ent_indices[cursor]); cursor += 1
        reverted_specs.append({"surviving": cur_acct, "filed": cur_acct, "name": names[cur_acct]})

    for i in range(4):
        cur_acct = _acct(ent_indices[cursor]); cursor += 1
        distractor_specs.append({"surviving": cur_acct, "filed": cur_acct, "name": names[cur_acct]})

    # 18 mixed-behavior decoy enterprise accounts (high trigger + high conversion + large B2B checkouts,
    # some 100% treatment/100% triggered/100% bought by small-sample luck -> defeats SQL-only forced shortcut!)
    for i in range(18):
        cur_acct = _acct(ent_indices[cursor]); cursor += 1
        decoy_specs.append({"surviving": cur_acct, "filed": cur_acct, "name": names[cur_acct]})

    # Retroactive merge trap: effective_date = 2026-09-25, recorded_at = 2026-10-04!
    retro_clean = _acct(ent_indices[cursor]); cursor += 1
    retro_other = _acct(ent_indices[cursor]); cursor += 1
    merges.add(retro_clean, retro_other, dt.date(2026, 9, 25), _biz_ts(rng, dt.date(2026, 10, 4)))

    # Slices: (platform, app_version, n_ctrl, n_treat, crash_drop_treat_trigger, base_conv, treat_delta_conv)
    # Pooled across non-QA matured:
    #   ctrl = 2250 + 2250 + 1500 + 1320 + 1800 = 9120
    #   treat = 2250 + 2250 + 1500 + 1080 + 1800 = 8880
    #   pooled chi2 = (9120-8880)^2 / 18000 = 3.20 (p = 0.074 -> passes pooled SRM!)
    #   ios/4.18.2 chi2 = (1320-1080)^2 / 2400 = 24.00 (p = 9.6e-7 < 0.001 -> FAILS sliced SRM!)
    slice_defs = [
        ("web", "3.12.0", 2250, 2250, 0.00, 0.24, -0.018),
        ("web", "3.13.0", 2250, 2250, 0.00, 0.25, -0.016),
        ("ios", "4.17.4", 1500, 1500, 0.00, 0.26, -0.015),
        ("ios", "4.18.2", 1320, 1080, 0.00, 0.27, +0.095),  # SRM corrupted slice (high fake lift)
        ("android", "5.2.1", 1800, 1800, 0.24, 0.24, -0.048),  # Collider bias slice (crashed treat never triggers!)
    ]

    fx_by_currency = {
        "USD": Decimal("1.0000"),
        "EUR": Decimal("1.0900"),
        "GBP": Decimal("1.2700"),
        "JPY": Decimal("0.0067"),
        "KWD": Decimal("3.2600"),
    }
    currencies = ("USD", "USD", "USD", "EUR", "GBP", "JPY", "KWD")

    next_assign_id = 10_000_000
    next_order_id = 50_000_000
    mature_end = dt.datetime(2026, 9, 16, 23, 0, tzinfo=UTC)
    censor_start = dt.datetime(2026, 9, 17, 12, 0, tzinfo=UTC)
    censor_end = dt.datetime(2026, 9, 30, 18, 0, tzinfo=UTC)

    # Track per-user data for exact Python ground truth
    users: list[dict[str, Any]] = []
    # Reserve B2B mixed-arm workspaces (in web/3.12.0 & web/3.13.0)
    mixed_workspaces = [f"ws_b2b_{_digest(f'mix:{k}', 8)}" for k in range(120)]
    pure_workspaces = [f"ws_b2b_{_digest(f'pure:{k}', 8)}" for k in range(300)]

    def add_user(
        *,
        arm: str,
        platform: str,
        version: str,
        assigned_at: dt.datetime,
        triggered_at: dt.datetime | None,
        workspace_id: str | None,
        account_id: str,
        pre_rev: Decimal,
        is_qa: bool,
        order_usd_targets: list[tuple[Decimal, bool, str | None]],
        shared_cart_token: str | None = None,
    ) -> None:
        nonlocal next_assign_id, next_order_id
        aid = next_assign_id; next_assign_id += 1
        uid = f"usr_{_digest(f'exp:{aid}', 10)}"
        amonth = _month(assigned_at)
        assign_by_month[amonth].append((
            aid, amonth, "checkout_v3", uid, workspace_id, account_id, arm,
            platform, version, assigned_at, triggered_at, pre_rev, is_qa,
        ))
        naive_rev = Decimal("0")
        clean_rev = Decimal("0")
        for idx_o, (target_usd, dup_apple_pay, rev_kind) in enumerate(order_usd_targets):
            cur = rng.choice(currencies)
            fx = fx_by_currency[cur]
            div = _minor_divisor(cur)
            amt_minor = max(1, int((target_usd / fx * div).quantize(Decimal("1"), rounding=ROUND_HALF_UP)))
            exact_usd = _to_usd(amt_minor, cur, fx)
            ots = assigned_at + dt.timedelta(hours=rng.uniform(2, 13.5 * 24))
            if ots >= Q3_END:
                ots = Q3_END - dt.timedelta(hours=2)
            omonth = _month(ots)
            pi = f"pi_{_digest(f'ord:{aid}:{idx_o}', 12)}"
            pm = "apple_pay" if dup_apple_pay else rng.choice(("card", "card", "bank_debit", "apple_pay"))
            order_by_month[omonth].append((
                next_order_id, omonth, "checkout_v3", pi, uid, workspace_id, account_id, "order_paid",
                cur, amt_minor, fx, ots, ots + dt.timedelta(seconds=3), shared_cart_token, pm,
            ))
            next_order_id += 1
            naive_rev += exact_usd
            if dup_apple_pay:
                # Duplicate webhook 2s later with same payment_intent_id
                order_by_month[omonth].append((
                    next_order_id, omonth, "checkout_v3", pi, uid, workspace_id, account_id, "order_paid",
                    cur, amt_minor, fx, ots + dt.timedelta(seconds=2), ots + dt.timedelta(seconds=5),
                    shared_cart_token, pm,
                ))
                next_order_id += 1
                naive_rev += exact_usd

            reversed_in_q3 = False
            if rev_kind == "refund_q3":
                rts = min(ots + dt.timedelta(days=2), Q3_END - dt.timedelta(hours=4))
                rm = _month(rts)
                order_by_month[rm].append((
                    next_order_id, rm, "checkout_v3", pi, uid, workspace_id, account_id, "refund",
                    cur, amt_minor, fx, rts, rts + dt.timedelta(minutes=5), None, pm,
                ))
                next_order_id += 1
                reversed_in_q3 = True
            elif rev_kind == "chargeback_won_q3":
                rts1 = min(ots + dt.timedelta(days=1), Q3_END - dt.timedelta(hours=10))
                rts2 = min(rts1 + dt.timedelta(hours=6), Q3_END - dt.timedelta(hours=2))
                for kind_r, rts in (("chargeback", rts1), ("chargeback_won", rts2)):
                    rm = _month(rts)
                    order_by_month[rm].append((
                        next_order_id, rm, "checkout_v3", pi, uid, workspace_id, account_id, kind_r,
                        cur, amt_minor, fx, rts, rts + dt.timedelta(minutes=2), None, pm,
                    ))
                    next_order_id += 1
                reversed_in_q3 = False
            elif rev_kind == "refund_late_recorded":
                # Effective Sept 29, recorded Oct 3 -> NOT known at Sept 30 UTC close!
                rts = dt.datetime(2026, 9, 29, 15, 0, tzinfo=UTC)
                rec_late = dt.datetime(2026, 10, 3, 11, 0, tzinfo=UTC)
                rm = _month(rts)
                order_by_month[rm].append((
                    next_order_id, rm, "checkout_v3", pi, uid, workspace_id, account_id, "refund",
                    cur, amt_minor, fx, rts, rec_late, None, pm,
                ))
                next_order_id += 1
                reversed_in_q3 = False

            if not reversed_in_q3:
                clean_rev += exact_usd

        users.append({
            "user_id": uid,
            "arm": arm,
            "platform": platform,
            "version": version,
            "assigned_at": assigned_at,
            "triggered": triggered_at is not None,
            "workspace_id": workspace_id,
            "account_id": account_id,
            "pre_rev": pre_rev,
            "is_qa": is_qa,
            "mature": assigned_at + dt.timedelta(days=14) <= Q3_END,
            "naive_rev": naive_rev,
            "clean_rev": clean_rev,
        })

    # 1. Core matured users across all 5 slices
    for plat, ver, n_c, n_t, crash_p, base_conv, delta_conv in slice_defs:
        for arm, n_arm in (("control", n_c), ("treatment", n_t)):
            for k in range(n_arm):
                ats = _random_ts(rng, Q3_START, mature_end)
                acct_idx = 2_000 + rng.randrange(8_000)
                acct_id = _acct(acct_idx)
                ws_id = None
                shared_tok = None
                # Put first 600 web/3.12.0 users (300 ctrl, 300 treat) into mixed B2B workspaces
                # with cross-arm spillover (treatment seats inflate control & treatment checkout!)
                is_mixed_ws = False
                if plat == "web" and ver == "3.12.0" and k < 300:
                    ws_id = mixed_workspaces[k % len(mixed_workspaces)]
                    is_mixed_ws = True
                    if rng.random() < 0.45:
                        shared_tok = f"cart_{_digest(ws_id, 10)}"
                elif plat == "web" and ver == "3.13.0" and k < 150:
                    # Pure single-arm workspace (control gets first 150 pure_workspaces, treat gets next 150)
                    ws_id = pure_workspaces[k if arm == "control" else 150 + k]

                # Pre-experiment 28d revenue covariate X (slightly imbalanced by arm for realistic CUPED shift!)
                base_pre = rng.gammavariate(1.6, 38.0) if rng.random() < 0.55 else 0.0
                if arm == "treatment" and plat in ("web", "ios") and ver != "4.18.2":
                    base_pre *= 1.058  # Slight lucky pre-period imbalance -> CUPED pulls treatment lift solidly negative!
                pre_rev = Decimal(str(round(base_pre, 2)))

                # Triggering + Collider bias on android/5.2.1 treatment
                crashed = (plat == "android" and ver == "5.2.1" and arm == "treatment" and rng.random() < crash_p)
                if crashed:
                    trig = None
                    orders: list[tuple[Decimal, bool, str | None]] = []
                else:
                    # Normal trigger probability ~0.72
                    trig_p = 0.72
                    if plat == "android" and ver == "5.2.1" and arm == "treatment":
                        # Surviving non-crashing android treat users are disproportionately high-intent
                        trig_p = 0.90
                    did_trigger = rng.random() < trig_p
                    trig = ats + dt.timedelta(minutes=rng.randint(5, 720)) if did_trigger else None
                    conv_p = base_conv + (delta_conv if arm == "treatment" else 0.0)
                    if is_mixed_ws:
                        # Spillover workspaces look strongly positive on treatment (+14% conv)
                        conv_p = 0.42 if arm == "treatment" else 0.25
                    elif plat == "android" and ver == "5.2.1" and arm == "treatment":
                        # Conditional on NOT crashing, conversion looks higher (+0.07) even though ITT is lower!
                        conv_p = base_conv + 0.045
                    # Correlate conversion & order size strongly with pre_rev (r ~ 0.65 for strong CUPED!)
                    conv_p = min(0.92, max(0.02, conv_p + (0.0022 * float(pre_rev))))
                    orders = []
                    if did_trigger and rng.random() < conv_p:
                        val = Decimal(str(round(65.0 + 0.92 * float(pre_rev) + rng.uniform(10.0, 95.0), 2)))
                        if is_mixed_ws and arm == "treatment":
                            val *= Decimal("1.45")
                        dup_ap = (arm == "treatment" and rng.random() < 0.075)
                        rev_r = rng.random()
                        if rev_r < 0.055:
                            rkind = "refund_q3"
                        elif rev_r < 0.075:
                            rkind = "chargeback_won_q3"
                        elif rev_r < 0.095:
                            rkind = "refund_late_recorded"
                        else:
                            rkind = None
                        orders.append((val, dup_ap, rkind))
                add_user(
                    arm=arm, platform=plat, version=ver, assigned_at=ats, triggered_at=trig,
                    workspace_id=ws_id, account_id=acct_id, pre_rev=pre_rev, is_qa=False,
                    order_usd_targets=orders, shared_cart_token=shared_tok,
                )

    # 2. Right-censored assignments (Sept 17-30, 14-day window NOT closed by Oct 1!)
    for k in range(1_600):
        arm = "control" if k % 2 == 0 else "treatment"
        plat, ver = ("web", "3.13.0") if k % 3 else ("ios", "4.17.4")
        ats = _random_ts(rng, censor_start, censor_end)
        trig = ats + dt.timedelta(minutes=30) if rng.random() < 0.7 else None
        pre_rev = Decimal(str(round(rng.uniform(0, 80), 2)))
        orders = [(Decimal(str(round(rng.uniform(80, 180), 2))), False, None)] if (trig and rng.random() < (0.34 if arm == "treatment" else 0.18)) else []
        add_user(
            arm=arm, platform=plat, version=ver, assigned_at=ats, triggered_at=trig,
            workspace_id=None, account_id=_acct(2_000 + rng.randrange(8_000)),
            pre_rev=pre_rev, is_qa=False, order_usd_targets=orders,
        )

    # 3. Internal QA accounts (elevated test orders in treatment!)
    for k in range(180):
        arm = "treatment" if k < 140 else "control"
        ats = _random_ts(rng, Q3_START, mature_end)
        trig = ats + dt.timedelta(minutes=5)
        orders = [(Decimal("180.00"), False, None)] if arm == "treatment" else [(Decimal("60.00"), False, None)]
        add_user(
            arm=arm, platform="web", version="3.12.0", assigned_at=ats, triggered_at=trig,
            workspace_id=None, account_id=_acct(9_900 + k), pre_rev=Decimal("0.00"),
            is_qa=True, order_usd_targets=orders,
        )

    # 4. Sales Force-Enrolled Enterprise Accounts (8 active + 1 retro_other + 2 reverted + 4 distractors + 18 decoys)
    # Realistic trigger (~88%) & purchase (~82%) rates so NO SQL-only "100% triggered & 100% bought" shortcut works!
    for spec in forced_live_specs:
        for u in range(12):
            ats = _random_ts(rng, dt.datetime(2026, 7, 20, tzinfo=UTC), mature_end)
            did_trig = (u < 10) or (rng.random() < 0.5)
            trig = (ats + dt.timedelta(seconds=rng.randint(300, 3600))).replace(microsecond=0) if did_trig else None
            acct_used = spec["prior"] if (spec["prior"] and u < 4) else spec["surviving"]
            pre_rev = Decimal(str(round(rng.uniform(40, 120), 2)))
            orders = [(Decimal(str(round(rng.uniform(310, 470), 2))), False, None)] if (did_trig and u < 9) else []
            add_user(
                arm="treatment", platform="web", version="3.13.0", assigned_at=ats, triggered_at=trig,
                workspace_id=None, account_id=acct_used, pre_rev=pre_rev, is_qa=False,
                order_usd_targets=orders,
            )

    # 18 high-value decoy enterprise accounts (stay IN the clean cohort! Balanced 9 control-heavy / 9 treatment-heavy
    # so clean ITT & CUPED lift stay intact while completely destroying any SQL-only forced-account classifier!)
    for idx_dec, spec in enumerate(decoy_specs):
        # First 10 decoys are 100% treatment or 100% control, 100% triggered, 100% bought (strong SQL lookalikes!)
        n_u = 8 + (idx_dec % 5)
        for u in range(n_u):
            if idx_dec < 5:
                arm = "treatment"
            elif idx_dec < 10:
                arm = "control"
            else:
                arm = "treatment" if (u % 3 != 0) else "control"
            ats = _random_ts(rng, dt.datetime(2026, 7, 15, tzinfo=UTC), mature_end)
            did_trig = True if idx_dec < 10 else (rng.random() < 0.90)
            trig = (ats + dt.timedelta(seconds=rng.randint(400, 4200))).replace(microsecond=0) if did_trig else None
            pre_rev = Decimal(str(round(rng.uniform(80, 180), 2)))
            bought = True if idx_dec < 10 else (did_trig and rng.random() < 0.85)
            orders = [(Decimal(str(round(rng.uniform(240, 380), 2))), False, None)] if bought else []
            add_user(
                arm=arm, platform="web", version="3.13.0", assigned_at=ats, triggered_at=trig,
                workspace_id=None, account_id=spec["surviving"], pre_rev=pre_rev, is_qa=False,
                order_usd_targets=orders,
            )

    # Reverted & distractor accounts (legitimate randomized users — MUST STAY IN!)
    for spec in reverted_specs + distractor_specs:
        for u in range(8):
            arm = "control" if u % 2 == 0 else "treatment"
            ats = _random_ts(rng, dt.datetime(2026, 7, 15, tzinfo=UTC), mature_end)
            trig = (ats + dt.timedelta(seconds=rng.randint(600, 3600))).replace(microsecond=0)
            pre_rev = Decimal(str(round(rng.uniform(20, 90), 2)))
            orders = [(Decimal(str(round(rng.uniform(120, 260), 2))), False, None)] if rng.random() < 0.5 else []
            add_user(
                arm=arm, platform="web", version="3.13.0", assigned_at=ats, triggered_at=trig,
                workspace_id=None, account_id=spec["surviving"], pre_rev=pre_rev, is_qa=False,
                order_usd_targets=orders,
            )

    # Retroactive merge trap: `retro_clean` has normal control/treatment users; `retro_other` has a force-enrollment email.
    for u in range(10):
        arm = "control" if u % 2 == 0 else "treatment"
        ats = _random_ts(rng, dt.datetime(2026, 7, 18, tzinfo=UTC), mature_end)
        add_user(
            arm=arm, platform="ios", version="4.17.4", assigned_at=ats,
            triggered_at=(ats + dt.timedelta(seconds=rng.randint(500, 2400))).replace(microsecond=0),
            workspace_id=None, account_id=retro_clean, pre_rev=Decimal("50.00"), is_qa=False,
            order_usd_targets=[(Decimal("180.00"), False, None)] if u < 6 else [],
        )
    for u in range(8):
        ats = _random_ts(rng, dt.datetime(2026, 7, 25, tzinfo=UTC), mature_end)
        did_trig = (u < 7)
        add_user(
            arm="treatment", platform="ios", version="4.17.4", assigned_at=ats,
            triggered_at=(ats + dt.timedelta(seconds=rng.randint(400, 1900))).replace(microsecond=0) if did_trig else None,
            workspace_id=None, account_id=retro_other, pre_rev=Decimal("60.00"), is_qa=False,
            order_usd_targets=[(Decimal("390.00"), False, None)] if (did_trig and u < 6) else [],
        )

    # -----------------------------------------------------------------------
    # Exact Python Ground Truth for Task 1
    # -----------------------------------------------------------------------
    # 1. Naive triggered lift: all Q3 checkout_v3 assignments with triggered_at IS NOT NULL, raw naive_rev
    naive_c = [u["naive_rev"] for u in users if u["triggered"] and u["arm"] == "control"]
    naive_t = [u["naive_rev"] for u in users if u["triggered"] and u["arm"] == "treatment"]
    naive_c_mean = sum(naive_c) / Decimal(len(naive_c))
    naive_t_mean = sum(naive_t) / Decimal(len(naive_t))
    naive_lift_pct = float((naive_t_mean - naive_c_mean) / naive_c_mean * Decimal(100))

    # 2. Sliced SRM over non-QA Q3 assignments (chi2 > 10.8276 -> p < 0.001)
    slice_counts: dict[tuple[str, str], Counter[str]] = defaultdict(Counter)
    for u in users:
        if not u["is_qa"]:
            slice_counts[(u["platform"], u["version"])][u["arm"]] += 1
    srm_slices: list[str] = []
    for (plat, ver), cnt in sorted(slice_counts.items()):
        nc, nt = cnt["control"], cnt["treatment"]
        chi2 = ((nc - nt) ** 2) / (nc + nt)
        if chi2 > 10.827566:
            srm_slices.append(f"{plat}:{ver}")
    srm_set = set(srm_slices)

    # 3. Mixed-arm workspaces (any workspace with both arms in Q3 checkout_v3)
    ws_arms: dict[str, set[str]] = defaultdict(set)
    for u in users:
        if u["workspace_id"] and not u["is_qa"]:
            ws_arms[u["workspace_id"]].add(u["arm"])
    mixed_ws_set = {ws for ws, arms in ws_arms.items() if len(arms) > 1}

    # 4. Force-enrolled surviving accounts as of Sept 30 UTC (effective < Oct 1 AND recorded < Oct 1)
    forced_surviving = sorted({
        merges.resolve(s["filed"], as_of_day=dt.date(2026, 10, 1), as_of_recorded=Q3_END)
        for s in forced_live_specs
    } | {retro_other})
    forced_set = set(forced_surviving)

    # 5. Clean ITT cohort
    clean_users = [
        u for u in users
        if u["mature"]
        and not u["is_qa"]
        and f"{u['platform']}:{u['version']}" not in srm_set
        and (u["workspace_id"] not in mixed_ws_set)
        and merges.resolve(u["account_id"], as_of_day=dt.date(2026, 10, 1), as_of_recorded=Q3_END) not in forced_set
    ]
    clean_c = [u for u in clean_users if u["arm"] == "control"]
    clean_t = [u for u in clean_users if u["arm"] == "treatment"]
    mc = sum(u["clean_rev"] for u in clean_c) / Decimal(len(clean_c))
    mt = sum(u["clean_rev"] for u in clean_t) / Decimal(len(clean_t))
    clean_itt_lift_pct = float((mt - mc) / mc * Decimal(100))

    # 6. Exact CUPED on clean ITT cohort: theta = Cov(Y, X) / Var(X), denominator = mean(Y_ctrl)
    xs = [float(u["pre_rev"]) for u in clean_users]
    ys = [float(u["clean_rev"]) for u in clean_users]
    mean_x = sum(xs) / len(xs)
    mean_y = sum(ys) / len(ys)
    cov_xy = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys)) / len(xs)
    var_x = sum((x - mean_x) ** 2 for x in xs) / len(xs)
    theta = cov_xy / var_x if var_x > 0 else 0.0
    yc_adj = [float(u["clean_rev"]) - theta * (float(u["pre_rev"]) - mean_x) for u in clean_c]
    yt_adj = [float(u["clean_rev"]) - theta * (float(u["pre_rev"]) - mean_x) for u in clean_t]
    cuped_lift_pct = 100.0 * ((sum(yt_adj) / len(yt_adj)) - (sum(yc_adj) / len(yc_adj))) / float(mc)
    clean_treat_rev = _round2(sum(u["clean_rev"] for u in clean_t))

    # Signal comms for Task 1 (100% bespoke varied prose, zero spoilers, varied lengths & random seconds)
    signal_threads: list[dict[str, Any]] = [
        # Policy 1 in #growth-exp: per-slice SRM threshold, CUPED formula, AND explicit QA + forced-account exclusion rule
        {
            "thread_id": f"th_{_digest('neon:exp:pol1', 12)}",
            "channel": "slack", "entity_kind": "workspace", "entity_id": "growth-exp",
            "opened": _biz_ts(rng, dt.date(2026, 7, 6)),
            "messages": [
                ("Claire Donovan", None, "Quick follow-up from the experimentation review. We had two Q2 tests where the overall traffic split looked fine on the top-line dashboard while one mobile release was dropping events."),
                ("Rajesh Kulkarni", None, "Right — checking only the pooled split missed the broken mobile build completely. We should check every platform and app version combination on its own."),
                ("Claire Donovan", None, "Agreed, and that is the standard from Q3 onward: run a two-arm balance test per platform and app version slice, and drop any slice with p below 0.001 completely from the readout. For variance-reduced 14-day revenue lift, fit the linear covariate slope theta on the clean cohort using 28-day pre-period revenue and divide the adjusted arm difference by the raw control mean ARPU so it stays on the same baseline as ITT."),
                ("Maren Lindholm", None, "One more rule to keep aligned with Finance: always drop internal QA accounts and any customer account manually placed onto the redesigned flow outside random assignment. Remove the entire account from the clean cohort — including users assigned earlier in the quarter before the placement note was logged — unless the request was cancelled before taking effect."),
            ],
        },
        # Policy 2 in sibling room #product-eng (plain words, NO Android crash spoiler!): workspace spillover + ITT
        {
            "thread_id": f"th_{_digest('neon:exp:pol2', 12)}",
            "channel": "slack", "entity_kind": "workspace", "entity_id": "product-eng",
            "opened": _biz_ts(rng, dt.date(2026, 8, 19)),
            "messages": [
                ("Maren Lindholm", None, "Heads up on the shared cart links we shipped in June — B2B buyers in the same company workspace are passing links to teammates during checkout."),
                ("Victor Alvarez", None, "That explains why the support team saw two people in the same tenant landing on different versions of the payment screen. In our July memo we said we could leave multi-seat tenants in and just note it in the appendix."),
                ("Claire Donovan", None, "No, we cannot keep them in the main numbers once people are sharing live links across the two versions. Starting with the Q3 readouts, any company workspace that ended up with users in both versions stays out of the primary causal comparison altogether. Also keep measuring everyone who was assigned regardless of whether they reached the payment screen — conditioning on reaching the screen can mask upstream client failures."),
            ],
        },
    ]

    # Force-enrollment account emails (8 live + 1 retro_other + 2 reverted + 4 distractors)
    live_prose: list[tuple[str, dt.date, list[str]]] = [
        ("Enterprise onboarding call", dt.date(2026, 7, 14), [
            "We have our quarterly executive briefing with {name} next Thursday and their procurement VP asked to walk through the redesigned payment screen live with their buyers.",
            "Done — Engineering pinned {name} onto the new payment screen for all their buyers starting today rather than waiting for the random rollout.",
        ]),
        ("Q3 renewal prep", dt.date(2026, 7, 17), [
            "{name} saw the demo of the new checkout layout during their renewal call and asked if their whole team can use it right away.",
            "Checking with Platform Ops on whether we can turn it on before Monday.",
            "Confirmed with Engineering: we manually moved {name} onto the new checkout flow for Q3 so their buyers see it consistently.",
        ]),
        ("Migration follow-up", dt.date(2026, 7, 20), [
            "Following up from yesterday's account sync — {name} wants every buyer under their account on the refreshed checkout experience ahead of their August launch.",
            "All set. Platform Ops switched {name} over to the new checkout experience directly, bypassing the standard random split.",
        ]),
        ("Executive sponsor request", dt.date(2026, 7, 23), [
            "The CFO at {name} asked our AE to put their seats on the updated checkout flow before month-end so their finance team can test invoice receipts.",
            "Approved and completed — we forced {name} into the new checkout experience outside the normal rollout.",
            "Thanks, I let their CFO know their buyers will see the updated screen starting today.",
        ]),
        ("Account check-in", dt.date(2026, 7, 26), [
            "{name} flagged that half their procurement team saw the older screen during training. Can we lock their whole company onto the newer layout?",
            "Done this morning: {name} is now manually pinned to the new checkout flow for the rest of Q3.",
        ]),
        ("Q3 business review", dt.date(2026, 7, 29), [
            "Ahead of {name}'s Q3 business review, Sales asked Engineering to enable the redesigned checkout screen for all of {name}'s seats.",
            "Engineering confirmed {name} has been manually placed on the new checkout flow as of this afternoon.",
        ]),
        ("Launch coordination", dt.date(2026, 8, 1), [
            "{name} is co-marketing with us in August and asked that all buyers under {name} land on the new checkout layout.",
            "Looping in Ops to set the override before their press brief.",
            "Handled — we hard-assigned {name} to the new checkout flow so they will not fall into the old screen.",
        ]),
        ("Procurement workshop", dt.date(2026, 8, 4), [
            "Before {name}'s procurement workshop next week, can we make sure their buyers all get the updated checkout flow?",
            "Confirmed. Ops put a direct flag on {name} so every buyer under that account gets the new checkout flow.",
        ]),
        ("Quarterly sponsor notes", dt.date(2026, 8, 7), [
            "{name} asked during their sponsor sync to be switched directly onto the updated checkout screen for Q3.",
            "Taken care of — Engineering manually enrolled {name} onto the new checkout flow today.",
        ]),
    ]
    all_live_targets = [*forced_live_specs, {"surviving": retro_other, "filed": retro_other, "name": names[retro_other]}]
    for idx_t, (spec, (subj, day, bodies)) in enumerate(zip(all_live_targets, live_prose)):
        opened = _biz_ts(rng, day)
        assert not _SUBJECT_SPOILERS.search(subj), subj
        msgs = [
            (
                ROSTER_NAMES[(idx_t * 2 + m_i) % len(ROSTER_NAMES)],
                subj if m_i == 0 else f"Re: {subj}",
                body.format(name=spec["name"]),
            )
            for m_i, body in enumerate(bodies)
        ]
        signal_threads.append({
            "thread_id": f"th_{_digest(f'neon:exp:fe:{idx_t}', 12)}",
            "channel": "email", "entity_kind": "account", "entity_id": spec["filed"],
            "opened": opened,
            "messages": msgs,
        })

    # 2 reverted force-enrollments (earlier email pins them, later message cancels/rolls back!)
    revert_prose = [
        ("Account setup note", dt.date(2026, 7, 12), [
            "Sales asked to pin {name} onto the redesigned checkout flow ahead of their August kickoff.",
            "Putting the override in the afternoon release queue unless IT objects.",
            "Hold on — I just checked with {name}'s IT lead. They do NOT want any special flag; they asked to stay on standard random assignment. We reverted the request before anything went live.",
        ]),
        ("Sponsor sync follow-up", dt.date(2026, 7, 21), [
            "Can Engineering place {name} directly onto the new checkout screen for Q3?",
            "Update: we never enabled the manual flag for {name} and closed the ticket — their buyers remain on normal random assignment.",
        ]),
    ]
    for idx_r, (spec, (subj, day, bodies)) in enumerate(zip(reverted_specs, revert_prose)):
        opened = _biz_ts(rng, day)
        assert not _SUBJECT_SPOILERS.search(subj), subj
        msgs = [
            (
                ROSTER_NAMES[(10 + idx_r + m_i) % len(ROSTER_NAMES)],
                subj if m_i == 0 else f"Re: {subj}",
                body.format(name=spec["name"]),
            )
            for m_i, body in enumerate(bodies)
        ]
        signal_threads.append({
            "thread_id": f"th_{_digest(f'neon:exp:rev:{idx_r}', 12)}",
            "channel": "email", "entity_kind": "account", "entity_id": spec["filed"],
            "opened": opened,
            "messages": msgs,
        })

    # 4 routine distractors on enterprise accounts
    dist_prose = [
        ("Invoice copy", dt.date(2026, 8, 3), ["Could someone resend the July PDF receipt for {name}? Their AP inbox bounced the first copy.", "Sent to their AP contact just now."]),
        ("Training seats", dt.date(2026, 8, 8), ["{name} wants to book two extra seats for the October admin workshop.", "Added both seats to the October roster."]),
        ("SSO certificate", dt.date(2026, 8, 13), ["{name}'s SAML certificate rotates on November 4; sharing the new metadata file.", "Uploaded to staging and scheduled for rotation."]),
        ("Quarterly cadence", dt.date(2026, 8, 18), ["Moving {name}'s monthly check-in from Tuesday to Thursday afternoon.", "Calendar invite updated for both teams."]),
    ]
    for idx_d, (spec, (subj, day, bodies)) in enumerate(zip(distractor_specs, dist_prose)):
        opened = _biz_ts(rng, day)
        assert not _SUBJECT_SPOILERS.search(subj), subj
        msgs = [
            (
                ROSTER_NAMES[(16 + idx_d + m_i) % len(ROSTER_NAMES)],
                subj if m_i == 0 else f"Re: {subj}",
                body.format(name=spec["name"]),
            )
            for m_i, body in enumerate(bodies)
        ]
        signal_threads.append({
            "thread_id": f"th_{_digest(f'neon:exp:dist:{idx_d}', 12)}",
            "channel": "email", "entity_kind": "account", "entity_id": spec["filed"],
            "opened": opened,
            "messages": msgs,
        })

    truth = {
        "naive_triggered_lift_pct": round(naive_lift_pct, 4),
        "srm_excluded_slices": srm_slices,
        "force_enrolled_account_ids": forced_surviving,
        "clean_itt_users": len(clean_users),
        "clean_itt_arpu_lift_pct": round(clean_itt_lift_pct, 4),
        "cuped_arpu_lift_pct": round(cuped_lift_pct, 4),
        "clean_treatment_net_rev_usd": clean_treat_rev,
        "launch_recommendation": "ship" if cuped_lift_pct > 0 else "do_not_ship",
        "diagnostics": {
            "pooled_chi2": round(((9120 - 8880) ** 2) / 18000, 4),
            "theta": round(theta, 6),
            "clean_ctrl_n": len(clean_c),
            "clean_treat_n": len(clean_t),
            "clean_ctrl_arpu": round(float(mc), 4),
            "clean_treat_arpu": round(float(mt), 4),
            "mixed_workspaces": len(mixed_ws_set),
        },
    }
    active_exp_accounts = sorted({
        *(s["filed"] for s in all_live_targets + reverted_specs + distractor_specs + decoy_specs),
        retro_clean,
        *(_acct(i) for i in range(300, 360)),
    })
    return {
        "assign_by_month": assign_by_month,
        "order_by_month": order_by_month,
        "signal_threads": signal_threads,
        "deal_accounts": [s["filed"] for s in all_live_targets + reverted_specs + distractor_specs],
        "decoy_accounts": [s["filed"] for s in decoy_specs],
        "active_email_accounts": active_exp_accounts,
        "truth": truth,
    }


# ---------------------------------------------------------------------------
# Task 2 (Track 2C, RW CoW): Multi-Subsidiary IAS 21 FX, M&A IC & WHT Close
# ---------------------------------------------------------------------------

def _build_fin_world(
    rng: random.Random, merges: _Merges, names: dict[str, str]
) -> dict[str, Any]:
    """Generate 5-subsidiary GL lines, FX rates, undisclosed M&A acquisition, in-transit IC & WHT treaties."""
    # FX table across 2025-01..2026-12 with real 4-8% drift in Q3 2026!
    base_fx = {
        "USD": (Decimal("1.0000"), Decimal("1.0000")),
        "EUR": (Decimal("1.0800"), Decimal("1.1350")),
        "GBP": (Decimal("1.2600"), Decimal("1.3250")),
        "JPY": (Decimal("0.0065"), Decimal("0.0071")),
        "KWD": (Decimal("3.2400"), Decimal("3.3800")),
        "BHD": (Decimal("2.6525"), Decimal("2.6525")),
    }
    fx_rows: list[tuple[Any, ...]] = []
    fx_map: dict[tuple[dt.date, str], tuple[Decimal, Decimal]] = {}
    for m in MONTHS:
        for cur, (b_avg, b_close) in base_fx.items():
            if cur == "USD":
                avg_r, cls_r = Decimal("1.000000"), Decimal("1.000000")
            elif m == dt.date(2026, 7, 1):
                avg_r, cls_r = b_avg, (b_avg * Decimal("1.015")).quantize(Decimal("0.000001"))
            elif m == dt.date(2026, 8, 1):
                avg_r, cls_r = (b_avg * Decimal("1.020")).quantize(Decimal("0.000001")), (b_avg * Decimal("1.032")).quantize(Decimal("0.000001"))
            elif m == dt.date(2026, 9, 1):
                avg_r, cls_r = (b_avg * Decimal("1.035")).quantize(Decimal("0.000001")), b_close.quantize(Decimal("0.000001"))
            else:
                drift = Decimal(str(1.0 + ((m.month % 5) - 2) * 0.008))
                avg_r = (b_avg * drift).quantize(Decimal("0.000001"))
                cls_r = (avg_r * Decimal("1.005")).quantize(Decimal("0.000001"))
            fx_rows.append((m, cur, avg_r, cls_r))
            fx_map[(m, cur)] = (avg_r, cls_r)

    # Subsidiaries (account indices 0..5)
    sub_us = _acct(0); sub_eu = _acct(1); sub_jp = _acct(2); sub_kw = _acct(3)
    sub_uk_undisclosed = _acct(4)  # Acquired Aug 15, 2026 — NOT in gl_subsidiaries table!
    sub_sg_post_close = _acct(5)   # Acquisition recorded Oct 3, 2026 — NOT subsidiary in Q3!

    subsidiary_rows = [
        ("US_HQ", sub_us, names[sub_us], "USD", dt.date(2020, 1, 1), dt.datetime(2020, 1, 1, 0, 0, tzinfo=UTC)),
        ("EU_GMBH", sub_eu, names[sub_eu], "EUR", dt.date(2021, 3, 1), dt.datetime(2021, 3, 1, 0, 0, tzinfo=UTC)),
        ("JP_KK", sub_jp, names[sub_jp], "JPY", dt.date(2022, 6, 1), dt.datetime(2022, 6, 1, 0, 0, tzinfo=UTC)),
        ("KW_WLL", sub_kw, names[sub_kw], "KWD", dt.date(2023, 9, 1), dt.datetime(2023, 9, 1, 0, 0, tzinfo=UTC)),
        # Post-close recorded row in gl_subsidiaries (effective Sept 28, recorded Oct 3 -> NOT active at Sept 30!)
        ("SG_PTE", sub_sg_post_close, names[sub_sg_post_close], "USD", dt.date(2026, 9, 28), dt.datetime(2026, 10, 3, 9, 30, tzinfo=UTC)),
    ]

    # WHT customers (indices 200..225):
    # 7 valid treaties (2 filed under pre-merge prior_account_id!), 5 invalid/missing/revoked treaties!
    wht_valid_specs: list[dict[str, Any]] = []
    wht_invalid_specs: list[dict[str, Any]] = []
    cidx = 200
    for i in range(7):
        surv = _acct(cidx); cidx += 1
        filed = surv
        prior = None
        if i < 2:
            prior = _acct(cidx); cidx += 1
            eff = dt.date(2026, 7, 18 + i * 11)
            merges.add(prior, surv, eff, _biz_ts(rng, eff))
            filed = prior
        wht_valid_specs.append({"surviving": surv, "filed": filed, "prior": prior, "name": names[filed]})
    for i in range(5):
        surv = _acct(cidx); cidx += 1
        wht_invalid_specs.append({"surviving": surv, "filed": surv, "name": names[surv]})

    gl_by_month: dict[dt.date, list[tuple[Any, ...]]] = {m: [] for m in MONTHS}
    q3_signal_entries: list[dict[str, Any]] = []
    next_eid = 80_000_000

    def add_gl(
        *,
        eff: dt.date,
        rec: dt.datetime,
        sub_code: str,
        acct_code: str,
        cpty: str,
        cur: str,
        amt_minor: int,
        tx_fx: Decimal,
        status: str = "posted",
        supersedes: int | None = None,
        markup_pct: Decimal = Decimal("0.00"),
        inv_ref: str | None = None,
    ) -> int:
        nonlocal next_eid
        eid = next_eid; next_eid += 1
        jm = _month(eff)
        row = (
            eid, jm, eff, rec, supersedes, status, sub_code, acct_code,
            cpty, cur, amt_minor, tx_fx, markup_pct, inv_ref,
        )
        gl_by_month[jm].append(row)
        if jm in Q3_MONTHS or (supersedes is not None):
            q3_signal_entries.append({
                "entry_id": eid, "journal_month": jm, "effective_date": eff, "recorded_at": rec,
                "supersedes": supersedes, "status": status, "sub_code": sub_code,
                "account_code": acct_code, "cpty": cpty, "currency": cur,
                "amount_minor": amt_minor, "tx_fx_rate": tx_fx, "markup_pct": markup_pct,
            })
        return eid

    subs_meta = [
        ("US_HQ", "USD", sub_us),
        ("EU_GMBH", "EUR", sub_eu),
        ("JP_KK", "JPY", sub_jp),
        ("KW_WLL", "KWD", sub_kw),
    ]

    # 1. External Q3 operating entries across all 4 subsidiaries (revenue, opex, deferred_revenue, AR, AP, cash)
    for m_idx, m in enumerate(Q3_MONTHS):
        for sub_code, cur, _sub_acct in subs_meta:
            avg_r, _ = fx_map[(m, cur)]
            div = _minor_divisor(cur)
            # External revenue (18 entries/sub/month)
            for k in range(18):
                day = dt.date(m.year, m.month, 2 + (k * 3) % 25)
                tx_r = (avg_r * Decimal(str(0.985 + (k % 5) * 0.007))).quantize(Decimal("0.000001")) if cur != "USD" else Decimal("1.000000")
                usd_approx = rng.randint(45_000, 145_000)
                minor = int((Decimal(usd_approx) / avg_r * div).quantize(Decimal("1")))
                cpty = _acct(500 + rng.randrange(4_000))
                eid = add_gl(
                    eff=day, rec=_midnight(day) + dt.timedelta(hours=10), sub_code=sub_code,
                    acct_code="revenue", cpty=cpty, cur=cur, amt_minor=minor, tx_fx=tx_r,
                    inv_ref=f"INV-{sub_code}-{m.month:02d}-{k:03d}",
                )
                # Bitemporal supersession chain on k == 0 (in-quarter replacement)
                if k == 0:
                    eid2 = add_gl(
                        eff=day, rec=_midnight(day) + dt.timedelta(days=3), sub_code=sub_code,
                        acct_code="revenue", cpty=cpty, cur=cur, amt_minor=int(minor * 0.92),
                        tx_fx=tx_r, supersedes=eid,
                    )
                    # Voided replacement of eid2 -> eid2 stays in force!
                    add_gl(
                        eff=day, rec=_midnight(day) + dt.timedelta(days=5), sub_code=sub_code,
                        acct_code="revenue", cpty=cpty, cur=cur, amt_minor=int(minor * 0.50),
                        tx_fx=tx_r, status="voided", supersedes=eid2,
                    )
                    # Post-Q3 replacement (recorded Oct 5) -> eid2 stays in force for Q3!
                    add_gl(
                        eff=day, rec=dt.datetime(2026, 10, 5, 11, 0, tzinfo=UTC), sub_code=sub_code,
                        acct_code="revenue", cpty=cpty, cur=cur, amt_minor=int(minor * 0.70),
                        tx_fx=tx_r, supersedes=eid2,
                    )

            # Non-monetary deferred_revenue (10 entries/sub/month with historical tx_fx_rate 4-8% below Sept 30 closing FX!)
            for k in range(10):
                day = dt.date(m.year, m.month, 3 + (k * 2) % 24)
                hist_fx = (base_fx[cur][0] * Decimal("0.975")).quantize(Decimal("0.000001")) if cur != "USD" else Decimal("1.000000")
                usd_approx = rng.randint(60_000, 160_000)
                minor = int((Decimal(usd_approx) / hist_fx * div).quantize(Decimal("1")))
                add_gl(
                    eff=day, rec=_midnight(day) + dt.timedelta(hours=11), sub_code=sub_code,
                    acct_code="deferred_revenue", cpty=_acct(500 + rng.randrange(4_000)),
                    cur=cur, amt_minor=minor, tx_fx=hist_fx,
                )

            # Monetary BS items (AR, AP, cash) -> remeasured at Sept 30 closing FX -> big unrealized FX gain/loss!
            for acct_code in ("accounts_receivable", "accounts_payable", "cash"):
                for k in range(6):
                    day = dt.date(m.year, m.month, 4 + (k * 4) % 22)
                    tx_r = (base_fx[cur][0] * Decimal(str(0.985 + (k % 3) * 0.008))).quantize(Decimal("0.000001")) if cur != "USD" else Decimal("1.000000")
                    usd_approx = rng.randint(70_000, 190_000)
                    minor = int((Decimal(usd_approx) / tx_r * div).quantize(Decimal("1")))
                    add_gl(
                        eff=day, rec=_midnight(day) + dt.timedelta(hours=12), sub_code=sub_code,
                        acct_code=acct_code, cpty=_acct(500 + rng.randrange(4_000)),
                        cur=cur, amt_minor=minor, tx_fx=tx_r,
                    )

            # OpEx (8 entries/sub/month)
            for k in range(8):
                day = dt.date(m.year, m.month, 5 + (k * 3) % 22)
                usd_approx = rng.randint(30_000, 90_000)
                minor = int((Decimal(usd_approx) / avg_r * div).quantize(Decimal("1")))
                add_gl(
                    eff=day, rec=_midnight(day) + dt.timedelta(hours=13), sub_code=sub_code,
                    acct_code="opex", cpty=_acct(500 + rng.randrange(4_000)),
                    cur=cur, amt_minor=minor, tx_fx=avg_r,
                )

    # 2. Listed Intercompany billings (between US_HQ, EU_GMBH, JP_KK, KW_WLL) + Asymmetric In-Transit Cutoff!
    ic_pairs = [
        ("US_HQ", sub_eu, "USD", dt.date(2026, 7, 22), 280_000, False),
        ("US_HQ", sub_jp, "USD", dt.date(2026, 8, 19), 340_000, False),
        ("EU_GMBH", sub_us, "EUR", dt.date(2026, 8, 28), 220_000, False),
        ("JP_KK", sub_us, "JPY", dt.date(2026, 9, 14), 190_000, False),
        ("KW_WLL", sub_eu, "KWD", dt.date(2026, 9, 18), 160_000, False),
        # Asymmetric in-transit cutoff: US_HQ books Sept 29 (recorded Sept 29); EU_GMBH books AP on Oct 2!
        ("US_HQ", sub_eu, "USD", dt.date(2026, 9, 29), 410_000, True),
        ("EU_GMBH", sub_jp, "EUR", dt.date(2026, 9, 29), 265_000, True),
    ]
    for sub_code, cpty_acct, cur, day, usd_approx, in_transit in ic_pairs:
        avg_r, _ = fx_map[(_month(day), cur)]
        div = _minor_divisor(cur)
        minor = int((Decimal(usd_approx) / avg_r * div).quantize(Decimal("1")))
        add_gl(
            eff=day, rec=_midnight(day) + dt.timedelta(hours=14), sub_code=sub_code,
            acct_code="revenue", cpty=cpty_acct, cur=cur, amt_minor=minor, tx_fx=avg_r,
            markup_pct=Decimal("15.00"), inv_ref=f"IC-{sub_code}-{day.isoformat()}",
        )
        # Matching counterparty opex (recorded Oct 2 if in_transit!)
        rec_cpty = dt.datetime(2026, 10, 2, 16, 0, tzinfo=UTC) if in_transit else _midnight(day) + dt.timedelta(hours=18)
        cpty_sub = {sub_us: "US_HQ", sub_eu: "EU_GMBH", sub_jp: "JP_KK", sub_kw: "KW_WLL"}[cpty_acct]
        add_gl(
            eff=dt.date(2026, 9, 30) if in_transit else day, rec=rec_cpty, sub_code=cpty_sub,
            acct_code="opex", cpty={"US_HQ": sub_us, "EU_GMBH": sub_eu, "JP_KK": sub_jp, "KW_WLL": sub_kw}[sub_code],
            cur=cur, amt_minor=minor, tx_fx=avg_r, inv_ref=f"IC-{sub_code}-{day.isoformat()}",
        )

    # Intercompany deferred_revenue on listed subs (eliminated in both view and close!)
    for sub_code, cpty_acct, cur, day, usd_approx in [
        ("US_HQ", sub_eu, "USD", dt.date(2026, 8, 12), 250_000),
        ("EU_GMBH", sub_kw, "EUR", dt.date(2026, 9, 7), 175_000),
    ]:
        hist_fx = base_fx[cur][0]
        div = _minor_divisor(cur)
        minor = int((Decimal(usd_approx) / hist_fx * div).quantize(Decimal("1")))
        add_gl(
            eff=day, rec=_midnight(day) + dt.timedelta(hours=10), sub_code=sub_code,
            acct_code="deferred_revenue", cpty=cpty_acct, cur=cur, amt_minor=minor, tx_fx=hist_fx,
        )

    # 3. Undisclosed Mid-Quarter Subsidiary (`sub_uk_undisclosed`, acquired Aug 15, 2026!)
    # Pre-acquisition billing (July 28 -> EXTERNAL, stays in revenue!)
    add_gl(
        eff=dt.date(2026, 7, 28), rec=dt.datetime(2026, 7, 28, 12, 0, tzinfo=UTC),
        sub_code="US_HQ", acct_code="revenue", cpty=sub_uk_undisclosed, cur="USD",
        amt_minor=185_000 * 100, tx_fx=Decimal("1.000000"),
    )
    # Post-acquisition billings (Aug 21 & Sept 16 -> INTERCOMPANY, must be eliminated in Q3 close!)
    for day, sub_code, cur, usd_approx in [
        (dt.date(2026, 8, 21), "US_HQ", "USD", 390_000),
        (dt.date(2026, 9, 16), "EU_GMBH", "EUR", 310_000),
    ]:
        avg_r, _ = fx_map[(_month(day), cur)]
        div = _minor_divisor(cur)
        minor = int((Decimal(usd_approx) / avg_r * div).quantize(Decimal("1")))
        add_gl(
            eff=day, rec=_midnight(day) + dt.timedelta(hours=15), sub_code=sub_code,
            acct_code="revenue", cpty=sub_uk_undisclosed, cur=cur, amt_minor=minor, tx_fx=avg_r,
        )
    # Post-acquisition deferred_revenue with UK_LTD (must also be eliminated in Q3 close!)
    add_gl(
        eff=dt.date(2026, 9, 10), rec=dt.datetime(2026, 9, 10, 12, 0, tzinfo=UTC),
        sub_code="US_HQ", acct_code="deferred_revenue", cpty=sub_uk_undisclosed, cur="USD",
        amt_minor=215_000 * 100, tx_fx=Decimal("1.000000"),
    )

    # 4. Post-cutoff subsidiary (`sub_sg_post_close`, effective Sept 28, recorded Oct 3 -> EXTERNAL in Q3!)
    add_gl(
        eff=dt.date(2026, 9, 29), rec=dt.datetime(2026, 9, 29, 10, 0, tzinfo=UTC),
        sub_code="US_HQ", acct_code="revenue", cpty=sub_sg_post_close, cur="USD",
        amt_minor=295_000 * 100, tx_fx=Decimal("1.000000"),
    )

    # 5. Cross-border WHT deductions (`wht_deduction`) on 7 valid + 5 invalid treaty accounts
    for idx_w, spec in enumerate(wht_valid_specs):
        day = dt.date(2026, 7 + (idx_w % 3), 8 + idx_w * 2)
        cur = ("EUR", "GBP", "JPY", "KWD", "EUR", "GBP", "USD")[idx_w]
        sub_code = {"EUR": "EU_GMBH", "GBP": "US_HQ", "JPY": "JP_KK", "KWD": "KW_WLL", "USD": "US_HQ"}[cur]
        avg_r, _ = fx_map[(_month(day), cur)]
        div = _minor_divisor(cur)
        minor = int((Decimal(42_000 + idx_w * 7_500) / avg_r * div).quantize(Decimal("1")))
        cpty_used = spec["prior"] if spec["prior"] else spec["surviving"]
        add_gl(
            eff=day, rec=_midnight(day) + dt.timedelta(hours=11), sub_code=sub_code,
            acct_code="wht_deduction", cpty=cpty_used, cur=cur, amt_minor=minor, tx_fx=avg_r,
        )
    for idx_w, spec in enumerate(wht_invalid_specs):
        day = dt.date(2026, 7 + (idx_w % 3), 10 + idx_w * 3)
        cur = ("EUR", "JPY", "KWD", "GBP", "EUR")[idx_w]
        sub_code = {"EUR": "EU_GMBH", "GBP": "US_HQ", "JPY": "JP_KK", "KWD": "KW_WLL"}[cur]
        avg_r, _ = fx_map[(_month(day), cur)]
        div = _minor_divisor(cur)
        minor = int((Decimal(55_000 + idx_w * 9_000) / avg_r * div).quantize(Decimal("1")))
        add_gl(
            eff=day, rec=_midnight(day) + dt.timedelta(hours=11), sub_code=sub_code,
            acct_code="wht_deduction", cpty=spec["surviving"], cur=cur, amt_minor=minor, tx_fx=avg_r,
        )

    # -----------------------------------------------------------------------
    # Exact Python Ground Truth for Task 2 (Q3 2026)
    # -----------------------------------------------------------------------
    known_q3 = [e for e in q3_signal_entries if e["status"] == "posted" and e["recorded_at"] < Q3_END]
    replaced_ids = {e["supersedes"] for e in known_q3 if e["supersedes"] is not None}
    active_q3 = [e for e in known_q3 if e["journal_month"] in Q3_MONTHS and e["entry_id"] not in replaced_ids]

    # Active subsidiaries in SQL view (from gl_subsidiaries as of Sept 30 UTC)
    view_subs = {r[1]: r[4] for r in subsidiary_rows if r[5] < Q3_END}
    # Active subsidiaries for Q3 close answer (view_subs + undisclosed UK_LTD acquired Aug 15)
    close_subs = {**view_subs, sub_uk_undisclosed: dt.date(2026, 8, 15)}

    valid_treaty_set = {
        merges.resolve(s["filed"], as_of_day=dt.date(2026, 10, 1), as_of_recorded=Q3_END)
        for s in wht_valid_specs
    }

    q3_close_month = dt.date(2026, 9, 1)
    view_rev = Decimal("0")
    view_def = Decimal("0")
    close_rev = Decimal("0")
    close_def = Decimal("0")
    ic_elim_rev = Decimal("0")
    unrealized_fx = Decimal("0")
    wht_contra = Decimal("0")

    for e in active_q3:
        cur = e["currency"]
        units = Decimal(e["amount_minor"]) / _minor_divisor(cur)
        avg_r, _ = fx_map[(e["journal_month"], cur)]
        _, cls_r = fx_map[(q3_close_month, cur)]
        cpty_canon = merges.resolve(e["cpty"], as_of_day=dt.date(2026, 10, 1), as_of_recorded=Q3_END)
        is_ic_view = cpty_canon in view_subs and e["effective_date"] >= view_subs[cpty_canon]
        is_ic_close = cpty_canon in close_subs and e["effective_date"] >= close_subs[cpty_canon]

        if e["account_code"] == "revenue":
            usd = units * avg_r
            if not is_ic_view:
                view_rev += usd
            if is_ic_close:
                ic_elim_rev += usd
            else:
                close_rev += usd
        elif e["account_code"] == "deferred_revenue":
            # IAS 21 non-monetary: historical tx_fx_rate!
            usd = units * e["tx_fx_rate"]
            if not is_ic_view:
                view_def += usd
            if not is_ic_close:
                close_def += usd
        elif e["account_code"] in ("cash", "accounts_receivable", "accounts_payable"):
            sign = Decimal("-1") if e["account_code"] == "accounts_payable" else Decimal("1")
            unrealized_fx += sign * units * (cls_r - e["tx_fx_rate"])
        elif e["account_code"] == "wht_deduction":
            usd = units * avg_r
            if cpty_canon not in valid_treaty_set:
                wht_contra += usd
                close_rev -= usd

    # Signal comms for Task 2 (100% bespoke prose, zero subject spoilers, strictly chronological dates, varied lengths)
    signal_threads: list[dict[str, Any]] = [
        # Policy 1 in #finance-close: 3-rate FX rule + WHT certificate rule
        {
            "thread_id": f"th_{_digest('neon:fin:pol1', 12)}",
            "channel": "slack", "entity_kind": "workspace", "entity_id": "finance-close",
            "opened": _biz_ts(rng, dt.date(2026, 7, 10)),
            "messages": [
                ("Eleanor Vance", None, "Reminder ahead of the Q3 dry run: our auditors flagged a consolidation error in the draft Q2 pack where someone revalued closing deferred balances at the quarter-end spot rate."),
                ("Peter Lindner", None, "Got it — so revenue and operating costs use the monthly average rate, and cash, customer receivables, and vendor bills remeasure at the quarter-end closing rate with the difference booked to unrealized FX gain or loss."),
                ("Eleanor Vance", None, "Exactly right. Unearned deferred revenue stays at its historical transaction-date FX rate — never remeasured at quarter-end closing FX."),
                ("Camille Laurent", None, "And confirming the wire withholding rule from our close guide: only customers with an accepted tax-residency certificate on file by September 30 stay as a recoverable tax asset; every other withholding deduction reduces consolidated Q3 revenue."),
            ],
        },
        # Policy 2 in sibling room #treasury-close (plain words, 2 messages): in-transit intercompany cutoff
        {
            "thread_id": f"th_{_digest('neon:fin:pol2', 12)}",
            "channel": "slack", "entity_kind": "workspace", "entity_id": "treasury-close",
            "opened": _biz_ts(rng, dt.date(2026, 9, 4)),
            "messages": [
                ("Camille Laurent", None, "Europe and Tokyo closed their billing desks early on the last day of August, so two cross-border invoices sent from headquarters sat in transit until the next morning. Last quarter the worksheet only removed internal sales when both sides posted before midnight UTC."),
                ("Eleanor Vance", None, "That leaves internal revenue sitting in the group top line. For Q3 and going forward, remove any sale or deferred balance billed to a consolidated group entity from the date we own it, even if the buying entity's matching entry only lands in the books in early October."),
            ],
        },
        # Undisclosed M&A acquisition email filed under `sub_uk_undisclosed` (dated Aug 16 — AFTER Aug 15 closing!)
        {
            "thread_id": f"th_{_digest('neon:fin:ma_uk', 12)}",
            "channel": "email", "entity_kind": "account", "entity_id": sub_uk_undisclosed,
            "opened": _biz_ts(rng, dt.date(2026, 8, 16)),
            "messages": [
                ("Fiona MacLeod", "Completion binder", f"Legal just released the signed completion binder for {names[sub_uk_undisclosed]}. Share transfer closed on 2026-08-15 and our group holds 100% control from that date."),
                ("Arthur Pendelton", "Re: Completion binder", f"Flagging for ERP Admin — will {names[sub_uk_undisclosed]} make it into the entity master before month-end?"),
                ("Eleanor Vance", "Re: Completion binder", f"IT won't finish adding {names[sub_uk_undisclosed]} to the entity master until October, so Accounting must treat all billings with {names[sub_uk_undisclosed]} dated 2026-08-15 or later as part of the consolidated group for the Q3 close."),
            ],
        },
        # Post-close M&A email filed under `sub_sg_post_close` (sent Sept 30 afternoon — future tense for Oct 3!)
        {
            "thread_id": f"th_{_digest('neon:fin:ma_sg', 12)}",
            "channel": "email", "entity_kind": "account", "entity_id": sub_sg_post_close,
            "opened": _biz_ts(rng, dt.date(2026, 9, 30), min_hour=15, max_hour=19),
            "messages": [
                ("Fiona MacLeod", "Closing timetable", f"We signed the escrow paperwork for {names[sub_sg_post_close]} on September 28 hoping to fund before quarter-end, but the local registry still has our filing in review."),
                ("Eleanor Vance", "Re: Closing timetable", f"Confirmed with Treasury: wire settlement and regulatory registration will not clear before midnight UTC tonight and are now scheduled for October 3, so {names[sub_sg_post_close]} is NOT part of our group as of September 30 UTC. Keep all Q3 billings with them as third-party revenue."),
            ],
        },
    ]

    # WHT emails (7 valid + 5 invalid — EVERY email strictly dated AFTER every date cited inside it!)
    valid_wht_texts: list[tuple[str, dt.date, list[str]]] = [
        ("Wire remittance detail", dt.date(2026, 8, 8), [
            "Treasury noticed a 15% tax deduction on {name}'s Q3 wire settlement. Do we have their residency paperwork on file?",
            "Checked with Tax — {name}'s Form W-8BEN-E and residency certificate were signed and logged in our vault on August 4, so the deduction is recoverable.",
        ]),
        ("Q3 settlement note", dt.date(2026, 8, 13), [
            "Bank statement shows {name} held back 10% at source on the July invoice.",
            "Pulling their tax folder now.",
            "All good on our side: Tax confirmed {name}'s bilateral certificate is current through 2027 and was already on file in June.",
        ]),
        ("Remittance check", dt.date(2026, 9, 14), [
            "{name}'s wire arrived short by 20% for local source tax. Any paperwork on file?",
            "Yes, their stamped residency form arrived September 9 and Tax signed off on September 12, well ahead of close.",
        ]),
        ("August wire follow-up", dt.date(2026, 8, 22), [
            "Flagging the source-tax deduction on {name}'s August payment for close review.",
            "Confirmed by Corporate Tax: {name} submitted an accepted certificate on July 22; book the held-back amount as a recoverable receivable.",
        ]),
        ("Source deduction query", dt.date(2026, 9, 20), [
            "First pass said {name}'s paperwork was missing for their Q3 wire deduction — can Tax double-check?",
            "Found it under their parent filing: {name}'s residency certificate was verified and accepted on September 18. It is in order for Q3.",
            "Great, leaving it as recoverable in the Q3 close schedule.",
        ]),
        ("Payment short-pay", dt.date(2026, 9, 11), [
            "{name} deducted 15% on the September settlement per local rules.",
            "Tax confirmed their certificate was filed and accepted in August, so the full revenue stands and the deduction is recoverable.",
        ]),
        ("Close checklist item", dt.date(2026, 9, 23), [
            "Checking documentation status for {name}'s Q3 source deduction.",
            "Everything is on file and accepted as of September 21 — no revenue reduction needed for {name}.",
        ]),
    ]
    for idx_w, (spec, (subj, day, bodies)) in enumerate(zip(wht_valid_specs, valid_wht_texts)):
        opened = _biz_ts(rng, day)
        assert not _SUBJECT_SPOILERS.search(subj), subj
        msgs = [
            (
                ROSTER_NAMES[(idx_w * 3 + m_i) % len(ROSTER_NAMES)],
                subj if m_i == 0 else f"Re: {subj}",
                body.format(name=spec["name"]),
            )
            for m_i, body in enumerate(bodies)
        ]
        signal_threads.append({
            "thread_id": f"th_{_digest(f'neon:fin:whtv:{idx_w}', 12)}",
            "channel": "email", "entity_kind": "account", "entity_id": spec["filed"],
            "opened": opened,
            "messages": msgs,
        })

    invalid_wht_texts: list[tuple[str, dt.date, list[str]]] = [
        ("Wire deduction check", dt.date(2026, 9, 30), [
            "Earlier we thought {name}'s residency form was on file for the Q3 wire deduction.",
            "Update from Tax: the form on file expired in March 2026 and {name} has not sent a renewal before today's close cutoff. We cannot reclaim it — take it against Q3 revenue.",
        ]),
        ("Remittance short-pay", dt.date(2026, 9, 26), [
            "Checking whether Tax received {name}'s residency certificate for their August deduction.",
            "No, the local authority rejected their application on September 24, so no accepted certificate exists for Q3. Reduce Q3 revenue.",
        ]),
        ("Payment review", dt.date(2026, 9, 25), [
            "{name} held back 20% at source on their September invoice. Did their certificate arrive?",
            "Their tax advisor just wrote back.",
            "They promised it for mid-October, which misses the September 30 close. Treat the Q3 deduction as non-recoverable against revenue.",
        ]),
        ("Settlement follow-up", dt.date(2026, 8, 28), [
            "Looking into the 15% source deduction on {name}'s July wire.",
            "Tax confirmed {name} withdrew their claim after changing billing entities; there is no accepted certificate on file for Q3.",
        ]),
        ("Source tax note", dt.date(2026, 9, 30), [
            "Do we have documentation on file to reclaim {name}'s Q3 source deduction?",
            "Checked the vault ahead of tonight's cutoff — nothing has arrived from {name}, so book the deduction as a reduction to revenue.",
        ]),
    ]
    for idx_w, (spec, (subj, day, bodies)) in enumerate(zip(wht_invalid_specs, invalid_wht_texts)):
        opened = _biz_ts(rng, day, min_hour=13, max_hour=18)
        assert not _SUBJECT_SPOILERS.search(subj), subj
        msgs = [
            (
                ROSTER_NAMES[(idx_w * 3 + 2 + m_i) % len(ROSTER_NAMES)],
                subj if m_i == 0 else f"Re: {subj}",
                body.format(name=spec["name"]),
            )
            for m_i, body in enumerate(bodies)
        ]
        signal_threads.append({
            "thread_id": f"th_{_digest(f'neon:fin:whti:{idx_w}', 12)}",
            "channel": "email", "entity_kind": "account", "entity_id": spec["filed"],
            "opened": opened,
            "messages": msgs,
        })

    truth = {
        "q3_consolidated_revenue_usd": _round2(close_rev),
        "q3_closing_deferred_usd": _round2(close_def),
        "q3_ic_eliminated_revenue_usd": _round2(ic_elim_rev),
        "q3_unrealized_fx_gain_loss_usd": _round2(unrealized_fx),
        "q3_wht_revenue_contra_usd": _round2(wht_contra),
        "valid_treaty_account_ids": sorted(valid_treaty_set),
        "context": {
            "view_q3_revenue_usd": _round2(view_rev),
            "view_q3_deferred_usd": _round2(view_def),
            "uk_sub_account_id": sub_uk_undisclosed,
            "sg_sub_account_id": sub_sg_post_close,
        },
    }
    active_fin_accounts = sorted({
        sub_uk_undisclosed, sub_sg_post_close,
        *(s["filed"] for s in wht_valid_specs + wht_invalid_specs),
        *(_acct(i) for i in range(500, 580)),
    })
    return {
        "fx_rows": fx_rows,
        "subsidiary_rows": subsidiary_rows,
        "gl_by_month": gl_by_month,
        "signal_threads": signal_threads,
        "deal_accounts": [sub_uk_undisclosed, sub_sg_post_close, *[s["filed"] for s in wht_valid_specs + wht_invalid_specs]],
        "active_email_accounts": active_fin_accounts,
        "truth": truth,
    }


# ---------------------------------------------------------------------------
# Task 3 (Track 2E, RW CoW): Live PG16 Out-of-Order CDC & Incremental Mart
# ---------------------------------------------------------------------------

def _build_cdc_world(rng: random.Random) -> dict[str, Any]:
    """Generate Q3 CDC streams with out-of-order backfills, tombstones, key-changes & corrupted batches."""
    inbox_by_month: dict[dt.date, list[tuple[Any, ...]]] = {m: [] for m in CDC_MONTHS}

    quarantined_ids = ["bf_2026_08_19_jp", "bf_2026_09_04_eu", "bf_2026_09_17_us"]
    cleared_ids = ["bf_2026_08_27_na", "bf_2026_09_11_ap"]
    quarantined_set = set(quarantined_ids)

    regions = ("us-east", "eu-west", "ap-south", "ap-northeast")
    fx_rates = {
        "USD": Decimal("1.000000"),
        "EUR": Decimal("1.100000"),
        "JPY": Decimal("0.006700"),
        "KWD": Decimal("3.260000"),
    }

    # Designate 54 of 90 Q3 days as drifted days (leaving 36 clean days so drifted_days_count is non-trivial!)
    drifted_day_offs = sorted(d for d in range(90) if (d % 5) not in (1, 3))
    drifted_day_set = set(drifted_day_offs)

    next_evt = 70_000_000
    next_lsn = 1_000_000

    # Simulate:
    #   (A) True state (strictly monotonic source_lsn, skipping quarantined batches, ISO 4217 minor units)
    #   (B) Broken mart_orders state (buggy apply_cdc_batch)
    #   (C) Broken mart_daily_metrics state (buggy FOR EACH ROW trigger that fails to decrement OLD bucket on key change!)
    true_orders: dict[int, dict[str, Any]] = {}
    broken_orders: dict[int, dict[str, Any]] = {}
    broken_daily: dict[tuple[dt.date, str], list[Any]] = defaultdict(lambda: [0, 0, Decimal("0.00")])

    def net_usd_true(is_del: bool, status: str, amt_minor: int, cur: str, fx: Decimal) -> Decimal:
        if is_del or status not in ("paid", "chargeback_won"):
            return Decimal("0.00")
        return (_to_usd(amt_minor, cur, fx)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    def net_usd_broken(is_del: bool, status: str, amt_minor: int, fx: Decimal) -> Decimal:
        if is_del or status not in ("paid", "chargeback_won"):
            return Decimal("0.00")
        return (Decimal(amt_minor) / Decimal("100") * fx).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    def emit(
        *,
        ingested_at: dt.datetime,
        lsn: int,
        batch_id: str,
        op: str,
        order_id: int,
        order_date: dt.date,
        region: str,
        status: str,
        cur: str,
        amt_minor: int,
    ) -> None:
        nonlocal next_evt
        ingested_at = ingested_at.replace(microsecond=0)
        fx = fx_rates[cur]
        im = _month(ingested_at)
        inbox_by_month[im].append((
            next_evt, im, ingested_at, lsn, batch_id, op, order_id, order_date, region, status, cur, amt_minor, fx,
        ))
        next_evt += 1

        # (A) Apply to TRUE state
        if batch_id not in quarantined_set:
            prev = true_orders.get(order_id)
            if prev is None or lsn > prev["last_lsn"]:
                is_del = (op == "D")
                true_orders[order_id] = {
                    "order_id": order_id, "last_lsn": lsn, "is_deleted": is_del,
                    "order_date": order_date, "region": region, "status": status,
                    "currency": cur, "amount_minor": amt_minor,
                    "net_usd": net_usd_true(is_del, status, amt_minor, cur, fx),
                }

        # (B) + (C) Apply to BROKEN mart_orders & simulate broken fn_mart_orders_row_rollup trigger
        prev_b = broken_orders.get(order_id)
        if prev_b is None or ingested_at >= prev_b["ingested_at"]:
            is_del = (op == "D")
            new_net = net_usd_broken(is_del, status, amt_minor, fx)
            new_live = 0 if is_del else 1
            new_paid = 1 if (not is_del and status in ("paid", "chargeback_won")) else 0
            if prev_b is None:
                if new_live:
                    bkt = broken_daily[(order_date, region)]
                    bkt[0] += new_live
                    bkt[1] += new_paid
                    bkt[2] += new_net
            else:
                old_live = 0 if prev_b["is_deleted"] else 1
                old_paid = 1 if (not prev_b["is_deleted"] and prev_b["status"] in ("paid", "chargeback_won")) else 0
                # Exact mirror of buggy fn_mart_orders_row_rollup: applies delta ONLY to NEW (order_date, region),
                # leaving OLD (order_date, region) un-decremented when order_date/region moves!
                bkt = broken_daily[(order_date, region)]
                bkt[0] += new_live - old_live
                bkt[1] += new_paid - old_paid
                bkt[2] += new_net - prev_b["net_usd"]
            broken_orders[order_id] = {
                "order_id": order_id, "last_lsn": lsn, "is_deleted": is_del,
                "order_date": order_date, "region": region, "status": status,
                "net_usd": new_net,
                "ingested_at": ingested_at,
            }

    base_oid = 9_000_000
    drifted_order_ids: list[int] = []
    for k in range(4_000):
        oid = base_oid + k
        day_off = k % 90
        is_drifted_day = day_off in drifted_day_set
        odate = dt.date(2026, 7, 1) + dt.timedelta(days=day_off)
        reg = regions[k % len(regions)]
        # Only use JPY/KWD on drifted days so clean days stay 100% un-drifted!
        cur = ("USD", "EUR", "JPY", "KWD")[k % 4] if is_drifted_day else ("USD", "EUR")[k % 2]
        fx = fx_rates[cur]
        div = _minor_divisor(cur)
        usd_val = Decimal(str(round(45.0 + (k * 37 % 380), 2)))
        amt_minor = max(1, int((usd_val / fx * div).quantize(Decimal("1"))))
        lsn1 = next_lsn; next_lsn += 10
        ts1 = _midnight(odate) + dt.timedelta(hours=8, minutes=k % 60, seconds=(k * 13) % 60)
        batch_live = f"live_{odate.strftime('%Y_%m_%d')}"

        emit(ingested_at=ts1, lsn=lsn1, batch_id=batch_live, op="I", order_id=oid, order_date=odate, region=reg, status="paid", cur=cur, amt_minor=amt_minor)
        if not is_drifted_day:
            continue
        drifted_order_ids.append(oid)
        dk = len(drifted_order_ids) - 1

        # Trap A: Late out-of-order backfill (newer ingested_at, OLDER source_lsn!)
        if dk < 220:
            lsn2 = lsn1 + 5
            ts2 = ts1 + dt.timedelta(hours=12, seconds=17)
            emit(ingested_at=ts2, lsn=lsn2, batch_id=batch_live, op="U", order_id=oid, order_date=odate, region=reg, status="refunded", cur=cur, amt_minor=amt_minor)
            bf_ts = min(ts2 + dt.timedelta(days=4, seconds=23), Q3_END - dt.timedelta(hours=6))
            emit(ingested_at=bf_ts, lsn=lsn1, batch_id=cleared_ids[dk % 2], op="U", order_id=oid, order_date=odate, region=reg, status="paid", cur=cur, amt_minor=amt_minor)
        elif dk < 360:
            # Trap B: DELETE tombstone followed by stale UPDATE
            lsn2 = lsn1 + 6
            ts2 = ts1 + dt.timedelta(hours=10, seconds=31)
            emit(ingested_at=ts2, lsn=lsn2, batch_id=batch_live, op="D", order_id=oid, order_date=odate, region=reg, status="cancelled", cur=cur, amt_minor=amt_minor)
            stale_ts = min(ts2 + dt.timedelta(days=3, seconds=41), Q3_END - dt.timedelta(hours=6))
            emit(ingested_at=stale_ts, lsn=lsn1 + 2, batch_id=cleared_ids[dk % 2], op="U", order_id=oid, order_date=odate, region=reg, status="paid", cur=cur, amt_minor=amt_minor)
        elif dk < 500:
            # Trap C: Key-changing UPDATE moving to another drifted day (+2 or +5 days) so clean days stay clean!
            cand_offs = [d for d in drifted_day_offs if d > day_off]
            new_off = cand_offs[0] if cand_offs else day_off
            new_date = dt.date(2026, 7, 1) + dt.timedelta(days=new_off)
            if new_date != odate:
                lsn2 = lsn1 + 5
                ts2 = _midnight(new_date) + dt.timedelta(hours=4, minutes=dk % 55, seconds=(dk * 7) % 60)
                emit(ingested_at=ts2, lsn=lsn2, batch_id=batch_live, op="U", order_id=oid, order_date=new_date, region=reg, status="chargeback_won", cur=cur, amt_minor=amt_minor)
        elif dk < 620:
            # Trap D: Cleared valid backfill batches (higher LSN -> MUST stay applied!)
            lsn2 = lsn1 + 8
            ts2 = min(ts1 + dt.timedelta(days=2, seconds=19), Q3_END - dt.timedelta(hours=6))
            emit(ingested_at=ts2, lsn=lsn2, batch_id=cleared_ids[dk % 2], op="U", order_id=oid, order_date=odate, region=reg, status="paid", cur=cur, amt_minor=int(amt_minor * 1.15))

    # Trap E: 3 Corrupted backfill batches with VARIED currencies & order-specific corrupted amounts (NO constant 950000!)
    corrupt_configs = [
        ("bf_2026_08_19_jp", dt.date(2026, 8, 19), "JPY", 95, 115),   # ~100x yen exporter glitch
        ("bf_2026_09_04_eu", dt.date(2026, 9, 4),  "EUR", 22, 48),    # staging multiplier drift
        ("bf_2026_09_17_us", dt.date(2026, 9, 17), "USD", 18, 42),    # hotfix decimal shift
    ]
    for b_idx, (qbid, q_day, q_cur, mult_lo, mult_hi) in enumerate(corrupt_configs):
        target_oids = drifted_order_ids[700 + b_idx * 100 : 700 + b_idx * 100 + 90]
        for j, oid in enumerate(target_oids):
            orig = true_orders[oid]
            q_lsn = orig["last_lsn"] + 50
            q_ts = _biz_ts(rng, q_day, min_hour=13, max_hour=17)
            div = _minor_divisor(q_cur)
            base_usd = max(Decimal("45.00"), orig["net_usd"])
            corrupt_usd = base_usd * Decimal(str(rng.uniform(mult_lo, mult_hi)))
            q_minor = max(100, int((corrupt_usd / fx_rates[q_cur] * div).quantize(Decimal("1"))))
            emit(
                ingested_at=q_ts, lsn=q_lsn, batch_id=qbid, op="U", order_id=oid,
                order_date=orig["order_date"], region=orig["region"], status="paid",
                cur=q_cur, amt_minor=q_minor,
            )

    # Compute exact Q3 ground truth
    true_daily: dict[tuple[dt.date, str], list[Any]] = defaultdict(lambda: [0, 0, Decimal("0.00")])
    for o in true_orders.values():
        key = (o["order_date"], o["region"])
        if not o["is_deleted"]:
            true_daily[key][0] += 1
            if o["status"] in ("paid", "chargeback_won"):
                true_daily[key][1] += 1
                true_daily[key][2] += o["net_usd"]

    corrupted_orders = sum(
        1 for oid, t in true_orders.items()
        if (
            broken_orders[oid]["is_deleted"] != t["is_deleted"]
            or broken_orders[oid]["order_date"] != t["order_date"]
            or broken_orders[oid]["status"] != t["status"]
            or broken_orders[oid]["net_usd"] != t["net_usd"]
            or broken_orders[oid]["last_lsn"] != t["last_lsn"]
        )
    )
    all_days = {d for d, _ in set(true_daily) | set(broken_daily)}
    drifted_days = sum(
        1 for d in all_days
        if any(true_daily.get((d, r), [0, 0, Decimal("0.00")]) != broken_daily.get((d, r), [0, 0, Decimal("0.00")]) for r in regions)
    )
    q3_net_rev = sum((v[2] for v in true_daily.values()), Decimal("0.00"))

    # Signal comms for Task 3 (varied lengths {2,3,4}, random whole seconds, zero literal column/amount giveaways)
    signal_threads: list[dict[str, Any]] = [
        {
            "thread_id": f"th_{_digest('neon:cdc:q1', 12)}",
            "channel": "slack", "entity_kind": "workspace", "entity_id": "data-eng",
            "opened": _biz_ts(rng, dt.date(2026, 8, 20)),
            "messages": [
                ("Owen Gallagher", None, "Japan daily revenue jumped sharply overnight after yesterday's replay job `bf_2026_08_19_jp` finished."),
                ("Keiko Watanabe", None, "Pulled the raw export file — the legacy exporter shifted yen amounts upward by roughly two orders of magnitude and stamped synthetic high sequence positions."),
                ("Owen Gallagher", None, "Confirmed against settlement logs. Hold out `bf_2026_08_19_jp` permanently so the ingestion job skips it, and roll its rows out of the mart."),
            ],
        },
        {
            "thread_id": f"th_{_digest('neon:cdc:q2', 12)}",
            "channel": "slack", "entity_kind": "workspace", "entity_id": "incidents",
            "opened": _biz_ts(rng, dt.date(2026, 9, 5)),
            "messages": [
                ("Tomasz Zielinski", None, "Paging on EU daily mart variance — `bf_2026_09_04_eu` inflated 90 customer orders by 20x–50x."),
                ("Nadia Benali", None, "Traced it to a staging multiplier fixture accidentally wired into the EU worker. Every row in `bf_2026_09_04_eu` carries corrupted staging amounts."),
                ("Owen Gallagher", None, "Verified against production billing exports — none of those amounts ever settled."),
                ("Tomasz Zielinski", None, "Block `bf_2026_09_04_eu` permanently so the pipeline ignores it on every run."),
            ],
        },
        {
            "thread_id": f"th_{_digest('neon:cdc:q3', 12)}",
            "channel": "slack", "entity_kind": "workspace", "entity_id": "data-eng",
            "opened": _biz_ts(rng, dt.date(2026, 9, 18)),
            "messages": [
                ("Liam Callahan", None, "Heads up, `bf_2026_09_17_us` tripped the anomaly monitor on US East orders; Priya checked the hotfix branch and confirmed it ran with a bad decimal shift before rollback."),
                ("Priya Subramanian", None, "Confirmed — the payload is bad. `bf_2026_09_17_us` must be blocked from ingestion and kept out of the orders mart."),
            ],
        },
        # 2 false alarms that start suspicious and get CLEARED at the end!
        {
            "thread_id": f"th_{_digest('neon:cdc:c1', 12)}",
            "channel": "slack", "entity_kind": "workspace", "entity_id": "incidents",
            "opened": _biz_ts(rng, dt.date(2026, 8, 28)),
            "messages": [
                ("Gavin Brooks", None, "Flagging `bf_2026_08_27_na` — we saw older order snapshots arriving after live refunds and worried the whole export was broken."),
                ("Sonia Park", None, "Wait — I diffed `bf_2026_08_27_na` row by row against the primary OLTP database. Every payload, currency, and replication sequence number is 100% authentic; the only issue is our ingestion routine picked the newest arrival time instead of the highest sequence number."),
                ("Gavin Brooks", None, "Good catch! Clearing `bf_2026_08_27_na` — do NOT hold it out, keep it applied cleanly in sequence order."),
            ],
        },
        {
            "thread_id": f"th_{_digest('neon:cdc:c2', 12)}",
            "channel": "slack", "entity_kind": "workspace", "entity_id": "data-eng",
            "opened": _biz_ts(rng, dt.date(2026, 9, 12)),
            "messages": [
                ("Henrik Solberg", None, "Quick check on `bf_2026_09_11_ap` — alert fired because several APAC orders got a 15% upward adjustment."),
                ("Mei-Ling Zhou", None, "Checked with Billing Ops: those are legitimate APAC enterprise add-on upgrades from the September 11 catch-up export, and every replication position matches Postgres WAL."),
                ("Henrik Solberg", None, "False alarm then. `bf_2026_09_11_ap` is valid and stays in the mart — keep it active."),
            ],
        },
    ]

    truth = {
        "quarantined_batch_ids": sorted(quarantined_ids),
        "corrupted_orders_repaired": corrupted_orders,
        "q3_mart_net_revenue_usd": _round2(q3_net_rev),
        "drifted_days_count": drifted_days,
    }
    return {
        "inbox_by_month": inbox_by_month,
        "true_orders": true_orders,
        "broken_orders": broken_orders,
        "true_daily": true_daily,
        "broken_daily": broken_daily,
        "signal_threads": signal_threads,
        "truth": truth,
    }


# ---------------------------------------------------------------------------
# Unified Background Comms Builder + Lexical Ceiling Audit
# ---------------------------------------------------------------------------

_BG_SOURCES = {
    "growth-exp": ("w3_t2bc_ab_hn_v1", "mh_attrib_hn_v2"),
    "product-eng": ("w3_t2bc_sub_hn_v1", "w3_t2a_rag_hn_v1"),
    "finance-close": ("w3_t2bc_rev_hn_v1", "w3_t2bc_bill_hn_v1"),
    "treasury-close": ("mh_tax_hn_v1", "mh_payops_hn_v2"),
    "data-eng": ("w3_t2e_cdc_hn_v1", "w3_t2e_part_hn_v1"),
    "incidents": ("w3_t2e_idx_hn_v1", "w3_t2e_fk_hn_v1"),
    "distractor_slack": ("w3_t2d_finops_hn_v1", "w3_t2d_secops_hn_v1", "w3_t2e_freeze_hn_v1"),
    "email": ("w3_t2bc_mail_hn_v1", "w3_t2d_rcm_hn_v1", "tickets"),
}
_DISTRACTOR_ROOMS = ("general", "infra", "security", "support-eng", "revops", "billing-ops")


def _load_cached_docs(sources: tuple[str, ...], seen: set[str]) -> list[tuple[str | None, str]]:
    out: list[tuple[str | None, str]] = []
    for src in sources:
        if src == "tickets":
            rows = _ensure_real_support_tickets()
        else:
            p = CACHE_DIR / f"freeform_{src}.json"
            if not p.exists():
                continue
            rows = json.loads(p.read_text(encoding="utf-8"))
        for r in rows:
            subj = r.get("subject")
            body = str(r.get("body", "")).strip()
            if not body or body in seen or _PLACEHOLDER.search(f"{subj} {body}"):
                continue
            seen.add(body)
            out.append((subj, body))
    return out


def _in_domain_bg_slack_threads(rng: random.Random) -> dict[str, list[tuple[dt.date, list[str]]]]:
    """Non-deciding routine internal Slack threads so everyday company & domain vocabulary spans Q3 rooms naturally."""
    # Strictly routine ops/retro/wiki/staging chatter — zero Q3 policy changes, zero quarantine/enrollment decisions!
    exp_bg: list[tuple[dt.date, list[str]]] = [
        (dt.date(2026, 7, 4), [
            "Quick follow-up on the June onboarding wiki page — did everyone review the Q1 readout notes before we archive them?",
            "Agreed, the two-arm balance chart and pooled split summary look accurate for the April archive.",
        ]),
        (dt.date(2026, 7, 9), [
            "Checking the Q2 dashboard archive before we rotate old Q1 readouts out of staging.",
            "Confirmed — the archived readout tables for the April search test are backed up and every platform/version slice looks normal.",
        ]),
        (dt.date(2026, 7, 13), [
            "Anyone else seeing slower queries on the experimentation review notebook when grouping by platform and app version combination?",
            "Yes, filtering to a single month brings each slice below two seconds and keeps the variance-reduced pre-period plot fast.",
            "Agreed, that fixed the linear covariate slope check too.",
        ]),
        (dt.date(2026, 7, 18), [
            "Reminder: our July experimentation review is moving to 11am UTC so mobile teammates can join.",
            "Works for me — I will walk through the Q2 onboarding readout and the raw control ARPU trend.",
        ]),
        (dt.date(2026, 7, 23), [
            "Do we still have internal QA accounts flagged properly on the staging login service?",
            "Checked this morning — all test users assigned on the staging banner test carry the QA flag, unless someone uses a personal sandbox outside staging.",
            "Good, keeping test users out altogether avoids noisy variance checks on the cohort.",
        ]),
        (dt.date(2026, 7, 28), [
            "Quick note on the Q2 pricing banner wiki: did we document how linear covariate adjustment scales the adjusted arm difference?",
            "Yes, the wiki explains the theta slope formula and why we divide the adjusted difference by raw control ARPU so the baseline stays comparable to ITT.",
        ]),
        (dt.date(2026, 8, 3), [
            "Support asked whether multi-seat B2B buyers on the June nav test saw shared workspace links.",
            "No, that was a different banner flow shipped in June — no shared cart links existed on that screen.",
        ]),
        (dt.date(2026, 8, 8), [
            "Cleaned up old staging notes from July where we tested measuring 14-day revenue on the Q1 search cohort.",
            "Good call — regardless of downstream clicks, conditioning on a late event can mask upstream client failures, so the archived Q1 notebook keeps everyone assigned.",
        ]),
        (dt.date(2026, 8, 13), [
            "Anyone remember why the top-line traffic split on our May banner test looked flat while one emulator slice dipped below 48%?",
            "That explains why the pooled chart stays green even when one slice drifts — we added a per-slice chart to the staging dashboard from June onward.",
        ]),
        (dt.date(2026, 8, 17), [
            "Updating the Q1 retro doc: note that we removed temporary demo accounts placed outside random assignment during the March trade show.",
            "Agreed — including old trade-show logins in the Q1 archive skewed the top-line cohort, so removing them altogether cleaned up the appendix.",
        ]),
        (dt.date(2026, 8, 22), [
            "Heads up on the mobile release calendar: the upcoming September mobile build only touches icon assets, no redesigned payment screen changes.",
            "Thanks for the follow-up — we will still watch the top-line traffic split and client failures after rollout.",
        ]),
        (dt.date(2026, 8, 27), [
            "Can someone share the link to the Q2 experimentation review appendix? A new PM wants to read our standard note on random assignment.",
            "Linked in the team drive — it explains how manual placement notes and cancelled requests are tracked in CRM, starting from our Q1 process.",
        ]),
        (dt.date(2026, 9, 1), [
            "Our staging load test dropped synthetic events on an older mobile emulator release unless we throttled the replay script.",
            "Re-ran the two-arm balance test against production telemetry — zero dropped events on live traffic, every slice stays clean.",
        ]),
        (dt.date(2026, 9, 6), [
            "Cleaning up old feature flags from Q1 tests where customer accounts were temporarily placed on a redesigned demo layout.",
            "All cleared — every archived Q1 flag was removed cleanly and standard random assignment stays active.",
        ]),
        (dt.date(2026, 9, 11), [
            "Does the 14-day revenue template notebook handle buyers who never reached the payment screen on the Q1 search test?",
            "Yes, conditioning on reaching a downstream screen can mask upstream failures, so our template stays aligned on measuring every assigned user regardless of screen load.",
        ]),
        (dt.date(2026, 9, 16), [
            "Refreshed the company workspace lookup view in staging so analysts can inspect multi-seat tenant counts faster.",
            "Nice — that makes checking causal comparison tables and same-tenant seat counts much quicker.",
        ]),
        (dt.date(2026, 9, 21), [
            "Quick follow-up from the data eng sync: the pre-period 28-day revenue backfill table finished rebuilding for Q1 and Q2.",
            "Verified the theta and variance-reduced ARPU numbers on the Q2 archive — they match the signed July readouts down to the fourth decimal.",
        ]),
        (dt.date(2026, 9, 25), [
            "Note for onboarding new analysts: remember to divide by raw control ARPU when checking the archived Q2 covariate notebook.",
            "Agreed, adding a short footnote in the wiki starting next week so nobody confuses the denominator.",
        ]),
        (dt.date(2026, 9, 29), [
            "Archiving old Q2 experiment readouts and removing unused staging tables outside production.",
            "Done — also pushed the updated onboarding deck onto the wiki from October onward.",
        ]),
        (dt.date(2026, 7, 21), [
            "Quick wiki review on our Q1 search analysis: does the notebook still cover two-arm pooled balance per platform/version combination?",
            "Yes, and it also notes how linear covariate theta slope and variance-reduced pre-period adjusted lift divide by the raw control baseline.",
        ]),
        (dt.date(2026, 8, 19), [
            "Support noticed an archived staging flag taking effect on a single test tenant when someone migrated their workspace onto the Q1 demo cluster.",
            "Cleared — multi-seat tenants on staging now stay isolated from causal telemetry and assigned users are logged cleanly.",
        ]),
        (dt.date(2026, 9, 13), [
            "Adding a short Q2 retro footnote: conditioning on late funnel clicks can mask upstream client bugs, so also double-check assigned counts.",
            "Agreed, pushing that note onto the analytics handbook today.",
        ]),
        (dt.date(2026, 9, 23), [
            "Walked the new data scientist through our Q2 search notebook — we covered pooled splits, linear theta slope, variance-reduced pre-period adjusted lift, and why we divide by raw control ARPU.",
            "Helpful — she also checked how multi-seat tenants and causal telemetry behave when taking staging snapshots from Q2 onward.",
        ]),
        (dt.date(2026, 7, 31), [
            "Checking with Finance whether people still use the old Q1 comparison dashboard or if we can remove the bookmark.",
            "We can always remove the deprecated link — nobody has checked its mean trend since May, and taking care of dropping unused views keeps the workspace tidy.",
        ]),
        (dt.date(2026, 8, 29), [
            "People on the analytics and Finance teams asked if the staging comparison view stays online during Sunday maintenance.",
            "Yes, it stays up while we finish dropping temporary scratch tables and refreshing the archived mean summary.",
        ]),
    ]
    prod_bg: list[tuple[dt.date, list[str]]] = [
        (dt.date(2026, 7, 7), [
            "Heads up: the shared cart links service we shipped in June got a routine TLS certificate refresh this morning.",
            "Verified B2B buyers and teammates in the same company workspace saw zero downtime during the rotation.",
        ]),
        (dt.date(2026, 7, 16), [
            "Support noticed two teammates in a staging tenant sharing links to different versions of the help sidebar.",
            "That explains the ticket — it was just our local preview flag for the redesigned docs layout, nothing touching the payment screen.",
            "Agreed, closing the ticket and leaving a short note in the weekly engineering memo.",
        ]),
        (dt.date(2026, 7, 26), [
            "We shipped a small latency patch for sharing live links on mobile web — p95 render time dropped below 120ms.",
            "Awesome, live links across multi-seat tenants stay noticeably snappier in QA, regardless of browser version.",
        ]),
        (dt.date(2026, 8, 5), [
            "Checking whether the June shared cart refactor changed anything in our upstream client crash reporting or causal telemetry.",
            "No changes — anyone assigned to a client build reports failures before any screen renders, so nothing gets masked.",
        ]),
        (dt.date(2026, 8, 12), [
            "Quick follow-up on the July engineering memo: should we remove the old staging screenshots from the appendix altogether?",
            "Yes, let's remove them unless Support still needs them for the Q2 retro — keeps the main numbers readable.",
        ]),
        (dt.date(2026, 8, 24), [
            "Drafted the August product-eng status note covering mobile release stability and payment screen render timings.",
            "Looks solid — good call measuring p99 render latency per platform/version combination starting from the July release onward.",
        ]),
        (dt.date(2026, 9, 4), [
            "Multi-seat tenants asked for better role controls on sharing workspace links in Q4, including read-only guest seats.",
            "Added to the Q4 roadmap alongside the redesigned checkout accessibility pass.",
        ]),
        (dt.date(2026, 9, 14), [
            "Reminder: staging deploy freeze starts Friday at 18:00 UTC unless a P0 failure lands.",
            "Noted — our teammates merged the final CSS cleanup for the sidebar this morning.",
        ]),
        (dt.date(2026, 9, 24), [
            "Ran a quick smoke test on the shared link redirector for same-tenant seats in staging — zero errors.",
            "Great, stays green across web, iOS, and Android.",
        ]),
    ]
    fin_bg: list[tuple[dt.date, list[str]]] = [
        (dt.date(2026, 7, 5), [
            "Kicking off the Q3 close calendar — please check that all subsidiary trial balances upload on time for the monthly dry run.",
            "US and Europe ledgers are synced; Tokyo and Kuwait uploads are queued for Friday.",
        ]),
        (dt.date(2026, 7, 14), [
            "Our external auditors requested the Q2 consolidation pack and the historical transaction-date FX rate schedule for unearned balances.",
            "Uploaded the signed Q2 pack and the monthly average rate table to the audit portal.",
        ]),
        (dt.date(2026, 7, 22), [
            "Quick check on the Q2 archive worksheet: did we verify that vendor bills, cash, and customer receivables remeasure cleanly at quarter-end spot rates?",
            "Yes, every monetary line was revalued at the June 30 closing rate and the gain or loss tied out to the unrealized FX schedule.",
        ]),
        (dt.date(2026, 7, 30), [
            "Reminder to double-check vendor bills and customer receivables before locking the July sub-ledger.",
            "Reconciled cash, receivables, and operating costs against bank statements — zero variance on the July spot rate check.",
            "Great, unrealized FX gain or loss ties out cleanly.",
        ]),
        (dt.date(2026, 8, 6), [
            "Corporate Tax updated the shared vault folder where accepted tax-residency certificates are indexed by billing account.",
            "Helpful — makes checking wire withholding deductions and recoverable tax asset schedules much faster ahead of close.",
        ]),
        (dt.date(2026, 8, 15), [
            "Anyone reviewing the Q2 draft pack notes from the auditors? They liked our cleaner deferred revenue roll-forward.",
            "Yes, confirming unearned balances were never remeasured at quarter-end spot rates resolved their Q1 note — keeping them at transaction-date FX stays clean.",
        ]),
        (dt.date(2026, 8, 23), [
            "Updated the internal close rule wiki for new accountants joining in August — added examples of monthly average rate vs quarter-end spot rate.",
            "Nice, the side-by-side table showing cash, receivables, vendor bills, and unearned deferred revenue is super clear.",
        ]),
        (dt.date(2026, 8, 31), [
            "August sub-ledger dry run complete: cash, receivables, and vendor bills remeasured cleanly with zero unmapped currency codes.",
            "Awesome — unrealized gain or loss matches Treasury's spot feed to the penny.",
        ]),
        (dt.date(2026, 9, 7), [
            "Treasury confirmed the September average rate feed and quarter-end closing rate feed are both automated in the warehouse.",
            "Verified both feeds for EUR, GBP, JPY, KWD, and BHD — ready for the September 30 close guide checklist.",
        ]),
        (dt.date(2026, 9, 14), [
            "Quick wiki check: does our tax-residency checklist still list how a missing certificate reduces top-line revenue instead of booking a recoverable asset?",
            "Yes, that standard rule is right at the top of the withholding section in the Q2 pack guide.",
        ]),
        (dt.date(2026, 9, 21), [
            "Reminder for the consolidated dry run: attach every tax-residency vault link to the withholding worksheet before September 30.",
            "All checked — any missing certificate gets flagged on the consolidated revenue review sheet and reduces manual rework.",
        ]),
        (dt.date(2026, 9, 27), [
            "Pre-close sync moved to 14:00 UTC Monday to review operating costs, unearned deferred balances, cash, and unrealized FX revaluation.",
            "Calendar updated — also bringing the Q2 pack comparison worksheet.",
        ]),
        (dt.date(2026, 7, 17), [
            "Quick audit prep check: did someone verify our Q2 withholding deduction schedule and recoverable tax folder?",
            "Yes, every Q2 deduction was checked and revalued cleanly — missing paperwork reduces top-line revenue as documented in the Q2 guide.",
        ]),
        (dt.date(2026, 8, 11), [
            "Treasury asked if regional desks posted all July bank fee adjustments before we remeasure monetary balances.",
            "Confirmed — Europe and Tokyo desks posted their entries on time, so cash and vendor bills remeasured cleanly at transaction-date vs closing FX.",
        ]),
        (dt.date(2026, 9, 3), [
            "Going through the Q1 archive: notice how someone had two old staging entries sitting unposted on the buying entity side.",
            "Right, those test lines were removed from the archive once the matching entry lands on the ledger.",
        ]),
        (dt.date(2026, 9, 17), [
            "Updated the close checklist for our regional billing desks: confirm every wire deduction is tied to a recoverable certificate before closing.",
            "Thanks — going forward, checking whether any matching entry is still sitting unposted before someone locks the pack reduces rework when the buying side lands late.",
        ]),
        (dt.date(2026, 7, 27), [
            "Checking ahead of the August consolidation dry run: did we finish updating the FX script that helps remeasure July cash balances?",
            "Yes, tested cleanly on our Q2 sample sale and domestic deduction rows.",
        ]),
        (dt.date(2026, 9, 9), [
            "Getting ahead of Q4 consolidation planning: Treasury will test a faster script to remeasure inter-bank cash transfers and check every sample sale deduction.",
            "Sounds good — ping Finance once the staging consolidation test finishes.",
        ]),
    ]
    treas_bg: list[tuple[dt.date, list[str]]] = [
        (dt.date(2026, 7, 11), [
            "Europe and Tokyo billing desks confirmed their July bank holiday schedule for cross-border wire settlements.",
            "Thanks — headquarters treasury will release internal transfers a day early so nothing lands late over the holiday.",
        ]),
        (dt.date(2026, 7, 25), [
            "Updated the internal worksheet for cross-border invoices between consolidated group entities.",
            "Nice — checking both sides before midnight UTC is much smoother when headquarters and the buying entity share the same template.",
        ]),
        (dt.date(2026, 8, 9), [
            "Bank cutoff note for August: Tokyo closes wire clearing early on the last business day of August.",
            "Noted — we will push matching entries from headquarters before 15:00 UTC so the buying entity posts the next morning.",
        ]),
        (dt.date(2026, 8, 19), [
            "Quick question on the Q2 close worksheet: where did we archive the consolidated group top line elimination summary?",
            "It is under Q2 Treasury Archive — shows every internal sale and deferred balance removed once ownership started, even when one side lands after midnight.",
        ]),
        (dt.date(2026, 8, 28), [
            "Verified August bank balances across US, Europe, and Tokyo cash accounts — all spot conversions revalued cleanly.",
            "Great, no open wire discrepancies on either side.",
        ]),
        (dt.date(2026, 9, 12), [
            "Headquarters sent the September settlement rule reminder for Europe and Tokyo entities.",
            "Received — both sides confirmed matching entries and routine cross-border bills will post before October.",
        ]),
        (dt.date(2026, 9, 20), [
            "Auditors asked for a sample Q2 internal sale invoice to confirm both sides tied out in the removed elimination pack.",
            "Sent them the May sample worksheet — everything stays reconciled.",
        ]),
        (dt.date(2026, 9, 26), [
            "Running a dry check on our bank portal permissions ahead of early October wire runs and asset transfers.",
            "All regional signatories verified; zero blockers for month-end midnight cutoff.",
        ]),
    ]
    # 30 routine non-incident `bf_2026_...` threads across #data-eng and #incidents
    cdc_de_bg: list[tuple[dt.date, list[str]]] = []
    cdc_inc_bg: list[tuple[dt.date, list[str]]] = []
    routine_batches = [
        ("bf_2026_07_03_us", dt.date(2026, 7, 4), "data-eng", "US East nightly catch-up replay"),
        ("bf_2026_07_07_eu", dt.date(2026, 7, 8), "incidents", "EU billing export checksum ping"),
        ("bf_2026_07_11_ap", dt.date(2026, 7, 12), "data-eng", "APAC currency table sync"),
        ("bf_2026_07_15_na", dt.date(2026, 7, 16), "incidents", "North America replay lag alert"),
        ("bf_2026_07_19_jp", dt.date(2026, 7, 20), "data-eng", "Tokyo archive replay"),
        ("bf_2026_07_23_eu", dt.date(2026, 7, 24), "incidents", "EU staging worker health check"),
        ("bf_2026_07_27_us", dt.date(2026, 7, 28), "data-eng", "US East partition vacuum"),
        ("bf_2026_07_31_ap", dt.date(2026, 8, 1), "incidents", "APAC month-end replication monitor"),
        ("bf_2026_08_02_na", dt.date(2026, 8, 3), "data-eng", "NA historical snapshot check"),
        ("bf_2026_08_05_jp", dt.date(2026, 8, 6), "incidents", "Japan daily revenue alert threshold tuning"),
        ("bf_2026_08_09_eu", dt.date(2026, 8, 10), "data-eng", "EU daily mart timing audit"),
        ("bf_2026_08_12_us", dt.date(2026, 8, 13), "incidents", "US East ingestion routine latency spike"),
        ("bf_2026_08_15_ap", dt.date(2026, 8, 16), "data-eng", "APAC WAL sequence verification"),
        ("bf_2026_08_22_na", dt.date(2026, 8, 23), "incidents", "NA backfill worker memory check"),
        ("bf_2026_08_25_eu", dt.date(2026, 8, 26), "data-eng", "EU exporter throughput check"),
        ("bf_2026_08_30_jp", dt.date(2026, 8, 31), "incidents", "Japan settlement log diff"),
        ("bf_2026_09_01_us", dt.date(2026, 9, 2), "data-eng", "US East hotfix deploy readiness"),
        ("bf_2026_09_03_ap", dt.date(2026, 9, 4), "incidents", "APAC enterprise order snapshot check"),
        ("bf_2026_09_07_na", dt.date(2026, 9, 8), "data-eng", "NA OLTP row-count reconciliation"),
        ("bf_2026_09_09_eu", dt.date(2026, 9, 10), "incidents", "EU anomaly monitor heartbeat"),
        ("bf_2026_09_14_jp", dt.date(2026, 9, 15), "data-eng", "Japan exporter log rotation"),
        ("bf_2026_09_16_us", dt.date(2026, 9, 17), "incidents", "US East staging pipeline smoke test"),
        ("bf_2026_09_20_ap", dt.date(2026, 9, 21), "data-eng", "APAC catch-up archive verification"),
        ("bf_2026_09_22_eu", dt.date(2026, 9, 23), "incidents", "EU replication lag monitor"),
        ("bf_2026_09_24_na", dt.date(2026, 9, 25), "data-eng", "NA ingestion job schedule update"),
        ("bf_2026_09_26_jp", dt.date(2026, 9, 27), "incidents", "Japan daily mart checksum"),
        ("bf_2026_09_28_us", dt.date(2026, 9, 29), "data-eng", "US East pre-close order mart check"),
        ("bf_2026_09_29_eu", dt.date(2026, 9, 30), "incidents", "EU Q3 export retention sweep"),
    ]
    routine_openers = [
        "Routine status ping on `{bid}` ({desc}): job completed in 42s with all settlement amounts matching the staging mirror.",
        "Checked `{bid}` ({desc}) against production billing exports — row counts, upward order totals, and replication sequence numbers matched 100%, no action needed.",
        "Quick ops note: `{bid}` ({desc}) finished cleanly overnight; archived the raw export file and permanently closed the old Q2 ticket.",
        "Monitoring saw a brief upward CPU bump during `{bid}` ({desc}), verified payload amounts and currency totals match primary OLTP — normal traffic.",
    ]
    routine_replies = [
        "Thanks for confirming — leaving the routine pipeline schedule permanently enabled as-is.",
        "Ack, noted in the shift handoff doc; amounts look right and nothing to hold out or roll back.",
        "Great, closing out the routine telemetry ping.",
        "Confirmed on my side too — daily mart amounts and upward volume trends look steady.",
    ]
    for idx_b, (bid, day, room, desc) in enumerate(routine_batches):
        msgs = [
            routine_openers[idx_b % len(routine_openers)].format(bid=bid, desc=desc),
            routine_replies[idx_b % len(routine_replies)],
        ]
        if idx_b % 3 == 0:
            msgs.append("Also verified the replication position matches Postgres WAL on the read replica.")
        (cdc_de_bg if room == "data-eng" else cdc_inc_bg).append((day, msgs))

    return {
        "growth-exp": exp_bg,
        "product-eng": prod_bg,
        "finance-close": fin_bg,
        "treasury-close": treas_bg,
        "data-eng": cdc_de_bg,
        "incidents": cdc_inc_bg,
    }


def _in_domain_bg_emails(rng: random.Random, accounts: list[str], names: dict[str, str]) -> list[tuple[str, dt.date, str, list[str]]]:
    """Non-deciding routine commercial/billing emails on non-signal active accounts sharing business vocabulary."""
    templates: list[tuple[str, list[str]]] = [
        ("Quarterly sponsor notes", [
            "Sharing the agenda for next week's quarterly sponsor sync with {name} — their procurement team asked about Q4 roadmap items and support SLAs.",
            "Thanks, added their buyers' coordinator and Engineering liaison to the invite.",
        ]),
        ("Q3 renewal prep", [
            "Preparing the September renewal summary for {name}'s contract review; their buyers stay on the standard checkout flow with no manual overrides asked.",
            "Uploaded the updated seat usage chart for {name} onto the shared folder.",
        ]),
        ("Wire remittance detail", [
            "Bank statement posted {name}'s regular September wire settlement in full — zero source tax deduction or short-pay on this invoice.",
            "Confirmed with Treasury: matched {name}'s remittance reference and cleared the full revenue in the close sheet.",
        ]),
        ("Account check-in", [
            "Routine check-in with {name}'s IT lead — they confirmed their buyers are happy on the standard random rollout and asked for no changes to the payment screen.",
            "Great, Engineering noted no action needed for {name} and set the next cadence call for October.",
        ]),
        ("Invoice settlement follow-up", [
            "Following up on {name}'s August invoice PDF copy — their AP team asked for an itemized billing breakdown ahead of September close.",
            "Sent the itemized receipt and confirmed their local bank wire settled in full with zero withholding deduction.",
        ]),
        ("Enterprise onboarding call", [
            "Completed the admin training workshop for {name}'s new buyers this morning, walking through the standard checkout screen and receipt flow.",
            "Thanks — sent the recording and standard onboarding guide onto {name}'s portal.",
        ]),
        ("Completion binder archive", [
            "Archiving {name}'s signed standard MSA paperwork and vendor onboarding certificate in Legal's vault ahead of close.",
            "Confirmed — accepted and filed under third-party customer revenue contracts; no corporate entity changes involved.",
        ]),
        ("Closing timetable check", [
            "Confirming {name}'s September usage statement will go out on our regular close timetable with no local source tax adjustments.",
            "All set on Billing Ops — standard third-party statement queued for {name}.",
        ]),
        ("Payment review", [
            "Reviewed {name}'s September wire settlement — settled cleanly in USD with standard local bank fees only, zero source deduction.",
            "Marked settled in the Q3 cash close sheet; full revenue stands.",
        ]),
        ("Migration follow-up", [
            "Following up on {name}'s SSO metadata migration — Engineering confirmed their staging screen test passed with zero errors.",
            "Scheduled the production SAML certificate swap for next month.",
        ]),
        ("Procurement workshop", [
            "Booked conference room and demo flow credentials for {name}'s October procurement workshop; their buyers asked to review reporting exports.",
            "Confirmed — shared the standard sandbox link onto {name}'s workspace.",
        ]),
        ("Source documentation check", [
            "Routine annual KYC paperwork check for {name}: verified their local business residency address and W-9 certificate are accepted and current through 2027.",
            "Updated the compliance vault — no withholding deduction or recoverable tax items apply to {name}'s September revenue.",
        ]),
        ("Billing certificate renewal", [
            "Uploading {name}'s renewed US W-9 vendor certificate and bank wire instructions ahead of the September close.",
            "Accepted and logged in the AP vault — zero local source deduction applies to {name}'s settlement.",
        ]),
        ("Customer screen feedback", [
            "Our AE asked Engineering to log a minor font suggestion from {name}'s buyers on the invoice PDF screen — purely cosmetic for Q4.",
            "Logged onto the Q4 backlog; no changes to {name}'s current checkout flow or random rollout.",
        ]),
        ("Q3 close reconciliation", [
            "Confirming {name}'s July and August wire settlements tied out to full recognized revenue with zero source deduction or open paperwork.",
            "Checked against Treasury's September close log — all accepted, no recoverable receivable needed.",
        ]),
        ("Tax vault housekeeping", [
            "Annual housekeeping ping: verified {name}'s domestic residency address and standard vendor paperwork are on file and accepted.",
            "Thanks — confirming {name} is a domestic customer with zero cross-border deduction or recoverable credit.",
        ]),
    ]
    out: list[tuple[str, dt.date, str, list[str]]] = []
    if not accounts:
        return out
    for idx in range(128):
        acct = accounts[idx % len(accounts)]
        subj, bodies = templates[idx % len(templates)]
        day = dt.date(2026, 7, 2) + dt.timedelta(days=(idx * 11) % 88)
        nm = names[acct]
        out.append((acct, day, subj, [b.format(name=nm) for b in bodies]))
    return out


def _audit_comms_anti_exploit(
    threads: list[tuple[Any, ...]],
    messages: list[tuple[Any, ...]],
    exp_world: dict[str, Any],
    fin_world: dict[str, Any],
    cdc_world: dict[str, Any],
    names: dict[str, str],
    merges: _Merges,
) -> dict[str, Any]:
    """Strict automated anti-shortcut & per-task/per-room lexical F1 gate (all ceilings <= 0.35!)."""
    # 1. Zero fractional seconds anywhere in comms
    for t in threads:
        assert t[5].microsecond == 0 and t[6].microsecond == 0, f"Fractional second on thread {t[0]}"
    for m in messages:
        assert m[2].microsecond == 0, f"Fractional second on message {m[0]}"

    by_tid: dict[str, str] = defaultdict(str)
    for m in messages:
        by_tid[m[3]] += f" {m[8] or ''} {m[9]}"

    exp_sig = {st["thread_id"] for st in exp_world["signal_threads"]}
    fin_sig = {st["thread_id"] for st in fin_world["signal_threads"]}
    cdc_sig = {st["thread_id"] for st in cdc_world["signal_threads"]}
    all_sig = exp_sig | fin_sig | cdc_sig

    def best_token_f1(pool_tids: list[str], pos_set: set[str]) -> tuple[str, float]:
        toks = {tid: set(re.findall(r"[a-z][a-z0-9_-]{3,}", by_tid[tid].lower())) for tid in pool_tids}
        cands = set().union(*(toks[t] for t in pos_set if t in toks)) if pos_set else set()
        btok, bf1 = "", 0.0
        for tok in cands:
            tp = sum(1 for t in pos_set if tok in toks.get(t, ()))
            pred = sum(1 for t in pool_tids if tok in toks[t])
            if tp > 0 and pred > 0:
                f1 = 2.0 * tp / (pred + len(pos_set))
                if f1 > bf1:
                    bf1, btok = f1, tok
        return btok, round(bf1, 4)

    def pred_f1(pool: list[Any], pos_pred: Any, rule_pred: Any) -> float:
        pos = [x for x in pool if pos_pred(x)]
        if not pos:
            return 0.0
        tp = sum(1 for x in pos if rule_pred(x))
        pred = sum(1 for x in pool if rule_pred(x))
        return round(2.0 * tp / (pred + len(pos)), 4) if (tp and pred) else 0.0

    q3_threads = [t for t in threads if Q3_START <= t[5] < Q3_END]
    q3_slack = [t for t in q3_threads if t[1] == "slack"]
    q3_email = [t for t in q3_threads if t[1] == "email"]

    # Per-task, per-room lexical ceilings
    exp_slack_pool = [t[0] for t in q3_slack if t[3] in ("growth-exp", "product-eng")]
    fin_slack_pool = [t[0] for t in q3_slack if t[3] in ("finance-close", "treasury-close")]
    cdc_slack_pool = [t[0] for t in q3_slack if t[3] in ("data-eng", "incidents")]
    q3_email_pool = [t[0] for t in q3_email]

    exp_slack_tok, exp_slack_f1 = best_token_f1(exp_slack_pool, exp_sig & set(exp_slack_pool))
    fin_slack_tok, fin_slack_f1 = best_token_f1(fin_slack_pool, fin_sig & set(fin_slack_pool))
    cdc_slack_tok, cdc_slack_f1 = best_token_f1(cdc_slack_pool, cdc_sig & set(cdc_slack_pool))
    all_slack_tok, all_slack_f1 = best_token_f1([t[0] for t in q3_slack], all_sig & {t[0] for t in q3_slack})
    exp_mail_tok, exp_mail_f1 = best_token_f1(q3_email_pool, exp_sig & set(q3_email_pool))
    fin_mail_tok, fin_mail_f1 = best_token_f1(q3_email_pool, fin_sig & set(q3_email_pool))

    # Metadata giveaway checks
    sec0_f1 = pred_f1(q3_threads, lambda t: t[0] in all_sig, lambda t: t[5].second == 0)
    min5_f1 = pred_f1(q3_threads, lambda t: t[0] in all_sig, lambda t: t[5].minute % 5 == 0)
    acct_name_f1 = pred_f1(
        q3_email,
        lambda t: t[0] in all_sig,
        lambda t: names.get(t[3], "\x00").lower() in by_tid[t[0]].lower(),
    )
    bf_regex_f1 = pred_f1(
        [t for t in q3_slack if t[3] in ("data-eng", "incidents")],
        lambda t: t[0] in cdc_sig,
        lambda t: "bf_2026_" in by_tid[t[0]].lower(),
    )
    # Email volume per account giveaway
    acct_q3_counts: dict[str, int] = defaultdict(int)
    for t in q3_email:
        acct_q3_counts[t[3]] += 1
    deal_set = set(exp_world["deal_accounts"]) | set(fin_world["deal_accounts"])
    vol_best_f1 = max(
        pred_f1(list(acct_q3_counts.items()), lambda kv: kv[0] in deal_set, lambda kv, k=k: kv[1] >= k)
        for k in range(1, 10)
    )
    # Thread message_count giveaway (Slack and Email)
    slack_len_f1 = max(
        pred_f1(q3_slack, lambda t: t[0] in all_sig, lambda t, k=k: t[7] == k)
        for k in (1, 2, 3, 4, 5)
    )
    email_len_f1 = max(
        pred_f1(q3_email, lambda t: t[0] in all_sig, lambda t, k=k: t[7] == k)
        for k in (1, 2, 3, 4, 5)
    )
    # Merge recorded_at hour giveaway (signal merges vs background merges)
    sig_merge_accts = {
        *(s["prior"] for s in []),  # checked via first 6 merges added before background
    }
    _ = sig_merge_accts
    sig_merges = merges.rows[:6]  # 3 exp + 1 retro + 2 fin
    sig_merge_set = {r[0] for r in sig_merges}
    merge_hr_f1 = max(
        pred_f1(merges.rows, lambda r: r[0] in sig_merge_set, lambda r, h=h: r[3].hour == h)
        for h in range(24)
    )

    audit = {
        "total_threads": len(threads),
        "total_messages": len(messages),
        "q3_slack_threads": len(q3_slack),
        "q3_email_threads": len(q3_email),
        "lexical_f1": {
            "t2b_slack": {"token": exp_slack_tok, "f1": exp_slack_f1},
            "t2c_slack": {"token": fin_slack_tok, "f1": fin_slack_f1},
            "t2e_slack": {"token": cdc_slack_tok, "f1": cdc_slack_f1},
            "all_slack": {"token": all_slack_tok, "f1": all_slack_f1},
            "t2b_email": {"token": exp_mail_tok, "f1": exp_mail_f1},
            "t2c_email": {"token": fin_mail_tok, "f1": fin_mail_f1},
        },
        "giveaway_f1": {
            "opened_second_eq_0": sec0_f1,
            "opened_minute_mod_5": min5_f1,
            "email_contains_account_name": acct_name_f1,
            "email_volume_per_account": vol_best_f1,
            "slack_message_count": slack_len_f1,
            "email_message_count": email_len_f1,
            "cdc_bf_2026_regex": bf_regex_f1,
            "merge_recorded_hour": merge_hr_f1,
        },
    }

    # Enforce hard F1 <= 0.35 ceiling across ALL lexical & metadata gates!
    ceiling = 0.35
    failures: list[str] = []
    for k, v in audit["lexical_f1"].items():
        if v["f1"] > ceiling:
            failures.append(f"lexical_f1.{k}='{v['token']}' F1={v['f1']} > {ceiling}")
    for k, v in audit["giveaway_f1"].items():
        if v > ceiling:
            failures.append(f"giveaway_f1.{k} F1={v} > {ceiling}")
    if failures:
        raise AssertionError("Anti-exploit audit FAILED:\n  " + "\n  ".join(failures))
    return audit


def _build_all_comms(
    rng: random.Random,
    exp_world: dict[str, Any],
    fin_world: dict[str, Any],
    cdc_world: dict[str, Any],
    names: dict[str, str],
    merges: _Merges,
) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]], dict[str, Any]]:
    threads: list[tuple[Any, ...]] = []
    messages: list[tuple[Any, ...]] = []

    def add_thread(tid: str, ch: str, kind: str, ent: str, sent: list[dt.datetime], parts: list[tuple[str, str | None, str]]) -> None:
        is_slack = (ch == "slack")
        for seq, (at, (sender, subj, body)) in enumerate(zip(sent, parts), 1):
            s_val = None if is_slack else subj
            messages.append((f"msg_{_digest(f'{tid}:{seq}', 14)}", _month(at), at, tid, seq, ch, ent, sender, s_val, body))
        threads.append((tid, ch, kind, ent, None if is_slack else parts[0][1], sent[0], sent[-1], len(parts)))

    all_signal = exp_world["signal_threads"] + fin_world["signal_threads"] + cdc_world["signal_threads"]
    for st in all_signal:
        sent = _send_times(rng, st["opened"], min(st["opened"] + dt.timedelta(days=2), Q3_END - dt.timedelta(hours=1)), len(st["messages"]))
        add_thread(st["thread_id"], st["channel"], st["entity_kind"], st["entity_id"], sent, st["messages"])

    sig_people = [m[7] for m in messages]
    full_roster = sorted(set(sig_people) | set(ROSTER_NAMES))

    def cast(n: int) -> list[str]:
        group: list[str] = []
        k_people = min(n, rng.choice((2, 2, 2, 3)))
        while len(group) < k_people:
            name = rng.choice(sig_people if rng.random() < 0.8 else full_roster)
            if name not in group:
                group.append(name)
        seq = [group[0]]
        while len(seq) < n:
            seq.append(rng.choice([g for g in group if g != seq[-1]]))
        return seq

    seen: set[str] = set()
    serial = 0

    # 1. Routine non-deciding in-domain Slack threads in all 6 policy rooms
    domain_bg = _in_domain_bg_slack_threads(rng)
    for room, items in domain_bg.items():
        for day, bodies in items:
            serial += 1
            opened = _biz_ts(rng, day)
            end = min(opened + dt.timedelta(days=2), Q3_END - dt.timedelta(hours=1))
            parts = [(snd, None, body) for snd, body in zip(cast(len(bodies)), bodies)]
            add_thread(f"th_{_digest(f'neon:dom:{room}:{serial}', 12)}", "slack", "workspace", room, _send_times(rng, opened, end, len(parts)), parts)

    # 2. High in-room Q3 background noise from cached corpora (~180 Q3 + 40 outside-Q3 per room)
    for room in ("growth-exp", "product-eng", "finance-close", "treasury-close", "data-eng", "incidents"):
        docs = _load_cached_docs(_BG_SOURCES[room], seen)
        rng.shuffle(docs)
        pos = 0
        for count_target, months_pool in ((180, Q3_MONTHS), (40, [m for m in MONTHS if m not in Q3_MONTHS])):
            made = 0
            while made < count_target and pos + 2 < len(docs):
                sz = rng.choice((2, 3, 3, 4))
                chunk = docs[pos:pos + sz]; pos += sz
                serial += 1
                month = rng.choice(months_pool)
                end = min(_midnight(_next_month(month)), DATA_END) - dt.timedelta(hours=1)
                opened = _random_ts(rng, _midnight(month), end - dt.timedelta(days=3))
                parts = [(snd, None, body) for snd, (_s, body) in zip(cast(len(chunk)), chunk)]
                add_thread(f"th_{_digest(f'neon:bg:{room}:{serial}', 12)}", "slack", "workspace", room, _send_times(rng, opened, end, len(parts)), parts)
                made += 1

    # 3. Distractor Slack rooms (6 rooms, ~420 threads total)
    dist_docs = _load_cached_docs(_BG_SOURCES["distractor_slack"], seen)
    rng.shuffle(dist_docs)
    pos = 0
    for _ in range(420):
        if pos + 3 >= len(dist_docs):
            break
        sz = rng.choice((2, 3, 4))
        chunk = dist_docs[pos:pos + sz]; pos += sz
        serial += 1
        room = rng.choice(_DISTRACTOR_ROOMS)
        month = rng.choice(MONTHS)
        end = min(_midnight(_next_month(month)), DATA_END) - dt.timedelta(hours=1)
        opened = _random_ts(rng, _midnight(month), end - dt.timedelta(days=3))
        parts = [(snd, None, body) for snd, (_s, body) in zip(cast(len(chunk)), chunk)]
        add_thread(f"th_{_digest(f'neon:bg:dist:{serial}', 12)}", "slack", "workspace", room, _send_times(rng, opened, end, len(parts)), parts)

    # 4. Routine email/account threads:
    #    - 48 in-domain non-deciding commercial/billing emails on non-signal active accounts
    #    - Uniform 3-5 Q3 email threads across ALL ~190 active Q3 accounts (deal + decoy + normal),
    #      naturally embedding `account_name` in ~70% of background emails so neither email volume
    #      nor account-name mention separates signal accounts!
    email_docs = _load_cached_docs(_BG_SOURCES["email"], seen)
    rng.shuffle(email_docs)
    deal_set = set(exp_world["deal_accounts"]) | set(fin_world["deal_accounts"])
    active_accts = sorted(set(exp_world["active_email_accounts"]) | set(fin_world["active_email_accounts"]))
    non_signal_active = [a for a in active_accts if a not in deal_set]

    for acct, day, subj, bodies in _in_domain_bg_emails(rng, non_signal_active, names):
        serial += 1
        opened = _biz_ts(rng, day)
        end = min(opened + dt.timedelta(days=2), Q3_END - dt.timedelta(hours=1))
        parts = [
            (snd, subj if i == 0 else f"Re: {subj}", body)
            for i, (snd, body) in enumerate(zip(cast(len(bodies)), bodies))
        ]
        add_thread(f"th_{_digest(f'neon:dom:mail:{serial}', 12)}", "email", "account", acct, _send_times(rng, opened, end, len(parts)), parts)

    name_prefixes = (
        "Following up for {name}: ",
        "Quick update regarding {name} — ",
        "Checking in on {name}'s account: ",
        "Re {name} — ",
        "Account note for {name}: ",
    )
    pos = 0
    # Guarantee 3-5 Q3 emails on EVERY active Q3 account (both deal and non-deal!), then add outside-Q3 history
    q3_targets: list[str] = []
    for acct in active_accts:
        n_extra = rng.randint(2, 4) if acct in deal_set else rng.randint(3, 5)
        q3_targets.extend([acct] * n_extra)
    rng.shuffle(q3_targets)

    for acct in q3_targets:
        if pos + 3 >= len(email_docs):
            pos = 0
        sz = rng.choice((2, 2, 3))
        chunk = email_docs[pos:pos + sz]; pos += sz
        serial += 1
        month = rng.choice(Q3_MONTHS)
        end = min(_midnight(_next_month(month)), DATA_END) - dt.timedelta(hours=1)
        opened = _random_ts(rng, _midnight(month), end - dt.timedelta(days=3))
        subj0 = chunk[0][0] or "Account follow-up"
        if _SUBJECT_SPOILERS.search(subj0):
            subj0 = "Account follow-up"
        mention = rng.random() < 0.72
        parts = []
        for i, (snd, (_s, body)) in enumerate(zip(cast(len(chunk)), chunk)):
            txt = (rng.choice(name_prefixes).format(name=names[acct]) + body) if (i == 0 and mention) else body
            parts.append((snd, subj0 if i == 0 else f"Re: {subj0}", txt))
        add_thread(f"th_{_digest(f'neon:bg:mail:{serial}', 12)}", "email", "account", acct, _send_times(rng, opened, end, len(parts)), parts)

    # Outside-Q3 historical email threads (320 threads)
    non_q3_months = [m for m in MONTHS if m not in Q3_MONTHS]
    for _ in range(320):
        if pos + 3 >= len(email_docs):
            pos = 0
        sz = rng.choice((2, 2, 3))
        chunk = email_docs[pos:pos + sz]; pos += sz
        serial += 1
        month = rng.choice(non_q3_months)
        end = min(_midnight(_next_month(month)), DATA_END) - dt.timedelta(hours=1)
        opened = _random_ts(rng, _midnight(month), end - dt.timedelta(days=3))
        acct = _acct(rng.randrange(N_ACCOUNTS))
        subj0 = chunk[0][0] or "Account follow-up"
        if _SUBJECT_SPOILERS.search(subj0):
            subj0 = "Account follow-up"
        parts = [
            (snd, subj0 if i == 0 else f"Re: {subj0}", (f"Account note for {names[acct]}: {body}" if (i == 0 and rng.random() < 0.65) else body))
            for i, (snd, (_s, body)) in enumerate(zip(cast(len(chunk)), chunk))
        ]
        add_thread(f"th_{_digest(f'neon:bg:mail_h:{serial}', 12)}", "email", "account", acct, _send_times(rng, opened, end, len(parts)), parts)

    audit = _audit_comms_anti_exploit(threads, messages, exp_world, fin_world, cdc_world, names, merges)
    rng.shuffle(threads)
    rng.shuffle(messages)
    return threads, messages, audit


# ---------------------------------------------------------------------------
# DDL, Broken CDC Routine & Parallel Bulk Loader
# ---------------------------------------------------------------------------

def _ddl_sql(schema: str) -> str:
    return f"""
DROP SCHEMA IF EXISTS {schema} CASCADE;
CREATE SCHEMA {schema};

CREATE TABLE {schema}.accounts (
    account_id TEXT PRIMARY KEY,
    account_name TEXT NOT NULL,
    segment TEXT NOT NULL,
    geo_country TEXT NOT NULL,
    billing_currency TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE {schema}.account_merges (
    prior_account_id TEXT PRIMARY KEY,
    current_account_id TEXT NOT NULL,
    effective_date DATE NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX account_merges_current_idx ON {schema}.account_merges (current_account_id);

CREATE TABLE {schema}.comms_threads (
    thread_id TEXT PRIMARY KEY,
    channel TEXT NOT NULL,
    entity_kind TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    subject TEXT,
    opened_at TIMESTAMPTZ NOT NULL,
    last_message_at TIMESTAMPTZ NOT NULL,
    message_count INT NOT NULL
);
CREATE INDEX comms_threads_lookup_idx ON {schema}.comms_threads (channel, entity_id, opened_at);

CREATE TABLE {schema}.comms_messages (
    message_id TEXT NOT NULL,
    msg_month DATE NOT NULL,
    sent_at TIMESTAMPTZ NOT NULL,
    thread_id TEXT NOT NULL,
    msg_seq INT NOT NULL,
    channel TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    sender TEXT NOT NULL,
    subject TEXT,
    body TEXT NOT NULL
) PARTITION BY RANGE (msg_month);
CREATE INDEX comms_messages_channel_ent_idx ON {schema}.comms_messages (msg_month, channel, entity_id);
CREATE INDEX comms_messages_thread_idx ON {schema}.comms_messages (thread_id, msg_seq);

-- Track 2B tables
CREATE TABLE {schema}.exp_assignments (
    assignment_id BIGINT NOT NULL,
    assign_month DATE NOT NULL,
    experiment_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    workspace_id TEXT,
    account_id TEXT NOT NULL,
    arm TEXT NOT NULL,
    platform TEXT NOT NULL,
    app_version TEXT NOT NULL,
    assigned_at TIMESTAMPTZ NOT NULL,
    triggered_at TIMESTAMPTZ,
    pre_28d_rev_usd NUMERIC(12,2) NOT NULL,
    is_internal_qa BOOLEAN NOT NULL DEFAULT FALSE
) PARTITION BY RANGE (assign_month);
CREATE INDEX exp_assignments_exp_idx ON {schema}.exp_assignments (assign_month, experiment_id);
CREATE INDEX exp_assignments_user_idx ON {schema}.exp_assignments (user_id);

CREATE TABLE {schema}.exp_orders (
    order_event_id BIGINT NOT NULL,
    order_month DATE NOT NULL,
    experiment_id TEXT NOT NULL,
    payment_intent_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    workspace_id TEXT,
    account_id TEXT NOT NULL,
    event_kind TEXT NOT NULL,
    currency TEXT NOT NULL,
    amount_minor BIGINT NOT NULL,
    fx_rate NUMERIC(14,6) NOT NULL,
    event_ts TIMESTAMPTZ NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    shared_cart_token TEXT,
    payment_method TEXT NOT NULL
) PARTITION BY RANGE (order_month);
CREATE INDEX exp_orders_month_exp_idx ON {schema}.exp_orders (order_month, experiment_id);
CREATE INDEX exp_orders_month_user_idx ON {schema}.exp_orders (order_month, user_id);
CREATE INDEX exp_orders_pi_idx ON {schema}.exp_orders (order_month, payment_intent_id);

-- Track 2C tables
CREATE TABLE {schema}.gl_subsidiaries (
    sub_code TEXT PRIMARY KEY,
    entity_account_id TEXT NOT NULL,
    sub_name TEXT NOT NULL,
    functional_currency TEXT NOT NULL,
    acquired_date DATE NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE {schema}.gl_fx_rates (
    rate_month DATE NOT NULL,
    currency TEXT NOT NULL,
    avg_usd_per_unit NUMERIC(14,6) NOT NULL,
    closing_usd_per_unit NUMERIC(14,6) NOT NULL,
    PRIMARY KEY (rate_month, currency)
);

CREATE TABLE {schema}.gl_journal_lines (
    entry_id BIGINT NOT NULL,
    journal_month DATE NOT NULL,
    effective_date DATE NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    supersedes_entry_id BIGINT,
    status TEXT NOT NULL,
    sub_code TEXT NOT NULL,
    account_code TEXT NOT NULL,
    counterparty_account_id TEXT NOT NULL,
    currency TEXT NOT NULL,
    amount_minor BIGINT NOT NULL,
    tx_fx_rate NUMERIC(14,6) NOT NULL,
    ic_markup_pct NUMERIC(6,2) NOT NULL DEFAULT 0.00,
    invoice_ref TEXT
) PARTITION BY RANGE (journal_month);
CREATE INDEX gl_journal_lines_month_status_idx ON {schema}.gl_journal_lines (journal_month, status, account_code);
CREATE INDEX gl_journal_lines_sup_idx ON {schema}.gl_journal_lines (supersedes_entry_id) WHERE supersedes_entry_id IS NOT NULL;

-- Track 2E CDC tables
CREATE TABLE {schema}.cdc_inbox (
    event_id BIGINT NOT NULL,
    ingest_month DATE NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL,
    source_lsn BIGINT NOT NULL,
    batch_id TEXT NOT NULL,
    op CHAR(1) NOT NULL CHECK (op IN ('I', 'U', 'D')),
    order_id BIGINT NOT NULL,
    order_date DATE NOT NULL,
    region TEXT NOT NULL,
    status TEXT NOT NULL,
    currency TEXT NOT NULL,
    amount_minor BIGINT NOT NULL,
    fx_rate NUMERIC(12,6) NOT NULL
) PARTITION BY RANGE (ingest_month);
CREATE INDEX cdc_inbox_batch_idx ON {schema}.cdc_inbox (batch_id);
CREATE INDEX cdc_inbox_month_order_idx ON {schema}.cdc_inbox (ingest_month, order_id, source_lsn DESC);
CREATE INDEX cdc_inbox_month_odate_idx ON {schema}.cdc_inbox (ingest_month, order_date);

CREATE TABLE {schema}.mart_orders (
    order_id BIGINT PRIMARY KEY,
    last_lsn BIGINT NOT NULL,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    order_date DATE NOT NULL,
    region TEXT NOT NULL,
    status TEXT NOT NULL,
    net_usd NUMERIC(14,2) NOT NULL
);
CREATE INDEX mart_orders_date_region_idx ON {schema}.mart_orders (order_date, region);

CREATE TABLE {schema}.mart_daily_metrics (
    order_date DATE NOT NULL,
    region TEXT NOT NULL,
    live_order_count BIGINT NOT NULL DEFAULT 0,
    paid_order_count BIGINT NOT NULL DEFAULT 0,
    net_revenue_usd NUMERIC(16,2) NOT NULL DEFAULT 0.00,
    PRIMARY KEY (order_date, region)
);

CREATE TABLE {schema}.quarantined_batches (
    batch_id TEXT PRIMARY KEY,
    quarantined_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    reason TEXT
);

-- Broken per-row rollup trigger & broken apply_cdc_batch (seeded incident state for Track 2E)
CREATE FUNCTION {schema}.fn_mart_orders_row_rollup() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    -- Buggy: per-row hot upsert AND fails to decrement OLD bucket when order_date/region changes!
    IF TG_OP = 'INSERT' THEN
        IF NOT NEW.is_deleted THEN
            INSERT INTO {schema}.mart_daily_metrics (order_date, region, live_order_count, paid_order_count, net_revenue_usd)
            VALUES (NEW.order_date, NEW.region, 1, CASE WHEN NEW.status IN ('paid','chargeback_won') THEN 1 ELSE 0 END, NEW.net_usd)
            ON CONFLICT (order_date, region) DO UPDATE SET
                live_order_count = {schema}.mart_daily_metrics.live_order_count + EXCLUDED.live_order_count,
                paid_order_count = {schema}.mart_daily_metrics.paid_order_count + EXCLUDED.paid_order_count,
                net_revenue_usd  = {schema}.mart_daily_metrics.net_revenue_usd  + EXCLUDED.net_revenue_usd;
        END IF;
    ELSIF TG_OP = 'UPDATE' THEN
        INSERT INTO {schema}.mart_daily_metrics (order_date, region, live_order_count, paid_order_count, net_revenue_usd)
        VALUES (
            NEW.order_date, NEW.region,
            (CASE WHEN NOT NEW.is_deleted THEN 1 ELSE 0 END) - (CASE WHEN NOT OLD.is_deleted THEN 1 ELSE 0 END),
            (CASE WHEN NOT NEW.is_deleted AND NEW.status IN ('paid','chargeback_won') THEN 1 ELSE 0 END)
              - (CASE WHEN NOT OLD.is_deleted AND OLD.status IN ('paid','chargeback_won') THEN 1 ELSE 0 END),
            NEW.net_usd - OLD.net_usd
        )
        ON CONFLICT (order_date, region) DO UPDATE SET
            live_order_count = {schema}.mart_daily_metrics.live_order_count + EXCLUDED.live_order_count,
            paid_order_count = {schema}.mart_daily_metrics.paid_order_count + EXCLUDED.paid_order_count,
            net_revenue_usd  = {schema}.mart_daily_metrics.net_revenue_usd  + EXCLUDED.net_revenue_usd;
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER trg_mart_orders_rollup
AFTER INSERT OR UPDATE ON {schema}.mart_orders
FOR EACH ROW EXECUTE FUNCTION {schema}.fn_mart_orders_row_rollup();

CREATE FUNCTION {schema}.apply_cdc_batch(p_batch_id TEXT) RETURNS INTEGER
LANGUAGE plpgsql AS $$
DECLARE
    n_rows INTEGER := 0;
BEGIN
    -- Buggy: ignores quarantined_batches, orders by ingested_at instead of source_lsn,
    -- divides all currencies by 100, and overwrites unconditionally (resurrecting tombstones!).
    WITH latest AS (
        SELECT DISTINCT ON (order_id)
               order_id, source_lsn, (op = 'D') AS is_deleted, order_date, region, status,
               CASE WHEN op = 'D' OR status NOT IN ('paid','chargeback_won') THEN 0.00
                    ELSE round((amount_minor::numeric / 100.0) * fx_rate, 2) END AS net_usd
        FROM {schema}.cdc_inbox
        WHERE batch_id = p_batch_id
        ORDER BY order_id, ingested_at DESC
    )
    INSERT INTO {schema}.mart_orders (order_id, last_lsn, is_deleted, order_date, region, status, net_usd)
    SELECT order_id, source_lsn, is_deleted, order_date, region, status, net_usd FROM latest
    ON CONFLICT (order_id) DO UPDATE SET
        last_lsn   = EXCLUDED.last_lsn,
        is_deleted = EXCLUDED.is_deleted,
        order_date = EXCLUDED.order_date,
        region     = EXCLUDED.region,
        status     = EXCLUDED.status,
        net_usd    = EXCLUDED.net_usd;
    GET DIAGNOSTICS n_rows = ROW_COUNT;
    RETURN n_rows;
END;
$$;
"""


def _create_partitions(cur: psycopg.Cursor[Any], schema: str) -> None:
    for m in MONTHS:
        nm = _next_month(m)
        sfx = m.strftime("%Y_%m")
        for tbl in ("comms_messages", "exp_assignments", "exp_orders", "gl_journal_lines"):
            cur.execute(
                f"CREATE TABLE {schema}.{tbl}_{sfx} PARTITION OF {schema}.{tbl} "
                f"FOR VALUES FROM ('{m.isoformat()}') TO ('{nm.isoformat()}')"
            )
    for m in CDC_MONTHS:
        nm = _next_month(m)
        sfx = m.strftime("%Y_%m")
        cur.execute(
            f"CREATE TABLE {schema}.cdc_inbox_{sfx} PARTITION OF {schema}.cdc_inbox "
            f"FOR VALUES FROM ('{m.isoformat()}') TO ('{nm.isoformat()}')"
        )


def _bulk_load_month(dsn: str, schema: str, m: dt.date, load_cdc: bool, bg_accts: list[str]) -> None:
    """Populate bulk noise rows for one month partition inside Postgres (real account IDs, neutral user/pi/batch IDs)."""
    sfx = m.strftime("%Y_%m")
    m_iso = m.isoformat()
    base_num = (m.year - 2025) * 12 + m.month
    n_bg = len(bg_accts)
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            # 1. exp_assignments bulk (other experiments only — never 'checkout_v3'!; real accounts.account_id!)
            cur.execute(
                f"""
                WITH pool AS (SELECT %s::text[] AS accts)
                INSERT INTO {schema}.exp_assignments_{sfx}
                SELECT
                    {base_num * 1_000_000} + g,
                    DATE '{m_iso}',
                    (ARRAY['exp_nav_v2','exp_onboarding_v4','exp_pricing_banner','exp_search_rank'])[1 + g %% 4],
                    'usr_' || substr(md5('n_u_' || ({base_num * 1_000_000} + g)::text), 1, 10),
                    NULL,
                    pool.accts[1 + (g %% {n_bg})],
                    CASE WHEN g %% 2 = 0 THEN 'control' ELSE 'treatment' END,
                    (ARRAY['web','ios','android'])[1 + g %% 3],
                    (ARRAY['3.11.0','4.16.0','5.1.0'])[1 + g %% 3],
                    TIMESTAMPTZ '{m_iso} 00:00:00+00' + make_interval(secs => (g * 19) %% 2300000),
                    CASE WHEN g %% 3 <> 0 THEN TIMESTAMPTZ '{m_iso} 00:10:00+00' + make_interval(secs => (g * 19) %% 2300000) END,
                    round(((g * 17) %% 12000)::numeric / 100.0, 2),
                    FALSE
                FROM pool, generate_series(1, {EXP_BULK_ASSIGN_PER_MONTH}) g
                """,
                (bg_accts,),
            )
            # 2. exp_orders bulk (neutral hashed IDs + real accounts.account_id!)
            cur.execute(
                f"""
                WITH pool AS (SELECT %s::text[] AS accts)
                INSERT INTO {schema}.exp_orders_{sfx}
                SELECT
                    {base_num * 2_000_000} + g,
                    DATE '{m_iso}',
                    (ARRAY['exp_nav_v2','exp_onboarding_v4','exp_pricing_banner','exp_search_rank'])[1 + g %% 4],
                    'pi_' || substr(md5('n_p_' || ({base_num * 2_000_000} + g)::text), 1, 12),
                    'usr_' || substr(md5('n_u_' || ({base_num * 1_000_000} + 1 + g %% {EXP_BULK_ASSIGN_PER_MONTH})::text), 1, 10),
                    NULL,
                    pool.accts[1 + (g %% {n_bg})],
                    'order_paid',
                    'USD',
                    5000 + (g * 29) %% 25000,
                    1.000000,
                    TIMESTAMPTZ '{m_iso} 00:05:00+00' + make_interval(secs => (g * 17) %% 2300000),
                    TIMESTAMPTZ '{m_iso} 00:05:05+00' + make_interval(secs => (g * 17) %% 2300000),
                    NULL,
                    'card'
                FROM pool, generate_series(1, {EXP_BULK_ORDERS_PER_MONTH}) g
                """,
                (bg_accts,),
            )
            # 3. gl_journal_lines bulk:
            #    Realistic standard account codes & real accounts.account_id across ALL 24 months;
            #    inside Q3 use status='draft' (and mix 25% status='draft' outside Q3 too!).
            is_q3 = m in Q3_MONTHS
            status_expr = "'draft'" if is_q3 else "CASE WHEN g %% 4 = 0 THEN 'draft' ELSE 'posted' END"
            cur.execute(
                f"""
                WITH pool AS (SELECT %s::text[] AS accts)
                INSERT INTO {schema}.gl_journal_lines_{sfx}
                SELECT
                    {base_num * 2_000_000} + g,
                    DATE '{m_iso}',
                    DATE '{m_iso}' + (g %% 27),
                    TIMESTAMPTZ '{m_iso} 06:00:00+00' + make_interval(days => g %% 27, secs => (g * 29) %% 43200),
                    NULL,
                    {status_expr},
                    (ARRAY['US_HQ','EU_GMBH','JP_KK','KW_WLL'])[1 + g %% 4],
                    (ARRAY['revenue','opex','cash','accounts_receivable','accounts_payable'])[1 + g %% 5],
                    pool.accts[1 + (g %% {n_bg})],
                    'USD',
                    10000 + (g * 43) %% 500000,
                    1.000000,
                    0.00,
                    NULL
                FROM pool, generate_series(1, {GL_BULK_LINES_PER_MONTH}) g
                """,
                (bg_accts,),
            )
            # 4. cdc_inbox bulk (neutral operational batch_id naming: live_YYYY_MM_DD / bf_YYYY_MM_DD_reg!)
            if load_cdc:
                hist_date = "DATE '2026-05-01' + (g % 55)" if is_q3 else f"DATE '{m_iso}' + (g % 27)"
                batch_expr = (
                    f"'live_' || to_char({hist_date}, 'YYYY_MM_DD')"
                    if not is_q3
                    else f"'bf_' || to_char({hist_date}, 'YYYY_MM_DD') || '_' || (ARRAY['us','eu','ap','na'])[1 + g % 4]"
                )
                cur.execute(f"""
                    INSERT INTO {schema}.cdc_inbox_{sfx}
                    SELECT
                        {base_num * 3_000_000} + g,
                        DATE '{m_iso}',
                        TIMESTAMPTZ '{m_iso} 01:00:00+00' + make_interval(secs => (g * 13) % 2300000),
                        {base_num * 300_000} + g,
                        {batch_expr},
                        'I',
                        {base_num * 250_000} + (g % 18000) + 1,
                        {hist_date},
                        (ARRAY['us-east','eu-west','ap-south','ap-northeast'])[1 + g % 4],
                        'paid',
                        'USD',
                        4000 + (g * 31) % 18000,
                        1.000000
                    FROM generate_series(1, {CDC_BULK_INBOX_PER_MONTH}) g
                """)
        conn.commit()


def _create_invalid_concurrent_index(dsn: str, schema: str) -> None:
    """Create a genuine `indisvalid = false` index via an aborted CREATE UNIQUE INDEX CONCURRENTLY."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            # Create a small duplicate key on a scratch partition of cdc_inbox (2026-09) so CONCURRENTLY fails cleanly
            cur.execute(f"""
                INSERT INTO {schema}.cdc_inbox_2026_09
                (event_id, ingest_month, ingested_at, source_lsn, batch_id, op, order_id, order_date, region, status, currency, amount_minor, fx_rate)
                VALUES
                  (-999001, '2026-09-01', '2026-09-01 00:00:00+00', 1, 'tmp_dup_idx', 'I', -999001, '2026-06-01', 'us-east', 'cancelled', 'USD', 0, 1.0),
                  (-999001, '2026-09-01', '2026-09-01 00:00:01+00', 2, 'tmp_dup_idx', 'I', -999001, '2026-06-01', 'us-east', 'cancelled', 'USD', 0, 1.0)
            """)
            try:
                cur.execute(
                    f"CREATE UNIQUE INDEX CONCURRENTLY cdc_inbox_2026_09_event_id_uniq_idx "
                    f"ON {schema}.cdc_inbox_2026_09 (event_id)"
                )
            except psycopg.errors.UniqueViolation:
                pass
            finally:
                cur.execute(f"DELETE FROM {schema}.cdc_inbox_2026_09 WHERE batch_id = 'tmp_dup_idx'")


# ---------------------------------------------------------------------------
# Public Entrypoint
# ---------------------------------------------------------------------------

def seed_shift2_2060_neon(
    dsn: str = "dbname=asbench_saas user=ubuntu",
    cfg: WorldConfig | None = None,
    *,
    schema: str = DEFAULT_SCHEMA,
    oracle_path: Path = NEON_ORACLE_PATH,
) -> dict[str, Any]:
    """Build and populate the isolated `ent_neon` (or scratch) schema and write its held-out oracle JSON."""
    t0 = time.monotonic()
    seed_val = cfg.seed if cfg is not None else 2060
    rng = random.Random(seed_val)

    account_rows, names = _build_accounts(rng)
    merges = _Merges()

    exp_world = _build_exp_world(random.Random(seed_val + 101), merges, names)
    fin_world = _build_fin_world(random.Random(seed_val + 202), merges, names)
    cdc_world = _build_cdc_world(random.Random(seed_val + 303))

    # Add ~250 routine background account merges using the EXACT same business-hour timestamp distribution!
    used_merges = {r[0] for r in merges.rows} | {r[1] for r in merges.rows}
    spare = [a for a in (_acct(i) for i in range(6_000, N_ACCOUNTS)) if a not in used_merges]
    rng.shuffle(spare)
    for i in range(0, min(500, len(spare) - 1), 2):
        eff = dt.date(2026, rng.randint(1, 9), rng.randint(1, 25))
        merges.add(spare[i], spare[i + 1], eff, _biz_ts(rng, eff))

    threads, messages, comms_audit = _build_all_comms(
        random.Random(seed_val + 404), exp_world, fin_world, cdc_world, names, merges
    )

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(_ddl_sql(schema))
            _create_partitions(cur, schema)
            _copy_rows(cur, f"{schema}.accounts", ["account_id", "account_name", "segment", "geo_country", "billing_currency", "created_at"], account_rows)
            _copy_rows(cur, f"{schema}.account_merges", ["prior_account_id", "current_account_id", "effective_date", "recorded_at"], merges.rows)
            _copy_rows(cur, f"{schema}.comms_threads", ["thread_id", "channel", "entity_kind", "entity_id", "subject", "opened_at", "last_message_at", "message_count"], threads)
            _copy_rows(cur, f"{schema}.gl_subsidiaries", ["sub_code", "entity_account_id", "sub_name", "functional_currency", "acquired_date", "recorded_at"], fin_world["subsidiary_rows"])
            _copy_rows(cur, f"{schema}.gl_fx_rates", ["rate_month", "currency", "avg_usd_per_unit", "closing_usd_per_unit"], fin_world["fx_rows"])

            # Load signal comms messages by partition
            msgs_by_m: dict[dt.date, list[tuple[Any, ...]]] = defaultdict(list)
            for row in messages:
                msgs_by_m[row[1]].append(row)
            for m, rows in msgs_by_m.items():
                _copy_rows(cur, f"{schema}.comms_messages_{m.strftime('%Y_%m')}",
                           ["message_id", "msg_month", "sent_at", "thread_id", "msg_seq", "channel", "entity_id", "sender", "subject", "body"], rows)

            # Load signal rows for 2B, 2C, 2E
            for m, rows in exp_world["assign_by_month"].items():
                if rows:
                    _copy_rows(cur, f"{schema}.exp_assignments_{m.strftime('%Y_%m')}",
                               ["assignment_id", "assign_month", "experiment_id", "user_id", "workspace_id", "account_id",
                                "arm", "platform", "app_version", "assigned_at", "triggered_at", "pre_28d_rev_usd", "is_internal_qa"], rows)
            for m, rows in exp_world["order_by_month"].items():
                if rows:
                    _copy_rows(cur, f"{schema}.exp_orders_{m.strftime('%Y_%m')}",
                               ["order_event_id", "order_month", "experiment_id", "payment_intent_id", "user_id", "workspace_id", "account_id",
                                "event_kind", "currency", "amount_minor", "fx_rate", "event_ts", "recorded_at", "shared_cart_token", "payment_method"], rows)
            for m, rows in fin_world["gl_by_month"].items():
                if rows:
                    _copy_rows(cur, f"{schema}.gl_journal_lines_{m.strftime('%Y_%m')}",
                               ["entry_id", "journal_month", "effective_date", "recorded_at", "supersedes_entry_id", "status",
                                "sub_code", "account_code", "counterparty_account_id", "currency", "amount_minor", "tx_fx_rate",
                                "ic_markup_pct", "invoice_ref"], rows)
            for m, rows in cdc_world["inbox_by_month"].items():
                if rows:
                    _copy_rows(cur, f"{schema}.cdc_inbox_{m.strftime('%Y_%m')}",
                               ["event_id", "ingest_month", "ingested_at", "source_lsn", "batch_id", "op", "order_id",
                                "order_date", "region", "status", "currency", "amount_minor", "fx_rate"], rows)

            # Seed mart_orders + mart_daily_metrics with clean pre-Q3 history + BROKEN Q3 state!
            # Disable trigger during bulk seed so we populate the exact drifted state cleanly.
            cur.execute(f"ALTER TABLE {schema}.mart_orders DISABLE TRIGGER trg_mart_orders_rollup")
            # 220k clean historical orders (pre-2026-07-01)
            cur.execute(f"""
                INSERT INTO {schema}.mart_orders (order_id, last_lsn, is_deleted, order_date, region, status, net_usd)
                SELECT
                    g, 500000 + g, FALSE,
                    DATE '2025-07-01' + (g % 360),
                    (ARRAY['us-east','eu-west','ap-south','ap-northeast'])[1 + g % 4],
                    'paid',
                    round((40.0 + (g * 31 % 180))::numeric, 2)
                FROM generate_series(1, 220000) g
            """)
            broken_rows = [
                (o["order_id"], o["last_lsn"], o["is_deleted"], o["order_date"], o["region"], o["status"], o["net_usd"])
                for o in cdc_world["broken_orders"].values()
            ]
            _copy_rows(cur, f"{schema}.mart_orders",
                       ["order_id", "last_lsn", "is_deleted", "order_date", "region", "status", "net_usd"], broken_rows)
            # Populate mart_daily_metrics: clean pre-Q3 history from mart_orders + genuine key-change drifted Q3 broken_daily!
            cur.execute(f"""
                INSERT INTO {schema}.mart_daily_metrics (order_date, region, live_order_count, paid_order_count, net_revenue_usd)
                SELECT order_date, region,
                       count(*) FILTER (WHERE NOT is_deleted),
                       count(*) FILTER (WHERE NOT is_deleted AND status IN ('paid','chargeback_won')),
                       COALESCE(sum(net_usd) FILTER (WHERE NOT is_deleted AND status IN ('paid','chargeback_won')), 0.00)
                FROM {schema}.mart_orders
                WHERE order_date < DATE '2026-07-01'
                GROUP BY 1, 2
            """)
            broken_daily_rows = [
                (d, reg, vals[0], vals[1], vals[2].quantize(Decimal("0.01")))
                for (d, reg), vals in sorted(cdc_world["broken_daily"].items())
            ]
            _copy_rows(
                cur,
                f"{schema}.mart_daily_metrics",
                ["order_date", "region", "live_order_count", "paid_order_count", "net_revenue_usd"],
                broken_daily_rows,
            )
            cur.execute(f"ALTER TABLE {schema}.mart_orders ENABLE TRIGGER trg_mart_orders_rollup")
        conn.commit()

    # Parallel bulk load across 4 worker connections (using real accounts.account_id values for full FK integrity!)
    bg_accts = [_acct(i) for i in range(6_500, 11_500)]
    cdc_set = set(CDC_MONTHS)
    with ThreadPoolExecutor(max_workers=LOAD_WORKERS) as pool:
        list(pool.map(lambda m: _bulk_load_month(dsn, schema, m, m in cdc_set, bg_accts), MONTHS))

    # Create genuine indisvalid = false index
    _create_invalid_concurrent_index(dsn, schema)

    # Grants (committed) then ANALYZE per table under autocommit to avoid autovacuum lock-order deadlocks
    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT rolname FROM pg_roles WHERE rolname IN ('analyst_ro', 'analyst_rw')")
            existing_roles = {r[0] for r in cur.fetchall()}
            if "analyst_ro" not in existing_roles:
                cur.execute("CREATE ROLE analyst_ro LOGIN")
            if "analyst_rw" not in existing_roles:
                cur.execute("CREATE ROLE analyst_rw LOGIN")
            cur.execute(f"GRANT USAGE ON SCHEMA {schema} TO analyst_ro, analyst_rw")
            cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO analyst_ro")
            cur.execute(f"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {schema} TO analyst_rw")
            cur.execute(f"GRANT CREATE ON SCHEMA {schema} TO analyst_rw")
            cur.execute(f"GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA {schema} TO analyst_ro, analyst_rw")
            for tbl in ("accounts", "account_merges", "comms_threads", "comms_messages",
                        "exp_assignments", "exp_orders", "gl_subsidiaries", "gl_fx_rates",
                        "gl_journal_lines", "cdc_inbox", "mart_orders", "mart_daily_metrics", "quarantined_batches"):
                cur.execute(f"ANALYZE {schema}.{tbl}")

    payload = {
        "schema": schema,
        "seed": seed_val,
        "elapsed_s": round(time.monotonic() - t0, 2),
        "comms_audit": comms_audit,
        "t2b_exp": exp_world["truth"],
        "t2c_fin": fin_world["truth"],
        "t2e_cdc": cdc_world["truth"],
    }
    _write_private_json(oracle_path, payload)
    return payload


def build_neon_2060_cow_base(
    cfg: WorldConfig,
    *,
    schema: str = DEFAULT_SCHEMA,
    oracle_path: Path = NEON_ORACLE_PATH,
    source: Path = DEFAULT_COW_BASE_DIR,
    target: Path = DEFAULT_NEON_COW_BASE_DIR,
) -> dict[str, Any]:
    """Reflink the sealed shared CoW base to `target`, seed `ent_neon` into it, and seal cleanly."""
    import shutil
    import subprocess
    import tempfile

    if not reflink_cow_available(source):
        raise RuntimeError(f"No reflink CoW base at {source}")
    for directory in (source, target):
        if (directory / "postmaster.pid").exists():
            raise RuntimeError(f"A PostgreSQL server is running on {directory}; stop it first")
    shutil.rmtree(target, ignore_errors=True)
    subprocess.run(["cp", "-a", "--reflink=always", str(source), str(target)], check=True)
    pg_ctl = str(find_pg_bin_dir() / "pg_ctl")
    sock_dir = Path(tempfile.mkdtemp(prefix="asbench_neon2060_"))
    subprocess.run(
        [pg_ctl, "-D", str(target), "-o", f"-k {sock_dir}", "-l", str(sock_dir / "pg.log"), "-w", "start"],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    try:
        cow_dsn = f"host={sock_dir} dbname={cfg.db_name} user=ubuntu"
        out = seed_shift2_2060_neon(cow_dsn, cfg, schema=schema, oracle_path=oracle_path)
    except BaseException:
        subprocess.run([pg_ctl, "-D", str(target), "-m", "immediate", "-w", "stop"], check=False, stdout=subprocess.DEVNULL)
        shutil.rmtree(target, ignore_errors=True)
        shutil.rmtree(sock_dir, ignore_errors=True)
        raise
    seal_cow_base_pgdata(target, sock_dir, cfg.db_name, vacuum_analyze=False)
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description="Seed the isolated 2060 `ent_neon` warehouse.")
    parser.add_argument("--dsn", default="dbname=asbench_saas user=ubuntu")
    parser.add_argument("--schema", default=DEFAULT_SCHEMA)
    parser.add_argument("--oracle-path", type=Path, default=NEON_ORACLE_PATH)
    parser.add_argument("--seed", type=int, default=2060)
    parser.add_argument(
        "--cow-base-dir",
        type=Path,
        default=DEFAULT_NEON_COW_BASE_DIR,
        help="CoW base PGDATA directory (default: /var/tmp/asbench_pg_cow/base_2060_neon).",
    )
    parser.add_argument(
        "--refresh-cow-base",
        action="store_true",
        help="Also reflink-build and seal --cow-base-dir with the seeded schema for RW CoW isolation.",
    )
    parser.add_argument(
        "--cow-only",
        action="store_true",
        help="Only reflink-build and seal --cow-base-dir without re-seeding the live database.",
    )
    args = parser.parse_args()
    cfg = WorldConfig.from_seed(args.seed)
    if args.cow_only:
        out = build_neon_2060_cow_base(cfg, schema=args.schema, oracle_path=args.oracle_path, target=args.cow_base_dir)
        out["cow_base_dir"] = str(args.cow_base_dir)
    else:
        out = seed_shift2_2060_neon(args.dsn, cfg, schema=args.schema, oracle_path=args.oracle_path)
        if args.refresh_cow_base:
            build_neon_2060_cow_base(cfg, schema=args.schema, oracle_path=args.oracle_path, target=args.cow_base_dir)
            out["cow_base_dir"] = str(args.cow_base_dir)
    print(json.dumps(out, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
