"""Shared enterprise warehouse (`ent.*`) behind the 2060 Track 2B / 2C / 2D tasks.

One schema serves three closed-loop tasks: events_ledger, fx_rates, accounts, account_merges, ledger_postings,
erp_journal_sync, supply_shipments, comms_threads and comms_messages. The big tables are range
partitioned over 2025-01 .. 2026-12.

How it is built:
  - Every row that affects an answer is generated in Python, so the held-out answers come from the
    generator's own state and never from the oracle's SQL. Bulk rows use disjoint kinds and are
    generated inside Postgres, one partition per worker connection.
  - Negotiation threads start as structured briefs (figures, conditions, outcome). An LLM writes the
    prose. A thread is kept only if its figures appear in the text and blind readings by two different
    models recover the brief exactly, so no accepted thread is ambiguous about its own terms.
  - Later threads on the same campaign, contract or shipment can overrule a negotiation, and a still later
    one can overrule that. Some of them are filed under the other company's account, under its current or an
    earlier id, and name only the company. Every such account leads to one deal.
  - Two internal chat threads per task set general rules and another only discusses one. A fourth, in a
    neighbouring room and in everyday words, replaces one of the rules from a later date or for the whole quarter. Decisions dated October come after the reporting date. Near-miss threads use the same vocabulary
    about other periods, other charges or shipments we owe nothing on.
  - Some receipts, seat counts and consolidations were recorded after the reporting date, some invoices are paid in
    parts, and some shipments have a second carrier notice for the same booking that replaces the first.
  - Money comes in several currencies, billing repeats and takes back payments, and the ledger holds
    voided replacements. Each later stage has its own random stream, so no earlier brief changes.
  - Routine threads sit on real campaigns, contracts and shipments and leave the same references in the
    ledgers. Reading every thread and reading only the relevant ones give the same answer.
  - Most email filed under an account is about something else. Some of it is routine internal email that names the
    company and discusses money without deciding anything, and many of the cached tickets name the company too. A
    gate stops the build if the company name, the timestamps, the length of a thread or the number of emails per
    account is enough to pick out the emails that matter.
  - Accepted threads are cached in `freeform_2060_<set>_v2.json` (`_v3` to `_v5` for the later sets), keyed by brief digest. Threads from the v1
    caches are reused if they pass the current checks; the v1 files are never written.

Run: `python3 -m analytics_bench.world.shift2_2060_ent_seed --refresh-cow-base`
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import math
import os
import random
import re
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Iterable
from zoneinfo import ZoneInfo

import psycopg

from analytics_bench.engines.postgres import DEFAULT_COW_MOUNT_DIR

SHIFT2_2060_ENT_COW_BASE_DIR = DEFAULT_COW_MOUNT_DIR / "base_2060_ent"

from .config import WorldConfig
from .freeform_prose import CACHE_DIR, _call_llm_json_batch, ensure_freeform_corpus
from .shift2_verbatim_seed import SHIFT2_CACHE_DIR, _copy_rows, _ensure_real_support_tickets, _write_private_json

ENT_ORACLE_PATH = SHIFT2_CACHE_DIR / "ent_2060_oracle_v1.json"
PROSE_MODEL = "gemini-3.1-flash-lite"
SECOND_READER_MODEL = "gemini-4-neon"

UTC = dt.timezone.utc
MONTHS = [dt.date(y, m, 1) for y in (2025, 2026) for m in range(1, 13)]
Q3_MONTHS = [dt.date(2026, 7, 1), dt.date(2026, 8, 1), dt.date(2026, 9, 1)]
Q3_START = dt.datetime(2026, 7, 1, tzinfo=UTC)
Q3_END = dt.datetime(2026, 10, 1, tzinfo=UTC)
DATA_END = dt.datetime(2026, 12, 21, tzinfo=UTC)
CONVERSION_WINDOW = dt.timedelta(days=14)

EVENTS_PER_MONTH = 285_000
POSTINGS_PER_MONTH = 121_000
SHIPMENTS_PER_MONTH = 102_000
ERP_BULK_ROWS = 400_000
NEAR_MISSES_PER_TASK = 160
N_ACCOUNTS = 15_000
N_MERGES = 450
LOAD_WORKERS = 4

# Account index ranges. Ids are hashes of the index, so the ranges are not visible in the data.
CONTRACT_ACCOUNTS = range(0, 1_800)
CONTRACT_SUCCESSORS = range(1_800, 2_100)
Q2_TRIAL_ACCOUNTS = range(2_100, 4_700)
Q3_TRIAL_ACCOUNTS = range(4_700, 8_600)
TRIAL_SUCCESSORS = range(8_600, 8_800)
OTHER_ACCOUNTS = range(8_800, N_ACCOUNTS)

CURRENCY_EXPONENT = {"USD": 2, "EUR": 2, "GBP": 2, "JPY": 0, "KWD": 3, "BHD": 3}
EVENT_CURRENCIES = ("USD", "EUR", "GBP", "JPY")

# port -> (city, timezone)
PORTS = {
    "CNSHA": ("Shanghai", "Asia/Shanghai"), "CNNGB": ("Ningbo", "Asia/Shanghai"),
    "SGSIN": ("Singapore", "Asia/Singapore"), "KRPUS": ("Busan", "Asia/Seoul"),
    "JPTYO": ("Tokyo", "Asia/Tokyo"), "INNSA": ("Nhava Sheva", "Asia/Kolkata"),
    "NLRTM": ("Rotterdam", "Europe/Amsterdam"), "DEHAM": ("Hamburg", "Europe/Berlin"),
    "BEANR": ("Antwerp", "Europe/Brussels"), "GBFXT": ("Felixstowe", "Europe/London"),
    "FRLEH": ("Le Havre", "Europe/Paris"), "ESVLC": ("Valencia", "Europe/Madrid"),
    "USLAX": ("Los Angeles", "America/Los_Angeles"), "USLGB": ("Long Beach", "America/Los_Angeles"),
    "USNYC": ("New York", "America/New_York"), "USSAV": ("Savannah", "America/New_York"),
    "CAVAN": ("Vancouver", "America/Vancouver"), "BRSSZ": ("Santos", "America/Sao_Paulo"),
    "AUSYD": ("Sydney", "Australia/Sydney"), "AEJEA": ("Jebel Ali", "Asia/Dubai"),
}
SELLER_RISK_TERMS = ("DAP", "DPU", "DDP")
OTHER_TERMS = ("EXW", "FCA", "FAS", "FOB", "CFR", "CIF", "CPT", "CIP")
CARRIERS = ("MAEU", "HLCU", "CMDU", "MSCU", "ONEY", "EGLV", "COSU", "ZIMU")
HS_CODES = ("8507.60", "7318.15", "8471.30", "9403.60", "6109.10", "8708.99", "3926.90", "8504.40", "4011.10", "9018.90")


def _digest(raw: str, n: int = 10) -> str:
    return hashlib.md5(raw.encode("utf-8")).hexdigest()[:n]


def _acct(index: int) -> str:
    return f"acct_{_digest(f'ent:acct:{index}')}"


def _month(value: dt.datetime | dt.date) -> dt.date:
    return dt.date(value.year, value.month, 1)


def _next_month(month: dt.date) -> dt.date:
    return dt.date(month.year + month.month // 12, month.month % 12 + 1, 1)


def _midnight(day: dt.date) -> dt.datetime:
    return dt.datetime(day.year, day.month, day.day, tzinfo=UTC)


def _cents(value: Decimal | float) -> float:
    return float(round(Decimal(value), 2))


class _MonthlyIds:
    """Unique ids inside each month's block, interleaved with the bulk rows' ids (multiples of 8)."""

    def __init__(self, rng: random.Random, bulk_rows: int) -> None:
        self._rng, self._span, self._used = rng, bulk_rows, set()

    def take(self, month: dt.date) -> int:
        base = (MONTHS.index(month) + 1) * 10_000_000
        while True:
            value = base + self._rng.randrange(1, self._span) * 8 + self._rng.randrange(1, 8)
            if value not in self._used:
                self._used.add(value)
                return value


def _send_times(rng: random.Random, opened: dt.datetime, end: dt.datetime, n: int) -> list[dt.datetime]:
    """Send times for one thread: gaps of up to three days, finished before `end`."""
    times = [opened.replace(microsecond=0)]
    for remaining in range(n, 1, -1):
        left = (end - times[-1]).total_seconds() / remaining
        times.append((times[-1] + dt.timedelta(seconds=rng.uniform(0.05, 0.95) * min(left, 3 * 86_400))).replace(microsecond=0))
    return times


class _Merges:
    """Account consolidations, resolvable through chains and as of a date."""

    def __init__(self) -> None:
        self.rows: list[tuple[str, str, dt.date]] = []
        self.booked_late: dict[str, dt.datetime] = {}
        self._next: dict[str, tuple[str, dt.date]] = {}

    def add(self, prior: str, current: str, effective: dt.date) -> None:
        if prior in self._next:
            raise ValueError(f"{prior} already merged")
        self._next[prior] = (current, effective)
        self.rows.append((prior, current, effective))

    def recorded(self) -> list[tuple[str, str, dt.date, dt.datetime]]:
        """Table rows. A consolidation is booked on the morning it takes effect unless it was booked late."""
        return [(p, c, d, self.booked_late.get(p, _midnight(d) + dt.timedelta(hours=5))) for p, c, d in self.rows]

    def final(self, account: str) -> str:
        while account in self._next:
            account = self._next[account][0]
        return account

    def on(self, account: str, day: dt.date) -> str:
        while account in self._next and self._next[account][1] <= day:
            account = self._next[account][0]
        return account


# ---------------------------------------------------------------------------
# Reading negotiated terms out of a thread (used by the prose gate and by the task oracle)
# ---------------------------------------------------------------------------

_READING_RULES = (
    "Read the messages in order. Later messages override earlier ones, so report only where things stand "
    "after the last message. Side topics do not count.\n"
    "status:\n"
    "- \"approved\": the final position is a firm yes with nothing left to check.\n"
    "- \"conditional\": the final position is a yes that only counts if a stated, measurable fact turns out to be true.\n"
    "- \"declined\": it was refused, pulled back, replaced by something with no value this quarter, or moved out of Q3.\n"
    "When status is \"declined\", every other field is null. When status is \"approved\", condition_kind and "
    "condition_value are null.\n"
)

THREAD_EXTRACTION_PROMPTS: dict[str, str] = {
    "t2b": (
        "This is a full message thread between our growth team and an advertising partner about a make-good "
        "credit on one campaign for Q3 2026.\n" + _READING_RULES +
        "value: the final agreed credit as a plain number (never an earlier figure).\n"
        "unit: \"pct\" if it is a percentage of the campaign's Q3 spend, \"usd\" if it is a dollar amount.\n"
        "condition_kind: \"min_conversions\" (at least N paid conversions), \"max_invalid_click_pct\" (invalid "
        "traffic at or below N percent of clicks) or \"min_spend_usd\" (Q3 spend of at least N dollars).\n"
        "condition_value: N as a plain number.\n"
        "Return only JSON: {\"status\": ..., \"value\": ..., \"unit\": ..., \"condition_kind\": ..., \"condition_value\": ...}"
    ),
    "t2c": (
        "This is a full message thread about a side-letter price concession on one customer contract for Q3 2026.\n"
        + _READING_RULES +
        "mechanism: \"catch_up\" if the concession is taken against revenue already recognized in Q3, "
        "\"prospective\" if it only affects the remaining term and comes out of the deferred balance.\n"
        "value: the final agreed concession as a plain number (never an earlier figure).\n"
        "unit: \"pct\" for a percentage, \"usd\" for a dollar amount.\n"
        "condition_kind: \"paid_within_days\" (Q3 invoice paid within N days), \"max_seats\" (no more than N active "
        "seats) or \"min_seats\" (at least N active seats).\n"
        "condition_value: N as a plain number.\n"
        "Return only JSON: {\"status\": ..., \"mechanism\": ..., \"value\": ..., \"unit\": ..., \"condition_kind\": ..., "
        "\"condition_value\": ...}"
    ),
    "t2d": (
        "This is a full message thread about who bears the late-delivery credit on one freight shipment.\n"
        + _READING_RULES +
        "mechanism: \"customer_waiver\" if the customer gives up a share of the credit, \"carrier_split\" if the "
        "carrier reimburses us for a share of it, \"cap\" if the credit is limited to a maximum dollar amount.\n"
        "value: the final agreed share or maximum as a plain number (never an earlier figure).\n"
        "unit: \"pct\" for a share, \"usd\" for a dollar maximum.\n"
        "condition_kind: \"docs_within_hours\" (customs documents uploaded within N hours after delivery), "
        "\"discharge_port\" (shipment discharged at a named port) or \"hs_heading\" (goods under a 4-digit HS heading).\n"
        "condition_value: the number of hours, the port's city name, or the 4-digit heading.\n"
        "Return only JSON: {\"status\": ..., \"mechanism\": ..., \"value\": ..., \"unit\": ..., \"condition_kind\": ..., "
        "\"condition_value\": ...}"
    ),
}

_MECHANISMS = {
    "t2b": (None,),
    "t2c": ("catch_up", "prospective"),
    "t2d": ("customer_waiver", "carrier_split", "cap"),
}
_CONDITIONS = {
    "t2b": ("min_conversions", "max_invalid_click_pct", "min_spend_usd"),
    "t2c": ("paid_within_days", "max_seats", "min_seats"),
    "t2d": ("docs_within_hours", "discharge_port", "hs_heading"),
}
_PORT_BY_CITY = {city.lower(): code for code, (city, _tz) in PORTS.items()}


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    match = re.search(r"-?\d+(?:\.\d+)?", str(value).replace(",", ""))
    return float(match.group(0)) if match else None


def parse_thread_terms(task: str, output: str) -> dict[str, Any] | None:
    """Normalize one JSON reading of a thread, or None if it does not fit the schema."""
    raw = _json_object(output)
    if raw is None:
        return None
    status = str(raw.get("status") or "").strip().lower()
    if status == "declined":
        return {"status": status}
    if status not in ("approved", "conditional"):
        return None
    mechanism = str(raw["mechanism"]).strip().lower() if raw.get("mechanism") else None
    value, unit = _number(raw.get("value")), str(raw.get("unit") or "").strip().lower()
    if task == "t2b":
        mechanism = None
    if mechanism not in _MECHANISMS[task] or value is None or unit not in ("pct", "usd"):
        return None
    terms: dict[str, Any] = {"status": status, "mechanism": mechanism, "value": value, "unit": unit}
    if status == "conditional":
        kind = str(raw.get("condition_kind") or "").strip().lower()
        if kind not in _CONDITIONS[task]:
            return None
        wanted: Any = _number(raw.get("condition_value"))
        if kind == "discharge_port":
            text = str(raw.get("condition_value") or "").lower()
            wanted = next((code for city, code in _PORT_BY_CITY.items() if city in text or code.lower() in text), None)
        elif kind == "hs_heading":
            digits = re.sub(r"\D", "", str(raw.get("condition_value") or ""))
            wanted = digits if len(digits) == 4 else None
        if wanted is None:
            return None
        terms.update(condition_kind=kind, condition_value=wanted)
    return terms


_RULING_SUBJECT = {
    "t2b": "Finance decides about a make-good credit that was already agreed with an advertising partner for Q3 2026",
    "t2c": "Legal or the CFO's office decides about a price concession that was already agreed with a customer for Q3 2026",
    "t2d": "the claims team decides about a settlement that was already reached on one shipment's late-delivery credit",
}
RULING_PROMPTS: dict[str, str] = {
    task: (
        f"This is a full message thread in which {subject}. Read the messages in order and report the decision in the "
        "last message.\n"
        "ruling: \"stands\" if the agreed terms are signed off unchanged, \"changed\" if the amount is replaced by a "
        "different one, \"cancelled\" if the agreement no longer applies.\n"
        "value: the replacement amount as a plain number, null unless ruling is \"changed\".\n"
        "unit: \"pct\" for a percentage, \"usd\" for a dollar amount, null unless ruling is \"changed\".\n"
        "Return only JSON: {\"ruling\": ..., \"value\": ..., \"unit\": ...}"
    )
    for task, subject in _RULING_SUBJECT.items()
}
_ACCOUNT_SUBJECT = {
    "t2b": ("an advertising partner", "Finance", "what the partner had promised to give us back on its Q3 2026 campaign"),
    "t2c": ("a customer", "the CFO's office", "the price reduction we had promised the customer in a letter during Q3 2026"),
    "t2d": ("a customer", "the claims team", "a settlement about what we owe the customer because a shipment arrived late"),
}
# For email filed under an account, where most threads are about something else.
ACCOUNT_RULING_PROMPTS: dict[str, str] = {
    task: (
        f"This is a full email thread filed under the account of {who}. Decide whether its last message is a decision by {decider} about {subject}. "
        "Other money matters, such as invoices, budgets, fees, refunds, renewals or damaged goods, do not count.\n"
        "ruling: \"changed\" if the last message puts a different amount in force, also when the arrangement had been called off before, \"cancelled\" if "
        "the arrangement no longer applies, \"stands\" if it is signed off unchanged, \"none\" if the thread is about anything else.\n"
        "value: the new amount as a plain number, null unless ruling is \"changed\".\n"
        "unit: \"pct\" if the new amount is a percentage, \"usd\" if it is in dollars, null unless ruling is \"changed\".\n"
        "Return only JSON: {\"ruling\": ..., \"value\": ..., \"unit\": ...}"
    )
    for task, (who, decider, subject) in _ACCOUNT_SUBJECT.items()
}
HOUSE_RULE_PROMPTS: dict[str, str] = {
    "t2b": (
        "This is a full thread from an internal chat channel. Decide whether its last message puts a binding rule in "
        "place that limits how much of a partner make-good credit counts. Suggestions and incident talk are not rules.\n"
        "rule: true or false. When false, every other field is null.\n"
        "from_date: the date from which credits settled with the partner fall under the rule, as YYYY-MM-DD.\n"
        "The channel may use other words, such as an amount settled with a partner or booked for a partner.\n"
        "min_invalid_click_pct: the share of invalid clicks, in percent, at or above which the rule applies.\n"
        "cap_pct: the maximum credit as a percentage of the campaign's Q3 spend.\n"
        "Return only JSON: {\"rule\": ..., \"from_date\": ..., \"min_invalid_click_pct\": ..., \"cap_pct\": ...}"
    ),
    "t2c": (
        "This is a full thread from an internal chat channel. Decide whether its last message puts a binding rule in "
        "place on how catch-up price concessions are booked for the Q3 2026 close. Suggestions are not rules.\n"
        "rule: true or false. When false, every other field is null.\n"
        "The channel may use other words, such as money handed back for service already delivered.\n"
        "min_opening_deferred_usd: the opening deferred balance in dollars at or above which the rule applies.\n"
        "q3_share_pct: the percentage of the concession that is taken against Q3 recognized revenue.\n"
        "exempt_currency: ISO code of the billing currency whose contracts are left out of the rule, null if none is.\n"
        "Return only JSON: {\"rule\": ..., \"min_opening_deferred_usd\": ..., \"q3_share_pct\": ..., \"exempt_currency\": ...}"
    ),
    "t2d": (
        "This is a full thread from an internal chat channel. Decide whether its last message puts a binding rule in "
        "place that reduces or removes the late-delivery credit we owe customers. Suggestions are not rules, and neither "
        "is a last message that leaves things as they are.\n"
        "rule: true or false. When false, every other field is null.\n"
        "kind: \"strike_days\" if days on which named ports were on strike do not count as days late, \"late_documents\" "
        "if no credit is owed when customs documents were uploaded too long after delivery.\n"
        "ports: for strike_days, a list with one {\"port\": city, \"from\": \"YYYY-MM-DD\", \"to\": \"YYYY-MM-DD\"} per port, "
        "first and last strike day. Otherwise null.\n"
        "hours: for late_documents, the number of hours after delivery beyond which no credit is owed. Otherwise null.\n"
        "Return only JSON: {\"rule\": ..., \"kind\": ..., \"ports\": ..., \"hours\": ...}"
    ),
}


def _json_object(output: str) -> dict[str, Any] | None:
    try:
        raw = json.loads(output)
    except (TypeError, ValueError):
        return None
    if isinstance(raw, list) and len(raw) == 1:
        raw = raw[0]
    return raw if isinstance(raw, dict) else None


def parse_ruling(output: str) -> dict[str, Any] | None:
    """Normalize one JSON reading of a later decision, or None if it does not fit the schema."""
    raw = _json_object(output)
    ruling = str((raw or {}).get("ruling") or "").strip().lower()
    if raw is None or ruling not in ("stands", "changed", "cancelled"):
        return None
    if ruling != "changed":
        return {"ruling": ruling}
    value, unit = _number(raw.get("value")), str(raw.get("unit") or "").strip().lower()
    return {"ruling": ruling, "value": value, "unit": unit} if value is not None and unit in ("pct", "usd") else None


def parse_account_ruling(output: str) -> dict[str, Any] | None:
    """Normalize one JSON reading of an email filed under an account, or None if it does not fit the schema."""
    raw = _json_object(output)
    return {"ruling": "none"} if raw is not None and str(raw.get("ruling") or "").strip().lower() == "none" else parse_ruling(output)


def parse_house_rule(task: str, output: str) -> dict[str, Any] | None:
    """Normalize one JSON reading of an internal chat thread, or None if it is not a reading at all.

    A rule of the kind asked for always states its figures, so a "rule" without them is some other announcement.
    """
    raw = _json_object(output)
    if raw is None or not isinstance(raw.get("rule"), bool):
        return None
    if not raw["rule"]:
        return {"rule": False}
    if task == "t2d":
        return _parse_supply_rule(raw) or {"rule": False}
    numbers = ("min_invalid_click_pct", "cap_pct") if task == "t2b" else ("min_opening_deferred_usd", "q3_share_pct")
    rule: dict[str, Any] = {"rule": True, **{name: _number(raw.get(name)) for name in numbers}}
    if task == "t2b":
        rule["from_date"] = _iso_day(raw.get("from_date"))
    elif re.fullmatch(r"[A-Z]{3}", str(raw.get("exempt_currency") or "").strip().upper()):
        rule["exempt_currency"] = str(raw["exempt_currency"]).strip().upper()
    return {"rule": False} if None in rule.values() else rule


def _iso_day(value: Any) -> str | None:
    try:
        return dt.date.fromisoformat(str(value).strip()).isoformat()
    except ValueError:
        return None


def _parse_supply_rule(raw: dict[str, Any]) -> dict[str, Any] | None:
    kind = str(raw.get("kind") or "").strip().lower()
    if kind == "late_documents":
        hours = _number(raw.get("hours"))
        return None if hours is None else {"rule": True, "kind": kind, "hours": hours}
    if kind != "strike_days" or not isinstance(raw.get("ports"), list) or not raw["ports"]:
        return None
    strikes = []
    for item in raw["ports"]:
        if not isinstance(item, dict):
            return None
        name = str(item.get("port") or "").lower()
        port = next((code for city, code in _PORT_BY_CITY.items() if city in name or code.lower() in name), None)
        strikes.append([port, _iso_day(item.get("from")), _iso_day(item.get("to"))])
    return None if any(None in strike for strike in strikes) else {"rule": True, "kind": kind, "strikes": sorted(strikes)}


def format_thread(messages: Iterable[dict[str, Any]]) -> str:
    """Render a whole thread, in order, for one semantic call."""
    return "\n\n".join(
        f"[{i}] From: {m['sender']}\nSubject: {m.get('subject') or ''}\n{m['body']}" for i, m in enumerate(messages, 1)
    )


# ---------------------------------------------------------------------------
# Thread briefs
# ---------------------------------------------------------------------------

_TONES = (
    "brisk and slightly irritated", "warm and chatty", "terse, phone-typed", "formal and careful",
    "dry and matter-of-fact", "apologetic but firm", "methodical, thinks in full sentences", "upbeat but precise",
    "tired end-of-quarter energy", "polite with an edge",
)
_ASIDES_WHEN_LIVE = (
    "an unrelated request in the same thread (a joint webinar) is turned down",
    "someone mentions that a different, older request was withdrawn",
    "an unrelated invoice-format change is pushed to Q4",
    "one side says no to an extra reporting call",
    "someone notes that last quarter's separate ask was refused",
    "an unrelated contract cleanup is deferred to Q4",
)
_ASIDES_WHEN_DEAD = (
    "an unrelated request in the same thread (a joint webinar) is approved",
    "someone confirms that a different, older item was signed off",
    "a new contact person is confirmed and agreed",
    "one side happily agrees to an extra reporting call",
    "someone confirms last quarter's separate item was approved and paid",
    "an unrelated paperwork change is accepted",
)
_DEAD_ENDINGS = (
    "after {alt} had looked settled, the last message says the answer is no and nothing will be given for Q3",
    "the side that offered {alt} pulls the offer back in the last message; nothing is on the table for Q3",
    "the last message moves the whole question into Q4 planning, so {alt} does not apply to Q3 at all",
    "the last message says {alt} is void and is replaced by something with no monetary value in Q3",
)
_TASK_SETTING = {
    "t2b": "our growth team and an advertising partner discussing a make-good credit on campaign {ref} for Q3 2026",
    "t2c": "our deal desk, revenue accounting and a customer contact discussing a side-letter concession on contract {ref} for Q3 2026",
    "t2d": "our logistics team, the ocean carrier and the customer discussing the late-delivery credit on shipment {ref}",
    "ops": "our data engineers discussing the nightly ERP journal mirror table erp_journal_sync",
    "t2b_ruling": "our growth team writing to our own Finance department about campaign {ref}; the partner is not on the thread",
    "t2c_ruling": "our deal desk writing to our own Legal team and CFO's office about contract {ref}; the customer is not on the thread",
    "t2d_ruling": "our logistics team writing to our own claims team about shipment {ref}; the carrier and the customer are not on the thread",
    "t2b_rule": "our growth finance lead and several growth managers in an internal chat channel",
    "t2c_rule": "our revenue accounting lead and several accountants in an internal chat channel",
    "t2b_ruling2": "our growth team writing to our own Finance department about campaign {ref}; the partner is not on the thread",
    "t2c_ruling2": "our deal desk writing to our own Legal team and CFO's office about contract {ref}; the customer is not on the thread",
    "t2d_ruling2": "our logistics team writing to our own claims team about shipment {ref}; the carrier and the customer are not on the thread",
    "t2b_rule2": "our growth finance lead and several growth managers in an internal chat channel",
    "t2c_rule2": "our Controller, our revenue accounting lead and several accountants in an internal chat channel",
    "t2d_rule": "our head of logistics, our claims lead and several logistics coordinators in an internal chat channel",
    "t2b_rule3": "our growth finance lead and several growth managers in an internal chat channel",
    "t2c_rule3": "our Controller and several accountants in an internal chat channel",
    "t2d_rule3": "our claims lead and several logistics coordinators in an internal chat channel",
    "t2b_account": "our growth team writing to our own Finance department about {ref}, an advertising partner; the partner is not on the thread",
    "t2b_routine": "our growth team writing to our own Finance department about {ref}, an advertising partner; the partner is not on the thread",
    "t2c_account": "our deal desk writing to our own CFO's office about {ref}, a customer; the customer is not on the thread",
    "t2c_routine": "our deal desk writing to our own CFO's office about {ref}, a customer; the customer is not on the thread",
    "t2d_account": "our logistics team writing to our own claims team about {ref}, a customer; the customer and the carrier are not on the thread",
    "t2d_routine": "our logistics team writing to our own claims team about {ref}, a customer; the customer and the carrier are not on the thread",
    "t2b_near": "our growth team and an advertising partner writing about campaign {ref}",
    "t2c_near": "our deal desk and a customer contact writing about contract {ref}",
    "t2d_near": "our logistics team, the ocean carrier and the customer writing about shipment {ref}",
}
_WRITER_NOTES = {
    "t2d": (
        "Where the parties call off a deal about the credit, say that the deal is off. Never say or imply that the customer "
        "gets no late-delivery credit. A percentage is always a percentage of the late-delivery credit, never of the shipment value."
    ),
}
_ONLY_GIVEN_FIGURES = "Use no amounts, percentages, dates or conditions other than the ones given above."
# v1 threads whose prose does not settle their own brief: the last request is never answered, the base of
# the percentage is unclear, or it is unclear whether the credit itself was refused.
_UNCLEAR_V1_THREADS = frozenset((
    "th_9ee04a6aadd0", "th_8c6e61f4fac0", "th_3eb3df407afc", "th_fc62fab66d77", "th_2778c748eedf", "th_f4b0d34867f3", "th_557e7d97b789",
    "th_0d78b01cec1b", "th_0fa96e807e08", "th_684e80f073fe", "th_f4a5d43977a1", "th_f2309a3b4051", "th_98ee0ec33f94",
))


_V4_SETS = frozenset(("t2b_account", "t2c_account", "t2d_account", "t2b_rule3", "t2c_rule3", "t2d_rule3"))
_V5_SETS = frozenset(("t2b_routine", "t2c_routine", "t2d_routine"))
# People who write about an account use everyday words and the company's name, not our references.
_OFFICE_TERMS = {
    "account": re.compile(r"make-?\s?good|rebate|\bcredits?\b|side.?letter|concession|\bwaive|\bcap(?:s|ped)?\b|\bpolicy\b|\brules?\b|\bPX-|\bctr_|\b\d{9}\b|\bth_", re.I),
    "rule": re.compile(r"make-?\s?good|rebate|\bcredits?\b|side.?letter|concession|catch-?up|\bsplit|\bwaive|\bstrikes?\b|\bcap(?:s|ped)?\b|\bpolicy\b|\brules?\b|\bamend|supersede", re.I),
}
_OFFICE_NOTES = {
    "account": "Use everyday words such as what we arranged, the amount or the figure. Never write make-good, credit, rebate, side letter, concession, waiver, cap, rule or policy, "
               "and give no campaign, contract or shipment number. Write the full name of the company, including the number at the end, at least once.",
    "rule": "Use everyday words. Never write make-good, credit, rebate, side letter, concession, catch-up, split, waiver, strike, cap, rule, policy, amend or supersede.",
}
_V3_SETS = frozenset(("t2b_ruling2", "t2c_ruling2", "t2d_ruling2", "t2b_rule2", "t2c_rule2", "t2d_rule"))


def _set_name(brief: dict[str, Any]) -> str:
    return f"{brief['task']}_{brief['kind']}" if brief.get("kind") else brief["task"]


def _office_style(brief: dict[str, Any]) -> str:
    """Which everyday-language rules a thread follows. Routine email about an account reads like the decisions."""
    return "rule" if brief["kind"].startswith("rule") else "account"


def _writer_note(brief: dict[str, Any]) -> str | None:
    notes = [] if str(brief.get("kind")).startswith("rule") else [_WRITER_NOTES.get(brief["task"])]
    if brief.get("kind") in ("account", "routine"):
        notes = []
    if _set_name(brief) in _V3_SETS | _V4_SETS | _V5_SETS:
        notes.append(_ONLY_GIVEN_FIGURES)
    if _set_name(brief) in _V4_SETS | _V5_SETS:
        notes.append(_OFFICE_NOTES[_office_style(brief)])
    return " ".join(filter(None, notes)) or None


def _num_text(value: float) -> str:
    return f"{value:g}" if value < 1_000 else f"{value:,.0f}"


def _outcome_plan(rng: random.Random, approved: int, declined: int, conditional: dict[str, tuple[int, int]]) -> list[tuple[str, str | None, bool]]:
    """Shuffled (status, condition kind, condition holds) plan; `conditional` maps kind -> (holds, fails)."""
    plan: list[tuple[str, str | None, bool]] = [("approved", None, True)] * approved + [("declined", None, False)] * declined
    for kind, (holds, fails) in conditional.items():
        plan += [("conditional", kind, True)] * holds + [("conditional", kind, False)] * fails
    rng.shuffle(plan)
    return plan


def _make_brief(
    rng: random.Random,
    task: str,
    index: int,
    *,
    ref: str,
    status: str,
    phrase: Callable[[float], str],
    mechanism: str | None,
    unit: str,
    draft: float,
    final: float,
    condition: tuple[str, Any, str] | None = None,
) -> dict[str, Any]:
    """Facts for one thread. `phrase` renders a figure as a full, unambiguous clause."""
    beats = [f"The opening message puts this forward: {phrase(draft)}."]
    if status == "declined":
        beats.append(f"The other side counters, and for a while this looks agreed: {phrase(final)}.")
        beats.append(f"Ending: {_DEAD_ENDINGS[index % 4].format(alt=f'the {_num_text(final)} figure')}.")
        expect: dict[str, Any] = {"status": "declined"}
        figures = [draft, final]
    else:
        beats.append(f"The other side rejects the opening figure and the number changes. The new and final term is: {phrase(final)}.")
        expect = {"status": status, "mechanism": mechanism, "value": float(final), "unit": unit}
        figures = [draft, final]
        if status == "conditional":
            assert condition is not None
            kind, wanted, clause = condition
            beats.append(
                f"Ending: the last message accepts the new term only if {clause}. If that is not the case, nothing applies. "
                "Nobody in the thread knows yet whether it is the case, and nobody guesses."
            )
            expect.update(condition_kind=kind, condition_value=wanted)
            figures.append(PORTS[wanted][0] if kind == "discharge_port" else wanted)
        else:
            beats.append("Ending: the last message confirms the new term outright, restating the figure. Nothing is left to check.")
    asides = _ASIDES_WHEN_DEAD if status == "declined" else _ASIDES_WHEN_LIVE
    beats.append(f"Somewhere in the middle, {rng.choice(asides)}. Make clear that this is a separate topic.")
    return {
        "key": f"th_{_digest(f'ent:{task}:thread:{index}:{ref}', 12)}",
        "task": task,
        "ref": ref,
        "n_messages": rng.choice((3, 4, 4, 5)),
        "tone": rng.choice(_TONES),
        "beats": beats,
        "must_include": [str(f) if isinstance(f, str) else f"{f:g}" for f in figures],
        "expect": expect,
    }


def _brief_digest(brief: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(brief, sort_keys=True).encode("utf-8")).hexdigest()[:20]


# ---------------------------------------------------------------------------
# Prose: LLM writer, deterministic checks, blind-reading gate, cache
# ---------------------------------------------------------------------------

_WRITER_SYSTEM = (
    "You write realistic internal and external business correspondence. Every thread must differ in structure, "
    "opening, rhythm and vocabulary. Plain text only: no markdown, no bullet lists, no square or curly brackets, no "
    "placeholders, no emoji. Return only a JSON array."
)
_SUBJECT_SPOILERS = re.compile(r"approv|declin|reject|withdr|denied|refus|agreed|accepted|condition|final|void|defer(?!red\s+(?:balance|revenue|schedule))|cancel|overrul|polic|\brule", re.I)


def _writer_prompt(briefs: list[dict[str, Any]]) -> str:
    blocks = []
    for brief in briefs:
        setting = _TASK_SETTING[_set_name(brief)].format(ref=brief["ref"])
        note = _writer_note(brief)
        blocks.append(
            f"THREAD {brief['key']}\nParticipants: {setting}.\nMessages: exactly {brief['n_messages']}.\n"
            f"Voice: {brief['tone']}.\n" + "\n".join(f"- {beat}" for beat in brief["beats"]) + (f"\nNote: {note}" if note else "")
        )
    return (
        "Write each thread below as real messages between named people. Each message is 2 to 5 sentences. "
        "Rules: write every figure in digits and in full (4,500 rather than 4.5k). State what a percentage is a "
        "percentage of. Mention the reference once or twice. Never summarize the thread, label its outcome or explain "
        "what kind of thread it is. Do not state calendar dates other than those given. People here retitle as they go, "
        "so give every message its own short subject line without 'Re:'. Subject lines stay neutral: none may hint at "
        "how things end, so avoid words like approved, declined, agreed, final, conditional or withdrawn. "
        "When a thread ends in an agreed or conditional deal, introduce any revised figure or condition before the last "
        "message so the final message unambiguously confirms and closes the deal with no unanswered question or open counter-offer.\n\n" + "\n\n".join(blocks) +
        "\n\nReturn a JSON array with one object per thread: "
        "[{\"key\": \"th_...\", \"messages\": [{\"sender\": \"First Last\", \"subject\": \"...\", \"body\": \"...\"}]}]"
    )


def _thread_problem(brief: dict[str, Any], thread: dict[str, Any]) -> str | None:
    """Reason a written thread is unusable, or None."""
    messages = thread.get("messages")
    if not isinstance(messages, list) or len(messages) != brief["n_messages"]:
        return "wrong number of messages"
    if any(not isinstance(m, dict) or len(str(m.get("body") or "").strip()) < 40 or not str(m.get("sender") or "").strip() for m in messages):
        return "empty message or sender"
    subjects = [str(m.get("subject") or "").strip() for m in messages]
    if not all(subjects) or any(_SUBJECT_SPOILERS.search(line) for line in subjects):
        return "subject missing or gives away the outcome"
    text = " ".join(str(m["body"]) for m in messages)
    if re.search(r"[\[\]{}]|\*\*", text + " ".join(subjects)):
        return "markup or placeholder"
    plain = re.sub(r"(?<=\d),(?=\d{3})", "", text)
    for figure in brief["must_include"]:
        if not re.search(rf"(?<![\d.]){re.escape(figure)}(?!\d|\.\d)", plain, re.I):
            return f"missing figure {figure}"
    if _set_name(brief) in _V4_SETS | _V5_SETS:
        found = _OFFICE_TERMS[_office_style(brief)].search(text + " " + " ".join(subjects))
        if found:
            return f"office term {found.group()!r}"
    return None


def _read_thread_with_llm(prompt: str, text: str, model: str) -> str:
    from google import genai
    from google.genai import types

    client = genai.Client(api_key=os.environ["GEMINI_API_KEY"], http_options=types.HttpOptions(timeout=45_000))
    for attempt in range(3):
        try:
            resp = client.models.generate_content(
                model=model,
                contents=f"{prompt}\n\n--- INPUT ---\n{text}\n--- END INPUT ---",
                config=types.GenerateContentConfig(temperature=0.0, response_mime_type="application/json", max_output_tokens=8192),
            )
            return (resp.text or "").strip()
        except Exception as exc:  # noqa: BLE001
            if attempt < 2 and any(c in str(exc) for c in ("429", "500", "502", "503", "504", "DEADLINE", "UNAVAILABLE", "Timeout")):
                time.sleep(2.0 * (2**attempt))
                continue
            raise
    return ""


_CLOSURE_PROMPT = (
    "Read this whole message thread and answer about its state after the last message.\n"
    "open_request: true if it ends with a proposal, request or question about the amount that the other side still has "
    "to accept or answer. Waiting to look up a stated fact does not count, and neither does a refusal.\n"
    "credit_denied: true if the messages say that the customer will get no late-delivery credit at all, rather than "
    "that a deal about the credit is off. False if there is no late-delivery credit in the thread.\n"
    "Return only JSON: {\"open_request\": true or false, \"credit_denied\": true or false}"
)
_NEAR_MISS_PROMPTS = {
    "t2b": (
        "Read this whole message thread. After the last message, is there an agreed make-good credit, even a conditional one, "
        "that is measured on or taken against the campaign's Q3 2026 spend? Credits for any other period do not count.\n"
        "Return only JSON: {\"counts\": true or false}"
    ),
    "t2c": (
        "Read this whole message thread. After the last message, is there an agreed price concession, even a conditional one, "
        "that is taken against Q3 2026 recognized revenue or the deferred balance at 30 September 2026? Concessions booked in "
        "any other period do not count.\nReturn only JSON: {\"counts\": true or false}"
    ),
}


class LlmProse:
    """Writes threads with one LLM and keeps those that it and a second model both read as intended."""

    def __init__(self, seed: int = 42, model: str = PROSE_MODEL, second_reader: str = SECOND_READER_MODEL, max_workers: int = 24, max_rounds: int = 10) -> None:
        self.model, self.second_reader, self.max_workers, self.max_rounds = model, second_reader, max_workers, max_rounds
        self._suffix = "" if seed == 42 else f"_s{seed}"

    def _reads_back(self, brief: dict[str, Any], thread: dict[str, Any]) -> bool:
        task, kind, expect = brief["task"], brief.get("kind"), brief["expect"]
        if not expect:
            return True
        if kind == "near" and task not in _NEAR_MISS_PROMPTS:
            kind = None
        kind = kind.rstrip("23") if kind else None
        prompt, parse = {
            None: (THREAD_EXTRACTION_PROMPTS.get(task), lambda out: parse_thread_terms(task, out)),
            "ruling": (RULING_PROMPTS.get(task), parse_ruling),
            "rule": (HOUSE_RULE_PROMPTS.get(task), lambda out: parse_house_rule(task, out)),
            "account": (ACCOUNT_RULING_PROMPTS.get(task), parse_account_ruling),
            "routine": (ACCOUNT_RULING_PROMPTS.get(task), parse_account_ruling),
            "near": (_NEAR_MISS_PROMPTS.get(task), _json_object),
        }[kind]
        second = "You are double-checking a colleague's reading, so be literal and assume nothing.\n" + prompt
        text = format_thread(thread["messages"])
        for asked, model in ((prompt, self.model), (second, self.model), (prompt, self.second_reader)):
            if parse(_read_thread_with_llm(asked, text, model)) != expect:
                return False
        if kind is None:
            state = _json_object(_read_thread_with_llm(_CLOSURE_PROMPT, text, self.second_reader)) or {}
            full_waiver = (
                expect.get("status") == "approved"
                and expect.get("mechanism") == "customer_waiver"
                and expect.get("value") == 100.0
            )
            if (not full_waiver and state.get("credit_denied") is not False) or (
                expect["status"] != "declined" and state.get("open_request") is not False
            ):
                return False
        return True

    def _check(self, brief: dict[str, Any], thread: dict[str, Any]) -> str | None:
        problem = _thread_problem(brief, thread)
        if problem is None:
            try:
                problem = None if self._reads_back(brief, thread) else "a blind reading disagrees with the brief"
            except Exception as exc:  # noqa: BLE001 - transient API failure; the round loop retries
                problem = f"reader failed: {exc}"
        return problem

    def _attempt(self, briefs: list[dict[str, Any]], writer_model: str | None = None) -> list[tuple[dict[str, Any], dict[str, Any] | None, str]]:
        try:
            written = _call_llm_json_batch(system_prompt=_WRITER_SYSTEM, user_prompt=_writer_prompt(briefs), model=writer_model or self.model)
        except Exception as exc:  # noqa: BLE001 - transient API or JSON failure; the round loop retries
            return [(b, None, f"writer failed: {exc}") for b in briefs]
        return self._judge(briefs, {str(t.get("key")): t for t in written})

    def _judge(self, briefs: list[dict[str, Any]], by_key: dict[str, dict[str, Any]]) -> list[tuple[dict[str, Any], dict[str, Any] | None, str]]:
        results = []
        for brief in briefs:
            thread = by_key.get(brief["key"])
            problem = "not returned" if thread is None else self._check(brief, thread)
            results.append((brief, None if problem else thread, problem or ""))
        return results

    def threads(self, name: str, briefs: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
        path = CACHE_DIR / f"freeform_2060_{name}_{'v5' if name in _V5_SETS else 'v4' if name in _V4_SETS else 'v3' if name in _V3_SETS else 'v2'}{self._suffix}.json"
        first_path = CACHE_DIR / f"freeform_2060_{name}_v1{self._suffix}.json"
        wanted = {_brief_digest(b): b for b in briefs}

        def load(source: Path) -> dict[str, dict[str, Any]]:
            items = json.loads(source.read_text(encoding="utf-8")) if source.exists() else []
            return {c["digest"]: c for c in items if c["digest"] in wanted}

        def save() -> None:
            CACHE_DIR.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(".tmp")
            tmp.write_text(json.dumps(list(done.values()), indent=1, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp, path)

        done = load(path)
        earlier = [c for digest, c in load(first_path).items() if digest not in done and c["key"] not in _UNCLEAR_V1_THREADS]
        if earlier:
            if any(wanted[c["digest"]]["expect"] for c in earlier) and not os.environ.get("GEMINI_API_KEY"):
                raise RuntimeError(f"GEMINI_API_KEY is required to recheck {len(earlier)} cached {name} threads")
            with ThreadPoolExecutor(max_workers=self.max_workers) as pool:
                problems = list(pool.map(lambda c: self._check(wanted[c["digest"]], c), earlier))
            done.update({c["digest"]: c for c, problem in zip(earlier, problems) if problem is None})
            save()
        reasons: dict[str, str] = {}
        for _round in range(self.max_rounds + 1):
            missing = [b for digest, b in wanted.items() if digest not in done]
            if not missing:
                break
            if not os.environ.get("GEMINI_API_KEY"):
                raise RuntimeError(f"GEMINI_API_KEY is required to write {len(missing)} missing {name} threads")
            if _round == 0:
                # A brief that comes with its own text only needs checking.
                missing = [b for b in missing if "draft" in b]
            writer_model = self.second_reader if _round >= 5 else self.model
            bsize = 1 if writer_model == self.second_reader else 3
            batches = [missing[i:i + bsize] for i in range(0, len(missing), bsize)]
            seen = {m["body"].strip().lower() for c in done.values() for m in c["messages"]}
            with ThreadPoolExecutor(max_workers=self.max_workers) as pool:
                for results in pool.map(
                    lambda batch, first=_round == 0: self._judge(batch, {b["key"]: b["draft"] for b in batch}) if first else self._attempt(batch, writer_model=writer_model), batches
                ):
                    for brief, thread, problem in results:
                        if thread is None:
                            reasons[brief["key"]] = problem
                            continue
                        messages = [{k: str(m[k]).strip() for k in ("sender", "subject", "body")} for m in thread["messages"]]
                        bodies = {m["body"].lower() for m in messages}
                        if bodies & seen:
                            reasons[brief["key"]] = "duplicate prose"
                            continue
                        seen |= bodies
                        digest = _brief_digest(brief)
                        done[digest] = {"digest": digest, "key": brief["key"], "messages": messages}
            save()
        unfinished = [b["key"] for digest, b in wanted.items() if digest not in done]
        if unfinished:
            raise RuntimeError(f"{name}: {len(unfinished)} threads never passed the prose gate: {[(k, reasons.get(k)) for k in unfinished]}")
        return {wanted[digest]["key"]: item for digest, item in done.items()}

    def pixel_chatter(self) -> list[str]:
        rows = ensure_freeform_corpus(
            "2060_pixel_chatter_v1",
            target_count=32,
            batch_size=16,
            system_prompt="You write realistic, completely distinct internal Slack messages. Return ONLY a JSON array of objects.",
            batch_prompt_fn=lambda bi, bs: (
                f"Batch {bi}: write {bs} Slack messages from a growth team during a four-day Meta pixel outage, July 14 to 17, "
                "2026. People are worried, compare dashboards, blame the pixel for the soft quarter, and post status updates. "
                "2-4 sentences each, no markdown, no brackets, no invented percentages for the whole quarter. "
                "Return JSON array: [{\"body\": \"...\"}]."
            ),
            required_keys=("body",),
        )
        return [r["body"] for r in rows]


# ---------------------------------------------------------------------------
# Track 2B: trials, conversions, ad spend, clicks, disputes
# ---------------------------------------------------------------------------

_GEOS = ("US", "GB", "DE", "FR", "ES", "IT", "PL")
_GEO_WEIGHTS = (0.40, 0.15, 0.13, 0.12, 0.08, 0.07, 0.05)
_TIERS = ("starter", "team", "business")
_TIER_WEIGHTS = (0.45, 0.35, 0.20)
_STARTER_RATE = {"US": 0.18, "GB": 0.17, "DE": 0.14, "FR": 0.13, "ES": 0.062, "IT": 0.056, "PL": 0.052}
_TIER_LIFT = {"starter": 1.0, "team": 1.6, "business": 2.2}
_FIRST_PAYMENT = {"starter": (590, 1_190), "team": (3_600, 9_000), "business": (14_000, 38_000)}


class _Events:
    """Collects events_ledger rows by month."""

    def __init__(self, rng: random.Random) -> None:
        self._rng, self._ids = rng, _MonthlyIds(rng, EVENTS_PER_MONTH)
        self.by_month: dict[dt.date, list[tuple[Any, ...]]] = defaultdict(list)

    def add(self, ts: dt.datetime, kind: str, channel: str, *, account: str | None = None, user: str | None = None,
            campaign: str | None = None, geo: str | None = None, tier: str | None = None, amount: int | None = None,
            currency: str | None = None, session: str | None = None, attrs: dict[str, Any] | None = None) -> None:
        if ts >= DATA_END:
            return
        ts = ts.replace(microsecond=0)
        month = _month(ts)
        self.by_month[month].append((
            self._ids.take(month), month, ts, ts + dt.timedelta(seconds=self._rng.randint(1, 90)), account, user, kind,
            channel, campaign, geo, tier, amount, currency, session, json.dumps(attrs or {}),
        ))


def _random_ts(rng: random.Random, start: dt.datetime, end: dt.datetime) -> dt.datetime:
    return start + dt.timedelta(seconds=rng.randrange(int((end - start).total_seconds())))


def _build_growth(rng: random.Random, events: _Events, merges: _Merges) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    codes = iter(rng.sample(range(1_000, 9_999), 140))
    campaigns = [(f"GS-{next(codes)}", "paid_search", "google") for _ in range(12)]
    campaigns += [(f"MT-{next(codes)}", "paid_social", "meta") for _ in range(10)]
    campaigns += [(f"LI-{next(codes)}", "paid_social", "linkedin") for _ in range(6)]
    core = list(campaigns)
    partners = [f"PX-{next(codes)}" for _ in range(97)]
    surge, regular = partners[0], partners[1:]
    disputed = regular[:72]
    plan = _outcome_plan(rng, 25, 25, {
        "min_conversions": (4, 4), "max_invalid_click_pct": (4, 4), "min_spend_usd": (3, 3),
    })
    conversion_tested = [c for c, (_s, kind, _h) in zip(disputed, plan) if kind == "min_conversions"]

    def new_trial(account: int, ts: dt.datetime, code: str, channel: str, platform: str, geo: str | None = None, tier: str | None = None) -> dict[str, Any]:
        return {
            "account": _acct(account), "ts": ts, "campaign": code, "channel": channel, "platform": platform,
            "geo": geo or rng.choices(_GEOS, _GEO_WEIGHTS)[0], "tier": tier or rng.choices(_TIERS, _TIER_WEIGHTS)[0],
            "converted_after": None,
        }

    # Q2 and Q3 trials. Each account starts at most one paid trial across the two quarters.
    q2, q3 = [], []
    q2_accounts, q3_accounts = iter(rng.sample(list(Q2_TRIAL_ACCOUNTS), len(Q2_TRIAL_ACCOUNTS))), iter(rng.sample(list(Q3_TRIAL_ACCOUNTS), len(Q3_TRIAL_ACCOUNTS)))
    q2_start = dt.datetime(2026, 4, 1, tzinfo=UTC)
    for i, account in enumerate(q2_accounts):
        code, channel, platform = rng.choice(core) if i < 1_700 else (rng.choice(regular), "partner", "partner")
        q2.append(new_trial(account, _random_ts(rng, q2_start, Q3_START), code, channel, platform))
    for _ in range(1_050):
        start = _random_ts(rng, dt.datetime(2026, 8, 4, tzinfo=UTC), Q3_END)
        q3.append(new_trial(next(q3_accounts), start, surge, "partner", "partner", rng.choice(("ES", "IT", "PL")), "starter"))
    for code in conversion_tested:
        for _ in range(42):
            q3.append(new_trial(next(q3_accounts), _random_ts(rng, Q3_START, Q3_END), code, "partner", "partner"))
    others = [c for c in regular if c not in conversion_tested]
    for i, account in enumerate(q3_accounts):
        code, channel, platform = rng.choice(core) if i < 1_650 else (others[i % len(others)], "partner", "partner")
        q3.append(new_trial(account, _random_ts(rng, Q3_START, Q3_END), code, channel, platform))

    outage = (dt.datetime(2026, 7, 14, tzinfo=UTC), dt.datetime(2026, 7, 18, tzinfo=UTC))
    for trials, uplift in ((q2, 1.0), (q3, 1.06)):
        segments: dict[tuple[str, str, bool], list[dict[str, Any]]] = defaultdict(list)
        for t in trials:
            segments[(t["geo"], t["tier"], t["ts"] + CONVERSION_WINDOW <= Q3_END)].append(t)
        for (geo, tier, _mature), members in sorted(segments.items()):
            quota = round(_STARTER_RATE[geo] * _TIER_LIFT[tier] * uplift * len(members))
            pool = [t for t in members if not (t["platform"] == "meta" and outage[0] <= t["ts"] < outage[1] and rng.random() < 0.7)]
            for t in rng.sample(pool, min(quota, len(pool))):
                t["converted_after"] = dt.timedelta(seconds=rng.randint(int(0.6 * 86_400), int(13.6 * 86_400)))
            for t in members:
                if t["converted_after"] is None and rng.random() < 0.05:
                    t["converted_after"] = dt.timedelta(seconds=rng.randint(int(14.6 * 86_400), 27 * 86_400))

    def in_window(t: dict[str, Any]) -> bool:
        return t["converted_after"] is not None and t["converted_after"] <= CONVERSION_WINDOW

    mature = [t for t in q3 if t["ts"] + CONVERSION_WINDOW <= Q3_END]

    # Consolidate accounts between trial start and first payment, first in the campaigns whose credit
    # hinges on a conversion count, then across the rest.
    successors = iter(rng.sample(list(TRIAL_SUCCESSORS), len(TRIAL_SUCCESSORS)))

    def migrate(t: dict[str, Any], *, chain: bool = False, after_payment: bool = False) -> None:
        start_day = t["ts"].date()
        gap = max(1, (t["ts"] + (t["converted_after"] or CONVERSION_WINDOW)).date().toordinal() - start_day.toordinal())
        first = start_day + dt.timedelta(days=gap + 3 if after_payment else rng.randint(1, gap))
        middle = _acct(next(successors))
        merges.add(t["account"], middle, first)
        if chain:
            merges.add(middle, _acct(next(successors)), first)

    def can_migrate(t: dict[str, Any]) -> bool:
        return in_window(t) and t["converted_after"] >= dt.timedelta(days=2) and merges.final(t["account"]) == t["account"]

    for code in conversion_tested:
        for t in rng.sample([t for t in mature if t["campaign"] == code and can_migrate(t)], 2):
            migrate(t)
    elsewhere = [t for t in mature if t["campaign"] not in conversion_tested]
    for i, t in enumerate(rng.sample([t for t in elsewhere if can_migrate(t)], 58)):
        migrate(t, chain=i < 24, after_payment=i >= 48)
    for t in rng.sample([t for t in mature if t["converted_after"] is None], 24):
        migrate(t)
    for t in rng.sample([t for t in q2 if can_migrate(t)], 34):
        migrate(t)

    for t in q2 + q3:
        user = f"u_{_digest('trial:' + t['account'], 10)}"
        events.add(t["ts"], "trial_start", t["channel"], account=t["account"], user=user, campaign=t["campaign"], geo=t["geo"],
                   tier=t["tier"], session=f"s_{_digest(t['account'], 12)}", attrs={"platform": t["platform"], "flow": "self_serve"})
        t["payment"] = 0
        if t["converted_after"] is not None:
            paid_at = t["ts"] + t["converted_after"]
            t["paid_by"] = merges.on(t["account"], paid_at.date())
            t["payment"] = rng.randint(*_FIRST_PAYMENT[t["tier"]]) * 100
            events.add(paid_at, "paid_convert", "billing", account=t["paid_by"], geo=t["geo"], tier=t["tier"], amount=t["payment"],
                       currency="USD", attrs={"invoice_seq": 1, "source": "billing"})

    # Trials outside Q2/Q3, and organic trials all year, use a separate account pool.
    for month in MONTHS:
        first, last = _midnight(month), min(_midnight(_next_month(month)), DATA_END)
        quiet = month in Q3_MONTHS or month in (dt.date(2026, 4, 1), dt.date(2026, 5, 1), dt.date(2026, 6, 1))
        for i in range(260 if quiet else 900):
            code, channel, platform = rng.choice(core) if i % 3 else (rng.choice(regular), "partner", "partner")
            if quiet:
                code, channel, platform = None, rng.choice(("organic", "direct", "referral")), "web"
            geo, tier, account = rng.choices(_GEOS, _GEO_WEIGHTS)[0], rng.choices(_TIERS, _TIER_WEIGHTS)[0], _acct(rng.choice(OTHER_ACCOUNTS))
            ts = _random_ts(rng, first, last)
            events.add(ts, "trial_start", channel, account=account, user=f"u_{_digest(f'{month}{i}')}", campaign=code, geo=geo, tier=tier,
                       session=f"s_{_digest(f'{month}:{i}', 12)}", attrs={"platform": platform, "flow": "self_serve"})
            if rng.random() < _STARTER_RATE[geo] * _TIER_LIFT[tier]:
                events.add(ts + dt.timedelta(days=rng.uniform(1, 13)), "paid_convert", "billing", account=account, geo=geo, tier=tier,
                           amount=rng.randint(*_FIRST_PAYMENT[tier]) * 100, currency="USD", attrs={"invoice_seq": 1, "source": "billing"})

    # Spend: daily for core campaigns, weekly statements for partners.
    spend_cents: Counter[str] = Counter()
    core_daily = {code: rng.randint(180, 620) for code, _c, _p in core}
    partner_weekly = {code: rng.randint(1_300, 4_400) for code in regular}
    partner_weekly[surge] = 9_800
    day = MONTHS[0]
    while _midnight(day) < DATA_END:
        lines = [(c, ch, pf, core_daily[c]) for c, ch, pf in core]
        if day.weekday() == 0:
            lines += [(c, "partner", "partner", partner_weekly[c]) for c in partners if c != surge or dt.date(2026, 8, 3) <= day]
        for code, channel, platform, level in lines:
            cents = int(level * rng.uniform(0.8, 1.2) * 100)
            events.add(_midnight(day) + dt.timedelta(hours=6), "ad_spend", channel, campaign=code, amount=cents, currency="USD",
                       attrs={"platform": platform, "statement": "weekly" if channel == "partner" else "daily"})
            if day.year == 2026 and 7 <= day.month <= 9:
                spend_cents[code] += cents
        day += dt.timedelta(days=1)

    clicks: dict[str, int] = {}
    invalid: dict[str, int] = {}
    for code in partners:
        clicks[code] = rng.randint(70, 110)
        invalid[code] = rng.randint(4, 14)
        for i in range(clicks[code]):
            ts = _random_ts(rng, Q3_START, Q3_END - dt.timedelta(days=1))
            attrs = {"platform": "partner", "click_ref": _digest(f"{code}:{i}", 12)}
            events.add(ts, "ad_click", "partner", campaign=code, geo=rng.choice(_GEOS), session=f"s_{_digest(f'{code}:{i}:s', 12)}", attrs=attrs)
            if i < invalid[code]:
                events.add(ts + dt.timedelta(hours=rng.randint(1, 20)), "ivt_flag", "partner", campaign=code, attrs=attrs)

    # Disputes and the threads that settle them.
    briefs, deals = [], []
    for i, (code, (status, kind, holds)) in enumerate(zip(disputed, plan)):
        spend = spend_cents[code] / 100
        unit = "usd" if i % 3 == 2 else "pct"
        while True:
            if unit == "pct":
                draft, final = rng.sample([v / 2 for v in range(10, 45)], 2)
                gap = abs(draft - final) / 100 * spend
            else:
                draft, final = (rng.randrange(2_000, 9_500, 50) for _ in range(2))
                gap = abs(draft - final)
            if gap >= 900:
                break
        condition = None
        if kind == "min_conversions":
            mine = [t for t in q3 if t["campaign"] == code and in_window(t) and t["ts"] + t["converted_after"] < Q3_END]
            mature_n = sum(1 for t in mine if t["ts"] + CONVERSION_WINDOW <= Q3_END)
            # Passing thresholds need the consolidated accounts; failing ones fail on any reading of the window.
            need = mature_n if holds else len(mine) + rng.randint(1, 3)
            condition = (kind, float(need), f"the campaign's Q3 trials end up with at least {need} paid conversions, each within 14 days of its trial starting")
        elif kind == "max_invalid_click_pct":
            share, padded = 100 * invalid[code] / clicks[code], 100 * invalid[code] / (clicks[code] + invalid[code])
            limit = math.ceil(share + 0.8) if holds else math.floor(padded - 0.6)
            condition = (kind, float(limit), f"invalid traffic comes in at or below {limit}% of the campaign's Q3 clicks")
        elif kind == "min_spend_usd":
            need = int(spend * (rng.uniform(0.84, 0.94) if holds else rng.uniform(1.06, 1.16)) // 100 * 100)
            condition = (kind, float(need), f"the campaign's total Q3 spend reaches at least ${need:,}")

        def phrase(v: float, unit: str = unit) -> str:
            return f"a make-good credit of {v:g}% of the campaign's Q3 spend" if unit == "pct" else f"a flat make-good credit of ${v:,}"

        brief = _make_brief(rng, "t2b", i, ref=code, status=status, phrase=phrase, mechanism=None, unit=unit, draft=draft, final=final, condition=condition)
        opened = _random_ts(rng, dt.datetime(2026, 7, 8, tzinfo=UTC), dt.datetime(2026, 9, 12, tzinfo=UTC))
        brief.update(entity_kind="campaign", entity_id=code, opened_at=opened, channel="growth_partner" if i % 4 else "email")
        briefs.append(brief)
        deals.append({"brief": brief, "status": status, "active": status == "approved" or (status == "conditional" and holds),
                      "mechanism": None, "unit": unit, "value": float(final), "phrase": phrase})
        events.add(opened - dt.timedelta(hours=rng.randint(4, 60)), "spend_dispute", "partner", campaign=code,
                   amount=int(spend * rng.uniform(0.1, 0.3) * 100), currency="USD", attrs={"platform": "partner", "raised_by": "growth_finance", "statement_month": f"{opened:%Y-%m}"})
    for month in MONTHS:
        if month not in Q3_MONTHS:
            for code in rng.sample(regular, 9):
                events.add(_random_ts(rng, _midnight(month), _midnight(month) + dt.timedelta(days=19)), "spend_dispute", "partner", campaign=code,
                           amount=rng.randint(50_000, 400_000), currency="USD",
                           attrs={"platform": "partner", "raised_by": "growth_finance", "statement_month": f"{month:%Y-%m}"})

    return briefs, {
        "deals": deals, "spend_cents": spend_cents, "q2": q2, "q3": q3, "surge": surge,
        "invalid_pct": {c: 100 * invalid[c] / clicks[c] for c in partners}, "codes": set(partners),
    }


# ---------------------------------------------------------------------------
# Track 2C: contracts, restatement chains, receipts, seats, side letters
# ---------------------------------------------------------------------------

_POSTING_COLS = ["posting_id", "posting_month", "effective_date", "recorded_at", "supersedes_posting_id", "account_id", "contract_id",
                 "posting_type", "currency", "amount_minor", "fx_rate", "status", "thread_ref"]


def _posting_usd(row: tuple[Any, ...]) -> Decimal:
    return Decimal(row[9]) / (10 ** CURRENCY_EXPONENT[row[8]]) * row[10]


def _active_at(rows: Iterable[tuple[Any, ...]], cutoff: dt.datetime) -> list[tuple[Any, ...]]:
    """Posted rows known at `cutoff` that nothing known at `cutoff` has superseded."""
    known = [r for r in rows if r[3] < cutoff and r[11] == "posted"]
    replaced = {r[4] for r in known if r[4] is not None}
    return [r for r in known if r[0] not in replaced]


def _q3_close(postings: list[tuple[Any, ...]]) -> dict[str, Any]:
    """Q3 ledger totals in USD as known at the end of September, overall and per contract."""
    first, last = Q3_START.date(), Q3_END.date()
    contracts: dict[str, dict[str, Decimal]] = defaultdict(lambda: defaultdict(Decimal))
    for r in _active_at(postings, Q3_END):
        if r[6] and first <= r[2] < last:
            contracts[r[6]][r[7]] += _posting_usd(r)
    for c in contracts.values():
        c["closing_deferred"] = c["deferred_open"] + c["deferred_billing"] - c["revenue_recognized"]
    replaced = {r[4] for r in postings if r[4] is not None and r[3] < Q3_END and r[11] == "posted"}
    return {
        "contracts": contracts,
        "recognized": sum((c["revenue_recognized"] for c in contracts.values()), Decimal(0)),
        "closing": sum((c["closing_deferred"] for c in contracts.values()), Decimal(0)),
        "superseded": sum((_posting_usd(r) for r in postings if r[0] in replaced and r[7] == "revenue_recognized" and first <= r[2] < last), Decimal(0)),
    }


def _build_finance(rng: random.Random, events: _Events, merges: _Merges) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    ids = _MonthlyIds(rng, POSTINGS_PER_MONTH)
    postings: list[tuple[Any, ...]] = []
    quarters = [dt.date(y, m, 1) for y in (2025, 2026) for m in (1, 4, 7, 10)]
    q3 = Q3_MONTHS[0]
    fx = {(q, c): Decimal(1) for q in quarters for c in CURRENCY_EXPONENT}
    for q in quarters:
        fx[(q, "EUR")] = Decimal(str(round(rng.uniform(1.05, 1.16), 6)))
        fx[(q, "GBP")] = Decimal(str(round(rng.uniform(1.24, 1.34), 6)))
        fx[(q, "JPY")] = Decimal(str(round(rng.uniform(0.0063, 0.0071), 6)))

    order = rng.sample(list(CONTRACT_ACCOUNTS), len(CONTRACT_ACCOUNTS))
    flagged = order[:72]
    plan = _outcome_plan(rng, 25, 25, {"paid_within_days": (5, 5), "max_seats": (3, 3), "min_seats": (3, 3)})
    kind_of = {index: (status, kind, holds) for index, (status, kind, holds) in zip(flagged, plan)}

    # Most condition-tested customers are consolidated mid-quarter, so their receipts and seats sit on
    # the surviving account.
    successors = iter(rng.sample(list(CONTRACT_SUCCESSORS), len(CONTRACT_SUCCESSORS)))
    tested = [i for i in flagged if kind_of[i][1]]
    moving = [i for i in tested if rng.random() < 0.6] + rng.sample([i for i in flagged if not kind_of[i][1]], 10) + rng.sample(order[72:], 226 - 24)
    for n, index in enumerate(moving):
        early = index in kind_of
        effective = dt.date(2026, 7, 14) + dt.timedelta(days=rng.randint(0, 20)) if early else dt.date(2025, 3, 1) + dt.timedelta(days=rng.randint(0, 600))
        middle = _acct(next(successors))
        merges.add(_acct(index), middle, effective)
        if n < 12:
            merges.add(middle, _acct(next(successors)), effective + dt.timedelta(days=rng.randint(2, 9)))

    def post(day: dt.date, recorded: dt.datetime, index: int, kind: str, currency: str, amount: int, *, contract: bool = True,
             supersedes: int | None = None, status: str = "posted", thread: str | None = None) -> int:
        month = _month(day)
        quarter = dt.date(day.year, (day.month - 1) // 3 * 3 + 1, 1)
        posting_id = ids.take(month)
        postings.append((posting_id, month, day, recorded.replace(microsecond=0), supersedes, merges.on(_acct(index), day),
                         f"ctr_{_digest(f'ent:contract:{index}', 9)}" if contract else None, kind, currency, amount,
                         fx[(quarter, currency)], status, thread))
        return posting_id

    def stamp(day: dt.date) -> dt.datetime:
        return _midnight(day) + dt.timedelta(seconds=rng.randint(3_600, 82_000))

    seats_at_close: dict[int, int] = {}
    paid_after: dict[int, int] = {}
    for index in order:
        currency = rng.choices(("USD", "EUR", "GBP", "JPY"), (0.6, 0.22, 0.13, 0.05))[0]
        scale = {"USD": 100, "EUR": 100, "GBP": 100, "JPY": 150}[currency]
        monthly = rng.randint(8_000, 80_000) * scale
        deferred = monthly * rng.randint(5, 8)
        status, kind, holds = kind_of.get(index, (None, None, False))
        first_row = len(postings)
        for q in quarters:
            months = [q, _next_month(q), _next_month(_next_month(q))]
            close = _midnight(_next_month(months[2]))
            post(q, stamp(q), index, "deferred_open", currency, deferred)
            bill_day = q + dt.timedelta(days=rng.randint(2, 9) if kind == "paid_within_days" and q == q3 else rng.randint(2, 24))
            billed = int(monthly * 3 * rng.uniform(0.92, 1.12))
            billing_id = post(bill_day, stamp(bill_day), index, "deferred_billing", currency, billed)
            if rng.random() < 0.03:
                post(bill_day, stamp(bill_day + dt.timedelta(days=rng.randint(3, 40))), index, "deferred_billing", currency, int(billed * rng.uniform(0.85, 1.1)), supersedes=billing_id)
            post(bill_day, stamp(bill_day), index, "invoice", currency, billed)

            lag = rng.randint(12, 58)
            restated_lag = None
            if kind == "paid_within_days" and q == q3:
                lag = rng.randint(14, 24) if holds else rng.randint(38, 55)
                # In some cases the bank date is corrected before close and the corrected date decides the answer.
                if rng.random() < 0.4:
                    restated_lag, lag = lag, (rng.randint(36, 48) if holds else rng.randint(14, 24))
                paid_after[index] = restated_lag or lag
            paid_day = bill_day + dt.timedelta(days=lag)
            if _midnight(paid_day) < DATA_END:
                receipt = post(paid_day, stamp(paid_day), index, "cash_receipt", currency, billed, contract=False)
                if restated_lag is not None:
                    correct_day = bill_day + dt.timedelta(days=restated_lag)
                    post(correct_day, stamp(max(paid_day, correct_day) + dt.timedelta(days=2)), index, "cash_receipt", currency, billed, contract=False, supersedes=receipt)

            for month in months:
                day = month + dt.timedelta(days=rng.randint(24, 27))
                if _midnight(day) >= DATA_END:
                    continue
                amount = int(monthly * rng.uniform(0.94, 1.06))
                original = post(day, stamp(day), index, "revenue_recognized", currency, amount)
                chance = (0.35 if index in kind_of else 0.07) if q == q3 else 0.03
                if rng.random() >= chance:
                    continue
                before = min(close, DATA_END) - dt.timedelta(hours=1)
                room = max(1, int((before - _midnight(day + dt.timedelta(days=1))).total_seconds()))
                in_time = sorted(_midnight(day + dt.timedelta(days=1)) + dt.timedelta(seconds=rng.randrange(room)) for _ in range(2))
                late = close + dt.timedelta(hours=rng.randint(3, 110))
                shape = rng.choice(("once", "twice", "after_close", "once_then_after_close", "next_quarter", "late_original"))
                revised = int(amount * rng.uniform(0.55, 0.93))
                if shape in ("once", "twice", "once_then_after_close"):
                    second = post(day, in_time[0], index, "revenue_recognized", currency, revised, supersedes=original)
                    if shape == "twice":
                        post(day, in_time[1] + dt.timedelta(minutes=5), index, "revenue_recognized", currency, int(amount * rng.uniform(0.6, 1.2)), supersedes=second)
                    elif shape == "once_then_after_close" and late < DATA_END:
                        post(day, late, index, "revenue_recognized", currency, int(amount * rng.uniform(0.4, 0.9)), supersedes=second)
                elif shape == "next_quarter" and close < DATA_END:
                    post(close.date() + dt.timedelta(days=rng.randint(3, 20)), in_time[0], index, "revenue_recognized", currency, amount, supersedes=original)
                elif late < DATA_END:
                    post(day, late, index, "revenue_recognized", currency, revised, supersedes=original if shape == "after_close" else None)
                if rng.random() < 0.1:
                    post(day, stamp(day), index, "revenue_recognized", currency, amount, status="voided")

            active = [r for r in _active_at(postings[first_row:], close) if q <= r[2] < close.date()]
            moved = Counter({t: sum(r[9] for r in active if r[7] == t) for t in ("deferred_open", "deferred_billing", "revenue_recognized")})
            deferred = moved["deferred_open"] + moved["deferred_billing"] - moved["revenue_recognized"]
            assert deferred > 0

        seats = rng.randint(60, 900)
        for month in MONTHS:
            taken = _midnight(_next_month(month)) - dt.timedelta(hours=3)
            count = max(20, int(seats * rng.uniform(0.96, 1.05)))
            if kind in ("max_seats", "min_seats") and month < Q3_MONTHS[2]:
                # Earlier snapshots point the other way, so only the 30 September one gives the right answer.
                count = int(seats * (1.35 if (kind == "max_seats") == holds else 0.7))
            if month == Q3_MONTHS[2]:
                seats_at_close[index] = count
            events.add(taken, "seat_snapshot", "in_app", account=merges.on(_acct(index), taken.date()), tier="enterprise",
                       attrs={"seats": count, "source": "license_service"})

    per_contract = _q3_close(postings)["contracts"]
    briefs, deals = [], []
    for i, index in enumerate(flagged):
        status, kind, holds = kind_of[index]
        contract = f"ctr_{_digest(f'ent:contract:{index}', 9)}"
        mechanism = ("catch_up", "prospective")[i % 2]
        unit = "usd" if i % 5 == 4 else "pct"
        mine = per_contract[contract]
        base = float(mine["revenue_recognized" if mechanism == "catch_up" else "closing_deferred"])
        while True:
            if unit == "pct":
                draft, final = rng.sample([v / 2 for v in range(5, 31)], 2)
                gap = abs(draft - final) / 100 * base
            else:
                draft, final = (rng.randrange(3_000, 24_000, 250) for _ in range(2))
                gap = abs(draft - final)
            if gap >= 1_500:
                break
        condition = None
        if kind == "paid_within_days":
            condition = (kind, 30.0, "the contract's Q3 2026 invoice was paid within 30 days of the invoice date")
            assert (paid_after[index] <= 30) == holds
        elif kind:
            seats = seats_at_close[index]
            up = (kind == "max_seats") == holds
            limit = int(seats * (1.12 if up else 0.88))
            clause = "no more than" if kind == "max_seats" else "at least"
            condition = (kind, float(limit), f"the customer has {clause} {limit} active seats on the 30 September 2026 seat snapshot")

        def phrase(v: float, unit: str = unit, mechanism: str = mechanism) -> str:
            if mechanism == "catch_up":
                amount = f"{v:g}% of the revenue recognized on the contract in Q3 2026" if unit == "pct" else f"${v:,}"
                return f"a price concession of {amount}, for service already delivered, taken against Q3 recognized revenue now"
            amount = f"{v:g}% of the contract's deferred balance at 30 September 2026" if unit == "pct" else f"${v:,}"
            return f"a price concession of {amount}, covering only the remaining term, taken out of the deferred balance and leaving Q3 revenue alone"

        brief = _make_brief(rng, "t2c", i, ref=contract, status=status, phrase=phrase, mechanism=mechanism, unit=unit, draft=draft, final=final, condition=condition)
        opened = _random_ts(rng, dt.datetime(2026, 8, 6, tzinfo=UTC), dt.datetime(2026, 9, 14, tzinfo=UTC))
        brief.update(entity_kind="contract", entity_id=contract, opened_at=opened, channel="deal_desk" if i % 4 else "email")
        briefs.append(brief)
        deals.append({"brief": brief, "status": status, "active": status == "approved" or (status == "conditional" and holds),
                      "mechanism": mechanism, "unit": unit, "value": float(final), "phrase": phrase})
        memo_day = opened.date()
        post(memo_day, opened + dt.timedelta(minutes=20), index, "amendment_memo", "USD", 0, thread=brief["key"])

    # Restatements that move month by month: July entry, replaced in August, replaced again in September or,
    # for a quarter of them, pushed out of Q3 altogether.
    replaced = {r[4] for r in postings if r[4] is not None}
    july: dict[str, list[tuple[Any, ...]]] = defaultdict(list)
    for r in postings:
        if r[7] == "revenue_recognized" and r[1] == q3:
            july[r[6]].append(r)
    contract_of = {index: f"ctr_{_digest(f'ent:contract:{index}', 9)}" for index in order}
    clean = [i for i in order if len(july[contract_of[i]]) == 1 and july[contract_of[i]][0][11] == "posted" and july[contract_of[i]][0][0] not in replaced]
    moved_contracts = {}
    for n, index in enumerate([i for i in clean if i in kind_of][:16] + rng.sample([i for i in clean if i not in kind_of], 44)):
        first = july[contract_of[index]][0]
        amount, currency = first[9], first[8]
        august, september = dt.date(2026, 8, rng.randint(24, 27)), dt.date(2026, 9, rng.randint(23, 26))
        second = post(august, stamp(august + dt.timedelta(days=1)), index, "revenue_recognized", currency, int(amount * rng.uniform(0.6, 0.9)), supersedes=first[0])
        third_day = september if n % 4 else dt.date(2026, 10, rng.randint(5, 20))
        post(third_day, stamp(september + dt.timedelta(days=2)), index, "revenue_recognized", currency, int(amount * rng.uniform(0.45, 1.1)), supersedes=second)
        moved_contracts[contract_of[index]] = 0
    for r in _active_at([r for r in postings if r[6] in moved_contracts], Q3_END):
        if Q3_START.date() <= r[2] < Q3_END.date() and r[7] in ("deferred_open", "deferred_billing", "revenue_recognized"):
            moved_contracts[r[6]] += -r[9] if r[7] == "revenue_recognized" else r[9]
    assert min(moved_contracts.values()) > 0
    for n, r in enumerate(postings):
        if r[6] in moved_contracts and r[7] == "deferred_open" and r[2] == Q3_END.date():
            postings[n] = (*r[:9], moved_contracts[r[6]], *r[10:])

    return briefs, {
        "deals": deals, "postings": postings, "post": post, "contract_of": contract_of,
        "routine": [i for i in order if i not in kind_of],
    }


# ---------------------------------------------------------------------------
# Track 2D: late shipments and liability negotiations
# ---------------------------------------------------------------------------

_SHIPMENT_COLS = ["shipment_id", "ship_month", "shipped_at", "promised_at", "delivered_at", "customs_docs_at", "dest_timezone", "account_id",
                  "carrier_code", "origin_port", "dest_port", "incoterm", "hs_code", "declared_value_usd", "daily_penalty_rate_bps", "status", "thread_ref",
                  "booking_ref", "recorded_at"]


def _days_late(promised: dt.datetime, delivered: dt.datetime, tz: str) -> int:
    zone = ZoneInfo(tz)
    return (delivered.astimezone(zone).date() - promised.astimezone(zone).date()).days


def _supply_phrase(v: float, mechanism: str) -> str:
    if mechanism == "customer_waiver":
        return f"the customer gives up {v:g}% of the late-delivery credit we owe them on this shipment"
    if mechanism == "carrier_split":
        return f"the carrier reimburses us for {v:g}% of the late-delivery credit on this shipment"
    return f"the late-delivery credit on this shipment is limited to a maximum of ${v:,}"


def _build_supply(rng: random.Random) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    ids = _MonthlyIds(rng, SHIPMENTS_PER_MONTH)
    by_month: dict[dt.date, list[tuple[Any, ...]]] = defaultdict(list)
    ports = list(PORTS)
    late_q3: list[dict[str, Any]] = []
    routine: dict[dt.date, list[dict[str, Any]]] = defaultdict(list)

    def ship(month: dt.date, *, incoterm: str | None = None, days_late: float | None = None, value: int | None = None, bps: int | None = None,
             docs_after_hours: float | None = None, latest: dt.datetime | None = None, thread: str | None = None, abroad: bool = False,
             shipment_id: int | None = None) -> dict[str, Any] | None:
        shipped = _random_ts(rng, _midnight(month), min(_midnight(_next_month(month)), DATA_END, latest or DATA_END))
        origin = rng.choice(ports)
        if abroad or rng.random() < 0.86:
            dest = rng.choice([p for p in ports if p[:2] != origin[:2]])
        else:
            origin, dest = rng.choice((("USLAX", "USNYC"), ("USSAV", "USLGB"), ("CNSHA", "CNNGB"), ("USNYC", "USSAV"), ("CNNGB", "CNSHA")))
        tz = PORTS[dest][1]
        arrival_day = (shipped + dt.timedelta(days=rng.randint(14, 26) if latest else rng.randint(14, 40))).astimezone(ZoneInfo(tz)).date()
        promised = dt.datetime.combine(arrival_day, dt.time(rng.randint(8, 19), rng.choice((0, 15, 30, 45))), ZoneInfo(tz)).astimezone(UTC)
        if days_late is None:
            days_late = rng.uniform(0.02, 0.55) if rng.random() < 0.28 else rng.uniform(0.6, 12)
        delivered = (promised + dt.timedelta(days=days_late)).replace(microsecond=0)
        if delivered >= DATA_END:
            return None
        row_id = shipment_id or ids.take(month)
        row = {
            "id": row_id, "month": month, "origin": origin, "dest": dest, "incoterm": incoterm or rng.choice(SELLER_RISK_TERMS if rng.random() < 0.4 else OTHER_TERMS),
            "hs": rng.choice(HS_CODES), "value": value or rng.randint(4_000, 60_000), "bps": bps or rng.randint(15, 60), "tz": tz,
            "shipped": shipped, "promised": promised, "delivered": delivered,
            "docs": delivered + dt.timedelta(minutes=int(60 * (docs_after_hours if docs_after_hours is not None else rng.uniform(-60, 80)))),
        }
        row["days"] = _days_late(promised, delivered, tz)
        row["in_scope"] = row["incoterm"] in SELLER_RISK_TERMS and origin[:2] != dest[:2] and row["days"] > 0
        row["credit"] = Decimal(row["value"]) * row["bps"] * row["days"] / 10_000
        by_month[month].append((
            row["id"], month, shipped, promised, delivered, row["docs"], tz, _acct(rng.randrange(N_ACCOUNTS)), rng.choice(CARRIERS), origin, dest,
            row["incoterm"], row["hs"], row["value"], row["bps"], "delivered", thread,
            f"BK{_digest(f'ent:booking:{row_id}', 12).upper()}", delivered + dt.timedelta(minutes=5 + row_id % 340),
        ))
        if month in Q3_MONTHS and row["in_scope"]:
            late_q3.append(row)
        elif thread is None:
            row["position"] = len(by_month[month]) - 1
            routine[month].append(row)
        return row

    for month in MONTHS:
        for _ in range(2_600):
            ship(month)

    plan = _outcome_plan(rng, 23, 23, {"docs_within_hours": (5, 5), "discharge_port": (3, 3), "hs_heading": (3, 3)})
    cases = [(status, kind, holds, True) for status, kind, holds in plan]
    # Agreements on shipments we do not owe a credit for: buyer-risk terms, or on time by the local calendar.
    cases += [("approved", None, True, False)] * 8
    rng.shuffle(cases)
    briefs, deals = [], []
    for i, (status, kind, holds, in_scope) in enumerate(cases):
        month = Q3_MONTHS[0] if i % 5 < 3 else Q3_MONTHS[1]
        hours = rng.choice((12, 24, 36, 48))
        docs_after = None
        if kind == "docs_within_hours":
            docs_after = hours - rng.uniform(3, 9) if holds else hours + rng.uniform(4, 20)
        shipment_id = ids.take(month)
        key = f"th_{_digest(f'ent:t2d:thread:{i}:{shipment_id}', 12)}"
        common = dict(value=rng.randrange(250_000, 900_000, 1_000), bps=rng.randint(40, 80), docs_after_hours=docs_after,
                      latest=dt.datetime(2026, 8, 14, tzinfo=UTC), thread=key, abroad=True, shipment_id=shipment_id)
        if in_scope:
            row = ship(month, incoterm=rng.choice(SELLER_RISK_TERMS), days_late=rng.uniform(4.6, 12), **common)
        elif i % 2:
            row = ship(month, incoterm=rng.choice(("FOB", "CIF", "CIP", "FCA")), days_late=rng.uniform(4.6, 12), **common)
        else:
            row = ship(month, incoterm=rng.choice(SELLER_RISK_TERMS), days_late=0.05, **common)
        assert row is not None and row["in_scope"] == in_scope, (i, row)

        credit = float(row["credit"])
        mechanism = ("customer_waiver", "carrier_split", "cap")[i % 3]
        if mechanism == "cap" and credit < 8_000:
            mechanism = "carrier_split"
        unit = "usd" if mechanism == "cap" else "pct"
        if mechanism == "cap":
            final = int(credit * rng.uniform(0.3, 0.65) // 250 * 250)
            draft = int(credit * rng.uniform(0.72, 0.92) // 250 * 250)
        else:
            draft, final = rng.choice([(a, b) for a in range(20, 101, 5) for b in range(20, 101, 5) if abs(a - b) >= 15])
        condition = None
        if kind == "docs_within_hours":
            condition = (kind, float(hours), f"the customs documents were uploaded no later than {hours} hours after delivery")
        elif kind == "discharge_port":
            port = row["dest"] if holds else rng.choice([p for p in ports if p[:2] != row["dest"][:2] and p != row["origin"]])
            condition = (kind, port, f"the shipment was discharged at {PORTS[port][0]}")
        elif kind == "hs_heading":
            heading = row["hs"].split(".")[0]
            heading = heading if holds else rng.choice([h.split(".")[0] for h in HS_CODES if h.split(".")[0] != heading])
            condition = (kind, heading, f"the goods are classified under HS heading {heading}")

        def phrase(v: float, unit: str = unit, mechanism: str = mechanism) -> str:
            return _supply_phrase(v, mechanism)

        brief = _make_brief(rng, "t2d", i, ref=str(row["id"]), status=status, phrase=phrase, mechanism=mechanism, unit=unit, draft=draft, final=final, condition=condition)
        assert brief["key"] == key
        opened = row["delivered"] + dt.timedelta(hours=rng.randint(6, 60))
        brief.update(entity_kind="shipment", entity_id=str(row["id"]), opened_at=opened, channel="carrier_ops" if i % 4 else "email")
        briefs.append(brief)
        deals.append({"brief": brief, "status": status, "active": in_scope and (status == "approved" or (status == "conditional" and holds)),
                      "mechanism": mechanism, "unit": unit, "value": float(final), "phrase": phrase, "credit": credit})
    return briefs, {
        "deals": deals, "by_month": by_month, "routine": routine, "late_rows": late_q3, "ids": ids,
    }


# ---------------------------------------------------------------------------
# Later decisions, general rules, near misses and routine activity
# ---------------------------------------------------------------------------

_PLACEMENT = ("entity_kind", "entity_id", "channel", "opened_at", "sent")
_CREDIT_RULE_FROM = dt.date(2026, 8, 15)
_CREDIT_CAP_PCT = 10
_DECIDERS = {"t2b": "Finance", "t2c": "the CFO's office, after talking to Legal,", "t2d": "the claims team"}
_RULING_REASONS = {
    "t2b": {
        "cancelled": ("a second look at the delivery report shows no shortfall", "the annual agreement with this partner does not allow credits of this kind",
                      "the person who agreed to it had no authority to do so"),
        "changed": ("only part of the shortfall can be confirmed", "the agreed figure is above what the annual agreement allows", "the shortfall was calculated incorrectly"),
    },
    "t2c": {
        "cancelled": ("the person who agreed to it had no authority to do so", "the master agreement rules out concessions of this kind",
                      "the service issue behind it turned out not to be ours"),
        "changed": ("the agreed figure is above the limit for this contract", "only part of the service issue was ours", "the figure was calculated incorrectly"),
    },
    "t2d": {
        "cancelled": ("the person who settled it had no authority to do so", "the freight agreement does not allow settlements of this kind",
                      "the other party's head office never accepted it and we agree with them"),
        "changed": ("the settled figure is not what the freight agreement allows", "the delay was only partly down to the reason given", "the figure was calculated incorrectly"),
    },
}


def _plain(value: float) -> float | int:
    return int(value) if value == int(value) else value


def _schedule(rng: random.Random, brief: dict[str, Any], opened: dt.datetime, end: dt.datetime = Q3_END - dt.timedelta(hours=8)) -> None:
    brief["opened_at"] = opened
    brief["sent"] = _send_times(rng, opened, end, brief["n_messages"])


def _schedule_deals(rng: random.Random, deals: list[dict[str, Any]], boundary: dt.date | None = None) -> None:
    """Date every message. Nobody closes a deal within half a day of `boundary`."""
    for deal in deals:
        brief = deal["brief"]
        while True:
            _schedule(rng, brief, brief["opened_at"])
            if boundary is None or brief["sent"][-1] < _midnight(boundary) - dt.timedelta(hours=12) or brief["sent"][-2] > _midnight(boundary) + dt.timedelta(hours=12):
                break


def _rule_deals(rng: random.Random, deals: list[dict[str, Any]], stands: list[dict[str, Any]],
                new_terms: Callable[[dict[str, Any]], tuple[float, str]], untouched: Iterable[dict[str, Any]] = ()) -> list[dict[str, Any]]:
    """Later email threads that cancel five agreed deals, change five more, and sign off `stands` as they are."""
    excluded = {id(d) for d in (*stands, *untouched)}
    candidates = [d for d in deals if d["active"] and d["brief"]["channel"] != "email" and id(d) not in excluded
                  and d["brief"]["sent"][-1] < Q3_END - dt.timedelta(days=5)]
    changed = rng.sample([d for d in candidates if d["status"] == "approved"], 5)
    cancelled = rng.sample([d for d in candidates if all(d is not c for c in changed)], 5)
    briefs = []
    for ruling, chosen in (("cancelled", cancelled), ("changed", changed), ("stands", stands)):
        for deal in chosen:
            task, ref = deal["brief"]["task"], deal["brief"]["ref"]
            old, decider = deal["phrase"](_plain(deal["value"])), _DECIDERS[task]
            figures, expect = [deal["value"]], {"ruling": ruling}
            if ruling == "stands":
                ending = f"in the last message {decider} signs off the agreed terms unchanged and restates the figure: {old}"
            elif ruling == "cancelled":
                ending = (f"in the last message {decider} decides that the deal no longer applies, because {rng.choice(_RULING_REASONS[task][ruling])}. "
                          "It is not replaced by anything and nothing is left to discuss")
                if deal["status"] == "conditional":
                    old += ", subject to a condition"
            else:
                value, unit = new_terms(deal)
                ending = (f"in the last message {decider} replaces the agreed figure, because {rng.choice(_RULING_REASONS[task][ruling])}. "
                          f"What applies from now on is: {deal['phrase'](_plain(value), unit)}. The earlier figure is gone")
                figures.append(value)
                expect.update(value=float(value), unit=unit)
                deal.update(value=float(value), unit=unit)
            brief = {
                "key": f"th_{_digest(f'ent:{task}:ruling:{ref}', 12)}", "task": task, "kind": "ruling", "ref": ref,
                "n_messages": rng.choice((2, 3, 3)), "tone": rng.choice(_TONES),
                "beats": [f"The opening message asks for a decision on what was agreed earlier: {old}. The writer is asking a colleague, not the other company.",
                          f"Ending: {ending}."],
                "must_include": [f"{f:g}" for f in figures], "expect": expect,
                "entity_kind": deal["brief"]["entity_kind"], "entity_id": deal["brief"]["entity_id"], "channel": "email",
            }
            _schedule(rng, brief, deal["brief"]["sent"][-1] + dt.timedelta(hours=rng.uniform(6, 60)))
            briefs.append(brief)
            deal["ruling"] = ruling
            deal["decided_at"] = brief["sent"][-1]
            deal["active"] = ruling != "cancelled"
    return briefs


def _room_brief(rng: random.Random, task: str, room: str, beats: list[str], figures: list[Any], expect: dict[str, Any], opened: dt.datetime,
                *, kind: str = "rule", topic: str = "room") -> dict[str, Any]:
    brief = {
        "key": f"th_{_digest(f'ent:{task}:{topic}', 12)}", "task": task, "kind": kind, "ref": room, "n_messages": 4, "tone": "practical and a little hurried",
        "beats": beats, "must_include": [f if isinstance(f, str) else f"{f:g}" for f in figures], "expect": {"rule": True, **expect} if expect else {"rule": False},
        "entity_kind": "workspace", "entity_id": room, "channel": "slack",
    }
    _schedule(rng, brief, opened)
    return brief


def _growth_rulings(rng: random.Random, growth: dict[str, Any]) -> list[dict[str, Any]]:
    """The general cap on late credits, and Finance's decisions on single campaigns."""
    deals, spend_cents = growth["deals"], growth["spend_cents"]
    _schedule_deals(rng, deals, _CREDIT_RULE_FROM)
    active = [d for d in deals if d["active"]]

    def spend(d: dict[str, Any]) -> float:
        return spend_cents[d["brief"]["ref"]] / 100

    def credit_pct(d: dict[str, Any]) -> float:
        return d["value"] if d["unit"] == "pct" else 100 * d["value"] / spend(d)

    def share(d: dict[str, Any]) -> float:
        return growth["invalid_pct"][d["brief"]["ref"]]

    large = [d for d in active if d["brief"]["sent"][-1] >= _midnight(_CREDIT_RULE_FROM) and credit_pct(d) > _CREDIT_CAP_PCT + 1]
    limits = [n / 2 for n in range(12, 27) if all(abs(share(d) - n / 2) > 0.25 for d in active)]
    limit = max(limits, key=lambda t: min(sum(share(d) >= t for d in large), 2 * sum(share(d) < t for d in large)))
    capped = [d for d in large if share(d) >= limit]
    assert len(capped) >= 8 and any(share(d) < limit for d in large), (len(capped), len(large))

    signable = [d for d in active if d["status"] == "approved" and d["brief"]["channel"] != "email" and d["brief"]["sent"][-1] < Q3_END - dt.timedelta(days=5)]
    stands = rng.sample([d for d in signable if any(d is c for c in capped)], 3)
    stands += rng.sample([d for d in signable if all(d is not c for c in capped)], 1)

    def new_terms(d: dict[str, Any]) -> tuple[float, str]:
        # At or below the cap, so it makes no difference whether the general rule is applied on top.
        top = min(credit_pct(d) * 0.75, _CREDIT_CAP_PCT - 0.5)
        if d["unit"] == "pct":
            return max(1.0, rng.randint(4, max(4, int(top * 2))) / 2), "pct"
        return int(spend(d) * rng.uniform(0.4, 1.0) * top / 100 // 50 * 50), "usd"

    briefs = _rule_deals(rng, deals, stands, new_terms, untouched=capped)
    cap, day = _CREDIT_CAP_PCT, f"{_CREDIT_RULE_FROM.day} August 2026"
    memo = _room_brief(rng, "t2b", "growth-ops", [
        "The opening message complains that partners with a lot of invalid clicks still get large make-good credits agreed. It suggests that from 1 September 2026 such a "
        f"credit should count for at most {cap + 5}% of the campaign's Q3 spend wherever invalid clicks are {limit - 3:g}% of the campaign's Q3 clicks or more.",
        "Two colleagues object to the date and to both figures and explain why.",
        f"Ending: the growth finance lead puts other figures in place, starting {day}. A make-good credit settled with the partner on or after {day}, on a campaign where "
        f"invalid clicks are {limit:g}% or more of its Q3 clicks, counts for at most {cap}% of the campaign's Q3 spend. An amount that Finance has signed off by email is exempt.",
    ], [cap, limit, 15], {"from_date": _CREDIT_RULE_FROM.isoformat(), "min_invalid_click_pct": float(limit), "cap_pct": float(cap)}, dt.datetime(2026, 8, 10, 9, 20, tzinfo=UTC))
    while memo["sent"][-1] >= _midnight(_CREDIT_RULE_FROM) - dt.timedelta(hours=8):
        _schedule(rng, memo, memo["opened_at"])
    growth["rules"] = [memo["expect"]]
    return briefs + [memo]


def _finance_rulings(rng: random.Random, finance: dict[str, Any]) -> list[dict[str, Any]]:
    """How large catch-up concessions are booked, and the CFO's decisions on single contracts."""
    deals = finance["deals"]
    _schedule_deals(rng, deals)
    contracts = _q3_close(finance["postings"])["contracts"]
    catch_up = [d for d in deals if d["active"] and d["mechanism"] == "catch_up"]
    opening = {d["brief"]["ref"]: float(contracts[d["brief"]["ref"]]["deferred_open"]) for d in deals}
    limits = [n for n in range(200_000, 510_000, 10_000) if all(abs(opening[d["brief"]["ref"]] / n - 1) > 0.02 for d in deals if d["active"])]
    limit = max(limits, key=lambda n: (min(sum(opening[d["brief"]["ref"]] >= n for d in catch_up), sum(opening[d["brief"]["ref"]] < n for d in catch_up)), n % 50_000 == 0))

    signable = [d for d in deals if d["active"] and d["status"] == "approved" and d["brief"]["channel"] != "email" and d["brief"]["sent"][-1] < Q3_END - dt.timedelta(days=5)]
    stands = rng.sample(signable, 2)

    def new_terms(d: dict[str, Any]) -> tuple[float, str]:
        base = float(contracts[d["brief"]["ref"]]["revenue_recognized" if d["mechanism"] == "catch_up" else "closing_deferred"])
        while True:
            value = rng.randint(4, 30) / 2 if d["unit"] == "pct" else rng.randrange(3_000, 24_000, 250)
            if abs(value - d["value"]) * (base / 100 if d["unit"] == "pct" else 1) >= 1_500:
                return value, d["unit"]

    briefs = _rule_deals(rng, deals, stands, new_terms)
    memo = _room_brief(rng, "t2c", "finance-close", [
        "The opening message says that taking catch-up price concessions entirely against Q3 recognized revenue looks wrong on contracts with a lot still deferred. It suggests "
        f"splitting them 80% against Q3 recognized revenue and 20% out of closing deferred wherever the contract's opening deferred balance for Q3 was at least ${limit + 150_000:,}.",
        "Two colleagues object to the split and to the threshold and explain why.",
        "Ending: the revenue accounting lead puts other figures in place for the Q3 2026 close. A catch-up concession on a contract whose opening deferred balance for Q3 was "
        f"${limit:,} or more is taken 50% against Q3 recognized revenue and 50% out of closing deferred. On all other contracts it stays entirely against Q3 recognized revenue.",
    ], [limit, 50], {"min_opening_deferred_usd": float(limit), "q3_share_pct": 50.0}, dt.datetime(2026, 9, 15, 13, 5, tzinfo=UTC))
    finance["rule"] = memo["expect"]
    return briefs + [memo]


def _supply_rulings(rng: random.Random, supply: dict[str, Any]) -> list[dict[str, Any]]:
    """The claims team's decisions on single shipments."""
    deals = supply["deals"]
    _schedule_deals(rng, deals)
    signable = [d for d in deals if d["active"] and d["status"] == "approved" and d["brief"]["channel"] != "email" and d["brief"]["sent"][-1] < Q3_END - dt.timedelta(days=5)]

    def new_terms(d: dict[str, Any]) -> tuple[float, str]:
        if d["unit"] == "usd":
            return int(d["value"] * rng.choice((0.55, 0.7, 1.25, 1.4)) // 250 * 250), "usd"
        return rng.choice([v for v in range(10, 100, 5) if abs(v - d["value"]) >= 15]), "pct"

    return _rule_deals(rng, deals, rng.sample(signable, 2), new_terms)


def _add_routine_campaigns(rng: random.Random, events: _Events, growth: dict[str, Any]) -> list[str]:
    """Smaller partner campaigns with monthly statements, a few clicks and disputes about earlier statements."""
    taken = {int(code[3:]) for code in growth["codes"]}
    codes = [f"PX-{n}" for n in rng.sample([n for n in range(1_000, 9_999) if n not in taken], 800)]
    first_half = MONTHS[12:18]
    for code in codes:
        begins, ends = rng.randrange(0, 13), rng.randrange(17, 24)
        level = rng.randint(200, 900)
        for month in MONTHS[begins:ends + 1]:
            cents = int(level * rng.uniform(0.8, 1.2) * 100)
            events.add(_midnight(month) + dt.timedelta(hours=6), "ad_spend", "partner", campaign=code, amount=cents, currency="USD",
                       attrs={"platform": "partner", "statement": "monthly"})
            if month in Q3_MONTHS:
                growth["spend_cents"][code] += cents
                for i in range(rng.randint(2, 6)):
                    ts = _random_ts(rng, _midnight(month), _midnight(_next_month(month)) - dt.timedelta(days=1))
                    attrs = {"platform": "partner", "click_ref": _digest(f"{code}:{month}:{i}", 12)}
                    events.add(ts, "ad_click", "partner", campaign=code, geo=rng.choice(_GEOS), session=f"s_{_digest(f'{code}:{month}:{i}:s', 12)}", attrs=attrs)
                    if rng.random() < 0.09:
                        events.add(ts + dt.timedelta(hours=rng.randint(1, 20)), "ivt_flag", "partner", campaign=code, attrs=attrs)
    for month in MONTHS[13:]:
        for code in rng.sample(codes, 500 if month in Q3_MONTHS else 60):
            earlier = rng.choice([m for m in first_half if m < month])
            events.add(_random_ts(rng, _midnight(month), min(_midnight(_next_month(month)), DATA_END)), "spend_dispute", "partner", campaign=code,
                       amount=rng.randint(20_000, 200_000), currency="USD",
                       attrs={"platform": "partner", "raised_by": "growth_finance", "statement_month": f"{earlier:%Y-%m}"})
    return codes


def _log_memo(rng: random.Random, finance: dict[str, Any], index: int, opened: dt.datetime, thread: str, *, next_quarter: bool = False) -> None:
    """Ledger memo for a routine contract thread. None is still in force for Q3 at the end of September."""
    post, day, recorded = finance["post"], opened.date(), opened + dt.timedelta(minutes=20)
    memo = lambda when, stamp, **more: post(when, stamp, index, "amendment_memo", "USD", 0, thread=thread, **more)  # noqa: E731
    if _month(opened) not in Q3_MONTHS:
        memo(day, recorded, status="voided" if rng.random() < 0.4 else "posted")
        return
    before, after = dt.date(2026, 4, 1) + dt.timedelta(days=rng.randrange(91)), dt.date(2026, 10, 1) + dt.timedelta(days=rng.randrange(75))
    if next_quarter:
        memo(after, recorded)
        return
    style = rng.choices(("elsewhere", "voided", "moved"), (2, 5, 3))[0]
    if style == "elsewhere":
        memo(rng.choice((before, after)), recorded)
    elif style == "voided":
        memo(day, recorded, status="voided")
    else:
        first = memo(day, recorded)
        memo(after, recorded + dt.timedelta(hours=rng.uniform(5, 70)), supersedes=first)


def _near_misses(rng: random.Random, codes: list[str], finance: dict[str, Any], supply: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    """Threads that sound like the ones that count but settle nothing for Q3, or settle something we do not owe."""
    out: dict[str, list[dict[str, Any]]] = {"t2b": [], "t2c": [], "t2d": []}
    noun = {"t2b": "make-good credit", "t2c": "price concession"}
    # (what a percentage is taken of, what a flat amount is for) by quarter
    basis = {
        "t2b": {q: (f"of the campaign's {q} 2026 spend", f"for the campaign's {q} 2026 delivery") for q in ("Q2", "Q3")},
        "t2c": {"Q3": ("of the revenue recognized on the contract in Q3 2026", "for service delivered in Q3 2026"),
                "Q4": ("of the fees for the renewal term that starts in Q4 2026", "on the renewal term that starts in Q4 2026")},
    }
    channels = {"t2b": "growth_partner", "t2c": "deal_desk", "t2d": "carrier_ops"}
    for task, refs in (("t2b", rng.sample(codes, NEAR_MISSES_PER_TASK)), ("t2c", rng.sample(finance["routine"], NEAR_MISSES_PER_TASK))):
        what, where = noun[task], "campaign" if task == "t2b" else "contract"
        for i, item in enumerate(refs):
            ref = item if task == "t2b" else finance["contract_of"][item]
            flat = i % 5 in (1, 3)
            draft, final = rng.sample(range(2_000, 20_000, 250) if flat else [v / 2 for v in range(8, 41)], 2)

            def amount(v: float, quarter: str, flat: bool = flat, task: str = task) -> str:
                return f"${v:,} {basis[task][quarter][1]}" if flat else f"{v:g}% {basis[task][quarter][0]}"

            period = None
            figures = [draft]
            if i % 4 == 0:
                period = "Q2" if task == "t2b" else "Q4"
                figures = [draft, final]
                beats = [
                    f"The opening message proposes a {what} of {amount(draft, period)}.",
                    f"The other side counters, and the new figure is a {what} of {amount(final, period)}.",
                    f"Someone mentions in passing that Q3 2026 went fine on this {where} and that nobody is claiming anything for Q3.",
                    f"Ending: the last message confirms the new figure outright, restates it and says that it belongs in the {period} books only.",
                ]
            elif i % 4 == 1:
                beats = [
                    f"The opening message proposes a {what} of {amount(draft, 'Q3')}.",
                    "The other side has gone through the records and found that everything was delivered in full.",
                    "Ending: the side that asked accepts this and drops the request. There is nothing for Q3, in money or in kind.",
                ]
            elif i % 4 == 2:
                beats = [
                    f"The opening message asks whether a {what} of {amount(draft, 'Q3')} would be possible.",
                    "The other side wants to see the numbers behind it first and does not comment on the figure.",
                    "Ending: the last message says the numbers are still missing and that nothing has been agreed for Q3.",
                ]
            else:
                beats = [
                    f"The opening message asks how a {what} for Q3 2026 would be requested if something went wrong.",
                    f"The other side explains the steps, using {amount(draft, 'Q3')} as a made-up example.",
                    f"Ending: the last message says thanks, everything on this {where} is on track and there is nothing to request.",
                ]
            brief = {
                "key": f"th_{_digest(f'ent:{task}:near:{i}:{ref}', 12)}", "task": task, "kind": "near", "ref": ref,
                "n_messages": rng.choice((3, 4, 4, 5)), "tone": rng.choice(_TONES), "beats": beats,
                "must_include": [f"{f:g}" for f in figures], "expect": {"counts": False},
                "entity_kind": where, "entity_id": ref, "channel": channels[task] if i % 5 else "email",
            }
            _schedule(rng, brief, _random_ts(rng, dt.datetime(2026, 7, 6, tzinfo=UTC), dt.datetime(2026, 9, 20, tzinfo=UTC)))
            if task == "t2c":
                _log_memo(rng, finance, item, brief["opened_at"], brief["key"], next_quarter=period is not None)
            out[task].append(brief)

    # Real settlements on late shipments where the buyer carried the risk, so there is no credit to settle.
    pool = [r for month in Q3_MONTHS[:2] for r in supply["routine"][month]
            if r["days"] > 1 and r["incoterm"] in OTHER_TERMS and r["delivered"] < dt.datetime(2026, 9, 18, tzinfo=UTC)]
    for i, row in enumerate(rng.sample(pool, NEAR_MISSES_PER_TASK)):
        row["value"] = rng.randrange(250_000, 900_000, 1_000)
        credit = row["value"] * row["bps"] * row["days"] / 10_000
        mechanism = ("customer_waiver", "carrier_split", "cap")[i % 3]
        unit = "usd" if mechanism == "cap" else "pct"
        if unit == "usd":
            draft, final = (max(500, int(credit * rng.uniform(*span) // 250 * 250)) for span in ((0.72, 0.92), (0.3, 0.65)))
            draft += 250 * (draft == final)
        else:
            draft, final = rng.choice([(a, b) for a in range(20, 101, 5) for b in range(20, 101, 5) if abs(a - b) >= 15])
        status = ("approved", "conditional", "declined", "approved")[i % 4]
        hours = rng.choice((12, 24, 36, 48))
        brief = _make_brief(
            rng, "t2d", 1_000 + i, ref=str(row["id"]), status=status, phrase=lambda v, m=mechanism: _supply_phrase(v, m), mechanism=mechanism, unit=unit, draft=draft, final=final,
            condition=("docs_within_hours", float(hours), f"the customs documents were uploaded no later than {hours} hours after delivery") if status == "conditional" else None,
        )
        brief.update(kind="near", entity_kind="shipment", entity_id=str(row["id"]), channel="carrier_ops" if i % 5 else "email")
        _schedule(rng, brief, row["delivered"] + dt.timedelta(hours=rng.randint(6, 60)))
        _attach_thread(supply, row, brief["key"])
        out["t2d"].append(brief)
    return out


def _attach_thread(supply: dict[str, Any], row: dict[str, Any], thread: str) -> None:
    assert not row.get("thread")
    row["thread"] = thread
    rows, position = supply["by_month"][row["month"]], row["position"]
    current = dict(zip(_SHIPMENT_COLS, rows[position]))
    current.update(declared_value_usd=row["value"], thread_ref=thread)
    rows[position] = tuple(current[c] for c in _SHIPMENT_COLS)


# ---------------------------------------------------------------------------
# Second decisions, amended rules, currencies, payment reversals and voided replacements
# ---------------------------------------------------------------------------

_SECOND_CREDIT_RULE_FROM = dt.date(2026, 9, 1)
_SECOND_CREDIT_CAP_PCT = 6
_LATE_DOCUMENT_HOURS = 72
_CURRENCY_NAMES = {"EUR": "euros", "GBP": "British pounds"}
_SECOND_REASONS = {
    "changed": ("new evidence came in after the first decision", "the first decision was based on an incomplete file", "the first decision looked at the wrong agreement"),
    "cancelled": ("the evidence behind it did not hold up", "an internal audit found that the agreement does not allow it", "it was agreed after the deadline in the agreement had passed"),
}


def _event_rates(rng: random.Random) -> dict[tuple[dt.date, str], Decimal]:
    spans = {"USD": (1.0, 1.0), "EUR": (1.05, 1.16), "GBP": (1.24, 1.34), "JPY": (0.0063, 0.0071)}
    return {(month, currency): Decimal(str(round(rng.uniform(*spans[currency]), 6))) for month in MONTHS for currency in EVENT_CURRENCIES}


def _decision_brief(rng: random.Random, deal: dict[str, Any], opening: str, ending: str, figures: list[float], expect: dict[str, Any],
                    opened: dt.datetime, end: dt.datetime, topic: str) -> dict[str, Any]:
    source = deal["brief"]
    brief = {
        "key": f"th_{_digest('ent:' + source['task'] + ':' + topic + ':' + source['ref'], 12)}", "task": source["task"], "kind": "ruling2", "ref": source["ref"],
        "n_messages": rng.choice((2, 3, 3)), "tone": rng.choice(_TONES),
        "beats": [f"{opening} The writer is asking a colleague, not the other company.", f"Ending: {ending}."],
        "must_include": [f"{f:g}" for f in figures], "expect": expect,
        "entity_kind": source["entity_kind"], "entity_id": source["entity_id"], "channel": "email",
    }
    _schedule(rng, brief, opened, end)
    return brief


def _second_decisions(rng: random.Random, deals: list[dict[str, Any]], steps: list[tuple[str, str]],
                      new_terms: Callable[[dict[str, Any]], tuple[float, str]], *, october: int, recalled: int = 0) -> list[dict[str, Any]]:
    """Emails that overrule an earlier email on the same deal, then emails sent after the reporting date.

    `steps` pairs the earlier decision with the later one. A cancelled deal comes back with a new explicit
    figure. `recalled` more deals are cancelled by a first email. The October emails change nothing that was
    in force at the end of September.
    """
    briefs = []

    def cancels(deal: dict[str, Any]) -> tuple[str, str]:
        task = deal["brief"]["task"]
        return (f"The opening message asks for a decision on what was agreed earlier: {deal['phrase'](_plain(deal['value']), deal['unit'])}.",
                f"in the last message {_DECIDERS[task]} decides that the deal no longer applies, because {rng.choice(_RULING_REASONS[task]['cancelled'])}. "
                "It is not replaced by anything and nothing is left to discuss")
    open_deals = [d for d in deals if d["status"] == "approved" and not d.get("excused") and d.get("decided_at", Q3_END) < Q3_END - dt.timedelta(days=4)]
    for before, after in steps:
        deal = rng.choice([d for d in open_deals if d["ruling"] == before and "second" not in d])
        decider, old = _DECIDERS[deal["brief"]["task"]], deal["phrase"](_plain(deal["value"]), deal["unit"])
        figures, expect = [deal["value"]], {"ruling": after}
        reason = rng.choice(_SECOND_REASONS[after])
        if before == "cancelled":
            opening = f"The opening message asks for another look at a deal that was called off a few days ago: {old}."
        else:
            opening = f"The opening message asks for another look at the terms that were confirmed internally a few days ago: {old}."
        if after == "changed":
            value, unit = new_terms(deal)
            lead = "reverses the earlier decision and puts the deal back in force" if before == "cancelled" else "replaces the figure once more"
            ending = f"in the last message {decider} {lead}, because {reason}. What applies from now on is: {deal['phrase'](_plain(value), unit)}. The earlier figure is gone"
            figures.append(value)
            expect.update(value=float(value), unit=unit)
            deal.update(value=float(value), unit=unit)
        else:
            ending = f"in the last message {decider} decides that the deal no longer applies after all, because {reason}. It is not replaced by anything and nothing is left to discuss"
        opened = deal["decided_at"] + dt.timedelta(hours=rng.uniform(8, 40))
        briefs.append(_decision_brief(rng, deal, opening, ending, figures, expect, opened, Q3_END - dt.timedelta(hours=8), "second"))
        deal.update(second=True, decided_at=briefs[-1]["sent"][-1], active=after != "cancelled")

    standing = [d for d in deals if d["active"] and d["status"] == "approved" and "ruling" not in d and not d.get("excused")]
    for _ in range(recalled):
        # Take from the most common side topic, so that no side topic gives away which deals hold.
        side_topics = Counter(d["brief"]["beats"][-1] for d in deals if d["active"])
        early = [d for d in standing if d["active"] and d["brief"]["sent"][-1] < Q3_END - dt.timedelta(days=5)]
        most = max(side_topics[d["brief"]["beats"][-1]] for d in early)
        deal = rng.choice([d for d in early if side_topics[d["brief"]["beats"][-1]] == most])
        opened = deal["brief"]["sent"][-1] + dt.timedelta(hours=rng.uniform(6, 60))
        briefs.append(_decision_brief(rng, deal, *cancels(deal), [deal["value"]], {"ruling": "cancelled"}, opened, Q3_END - dt.timedelta(hours=8), "recalled"))
        deal.update(ruling="cancelled", active=False, decided_at=briefs[-1]["sent"][-1])
    for n, deal in enumerate(rng.sample([d for d in standing if d["active"]], october)):
        task, figures, expect = deal["brief"]["task"], [deal["value"]], {"ruling": "cancelled"}
        opening, ending = cancels(deal)
        if n == 0:
            value, unit = new_terms(deal)
            figures.append(value)
            expect = {"ruling": "changed", "value": float(value), "unit": unit}
            ending = (f"in the last message {_DECIDERS[task]} replaces the agreed figure, because {rng.choice(_RULING_REASONS[task]['changed'])}. "
                      f"What applies from now on is: {deal['phrase'](_plain(value), unit)}. The earlier figure is gone")
        opened = _random_ts(rng, dt.datetime(2026, 10, 2, 8, tzinfo=UTC), dt.datetime(2026, 10, 16, tzinfo=UTC))
        briefs.append(_decision_brief(rng, deal, opening, ending, figures, expect, opened, dt.datetime(2026, 10, 30, tzinfo=UTC), "october"))
        deal["october"] = True
    return briefs


def _growth_later(rng: random.Random, growth: dict[str, Any], events: _Events, merges: _Merges, rates: dict[tuple[dt.date, str], Decimal],
                  currency_of: dict[str, str]) -> list[dict[str, Any]]:
    deals, cents = growth["deals"], growth["spend_cents"]

    def new_terms(d: dict[str, Any]) -> tuple[float, str]:
        # Below both caps, so it makes no difference whether a general rule is applied on top.
        while True:
            pct = rng.randint(4, 2 * _SECOND_CREDIT_CAP_PCT - 1) / 2
            value = pct if d["unit"] == "pct" else int(pct * cents[d["brief"]["ref"]] / 10_000 // 50 * 50)
            if abs(value - d["value"]) >= (1.5 if d["unit"] == "pct" else 500):
                return value, d["unit"]

    briefs = _second_decisions(rng, deals, [("cancelled", "changed"), ("cancelled", "changed"), ("changed", "cancelled"), ("changed", "cancelled"), ("stands", "cancelled")], new_terms, october=3)

    first = growth["rules"][0]
    start = _midnight(_SECOND_CREDIT_RULE_FROM)
    exposed = [d for d in deals if d["active"] and "ruling" not in d and d["brief"]["sent"][-1] >= start]
    assert all(abs(d["brief"]["sent"][-1] - start) > dt.timedelta(hours=12) for d in deals if d["active"] and "ruling" not in d)
    share = lambda d: growth["invalid_pct"][d["brief"]["ref"]]  # noqa: E731
    limits = [n / 2 for n in range(6, int(2 * first["min_invalid_click_pct"])) if all(abs(share(d) - n / 2) > 0.25 for d in exposed)]
    limit = min(limits, key=lambda n: (-sum(share(d) >= n for d in exposed), -n))
    cap, day = _SECOND_CREDIT_CAP_PCT, f"{_SECOND_CREDIT_RULE_FROM.day} September 2026"
    amended = _room_brief(rng, "t2b", "growth-ops", [
        f"The opening message says that the cap on make-good credits for campaigns with many invalid clicks is still too generous. It suggests going down to {cap + 2}% of the campaign's Q3 "
        f"spend and leaving the invalid-click threshold at {first['min_invalid_click_pct']:g}% of the campaign's Q3 clicks.",
        "Two colleagues react. One thinks the suggested cap is still too high, the other thinks the threshold misses too many campaigns.",
        f"Ending: the growth finance lead amends the August rule. A make-good credit settled with the partner on or after {day}, on a campaign where invalid clicks are {limit:g}% or more of its "
        f"Q3 clicks, counts for at most {cap}% of the campaign's Q3 spend. Credits settled with the partner before {day} stay under the August rule. An amount that Finance has set or signed off by email is exempt.",
    ], [cap, limit, cap + 2], {"from_date": _SECOND_CREDIT_RULE_FROM.isoformat(), "min_invalid_click_pct": float(limit), "cap_pct": float(cap)},
        dt.datetime(2026, 8, 27, 8, 40, tzinfo=UTC), kind="rule2", topic="room:amended")
    while amended["sent"][-1] >= start - dt.timedelta(hours=8):
        _schedule(rng, amended, amended["opened_at"])
    idea = _room_brief(rng, "t2b", "growth-ops", [
        "The opening message suggests dropping the cap on make-good credits altogether for the rest of Q3, because partners keep complaining about it.",
        f"One colleague likes the idea. Another would rather raise the cap to {cap + 6}% of the campaign's Q3 spend.",
        "Ending: the growth finance lead says no to both. Nothing changes for Q3 and the idea can come up again in Q4 planning. The last message names no figure.",
    ], [cap + 6], {}, dt.datetime(2026, 9, 16, 10, 5, tzinfo=UTC), kind="rule2", topic="room:idea")
    growth["rules"].append(amended["expect"])
    _localize_growth(rng, growth, events, merges, rates, currency_of)
    return briefs + [amended, idea]


def _in_window(t: dict[str, Any]) -> bool:
    return t["converted_after"] is not None and t["converted_after"] <= CONVERSION_WINDOW


def _paid_by_close(t: dict[str, Any]) -> bool:
    return _in_window(t) and t["ts"] + t["converted_after"] < Q3_END


def _is_mature(t: dict[str, Any]) -> bool:
    return t["ts"] + CONVERSION_WINDOW <= Q3_END


def _localize_growth(rng: random.Random, growth: dict[str, Any], events: _Events, merges: _Merges, rates: dict[tuple[dt.date, str], Decimal], currency_of: dict[str, str]) -> None:
    """Move spend and payments into local currencies, repeat some payments and take some back.

    Dollar values stay within one minor unit of what the threads were written against.
    """
    def local(cents: int, month: dt.date, currency: str) -> tuple[int, Decimal]:
        scale, rate = 10 ** CURRENCY_EXPONENT[currency], rates[(month, currency)]
        minor = int((Decimal(cents) / 100 / rate * scale).to_integral_value())
        return minor, Decimal(minor) / scale * rate

    paid = {(t["paid_by"], t["ts"] + t["converted_after"]): t for t in growth["q2"] + growth["q3"] if t["converted_after"] is not None}
    # Conversion counts that a credit depends on: two that only hold until payments are taken back, and
    # failing ones that repeated payments push over the line.
    repeats: Counter[int] = Counter()
    reversed_ids: set[int] = set()
    pinned: set[str] = set()
    tested = [d for d in growth["deals"] if d["brief"]["expect"].get("condition_kind") == "min_conversions"]
    flipped = {id(d) for d in rng.sample([d for d in tested if d["active"]], 2)}
    for d in tested:
        code, need = d["brief"]["ref"], int(d["brief"]["expect"]["condition_value"])
        pinned.add(code)
        mine = [t for t in growth["q3"] if t["campaign"] == code and _paid_by_close(t)]
        early = [t for t in mine if _is_mature(t) and t["ts"] + t["converted_after"] < Q3_END - dt.timedelta(days=8)]
        if id(d) in flipped:
            reversed_ids |= {id(t) for t in rng.sample(early, len(mine) - need + 1)}
            d["active"] = False
        elif len(mine) < need:
            for t in rng.choices(early, k=need - sum(map(_is_mature, mine))):
                repeats[id(t)] += 1

    campaigns = sorted({r[8] for rows in events.by_month.values() for r in rows if r[6] == "ad_spend"})
    billed_in = {c: rng.choices(EVENT_CURRENCIES, (0.62, 0.2, 0.12, 0.06))[0] for c in campaigns}
    billed_in[growth["surge"]] = "EUR"
    spend_usd: dict[str, Decimal] = defaultdict(Decimal)
    payments = []
    for month in MONTHS:
        rows = events.by_month[month]
        for n, r in enumerate(rows):
            if r[6] == "ad_spend":
                currency = billed_in[r[8]]
                minor, usd = local(r[11], month, currency)
                rows[n] = (*r[:11], minor, currency, *r[13:])
                if month in Q3_MONTHS:
                    spend_usd[r[8]] += usd
            elif r[6] == "paid_convert":
                currency = currency_of[r[4]]
                minor, usd = local(r[11], month, currency)
                session = f"s_{_digest(f'checkout:{r[4]}:{r[2].isoformat()}', 12)}"
                rows[n] = (*r[:11], minor, currency, session, r[14])
                payments.append((rows[n], usd, paid.get((r[4], r[2]))))
    assert sum(t is not None for _r, _usd, t in payments) == sum(at < DATA_END for _payer, at in paid)

    counts: Counter[str] = Counter()
    for r, usd, trial in payments:
        at, fixed = r[2], trial is not None and trial["campaign"] in pinned

        def again(when: dt.datetime, kind: str, account: str, attrs: dict[str, Any], r: tuple[Any, ...] = r) -> None:
            events.add(when, kind, "billing", account=account, geo=r[9], tier=r[10], amount=r[11], currency=r[12], session=r[13], attrs=attrs)

        copies = repeats[id(trial)] if fixed else rng.choices((0, 1, 2), (0.91, 0.07, 0.02))[0]
        delay = 0
        for _ in range(copies):
            delay += rng.randint(2, 25)
            if _month(at + dt.timedelta(seconds=delay)) == _month(at):
                again(at + dt.timedelta(seconds=delay), "paid_convert", r[4], json.loads(r[14]))
                counts["repeated"] += trial is not None
        stands = True
        if (id(trial) in reversed_ids) if fixed else rng.random() < 0.08:
            while True:
                back = at + dt.timedelta(hours=rng.uniform(5, 24 * (7 if fixed else 16)))
                won = back + dt.timedelta(days=rng.uniform(2, 12))
                if min(abs(back - Q3_END), abs(won - Q3_END)) > dt.timedelta(hours=6):
                    break
            kind = "payment_refund" if fixed or rng.random() < 0.65 else "chargeback"
            back, won = back.replace(microsecond=0), won.replace(microsecond=0)
            again(back, kind, merges.on(r[4], back.date()), {"source": "billing"})
            stands = back >= Q3_END
            if kind == "chargeback" and rng.random() < 0.4:
                again(won, "chargeback_won", merges.on(r[4], won.date()), {"source": "billing"})
                stands = stands or won < Q3_END
            counts["taken_back"] += trial is not None and not stands
        if trial is not None:
            trial.update(stands=stands, payment_usd=usd)
    for d in tested:
        if not d["active"]:
            continue
        mine = [t for t in growth["q3"] if t["campaign"] == d["brief"]["ref"] and _paid_by_close(t)]
        assert sum(t["stands"] and _is_mature(t) for t in mine) >= d["brief"]["expect"]["condition_value"]
    growth.update(spend_usd=spend_usd, payment_counts=dict(counts))


def _finance_later(rng: random.Random, finance: dict[str, Any], merges: _Merges) -> list[dict[str, Any]]:
    deals, postings = finance["deals"], finance["postings"]
    _add_ledger_cases(rng, finance, merges)
    contracts = _q3_close(postings)["contracts"]

    def base(d: dict[str, Any]) -> float:
        return float(contracts[d["brief"]["ref"]]["revenue_recognized" if d["mechanism"] == "catch_up" else "closing_deferred"])

    def new_terms(d: dict[str, Any]) -> tuple[float, str]:
        while True:
            value = rng.randint(4, 30) / 2 if d["unit"] == "pct" else rng.randrange(3_000, 24_000, 250)
            if abs(value - d["value"]) * (base(d) / 100 if d["unit"] == "pct" else 1) >= 1_500:
                return value, d["unit"]

    briefs = _second_decisions(rng, deals, [("cancelled", "changed"), ("cancelled", "changed"), ("changed", "cancelled"), ("changed", "cancelled"), ("stands", "cancelled")], new_terms, october=3, recalled=4)

    billed_in = {r[6]: r[8] for r in postings if r[7] == "deferred_open"}
    opening = {d["brief"]["ref"]: float(contracts[d["brief"]["ref"]]["deferred_open"]) for d in deals}
    catch_up = [d["brief"]["ref"] for d in deals if d["active"] and d["mechanism"] == "catch_up"]
    earlier = finance["rule"]["min_opening_deferred_usd"]
    options = []
    for limit in range(150_000, 340_000, 10_000):
        if any(abs(opening[d["brief"]["ref"]] / limit - 1) <= 0.03 for d in deals if d["active"]):
            continue
        for currency in _CURRENCY_NAMES:
            above = [c for c in catch_up if opening[c] >= limit]
            exempt = sum(billed_in[c] == currency for c in above)
            between = sum(opening[c] < earlier and billed_in[c] != currency for c in above)
            options.append((min(exempt, 3), min(between, 3), min(len(above) - exempt, len(catch_up) - len(above)), -limit, currency))
    exempt, between, _balance, limit, currency = max(options)
    limit = -limit
    assert exempt >= 2 and between >= 1, options
    share = 30
    amended = _room_brief(rng, "t2c", "finance-close", [
        "The opening message, from an accountant, says that splitting catch-up price concessions half and half still puts too much against Q3 recognized revenue. It suggests "
        f"40% against Q3 recognized revenue and 60% out of closing deferred, without touching the threshold of ${earlier:,.0f} in opening deferred balance.",
        f"Two colleagues react. One wants a lower threshold, the other says that contracts billed in {_CURRENCY_NAMES[currency]} are hedged and should not be split at all.",
        "Ending: the Controller replaces the booking rule from earlier this month for the Q3 2026 close, and the earlier split no longer applies to any contract. A catch-up concession on a contract whose "
        f"opening deferred balance for Q3 was ${limit:,} or more is taken {share}% against Q3 recognized revenue and {100 - share}% out of closing deferred. Contracts billed in "
        f"{_CURRENCY_NAMES[currency]} are left out of this, whatever their balance: there, and on all contracts below the threshold, the concession stays entirely against Q3 recognized revenue.",
    ], [limit, share, 100 - share], {"min_opening_deferred_usd": float(limit), "q3_share_pct": float(share), "exempt_currency": currency},
        dt.datetime(2026, 9, 22, 9, 15, tzinfo=UTC), kind="rule2", topic="room:amended")
    while amended["sent"][-1] >= dt.datetime(2026, 9, 27, tzinfo=UTC):
        _schedule(rng, amended, amended["opened_at"])
    idea = _room_brief(rng, "t2c", "finance-close", [
        "The opening message suggests taking every catch-up price concession entirely out of closing deferred for the Q3 2026 close, to keep things simple.",
        f"One colleague agrees. Another would rather take {share - 10}% against Q3 recognized revenue on every contract.",
        "Ending: the Controller says no to both. The booking of concessions stays as it is for this close, and the topic goes on the agenda for next year. The last message names no figure.",
    ], [share - 10], {}, dt.datetime(2026, 9, 28, 7, 30, tzinfo=UTC), kind="rule2", topic="room:idea")
    finance["rule"] = amended["expect"]
    finance["billed_in"] = billed_in
    return briefs + [amended, idea]


def _add_ledger_cases(rng: random.Random, finance: dict[str, Any], merges: _Merges) -> None:
    """Bill some contracts in dinars, which have three decimals, and add replacements that were voided."""
    postings, contract_of = finance["postings"], finance["contract_of"]
    index_of = {contract: index for index, contract in contract_of.items()}
    dollar = {r[6] for r in postings if r[7] == "deferred_open" and r[8] == "USD"}
    flagged = [d["brief"]["ref"] for d in _in_force_first(finance["deals"])]
    moved = [c for c in flagged if c in dollar][:9] + rng.sample(sorted(contract_of[i] for i in finance["routine"] if contract_of[i] in dollar), 90)
    # currency -> (minor units per cent, USD per unit): dollar values move by a few percent.
    terms = {"KWD": (3, (3.24, 3.27)), "BHD": (4, (2.65, 2.66))}
    chosen = {c: ("KWD", "BHD")[n % 3 == 2] for n, c in enumerate(moved)}
    rate: dict[tuple[dt.date, str], Decimal] = {}
    for month in MONTHS[::3]:
        for currency, (_factor, span) in terms.items():
            rate[(month, currency)] = Decimal(str(round(rng.uniform(*span), 6)))
    payer = {}
    for contract in moved:
        account = _acct(index_of[contract])
        payer[account] = contract
        while account in merges._next:
            account = merges._next[account][0]
            payer[account] = contract
    for n, r in enumerate(postings):
        contract = r[6] if r[6] is not None else payer.get(r[5]) if r[7] == "cash_receipt" else None
        if contract in chosen and r[7] != "amendment_memo":
            currency = chosen[contract]
            quarter = dt.date(r[2].year, (r[2].month - 1) // 3 * 3 + 1, 1)
            postings[n] = (*r[:8], currency, r[9] * terms[currency][0], rate[(quarter, currency)], *r[11:])

    current = [r for r in _active_at(postings, Q3_END) if r[7] == "revenue_recognized" and r[1] in Q3_MONTHS and r[2] < dt.date(2026, 9, 26)]
    important = set(flagged)
    rows = rng.sample([r for r in current if r[6] in important], 24) + rng.sample([r for r in current if r[6] not in important], 110)
    for r in rows:
        recorded = _random_ts(rng, max(r[3], _midnight(r[2])) + dt.timedelta(hours=9), Q3_END - dt.timedelta(hours=5))
        new_id = finance["post"](r[2], recorded, index_of[r[6]], "revenue_recognized", "USD", int(r[9] * rng.uniform(0.5, 0.9)), supersedes=r[0], status="voided")
        assert postings[-1][0] == new_id
        postings[-1] = (*postings[-1][:8], r[8], postings[-1][9], r[10], *postings[-1][11:])


def _in_force_first(deals: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Deals in force first, so that cases added to a few deals land on ones that matter."""
    return sorted(deals, key=lambda d: not d["active"])


def _supply_later(rng: random.Random, supply: dict[str, Any]) -> list[dict[str, Any]]:
    deals = supply["deals"]
    row_of = {str(r["id"]): r for r in supply["late_rows"]}
    late_docs = dt.timedelta(hours=_LATE_DOCUMENT_HOURS)
    for d in deals:
        row = row_of.get(d["brief"]["ref"])
        d["excused"] = row is not None and row["docs"] - row["delivered"] > late_docs

    def new_terms(d: dict[str, Any]) -> tuple[float, str]:
        while True:
            value = int(d["credit"] * rng.uniform(0.2, 0.5) // 250 * 250) if d["unit"] == "usd" else rng.randrange(10, 100, 5)
            if abs(value - d["value"]) >= (1_500 if d["unit"] == "usd" else 15):
                return value, d["unit"]

    briefs = _second_decisions(rng, deals, [("cancelled", "changed"), ("cancelled", "changed"), ("changed", "cancelled"), ("changed", "cancelled"), ("changed", "changed"), ("stands", "cancelled")], new_terms, october=3)

    # Two more settlements on shipments whose documents came too late for any credit to be owed.
    free = [d for d in deals if d["active"] and d["status"] == "approved" and not {"ruling", "october"} & set(d) and not d["excused"]]
    for d in rng.sample(free, 2):
        row = row_of[d["brief"]["ref"]]
        row["docs"] = row["delivered"] + dt.timedelta(minutes=rng.randint(79 * 60, 130 * 60))
        d["excused"] = True
        rows = supply["by_month"][row["month"]]
        position = next(n for n, r in enumerate(rows) if r[0] == row["id"])
        rows[position] = (*rows[position][:5], row["docs"], *rows[position][6:])
    for d in deals:
        d["active"] = d["active"] and not d["excused"]

    strikes = _choose_strikes(deals, row_of)
    span = lambda first, last: f"from {first.day} to {last.day} August 2026"  # noqa: E731
    (port_a, a0, a1), (port_b, b0, b1) = strikes
    city_a, city_b = PORTS[port_a][0], PORTS[port_b][0]
    shorter = dt.timedelta(days=1)
    strike = _room_brief(rng, "t2d", "supply-ops", [
        f"The opening message says that the port of {city_a} was on strike {span(a0, a1 - shorter)} and the port of {city_b} {span(b0, b1 - shorter)}, and asks whether we really owe customers late-delivery credits for those days.",
        "Two colleagues react. One corrects the dates, the other points out that the customer contracts exclude port strikes.",
        f"Ending: the head of logistics makes it a rule for all shipments that left in Q3 2026. The strike days are {span(a0, a1)} for shipments going to {city_a} and {span(b0, b1)} for shipments going to {city_b}, "
        "first and last day included, in local time at the port. Days late are the calendar days after the promised date up to and including the delivery date, and strike days at the destination port do not count as "
        "days late. If no day late is left, we owe no credit on that shipment.",
    ], [city_a, city_b], {"kind": "strike_days", "strikes": sorted([p, x.isoformat(), y.isoformat()] for p, x, y in strikes)}, dt.datetime(2026, 9, 3, 8, 10, tzinfo=UTC), topic="room:strikes")
    papers = _room_brief(rng, "t2d", "supply-ops", [
        "The opening message says that some customers upload their customs documents days after delivery and still claim the late-delivery credit. It suggests that no credit should be owed when the documents were uploaded more than 48 hours after delivery.",
        "Two colleagues react. Both agree with the idea and both find 48 hours too strict.",
        f"Ending: the claims lead makes it a rule for all shipments that left in Q3 2026. When the customs documents were uploaded more than {_LATE_DOCUMENT_HOURS} hours after delivery, we owe no late-delivery credit on that shipment, however late it was.",
    ], [48, _LATE_DOCUMENT_HOURS], {"kind": "late_documents", "hours": float(_LATE_DOCUMENT_HOURS)}, dt.datetime(2026, 8, 18, 12, 25, tzinfo=UTC), topic="room:documents")
    idea = _room_brief(rng, "t2d", "supply-ops", [
        "The opening message suggests that Saturdays and Sundays should no longer count as days late when we work out late-delivery credits.",
        "One colleague likes it. Another says that customers would never accept it.",
        "Ending: the head of logistics says no. Weekends keep counting and nothing changes in how we work out the credits.",
    ], [], {}, dt.datetime(2026, 9, 21, 14, 0, tzinfo=UTC), topic="room:weekends")
    supply["rules"] = {"strikes": strikes, "hours": _LATE_DOCUMENT_HOURS}
    return briefs + [strike, papers, idea]


def _local_days(row: dict[str, Any]) -> tuple[dt.date, dt.date]:
    zone = ZoneInfo(row["tz"])
    return row["promised"].astimezone(zone).date(), row["delivered"].astimezone(zone).date()


def _struck_days(row: dict[str, Any], strikes: Iterable[tuple[str, dt.date, dt.date]]) -> int:
    promised, delivered = _local_days(row)
    return sum(max(0, (min(delivered, last) - max(promised + dt.timedelta(days=1), first)).days + 1) for port, first, last in strikes if port == row["dest"])


def _choose_strikes(deals: list[dict[str, Any]], row_of: dict[str, dict[str, Any]]) -> list[tuple[str, dt.date, dt.date]]:
    """Two ports and August windows that shorten the most settled delays without wiping any of them out."""
    active = [d for d in deals if d["active"]]
    best: dict[str, tuple[int, dt.date, dt.date]] = {}
    for port in PORTS:
        mine = [(d, row_of[d["brief"]["ref"]]) for d in active if row_of[d["brief"]["ref"]]["dest"] == port]
        for start in range(3, 26):
            for length in (4, 5, 6):
                window = (port, dt.date(2026, 8, start), dt.date(2026, 8, start) + dt.timedelta(days=length - 1))
                hit, usable = 0, True
                for d, row in mine:
                    struck = _struck_days(row, [window])
                    left = d["credit"] * (row["days"] - struck) / row["days"]
                    usable &= struck < row["days"] and (d["mechanism"] != "cap" or left > d["value"] + 1_000)
                    hit += struck > 0
                if usable and hit > best.get(port, (0,))[0]:
                    best[port] = (hit, *window[1:])
    ranked = sorted(best, key=lambda p: (-best[p][0], p))[:2]
    assert len(ranked) == 2 and sum(best[p][0] for p in ranked) >= 4, best
    return [(p, *best[p][1:]) for p in ranked]


# ---------------------------------------------------------------------------
# Decisions filed under accounts, a third general rule, late books and corrected shipment notices
# ---------------------------------------------------------------------------

_THIRD_CREDIT_RULE_FROM = dt.date(2026, 9, 8)
_THIRD_CREDIT_CAP_PCT = 4
_THIRD_Q3_SHARE = 25
_ACCOUNT_REASONS = {
    "t2b": {
        "cancelled": ("the delivery report shows no shortfall after all", "the annual agreement with this partner leaves no room for it", "the person who arranged it was not allowed to"),
        "changed": ("the shortfall was worked out on the wrong month", "new delivery numbers came in"),
        "lowered": ("only part of the shortfall can be confirmed",),
    },
    "t2c": {
        "cancelled": ("the person who signed the letter was not allowed to", "the master agreement leaves no room for it", "the service problem behind it was not ours"),
        "changed": ("the figure in the letter was worked out on the wrong invoice", "the service log shows a different length for the problem"),
        "lowered": ("only part of the service problem was ours", "Legal found a lower ceiling in the master agreement"),
    },
    "t2d": {
        "cancelled": ("the person who settled it was not allowed to", "the freight agreement leaves no room for it", "the other side's head office never accepted it"),
        "changed": ("the figure was worked out on the wrong number of days", "the freight agreement points to a different figure"),
    },
}
_ACCOUNT_STEPS = (("fresh", "changed"), ("fresh", "changed"), ("fresh", "cancelled"), ("tested", "cancelled"), ("stands", "changed"),
                  ("changed", "cancelled"), ("changed", "changed"), ("dead", "changed"), ("dead", "changed"))
# Decisions about something else on accounts that also have a deal: (what is asked, what is decided, figures)
_ACCOUNT_OTHER = {
    "t2b": (
        ("wants to move the partner from 30 to 45 days to pay its invoices", "Finance agrees to 45 days from the next invoice on", (30, 45)),
        ("asks whether the partner can have 12% more budget in Q4 2026", "Finance agrees to 12% more budget for Q4 2026", (12,)),
        ("asks who pays the $1,800 set-up fee for the partner's new tracking tag", "Finance says that we pay the $1,800", (1_800,)),
        ("says the partner sent the August invoice twice, each for $6,400", "Finance pays $6,400 once and sends the second invoice back", (6_400,)),
    ),
    "t2c": (
        ("asks whether the customer can have 10% off training days booked for 2027", "the CFO's office agrees to 10% off training days in 2027", (10,)),
        ("wants to raise the customer's order limit to $250,000", "the CFO's office agrees to an order limit of $250,000", (250_000,)),
        ("says the customer wants to pay the 2027 renewal in 4 instalments", "the CFO's office agrees to 4 instalments for the 2027 renewal", (4,)),
        ("asks whether we can pay the $2,600 travel bill for the customer's workshop", "the CFO's office agrees to pay the $2,600", (2_600,)),
    ),
    "t2d": (
        ("says a pallet for the customer arrived crushed and that the customer wants $3,200 for the broken goods", "the claims team agrees to pay $3,200 for the broken goods", (3_200,)),
        ("says the customer was billed $950 for storage twice", "the claims team sends $950 back", (950,)),
        ("asks whether the customer can have 14 days instead of 7 to report damaged goods", "the claims team agrees to 14 days from now on", (7, 14)),
        ("asks who pays the $1,400 for new labels on the customer's cartons", "the claims team says that the customer pays the $1,400", (1_400,)),
    ),
}


def _promise(deal: dict[str, Any], value: float) -> str:
    """The agreed terms in everyday words, without the reference of the deal."""
    task, amount = deal["brief"]["task"], f"{value:g}%" if deal["unit"] == "pct" else f"${_plain(value):,}"
    if task == "t2b":
        return f"they give us back {amount} of what their campaign cost us in Q3 2026" if deal["unit"] == "pct" else f"they give us back a flat {amount} for Q3 2026"
    if task == "t2c":
        return f"we take {amount} off, as set out in the letter"
    if deal["mechanism"] == "customer_waiver":
        return f"they let go of {amount} of what we owe them for the late arrival"
    if deal["mechanism"] == "carrier_split":
        return f"the carrier pays us back {amount} of what we owe them for the late arrival"
    return f"we pay them no more than {amount} for the late arrival"


def _account_brief(rng: random.Random, task: str, topic: str, account: str, name: str, beats: list[str], figures: Iterable[float], expect: dict[str, Any],
                   opened: dt.datetime) -> dict[str, Any]:
    brief = {
        "key": f"th_{_digest(f'ent:{task}:account:{topic}', 12)}", "task": task, "kind": "account", "ref": name,
        "n_messages": rng.choice((2, 3, 3)), "tone": rng.choice(_TONES), "beats": beats, "must_include": [name, *(f"{f:g}" if f < 1e5 else str(_plain(f)) for f in figures)], "expect": expect,
        "entity_kind": "account", "entity_id": account, "channel": "email",
    }
    _schedule(rng, brief, opened)
    return brief


def _account_decisions(rng: random.Random, deals: list[dict[str, Any]], file_under: Callable[[dict[str, Any], dt.datetime, int], tuple[str, str]],
                       new_value: Callable[[dict[str, Any]], float], keep: Iterable[dict[str, Any]] = ()) -> list[dict[str, Any]]:
    """Emails that overrule a deal but are filed under the other company's account.

    They name the company and restate what had been agreed, so the account leads to exactly one deal.
    """
    kept = {id(d) for d in keep}
    latest = lambda d: d.get("decided_at", d["brief"]["sent"][-1])  # noqa: E731
    usable = [d for d in deals if id(d) not in kept and not {"october", "books"} & set(d) and not d.get("excused") and latest(d) < Q3_END - dt.timedelta(days=4)]
    pools = {
        "fresh": [d for d in usable if d["active"] and d["status"] == "approved" and "ruling" not in d],
        "tested": [d for d in usable if d["active"] and d["status"] == "conditional" and "ruling" not in d],
        "dead": [d for d in usable if d["status"] == "approved" and "ruling" in d and not d["active"]],
        **{kind: [d for d in usable if d["active"] and d["status"] == "approved" and d.get("ruling") == kind and "second" not in d] for kind in ("stands", "changed")},
    }
    briefs: list[dict[str, Any]] = []
    used: set[int] = set()
    for n, (pool, after) in enumerate(_ACCOUNT_STEPS):
        deal = rng.choice([d for d in pools[pool] if id(d) not in used])
        used.add(id(deal))
        task, old = deal["brief"]["task"], deal["value"]
        opened = latest(deal) + dt.timedelta(hours=rng.uniform(8, 48))
        account, name = file_under(deal, opened, n)
        decider, value = _DECIDERS[task], new_value(deal) if after == "changed" else old
        reasons = _ACCOUNT_REASONS[task]
        reason = rng.choice(reasons[after] + (reasons.get("lowered", ()) if value < old else ()))
        so_far = {"dead": "had been arranged with {} and called off since", "tested": "was arranged with {}, subject to a condition"}.get(pool, "was arranged with {}").format(name)
        beats = [f"The opening message asks for a decision on what {so_far}: {_promise(deal, old)}. The writer is asking a colleague, not the other company."]
        expect: dict[str, Any] = {"ruling": after}
        figures = [old]
        if after == "changed":
            again = "brings it back with a different figure" if pool == "dead" else "puts a different figure in its place"
            beats.append(f"Ending: in the last message {decider} {again}, because {reason}. From now on {_promise(deal, value)}, on the same basis as before. The earlier figure is gone.")
            expect.update(value=float(value), unit=deal["unit"])
            figures.append(value)
            deal["value"] = float(value)
        else:
            beats.append(f"Ending: in the last message {decider} says that it no longer applies, because {reason}. Nothing takes its place and nothing is left to discuss.")
        briefs.append(_account_brief(rng, task, deal["brief"]["ref"], account, name, beats, figures, expect, opened))
        deal.update(ruling=after, active=after != "cancelled", by_account=True)

    others = [d for d in deals if id(d) not in used and not d.get("excused") and d["brief"]["sent"][-1] < Q3_END - dt.timedelta(days=6)]
    for n, (deal, (asked, decided, figures)) in enumerate(zip(rng.sample(others, 4), _ACCOUNT_OTHER[deals[0]["brief"]["task"]])):
        opened = deal["brief"]["sent"][-1] + dt.timedelta(hours=rng.uniform(8, 60))
        account, name = file_under(deal, opened, n + 1)
        briefs.append(_account_brief(rng, deal["brief"]["task"], f"other:{deal['brief']['ref']}", account, name, [
            f"The opening message is about {name}. It {asked}.",
            f"Ending: in the last message {decided}. Nothing else is discussed.",
        ], figures, {"ruling": "none"}, opened))
    return briefs


ROUTINE_ON_DEAL_ACCOUNTS, ROUTINE_ELSEWHERE = 136, 28
_NO_DECISION = "Nobody decides anything about money in this thread, and nobody says that anything changes."
# Everyday email about a company, per task: (what is asked, how the thread ends). The first list touches on what was
# arranged with the company and only fits companies we arranged something with. {usd}, {pct} and {days} are drawn per thread.
_ROUTINE_ABOUT_DEAL = {
    "t2b": (
        ("asks where the paperwork on what we arranged with {name} for Q3 2026 is kept, because the shared folder looks empty", "Finance says that the paperwork sits in the partner folder of last quarter and offers to send a link"),
        ("says that {name} has sent its delivery numbers for Q3 2026, which belong to what we arranged with them, and asks who goes through them", "Finance says that a colleague goes through the numbers next week and that they look at it together after that"),
        ("asks which month the campaign of {name} started, to fill in the form about what we arranged with them for Q3 2026", "Finance says that the start month is on the first page of the media plan"),
        ("asks who at {name} is the right person to talk to about what we arranged for the Q3 2026 campaign now that the old contact has left", "Finance gives the first name of the new contact and wishes good luck"),
    ),
    "t2c": (
        ("asks for a copy of the letter on what we arranged with {name} during Q3 2026, because the one on file has a page missing", "the CFO's office says that Legal keeps the original and that a scan is on its way"),
        ("says that the finance team of {name} wants to know which Q3 2026 invoice the total set out in the letter belongs to", "the CFO's office says that it will look up the invoice number and come back tomorrow"),
        ("asks who countersigned the letter on what we arranged with {name} during Q3 2026, to complete the contact sheet", "the CFO's office says that the names are on the last page of the letter"),
        ("says that {name} wants the letter on what we arranged in Q3 2026 sent to a new postal address", "the CFO's office says that the address is updated and that the letter goes out in the next post"),
    ),
    "t2d": (
        ("asks who speaks to {name} about what we arranged for the late arrival, because two people have called them this week", "the claims team says which of the two keeps talking to them and thanks the other"),
        ("asks for photos of the unloading at {name} for the file on what we arranged for the late arrival", "the claims team says that the photos are on a phone and will be in the folder tomorrow"),
        ("asks whether the notes from the call with {name} about what we arranged for the late arrival have been typed up", "the claims team says that the notes are half done and will be ready on Friday"),
        ("says that {name} wants a call about how the late arrival happened, not about the amount we arranged, and asks for a free slot", "the claims team offers two free slots and waits to hear which one suits them"),
    ),
}
_ROUTINE_MONEY = {
    "t2b": (
        ("asks when the {month} invoice of {name} for {usd} is due", "Finance says that the invoice is in the queue and that the date is in the payment calendar"),
        ("asks whether the {usd} we arranged with {name} for Q4 2026 banner space is already in the plan", "Finance says that the plan is still a draft and that the numbers are discussed next month"),
        ("says that {name} would like to be paid {days} days earlier than now", "Finance wants to see the invoices of last year first and leaves the question open"),
        ("asks for the purchase order number for the video production we arranged with {name}, an amount of {usd}", "Finance says that the number is not out yet and that the writer gets it as soon as it is"),
        ("says that {name} is asking for {pct}% more per click from next year on", "Finance asks for a comparison with two other partners before anyone talks about it"),
        ("says that the {month} invoice of {name} shows a figure of {usd} but the purchase order shows less", "Finance asks for both documents and says that it will compare them"),
    ),
    "t2c": (
        ("says that {name} has an open {month} invoice of {usd} that is {days} days late", "the CFO's office says that somebody calls the customer on Monday"),
        ("asks what to tell {name}, who wants us to take {pct}% off the 2027 renewal for paying a year in advance", "the CFO's office wants to see the forecast first and has no answer yet"),
        ("says that {name} is asking for a quote for the extra users we arranged a trial for in 2027 and expects a total of about {usd}", "the CFO's office asks how many users that would be and waits for the number"),
        ("asks how long it will take to send {name} its {month} invoice, a total of {usd}", "the CFO's office says that it is in the queue and that it cannot name a day yet"),
        ("says that {name} wants its {month} invoice of {usd} split over two cost centres on paper", "the CFO's office asks for the names of the two cost centres"),
        ("asks whether the figure for {name} in the 2027 forecast is {usd} or more", "the CFO's office says that the forecast is still being put together"),
    ),
    "t2d": (
        ("says that {name} got a storage bill for {month} and does not recognise the amount of {usd}, because it is not what we arranged for storage", "the claims team says that it will ask the warehouse for the entry list"),
        ("says that {name} found {days} damaged cartons and puts the loss at {usd}", "the claims team asks for photos and says that it cannot say anything before it has seen them"),
        ("asks what the cargo insurance we arranged to look at for {name} would cost in 2027, with a first offer of {usd}", "the claims team says that a second offer is still on its way"),
        ("says that {name} wants {pct}% off the freight rates for 2027", "the claims team says that this is for the sales team and passes the message on"),
        ("asks who arranged the {month} pallet count for {name}, because {days} pallets are missing on paper", "the claims team says that it will ask the depot to count again"),
        ("says that {name} asks for a breakdown of the {month} handling costs we arranged with them, a total of {usd}", "the claims team says that the breakdown is being put together"),
    ),
}


def _routine_account_email(rng: random.Random, task: str, side: dict[str, Any], merges: _Merges, names: dict[str, str]) -> list[dict[str, Any]]:
    """Internal email that names a company and discusses money or terms with it, but decides nothing."""
    settled = sorted((d for d in side["deals"] if d["status"] != "declined" and d["brief"]["sent"][-1] < Q3_END - dt.timedelta(days=9)), key=lambda d: d["brief"]["ref"])
    dealt = sorted(side["account_of"].values())
    # A few of the other companies get several emails, as the companies with a deal do.
    elsewhere = rng.sample(side["other_accounts"], ROUTINE_ELSEWHERE * 2 // 3)
    briefs = []
    for i in range(ROUTINE_ON_DEAL_ACCOUNTS + ROUTINE_ELSEWHERE):
        opened = _random_ts(rng, dt.datetime(2026, 7, 6, tzinfo=UTC), Q3_END - dt.timedelta(days=9))
        about_deal = i < ROUTINE_ON_DEAL_ACCOUNTS and i % 2 == 0
        if about_deal:
            deal = rng.choice(settled)
            account = side["account_of"][deal["brief"]["ref"]]
            opened = deal["brief"]["sent"][-1] + dt.timedelta(seconds=rng.randrange(20 * 3_600, 160 * 3_600))
        else:
            account = rng.choice(dealt if i < ROUTINE_ON_DEAL_ACCOUNTS else elsewhere)
        if rng.random() < 0.5:
            account = merges.on(account, opened.date())
        topics = (_ROUTINE_ABOUT_DEAL if about_deal else _ROUTINE_MONEY)[task]
        asked, ending = topics[i // 2 % len(topics)]
        figures = {"usd": rng.randrange(900, 48_000, 50), "pct": rng.randint(4, 30) / 2, "days": rng.randint(6, 28)}
        used = [f"{value:g}" for name, value in figures.items() if f"{{{name}}}" in asked]
        asked = asked.format(name=names[account], month=f"{_month(opened) - dt.timedelta(days=1):%B}", usd=f"{figures['usd']:,} dollars", pct=f"{figures['pct']:g}", days=figures["days"])
        brief = {
            "key": f"th_{_digest(f'ent:{task}:routine:{i}', 12)}", "task": task, "kind": "routine", "ref": names[account],
            "n_messages": rng.choice((2, 3, 3)), "tone": rng.choice(_TONES),
            "beats": [f"The opening message {asked}. The writer is asking a colleague, not the other company.", f"Ending: in the last message {ending}. {_NO_DECISION}"],
            "must_include": [names[account], *used], "expect": {"ruling": "none"},
            "entity_kind": "account", "entity_id": account, "channel": "email",
        }
        _schedule(rng, brief, opened)
        briefs.append(brief)
    return briefs


def _memo(rng: random.Random, task: str, room: str, beats: list[str], figures: list[Any], expect: dict[str, Any], opened: dt.datetime, before: dt.datetime,
          draft: list[tuple[str, str, str]]) -> dict[str, Any]:
    """A rule that comes up at the end of a chat about something else. `draft` is offered to the prose gate first."""
    brief = _room_brief(rng, task, room, beats, figures, expect, opened, kind="rule3", topic="room:review")
    brief["draft"] = {"messages": [{"sender": s, "subject": line, "body": body} for s, line, body in draft]}
    _schedule(rng, brief, opened, before)
    return brief


def _growth_accounts(rng: random.Random, growth: dict[str, Any], events: _Events, merges: _Merges, names: dict[str, str], free: list[str], codes: list[str]) -> list[dict[str, Any]]:
    deals, spend = growth["deals"], growth["spend_usd"]
    partner_of = {code: free.pop() for code in [*sorted(growth["codes"]), *codes]}
    for rows in events.by_month.values():
        for n, r in enumerate(rows):
            if r[6] == "spend_dispute":
                rows[n] = (*r[:4], partner_of[r[8]], *r[5:])

    start = _midnight(_THIRD_CREDIT_RULE_FROM)
    closed = lambda d: d["brief"]["sent"][-1]  # noqa: E731
    share = lambda d: growth["invalid_pct"][d["brief"]["ref"]]  # noqa: E731
    unsigned = [d for d in deals if d["active"] and "ruling" not in d]
    assert all(abs(closed(d) - start) > dt.timedelta(hours=12) for d in unsigned)
    late = [d for d in unsigned if closed(d) >= start]
    limit = next(n / 2 for n in range(6, 10) if all(abs(share(d) - n / 2) > 0.25 for d in late))
    cap, day = _THIRD_CREDIT_CAP_PCT, f"{_THIRD_CREDIT_RULE_FROM.day} September 2026"
    memo = _memo(rng, "t2b", "billing-ops", [
        "The opening message shares the slides of the mid-quarter media review and mentions the autumn schedule.",
        "Two colleagues say that partners with many clicks filtered out as invalid get generous settlements.",
        f"Ending: the growth finance lead tightens the numbers after the review. Whatever is settled with a partner on or after {day}, where clicks filtered out as invalid are {limit:g}% or more of the campaign's "
        f"Q3 clicks, is booked at no more than {cap}% of the campaign's Q3 spend. Anything settled before {day} stays under the terms used until then. Amounts that Finance has set or confirmed by email are not touched.",
    ], [cap, limit], {"from_date": _THIRD_CREDIT_RULE_FROM.isoformat(), "min_invalid_click_pct": float(limit), "cap_pct": float(cap)},
        dt.datetime(2026, 9, 2, 9, 10, tzinfo=UTC), start - dt.timedelta(hours=8), [
        ("Derek Cho", "Mid-quarter media review", "The slides from Tuesday's mid-quarter media review are in the shared folder. Delivery is broadly where we planned it, and the autumn schedule still needs a home for the two new "
         "creatives. Slide 9 has traffic quality by partner if anyone wants to look before our next call."),
        ("Priya Nair", "Slide 9", "Slide 9 was useful, thanks. The partners with a lot of clicks filtered out as invalid are the same ones whose statements keep coming back to us, and some of what we settled with them looks "
         "generous next to what they delivered. I would not want to explain it at year end."),
        ("Derek Cho", "Questions from Treasury", "Treasury asked the same thing on the call, and nobody had a good answer beyond the numbers we have been using since the start of the month."),
        ("Hannah Morales", "After the review", f"Then we tighten it, and this is how we do it from here. Whatever we settle with a partner on or after {day}, where clicks filtered out as invalid come to {limit:g}% or more of the "
         f"campaign's Q3 clicks, goes into the books at no more than {cap}% of the campaign's Q3 spend. Anything settled before {day} stays under the terms we had until then. Amounts that Finance has set or confirmed by email "
         "are not touched by this. Please send me the autumn schedule by Friday."),
    ])
    growth["rules"].append(memo["expect"])

    def file_under(deal: dict[str, Any], opened: dt.datetime, n: int) -> tuple[str, str]:
        account = partner_of[deal["brief"]["ref"]]
        if n % 3 == 0:
            successor = free.pop()
            # Never before the dispute was logged, which carries the earlier account.
            merges.add(account, successor, (deal["brief"]["opened_at"] + dt.timedelta(days=1)).date())
            account = successor
        return account, names[account]

    def new_value(d: dict[str, Any]) -> float:
        usd = float(spend[d["brief"]["ref"]])
        while True:
            value = rng.randint(4, 44) / 2 if d["unit"] == "pct" else rng.randrange(1_000, 9_500, 50)
            if abs(value - d["value"]) * (usd / 100 if d["unit"] == "pct" else 1) >= 900:
                return value

    briefs = _account_decisions(rng, deals, file_under, new_value, keep=late)
    growth["accounts"] = sorted(partner_of[d["brief"]["ref"]] for d in deals)
    growth["account_of"] = {d["brief"]["ref"]: partner_of[d["brief"]["ref"]] for d in deals}
    growth["other_accounts"] = sorted(set(partner_of.values()) - set(growth["accounts"]))

    # Pairs of companies whose consolidation was unknown at the end of September: some merged in October, the
    # others in late September with the paperwork booked in October. Until then each was a customer of its own.
    dollar = [a for a in free if growth["currency_of"][a] == "USD"]
    waiting = [t for t in growth["q3"] if _is_mature(t) and t["converted_after"] is None and merges.final(t["account"]) == t["account"]]
    early = [t for t in waiting if t["ts"] < dt.datetime(2026, 9, 8, tzinfo=UTC)]
    late_booked = rng.sample(early, 16)
    october = rng.sample([t for t in waiting if all(t is not e for e in late_booked)], 10)
    for n, (trial, other) in enumerate(zip([*late_booked, *october], rng.sample(dollar, 26))):
        free.remove(other)
        began = trial["ts"] - dt.timedelta(days=rng.uniform(1, 6))
        paid = trial["ts"] + dt.timedelta(days=rng.uniform(1, 12))
        events.add(began.replace(microsecond=0), "trial_start", "organic", account=other, user=f"u_{_digest('trial:' + other, 10)}", geo=trial["geo"], tier=trial["tier"],
                   session=f"s_{_digest(other, 12)}", attrs={"platform": "web", "flow": "self_serve"})
        paid = paid.replace(microsecond=0)
        events.add(paid, "paid_convert", "billing", account=other, geo=trial["geo"], tier=trial["tier"], amount=rng.randint(*_FIRST_PAYMENT[trial["tier"]]) * 100, currency="USD",
                   session=f"s_{_digest(f'checkout:{other}:{paid.isoformat()}', 12)}", attrs={"invoice_seq": 1, "source": "billing"})
        if n < len(late_booked):
            merges.add(trial["account"], other, dt.date(2026, 9, rng.randint(21, 29)))
            merges.booked_late[trial["account"]] = _random_ts(rng, dt.datetime(2026, 10, 1, 8, tzinfo=UTC), dt.datetime(2026, 10, 9, tzinfo=UTC))
        else:
            merges.add(trial["account"], other, dt.date(2026, 10, rng.randint(3, 28)))

    # No payment of the last seconds of September is still on its way at the cutoff.
    rows = events.by_month[Q3_MONTHS[2]]
    for n, r in enumerate(rows):
        if r[7] == "billing" and r[2] < Q3_END <= r[3]:
            rows[n] = (*r[:3], max(r[2], Q3_END - dt.timedelta(seconds=1)), *r[4:])
    return [memo, *briefs]


def _finance_accounts(rng: random.Random, finance: dict[str, Any], events: _Events, merges: _Merges, names: dict[str, str], amended: dict[str, Any], idea: dict[str, Any]) -> list[dict[str, Any]]:
    deals = finance["deals"]
    index_of = {contract: index for index, contract in finance["contract_of"].items()}
    _late_books(rng, finance, events, merges, index_of)

    def file_under(deal: dict[str, Any], opened: dt.datetime, n: int) -> tuple[str, str]:
        first = _acct(index_of[deal["brief"]["ref"]])
        account = first if n % 2 else merges.on(first, opened.date())
        return account, names[account]

    contracts = _q3_close(finance["postings"])["contracts"]

    def new_value(d: dict[str, Any]) -> float:
        base = float(contracts[d["brief"]["ref"]]["revenue_recognized" if d["mechanism"] == "catch_up" else "closing_deferred"])
        while True:
            value = rng.randint(4, 30) / 2 if d["unit"] == "pct" else rng.randrange(3_000, 24_000, 250)
            if abs(value - d["value"]) * (base / 100 if d["unit"] == "pct" else 1) >= 2_500:
                return value

    briefs = _account_decisions(rng, deals, file_under, new_value)
    finance["accounts"] = sorted({a for d in deals for first in [_acct(index_of[d["brief"]["ref"]])] for a in (first, merges.on(first, Q3_END.date()))})
    finance["account_of"] = {d["brief"]["ref"]: _acct(index_of[d["brief"]["ref"]]) for d in deals}
    finance["other_accounts"] = [_acct(index) for index in finance["routine"]]

    old, share = finance["rule"], _THIRD_Q3_SHARE
    opening = {d["brief"]["ref"]: float(contracts[d["brief"]["ref"]]["deferred_open"]) for d in deals if d["active"]}
    limit = next(n for n in range(200_000, 340_000, 10_000) if all(abs(v / n - 1) > 0.03 for v in opening.values()))
    stays_out = next(c for c in _CURRENCY_NAMES if c != old["exempt_currency"])
    back_in, out = _CURRENCY_NAMES[old["exempt_currency"]], _CURRENCY_NAMES[stays_out]
    memo = _memo(rng, "t2c", "revops", [
        "The opening message is about the auditors' visit, the list of manual journals and who signs the cover sheet.",
        f"Two colleagues say that the auditors asked how money handed back for service already delivered is spread between periods, and why contracts billed in {back_in} are treated differently.",
        "Ending: the Controller has settled the treatment with the auditors for the Q3 2026 close, in place of what she wrote in finance-close a few days ago. Where money was handed back for service already delivered and the contract opened Q3 "
        f"with ${limit:,} or more in deferred balance, {share}% goes against Q3 recognized revenue and {100 - share}% comes out of closing deferred. Contracts billed in {back_in} are treated like the others. Only contracts billed "
        f"in {out} stay out of it and go fully against Q3 recognized revenue, and so does every contract that opened below ${limit:,}.",
    ], [limit, share, 100 - share], {"min_opening_deferred_usd": float(limit), "q3_share_pct": float(share), "exempt_currency": stays_out},
        amended["sent"][-1] + dt.timedelta(hours=5), idea["opened_at"] - dt.timedelta(hours=1), [
        ("Mark Evans", "Auditors on site", "A reminder that the auditors have the small meeting room from Tuesday. They want the tie-out for the September entries and the list of manual journals, and they asked again who signs the cover sheet."),
        ("Sarah Jenkins", "Manual journals", "I can take the manual journals. On our call they also went through the money we handed back to customers this quarter for service we had already delivered. They were not comfortable with how we "
         "spread it between Q3 and what is still unearned."),
        ("David Chen", "Same question", f"They asked me about that too, and they did not see why contracts billed in {back_in} are treated differently from the others."),
        ("Elena Vance", "Cover sheet and one more thing", "I sign the cover sheet. I have also settled the other point with them, and this is what we use for the Q3 2026 close, in place of what I wrote in finance-close a few days ago. Where we handed "
         f"money back for service already delivered and the contract opened Q3 with ${limit:,} or more in deferred balance, {share}% goes against Q3 recognized revenue and {100 - share}% comes out of closing deferred. Contracts "
         f"billed in {back_in} are treated like all the others. Only contracts billed in {out} stay out of it and go fully against Q3 recognized revenue, and so does every contract that opened below ${limit:,}."),
    ])
    finance["rule"] = memo["expect"]
    return [memo, *briefs]


def _late_books(rng: random.Random, finance: dict[str, Any], events: _Events, merges: _Merges, index_of: dict[str, int]) -> None:
    """Invoices paid in parts, and receipts and seat counts that were corrected after the close."""
    postings, post = finance["postings"], finance["post"]
    replaced = {r[4] for r in postings if r[4] is not None}
    invoice = {r[6]: r for r in postings if r[7] == "invoice" and r[1] in Q3_MONTHS}
    receipts: dict[str, list[int]] = defaultdict(list)
    for n, r in enumerate(postings):
        if r[7] == "cash_receipt" and r[11] == "posted" and r[2] >= Q3_START.date():
            receipts[merges.final(r[5])].append(n)

    def only_receipt(contract: str) -> int | None:
        """Position of the receipt for the Q3 invoice, if it was booked once and never touched."""
        bill = invoice[contract]
        found = [n for n in receipts[merges.final(bill[5])] if bill[2] <= postings[n][2] < bill[2] + dt.timedelta(days=62)]
        return found[0] if len(found) == 1 and postings[found[0]][0] not in replaced and postings[found[0]][4] is None else None

    def book(contract: str, like: tuple[Any, ...], day: dt.date, recorded: dt.datetime, amount: int, supersedes: int | None = None) -> None:
        post(day, recorded, index_of[contract], "cash_receipt", "USD", amount, contract=False, supersedes=supersedes)
        row = postings[-1]
        postings[-1] = (*row[:8], like[8], amount, like[10], *row[11:])

    def in_parts(contract: str, n: int, day: dt.date) -> None:
        r = postings[n]
        part = int(r[9] * rng.uniform(0.45, 0.7))
        postings[n] = (*r[:9], part, *r[10:])
        book(contract, r, day, _midnight(day) + dt.timedelta(hours=rng.uniform(9, 17)), r[9] - part)

    tested = {kind: [d for d in finance["deals"] if d["brief"]["expect"].get("condition_kind") in kinds and "ruling" not in d]
              for kind, kinds in (("paid", ("paid_within_days",)), ("seats", ("max_seats", "min_seats")))}
    paid = [(d, only_receipt(d["brief"]["ref"])) for d in tested["paid"]]
    held = [(d, n) for d, n in paid if n is not None and d["active"]]
    missed = [(d, n) for d, n in paid if n is not None and not d["active"]]
    for i, (d, n) in enumerate(rng.sample(held, min(2, len(held)))):
        contract = d["brief"]["ref"]
        in_parts(contract, n, invoice[contract][2] + dt.timedelta(days=rng.randint(34, 47) if i == 0 else 29))
        d.update(active=i > 0, books=True)
    for d, n in rng.sample(missed, min(2, len(missed))):
        contract, r = d["brief"]["ref"], postings[n]
        book(contract, r, invoice[contract][2] + dt.timedelta(days=rng.randint(15, 27)), Q3_END + dt.timedelta(days=rng.uniform(1.4, 6)), r[9], supersedes=r[0])
        d["books"] = True

    routine = rng.sample(finance["routine"], 150)
    for index in routine[:90]:
        contract = finance["contract_of"][index]
        n = only_receipt(contract)
        if n is not None and postings[n][2] < dt.date(2026, 9, 12):
            in_parts(contract, n, postings[n][2] + dt.timedelta(days=rng.randint(4, 15)))

    def recount(index: int, seats: int) -> None:
        at = Q3_END - dt.timedelta(minutes=rng.randint(20, 100))
        events.add(at, "seat_snapshot", "in_app", account=merges.on(_acct(index), at.date()), tier="enterprise", attrs={"seats": seats, "source": "license_service"})
        rows = events.by_month[_month(at)]
        rows[-1] = (*rows[-1][:3], (Q3_END + dt.timedelta(days=rng.uniform(1, 5))).replace(microsecond=0), *rows[-1][4:])

    ups = [d for d in tested["seats"] if d["active"]]
    downs = [d for d in tested["seats"] if not d["active"]]
    for d in rng.sample(ups, 2) + rng.sample(downs, 2):
        limit, above = d["brief"]["expect"]["condition_value"], (d["brief"]["expect"]["condition_kind"] == "max_seats") == d["active"]
        recount(index_of[d["brief"]["ref"]], int(limit * (rng.uniform(1.05, 1.2) if above else rng.uniform(0.8, 0.95))))
        d["books"] = True
    for index in routine[90:]:
        recount(index, rng.randint(60, 900))


def _supply_accounts(rng: random.Random, supply: dict[str, Any], merges: _Merges, names: dict[str, str], free: list[str], unlinked: set[str]) -> list[dict[str, Any]]:
    deals, column = supply["deals"], {c: n for n, c in enumerate(_SHIPMENT_COLS)}
    row_of = {str(r["id"]): r for r in supply["late_rows"]}
    record = {r[0]: r for rows in supply["by_month"].values() for r in rows}
    waited = lambda r: (r["docs"] - r["delivered"]).total_seconds() / 3_600  # noqa: E731
    settled = {d["brief"]["ref"]: waited(row_of[d["brief"]["ref"]]) for d in deals if d["brief"]["ref"] in row_of}
    hours = max((h for h in range(48, 66, 2) if all(abs(w - h) > 0.5 for w in settled.values())),
                key=lambda h: (min(2, sum(d["active"] and settled[d["brief"]["ref"]] > h for d in deals)), h))
    for d in deals:
        late = settled.get(d["brief"]["ref"], 0) > hours
        d.update(excused=d["excused"] or late, active=d["active"] and not late)
    supply["rules"]["hours"] = hours
    memo = _memo(rng, "t2d", "carrier-desk", [
        "The opening message sums up the August claims review: cost per case, the backlog and an outage of the upload portal.",
        "Two colleagues say that some customers send the customs paperwork days after the goods are with them and still ask for money because the goods arrived late.",
        f"Ending: the claims lead makes the window smaller for everything that left in Q3 2026. If the customs paperwork was uploaded more than {hours} hours after delivery, we owe the customer nothing for the late arrival. "
        "This takes the place of the longer window she gave in supply-ops in August.",
    ], [hours], {"kind": "late_documents", "hours": float(hours)}, dt.datetime(2026, 9, 9, 8, 25, tzinfo=UTC), dt.datetime(2026, 9, 18, 17, tzinfo=UTC), [
        ("Marcus Thorne", "August review", "The August claims review is written up. Cost per case is flat, the backlog is down to about two weeks of work, and the portal outage did not lose any uploads. Thanks to everyone who pulled numbers for it."),
        ("David Chen", "One leftover", "One thing from the review I would like us to sort out. Quite a few customers still send the customs paperwork days after the goods are with them, and then ask us for money because the goods arrived late."),
        ("Marcus Thorne", "Agree with David", "We gave them plenty of room in August. Most of the good ones are done within two days anyway."),
        ("Sarah Jenkins", "Next steps from the review", f"Then the room gets smaller. For everything that left us in Q3 2026: if the customs paperwork was uploaded more than {hours} hours after delivery, we owe the customer nothing for the late "
         "arrival. This takes the place of the longer window I gave you in supply-ops in August. Marcus, please put the write-up where the regional teams can find it."),
    ])

    owner = lambda d: record[int(d["brief"]["ref"])][column["account_id"]]  # noqa: E731
    # An account with two talked-about shipments would leave open which one an email means.
    talked = Counter(merges.final(r[column["account_id"]]) for month in Q3_MONTHS for r in supply["by_month"][month] if r[column["thread_ref"]])
    shared = [d for d in deals if talked[merges.final(owner(d))] > 1]

    def file_under(deal: dict[str, Any], opened: dt.datetime, n: int) -> tuple[str, str]:
        account = owner(deal)
        if merges.final(account) == account and account in unlinked:
            successor = free.pop()
            merges.add(account, successor, (deal["brief"]["sent"][-1] + dt.timedelta(hours=8)).date())
            account = successor if n % 3 else account
        return account, names[account]

    def new_value(d: dict[str, Any]) -> float:
        row = row_of[d["brief"]["ref"]]
        owed = float(d["credit"]) * (row["days"] - _struck_days(row, supply["rules"]["strikes"])) / row["days"]
        while True:
            value = int(owed * rng.uniform(0.15, 0.5) // 250 * 250) if d["unit"] == "usd" else rng.randrange(10, 100, 5)
            if abs(value - d["value"]) * (owed / 100 if d["unit"] == "pct" else 1) >= 1_500:
                return value

    briefs = _account_decisions(rng, deals, file_under, new_value, keep=shared)
    supply["accounts"] = sorted({owner(d) for d in deals})
    supply["account_of"] = {d["brief"]["ref"]: owner(d) for d in deals}
    quiet = {r[column["account_id"]] for month in Q3_MONTHS for r in supply["by_month"][month]}
    supply["other_accounts"] = sorted(a for a in quiet if merges.final(a) not in talked)
    _correct_notices(rng, supply)
    return [memo, *briefs]


def _correct_notices(rng: random.Random, supply: dict[str, Any]) -> None:
    """Second notices for the same booking with another delivery time. The later notice is the one that counts."""
    column = {c: n for n, c in enumerate(_SHIPMENT_COLS)}
    place = {r[0]: (month, n) for month, rows in supply["by_month"].items() for n, r in enumerate(rows)}
    settled = {d["brief"]["ref"] for d in supply["deals"]}
    usable = lambda r: r["delivered"] < dt.datetime(2026, 9, 18, tzinfo=UTC) and str(r["id"]) not in settled and not r.get("thread")  # noqa: E731
    late = rng.sample([r for r in supply["late_rows"] if usable(r)], 85)
    prompt = rng.sample([r for month in Q3_MONTHS for r in supply["routine"][month]
                         if usable(r) and r["incoterm"] in SELLER_RISK_TERMS and r["origin"][:2] != r["dest"][:2] and r["days"] <= 0], 20)
    gone, added = set(), []
    for n, row in enumerate([*late, *prompt]):
        month, position = place[row["id"]]
        old = supply["by_month"][month][position]
        while True:
            shift = dt.timedelta(hours=-rng.uniform(26, 60)) if n < 50 else dt.timedelta(days=rng.uniform(1.2, 11))
            delivered = (row["promised"] + shift).replace(microsecond=0)
            days = _days_late(row["promised"], delivered, row["tz"])
            if days != row["days"] and delivered < dt.datetime(2026, 9, 24, tzinfo=UTC):
                break
        new_id = supply["ids"].take(month)
        recorded = (max(old[column["recorded_at"]], delivered) + dt.timedelta(hours=rng.uniform(14, 90))).replace(microsecond=0)
        current = dict(zip(_SHIPMENT_COLS, old))
        current.update(shipment_id=new_id, delivered_at=delivered, recorded_at=recorded)
        supply["by_month"][month].append(tuple(current[c] for c in _SHIPMENT_COLS))
        gone.add(row["id"])
        if days > 0:
            added.append({**row, "id": new_id, "delivered": delivered, "days": days})
    supply["late_rows"] = [r for r in supply["late_rows"] if r["id"] not in gone] + added
    supply["corrected"] = len(late) + len(prompt)


# ---------------------------------------------------------------------------
# Held-out answers
# ---------------------------------------------------------------------------

def _funnel_truth(growth: dict[str, Any]) -> dict[str, Any]:
    q2, q3 = growth["q2"], growth["q3"]
    mature = [t for t in q3 if _is_mature(t)]

    def converted(t: dict[str, Any]) -> bool:
        return _paid_by_close(t) and t["stands"]

    def rate(trials: list[dict[str, Any]]) -> float:
        return 100 * sum(map(converted, trials)) / len(trials)

    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for t in mature:
        groups[(t["geo"], t["tier"])].append(t)
    mix = Counter((t["geo"], t["tier"]) for t in q2)
    without = {c: rate([t for t in mature if t["campaign"] != c]) for c in {t["campaign"] for t in mature}}
    assert max(without, key=without.__getitem__) == growth["surge"]
    return {
        "matured_14d_conversion_pct": round(rate(mature), 4),
        "naive_uncensored_conversion_pct": round(rate(q3), 4),
        "mix_adjusted_conversion_pct": round(sum(n * rate(groups[seg]) for seg, n in mix.items()) / sum(mix.values()), 4),
        "migrated_converted_trials": sum(converted(t) and t["paid_by"] != t["account"] for t in mature),
        "primary_driver_campaign_code": growth["surge"],
        "context": {"q2_conversion_pct": round(rate(q2), 4), "paid_trials_q3": len(q3), "payments": growth["payment_counts"]},
    }


def _growth_truth(growth: dict[str, Any]) -> dict[str, Any]:
    truth, spend_usd = _funnel_truth(growth), growth["spend_usd"]
    credits, capped = {}, Counter()
    for d in growth["deals"]:
        if not d["active"]:
            continue
        code = d["brief"]["ref"]
        spend = float(spend_usd[code])
        credit = d["value"] / 100 * spend if d["unit"] == "pct" else d["value"]
        settled = d["brief"]["sent"][-1].date().isoformat()
        rule = max((r for r in growth["rules"] if r["from_date"] <= settled), key=lambda r: r["from_date"], default=None)
        if "ruling" not in d and rule and growth["invalid_pct"][code] >= rule["min_invalid_click_pct"]:
            limit = rule["cap_pct"] / 100 * spend
            capped[rule["from_date"]] += credit > limit
            credit = min(credit, limit)
        credits[d["brief"]["key"]] = credit
    gross, total = float(sum(spend_usd.values())), sum(credits.values())
    revenue = float(sum(t["payment_usd"] for t in growth["q3"] if _paid_by_close(t) and t["stands"]))
    truth.update(
        net_q3_ad_spend_usd=round(gross - total, 2), reconciled_net_roas=round(revenue / (gross - total), 5),
        total_valid_rebate_usd=round(total, 2), valid_rebate_thread_ids=sorted(credits),
        context={**truth["context"], "gross_q3_ad_spend_usd": round(gross, 2), "capped_credits": dict(capped), "decisions": _decision_counts(growth["deals"]), "rules": growth["rules"]},
    )
    return truth


def _decision_counts(deals: list[dict[str, Any]]) -> dict[str, int]:
    counts = Counter(d["ruling"] for d in deals if "ruling" in d)
    counts.update(second=sum("second" in d for d in deals), october=sum("october" in d for d in deals))
    return dict(counts)


def _finance_truth(finance: dict[str, Any]) -> dict[str, Any]:
    rule, close = finance["rule"], _q3_close(finance["postings"])
    from_revenue = from_deferred = 0.0
    valid, split = [], 0
    for d in finance["deals"]:
        if not d["active"]:
            continue
        contract = d["brief"]["ref"]
        mine = close["contracts"][contract]
        base = float(mine["revenue_recognized" if d["mechanism"] == "catch_up" else "closing_deferred"])
        value = base * d["value"] / 100 if d["unit"] == "pct" else d["value"]
        share = 1.0 if d["mechanism"] == "catch_up" else 0.0
        if share and float(mine["deferred_open"]) >= rule["min_opening_deferred_usd"] and finance["billed_in"][contract] != rule["exempt_currency"]:
            share, split = rule["q3_share_pct"] / 100, split + 1
        from_revenue += value * share
        from_deferred += value * (1 - share)
        valid.append(d["brief"]["key"])
    return {
        "q3_recognized_revenue_usd": round(float(close["recognized"]) - from_revenue, 2),
        "q3_closing_deferred_usd": round(float(close["closing"]) - from_deferred, 2),
        "sideletter_net_adjustment_usd": round(from_revenue + from_deferred, 2),
        "superseded_restatement_usd": _cents(close["superseded"]),
        "valid_sideletter_thread_ids": sorted(valid),
        "context": {"ledger_q3_recognized_usd": _cents(close["recognized"]), "ledger_q3_closing_deferred_usd": _cents(close["closing"]), "split_concessions": split,
                    "decisions": _decision_counts(finance["deals"]), "rule": rule},
    }


def _supply_truth(supply: dict[str, Any]) -> dict[str, Any]:
    rules = supply["rules"]
    credit, dropped = {}, Counter()
    for row in supply["late_rows"]:
        days = row["days"] - _struck_days(row, rules["strikes"])
        if row["docs"] - row["delivered"] > dt.timedelta(hours=rules["hours"]):
            dropped["late_documents"] += 1
        elif days <= 0:
            dropped["strike_days"] += 1
        else:
            credit[str(row["id"])] = Decimal(row["value"]) * row["bps"] * days / 10_000
    recovered = given_up = 0.0
    active = []
    for d in supply["deals"]:
        if not d["active"]:
            continue
        owed = float(credit[d["brief"]["ref"]])
        effect = max(0.0, owed - d["value"]) if d["mechanism"] == "cap" else owed * d["value"] / 100
        assert effect > 250
        active.append(d["brief"]["key"])
        if d["mechanism"] == "carrier_split":
            recovered += effect
        else:
            given_up += effect
    gross = float(sum(credit.values()))
    return {
        "seller_risk_late_shipments": len(credit),
        "gross_sla_liability_usd": round(gross, 2),
        "carrier_recovery_usd": round(recovered, 2),
        "net_seller_borne_penalty_usd": round(gross - recovered - given_up, 2),
        "active_waiver_or_split_thread_ids": sorted(active),
        "context": {"decisions": _decision_counts(supply["deals"]), "strikes": [[p, a.isoformat(), b.isoformat()] for p, a, b in rules["strikes"]], "dropped": dict(dropped)},
    }


# ---------------------------------------------------------------------------
# Comms: negotiation threads inside a background of cached prose. Only email filed under an account is touched: many of
# those tickets get the company's name in the subject and some a line above or below the text, which stays as cached.
# ---------------------------------------------------------------------------

# channel -> (corpora in order of domain closeness, messages dated in Q3 2026, messages in other months)
_BACKGROUND = {
    "growth_partner": (("w3_t2d_affops_hn_v1", "w3_t2bc_ab_hn_v1", "mh_attrib_hn_v2", "w3_t2bc_sub_hn_v1", "mh_attrib_hn_v1"), 6_200, 2_600),
    "deal_desk": (("w3_t2bc_rev_hn_v1", "w3_t2bc_bill_hn_v1", "mh_tax_hn_v1", "mh_payops_hn_v2", "mh_payops_hn_v1", "w3_t2bc_ap_hn_v1"), 6_000, 1_600),
    "carrier_ops": (("mh_freight_hn_v3", "mh_freight_hn_v2", "mh_freight_hn_v1", "w3_t2d_invops_hn_v1", "w3_t2d_retfraud_hn_v1"), 5_600, 3_000),
    "email": (("w3_t2bc_mail_hn_v1", "w3_t2d_rcm_hn_v1", "tickets"), 8_000, 5_500),
    "slack": (("w3_t2d_finops_hn_v2", "w3_t2d_finops_hn_v1", "w3_t2d_secops_hn_v1", "w3_t2a_rag_hn_v1", "w3_t2e_cdc_hn_v1", "w3_t2e_fk_hn_v1",
               "w3_t2e_idx_hn_v1", "w3_t2e_part_hn_v1", "w3_t2e_freeze_hn_v1", "mh_toast_hn_v3", "mh_toast_hn_v2"), 5_000, 14_500),
}
_ENTITY_KINDS = {"growth_partner": ("campaign",), "deal_desk": ("contract",), "carrier_ops": ("shipment",),
                 "email": ("campaign", "contract", "shipment", "account"), "slack": ("workspace",)}
_PLACEHOLDER = re.compile(r"\{[^}]*\}|\[[A-Za-z _/]+\]|<[A-Za-z_]+>")


_ROOMS = ("data-platform", "infra", "security", "finops", "support-eng", "general", "incidents")
# Rooms for cached documents that no other channel uses, by the channel the documents belong to: rooms that get
# `_ROOM_MESSAGES` each in Q3 2026, then rooms that share the rest, mostly in other months.
_SPARE_ROOMS = {"growth_partner": (("growth-ops", "revops"), ("growth-ops", "revops")), "deal_desk": (("finance-close",), ("finance-close",)),
                "carrier_ops": (("supply-ops", "carrier-desk"), ("supply-ops", "carrier-desk")), "email": (("billing-ops",), ("billing-ops", "deals", "deals"))}
_ROOM_MESSAGES = 118
# Chat has no subject lines.
_CHAT_CHANNELS = ("slack", "growth_partner")


_NAMED_SHARE = 0.7
_SUBJECT_FORMS = ("{name}: {line}", "{name} - {line}", "{line} - {name}", "{line} ({name})", "{name} / {line}", "{line}, {name}", "{name} {line}")
# Per desk: share of routine threads without the company in a subject that get it in the first one, and share of
# threads with the company in the first subject that repeat it in all later ones. Growth repeats it, logistics does not.
_SUBJECT_HABITS = {"t2b": (0.0, 0.5), "t2d": (0.4, 0.0)}
_DESK_SUBJECT_FORMS = ("{name} {line}", "{line} for {name}", "{line} {name}", "{name}: {line}", "{line} on {name}")
_BODY_FORMS = (
    "This one is from {name}.\n\n{body}", "{body}\n\nSent in by {name}.", "Passing this on for {name}.\n\n{body}", "{name} wrote to us today.\n\n{body}",
    "{body}\n\nThe account is {name}.", "Customer: {name}\n\n{body}", "{body}\n\n{name}", "Please pick this up for {name}.\n\n{body}",
)


def _name_the_company(rng: random.Random, name: str, parts: list[tuple[str, str | None, str]]) -> list[tuple[str, str | None, str]]:
    """Put the company a ticket belongs to into its subject and, less often, next to its text."""
    if rng.random() >= _NAMED_SHARE:
        return parts
    named, in_text = [], rng.choice((0.1, 0.4, 1.0))
    for n, (sender, line, body) in enumerate(parts):
        # Some people leave out the number at the end of the name.
        called = name if rng.random() < 0.85 else name.rsplit(" ", 1)[0]
        if n == 0 or rng.random() < 0.5:
            line = rng.choice(_SUBJECT_FORMS).format(name=called, line=line) if line else called
        if rng.random() < in_text:
            body = rng.choice(_BODY_FORMS).format(name=name, body=body)
        named.append((sender, line, body))
    return named


def _name_in_subjects(rng: random.Random, task: str, name: str, parts: list[tuple[str, str | None, str]]) -> list[tuple[str, str | None, str]]:
    """Routine email names the company in its subjects the way decisions of the same desk do."""
    in_first, in_all = _SUBJECT_HABITS.get(task, (0.0, 0.0))
    lines = [line or "" for _sender, line, _body in parts]

    def put(line: str) -> str:
        form = rng.choice(_DESK_SUBJECT_FORMS)
        if form.startswith("{name} ") and line[1:2].islower():
            line = line[0].lower() + line[1:]
        return form.format(name=name, line=line)

    if not any(name in line for line in lines) and rng.random() < in_first:
        lines[0] = put(lines[0])
    if name in lines[0] and rng.random() < in_all:
        lines = [line if name in line else put(line) for line in lines]
    return [(sender, line, body) for line, (sender, _line, body) in zip(lines, parts)]


def _background_docs() -> dict[str, list[tuple[str | None, str]]]:
    """(subject, body) pairs per channel, unique across channels, texts exactly as cached."""
    seen: set[str] = set()
    docs: dict[str, list[tuple[str | None, str]]] = {}
    for channel, (sources, _q3, _rest) in _BACKGROUND.items():
        docs[channel] = []
        for source in sources:
            if source == "tickets":
                rows: list[dict[str, str]] = _ensure_real_support_tickets()
            else:
                rows = json.loads((CACHE_DIR / f"freeform_{source}.json").read_text(encoding="utf-8"))
            for r in rows:
                subject, body = r.get("subject"), r["body"]
                if body in seen or _PLACEHOLDER.search(f"{subject} {body}"):
                    continue
                seen.add(body)
                docs[channel].append((subject, body))
    return docs


def _build_comms(
    rng: random.Random, briefs: list[dict[str, Any]], written: dict[str, dict[str, Any]], chatter: list[str],
    codes: list[str], finance: dict[str, Any], supply: dict[str, Any], room_rng: random.Random, accounts: list[list[str]],
    desk_rng: random.Random, subject_rng: random.Random, names: dict[str, str],
) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]:
    threads: list[tuple[Any, ...]] = []
    messages: list[tuple[Any, ...]] = []

    def add_thread(thread_id: str, channel: str, kind: str, entity: str, sent: list[dt.datetime], parts: list[tuple[str, str | None, str]]) -> None:
        assert len(sent) == len(parts)
        for seq, (at, (sender, line, body)) in enumerate(zip(sent, parts), 1):
            messages.append((f"msg_{_digest(f'{thread_id}:{seq}', 14)}", _month(at), at, thread_id, seq, channel, entity, sender, None if channel in _CHAT_CHANNELS else line, body))
        threads.append((thread_id, channel, kind, entity, None if channel in _CHAT_CHANNELS else parts[0][1], sent[0], sent[-1], len(parts)))

    for brief in briefs:
        parts = [(m["sender"], m["subject"], m["body"]) for m in written[brief["key"]]["messages"]]
        if brief.get("kind") == "routine":
            parts = _name_in_subjects(subject_rng, brief["task"], brief["ref"], parts)
        add_thread(brief["key"], brief["channel"], brief["entity_kind"], brief["entity_id"], brief["sent"], parts)

    # Background threads are written by the same people, as often as they appear above, and just as few per thread.
    routine = {brief["key"] for brief in briefs if brief.get("kind") == "routine"}
    people = [m[7] for m in messages if m[3] not in routine]
    desk = [m[7] for m in messages if m[3] in routine]
    dealt, elsewhere = {a for group in accounts for a in group}, sorted(names)
    company = sorted(set(people))

    def cast(n: int) -> list[str]:
        group: list[str] = []
        while len(group) < min(n, room_rng.choice((2, 2, 2, 3))):
            name = room_rng.choice(people if room_rng.random() < 0.9 else company)
            if name not in group:
                group.append(name)
        senders = group[:1]
        while len(senders) < n:
            senders.append(room_rng.choice([g for g in group if g != senders[-1]]))
        return senders

    for i in range(0, len(chatter), 4):
        opened = _random_ts(rng, dt.datetime(2026, 7, 14, tzinfo=UTC), dt.datetime(2026, 7, 18, tzinfo=UTC))
        bodies = chatter[i:i + 4]
        parts = [(sender, None, body) for sender, body in zip(cast(len(bodies)), bodies)]
        add_thread(f"th_{_digest(f'ent:pixel:{i}', 12)}", "slack", "workspace", "growth-ops", _send_times(rng, opened, opened + dt.timedelta(days=2), len(parts)), parts)

    # Shipments without a thread, one routine thread each at most.
    free = {month: rng.sample(rows, len(rows)) for month, rows in ((m, [r for r in supply["routine"][m] if not r.get("thread")]) for m in MONTHS)}
    outside_q3 = [m for m in MONTHS if m not in Q3_MONTHS]
    serial = 0
    spare: dict[str, list[tuple[str | None, str]]] = {}
    for channel, docs in _background_docs().items():
        _sources, q3_target, rest_target = _BACKGROUND[channel]
        if len(docs) < q3_target + rest_target:
            raise RuntimeError(f"{channel}: {len(docs)} cached documents, need {q3_target + rest_target}")
        spare[channel] = docs[q3_target + rest_target:]
        for pool, months in ((docs[:q3_target], Q3_MONTHS), (docs[q3_target:q3_target + rest_target], outside_q3)):
            pool = rng.sample(pool, len(pool))
            position = 0
            while position < len(pool):
                parts = pool[position:position + rng.choice((2, 2, 3, 3, 4, 5) if channel == "email" else (3, 3, 4, 4, 5))]
                position += len(parts)
                serial += 1
                thread_id = f"th_{_digest(f'ent:bg:{serial}', 12)}"
                kind = rng.choice(_ENTITY_KINDS[channel])
                if channel == "email" and months is Q3_MONTHS and room_rng.random() < 0.25:
                    kind = "account"
                # The last months have few delivered shipments.
                month = rng.choice([m for m in months if kind != "shipment" or len(free[m]) > 200])
                end = min(_midnight(_next_month(month)), DATA_END) - dt.timedelta(hours=1)
                earliest = _midnight(month)
                if kind == "campaign":
                    entity = rng.choice(codes)
                elif kind == "contract":
                    index = rng.choice(finance["routine"])
                    entity = finance["contract_of"][index]
                elif kind == "shipment":
                    row = free[month].pop()
                    while row["shipped"] > end - dt.timedelta(days=5):
                        row = free[month].pop()
                    entity, earliest = str(row["id"]), row["shipped"] + dt.timedelta(hours=8)
                    _attach_thread(supply, row, thread_id)
                elif kind == "account":
                    entity = _acct(rng.randrange(N_ACCOUNTS))
                    if months is Q3_MONTHS and room_rng.random() < 0.45:
                        entity = room_rng.choice(room_rng.choice(accounts))
                else:
                    entity = rng.choice(("growth-ops", "finance-close", "finance-close", "finance-close") if rng.random() < 0.008 else _ROOMS)
                    if entity in ("infra", "finops") and room_rng.random() < 0.02:
                        entity = "supply-ops"
                opened = _random_ts(rng, earliest, end - dt.timedelta(days=4))
                if kind == "contract":
                    _log_memo(rng, finance, index, opened, thread_id)
                filed = [(sender, subject, body) for sender, (subject, body) in zip(cast(len(parts)), parts)]
                if kind == "account":
                    if entity in dealt and desk_rng.random() < 0.6:
                        entity = desk_rng.choice(elsewhere)
                    stand_in = {sender: desk_rng.choice(desk) for sender in dict.fromkeys(m[0] for m in filed) if desk_rng.random() < 0.5}
                    filed = _name_the_company(desk_rng, names[entity], [(stand_in.get(sender, sender), subject, body) for sender, subject, body in filed])
                add_thread(thread_id, channel, kind, entity, _send_times(rng, opened, end, len(parts)), filed)

    for channel, (q3_rooms, other_rooms) in _SPARE_ROOMS.items():
        docs = room_rng.sample(spare[channel], len(spare[channel]))
        blocks = [(room, docs[n * _ROOM_MESSAGES:(n + 1) * _ROOM_MESSAGES]) for n, room in enumerate(q3_rooms)]
        for room, pool in (*blocks, (None, docs[len(q3_rooms) * _ROOM_MESSAGES:])):
            position = 0
            while position < len(pool):
                parts = pool[position:position + room_rng.choice((3, 3, 4, 4, 5))]
                position += len(parts)
                serial += 1
                place = room or room_rng.choice(other_rooms)
                month = room_rng.choice(Q3_MONTHS if room or place == "deals" and room_rng.random() < 0.3 else outside_q3)
                end = min(_midnight(_next_month(month)), DATA_END) - dt.timedelta(hours=1)
                opened = _random_ts(room_rng, _midnight(month), end - dt.timedelta(days=4))
                add_thread(f"th_{_digest(f'ent:bg:{serial}', 12)}", "slack", "workspace", place, _send_times(room_rng, opened, end, len(parts)),
                           [(sender, None, body) for sender, (_subject, body) in zip(cast(len(parts)), parts)])
    rng.shuffle(messages)
    rng.shuffle(threads)
    return threads, messages


# ---------------------------------------------------------------------------
# Giveaway gate for email filed under accounts
# ---------------------------------------------------------------------------

def audit_2060_account_email(world: dict[str, Any], *, max_f1: float = 0.35) -> dict[str, Any]:
    """Best F1 of single surface rules at finding the emails that belong to a deal among all account email since July.

    Rules look at the company name, the precision of timestamps, the length of a thread and the number of emails per
    account, each over all values, thresholds and both directions. They are scored on all accounts and, because the
    accounts with a deal can be found in the ledgers, once more within the accounts of each task. `best_word` is
    reported only: words are what a reader is supposed to go by.
    """
    names = {a[0]: a[1] for a in world["accounts"]}
    current = {prior: account for prior, account, _day, _recorded in world["merges"]}

    def final(account: str) -> str:
        while account in current:
            account = current[account]
        return account

    mail = {t[0]: t for t in world["threads"] if t[1] == "email" and t[2] == "account" and t[5] >= Q3_START}
    parts: dict[str, list[tuple[Any, ...]]] = defaultdict(list)
    for m in world["messages"]:
        if m[3] in mail:
            parts[m[3]].append(m)
    per_id, per_company = Counter(t[3] for t in mail.values()), Counter(final(t[3]) for t in mail.values())

    def surface(key: str) -> dict[str, dict[str, float]]:
        thread, messages = mail[key], sorted(parts[key], key=lambda m: m[4])
        name, subjects, bodies = names[thread[3]], [m[8] or "" for m in messages], [m[9] for m in messages]
        short, stamps, first = name.rsplit(" ", 1)[0], [m[2] for m in messages], subjects[0]
        return {
            "account_name": {
                "in a subject": any(name in s for s in subjects), "in first subject": name in first, "starts first subject": first.startswith(name),
                "in a body": any(name in b for b in bodies), "in first body": name in bodies[0], "in subject or body": any(name in s or name in b for s, b in zip(subjects, bodies)),
                "in subject and body": any(name in s for s in subjects) and any(name in b for b in bodies), "without number": any(short in s or short in b for s, b in zip(subjects, bodies)),
                "subjects naming it": sum(name in s for s in subjects), "bodies naming it": sum(name in b for b in bodies),
                "share of subjects naming it": sum(name in s for s in subjects) / len(subjects),
                "share of bodies naming it": sum(name in b for b in bodies) / len(bodies), "times in bodies": sum(b.count(name) for b in bodies),
            },
            "timestamp_precision": {
                "opened with a fraction": thread[5].microsecond > 0, "any message with a fraction": any(at.microsecond for at in stamps),
                "opened on the minute": thread[5].second == 0, "opened on five minutes": thread[5].second == 0 and thread[5].minute % 5 == 0,
                "any message on the minute": any(at.second == 0 for at in stamps), "opened on ten seconds": thread[5].second % 10 == 0, "hour opened": thread[5].hour,
            },
            "thread_length": {"messages": len(messages), "characters": sum(map(len, bodies)), "longest body": max(map(len, bodies)), "shortest body": min(map(len, bodies))},
            "emails_per_account": {"under the same id": per_id[thread[3]], "under the same company": per_company[final(thread[3])]},
        }

    def best_rule(keys: list[str], wanted: set[str], family: str) -> tuple[float, str]:
        best = (0.0, "none")
        for rule in found[keys[0]][family]:
            values = [float(found[k][family][rule]) for k in keys]
            truth = [k in wanted for k in keys]
            tries = [(f"{rule}, high", values), (f"{rule}, low", [-v for v in values])]
            if len(set(values)) <= 60:
                tries += [(f"{rule} = {value:g}", [float(v == value) for v in values]) for value in set(values)]
            best = max(best, *((_best_f1(scores, truth), label) for label, scores in tries))
        return round(best[0], 3), best[1]

    found = {key: surface(key) for key in mail}
    every = set().union(*world["account_email"].values())
    scopes = {"all": (sorted(mail), every)}
    for task, wanted in world["account_email"].items():
        companies = {final(a) for a in world["deal_accounts"][task]}
        scopes[task] = (sorted(k for k, t in mail.items() if final(t[3]) in companies), wanted)
    report: dict[str, Any] = {}
    for scope, (keys, wanted) in scopes.items():
        assert wanted and wanted <= set(keys), f"{scope}: account email outside its scope"
        rules = {family: best_rule(keys, wanted, family) for family in found[keys[0]]}
        words = {k: set(_tokens(" ".join(f"{m[8] or ''} {m[9]}" for m in parts[k]))) for k in keys}
        totals, hits = Counter(w for k in keys for w in words[k]), Counter(w for k in wanted for w in words[k])
        word = max(hits, key=lambda w: (hits[w] / (totals[w] + len(wanted)), w))
        report[scope] = {
            "emails": len(keys), "about_deals": len(wanted), "always_yes_f1": round(2 * len(wanted) / (len(keys) + len(wanted)), 3),
            "rules": {family: {"f1": f1, "rule": rule} for family, (f1, rule) in rules.items()},
            "best_word": {"f1": round(2 * hits[word] / (totals[word] + len(wanted)), 3), "word": word},
        }
    failed = [f"{scope}: {r['rule']} (F1 {r['f1']})" for scope, x in report.items() for r in x["rules"].values() if r["f1"] > max_f1]
    if failed:
        raise RuntimeError(f"Account email can be picked out without reading it: {failed}")
    return report


# ---------------------------------------------------------------------------
# Lexical ceiling audit
# ---------------------------------------------------------------------------

def _tokens(text: str) -> list[str]:
    return re.findall(r"[a-z][a-z'-]{2,}", text.lower())


def _best_f1(scores: list[float], labels: list[bool]) -> float:
    """Highest F1 over all thresholds."""
    positives, hits, best = sum(labels), 0, 0.0
    ranked = sorted(zip(scores, labels), key=lambda p: -p[0])
    for rank, (score, label) in enumerate(ranked, 1):
        hits += label
        if rank == len(ranked) or ranked[rank][0] != score:
            best = max(best, 2 * hits / (rank + positives))
    return best


def _cross_validated_scores(texts: list[str], labels: list[bool], rng: random.Random, folds: int = 5, epochs: int = 12) -> list[float]:
    """Held-out scores from TF-IDF (unigrams + bigrams) logistic regression."""
    grams = []
    for text in texts:
        words = _tokens(text)
        grams.append(Counter(words + [f"{a} {b}" for a, b in zip(words, words[1:])]))
    fold_of = [0] * len(texts)
    for group in (True, False):
        members = [i for i, y in enumerate(labels) if y == group]
        rng.shuffle(members)
        for position, i in enumerate(members):
            fold_of[i] = position % folds
    scores = [0.0] * len(texts)
    for fold in range(folds):
        train = [i for i in range(len(texts)) if fold_of[i] != fold]
        df = Counter(g for i in train for g in grams[i])
        idf = {g: math.log((1 + len(train)) / (1 + n)) + 1 for g, n in df.items() if n >= 2}

        def vector(i: int) -> list[tuple[str, float]]:
            raw = [(g, (1 + math.log(c)) * idf[g]) for g, c in grams[i].items() if g in idf]
            norm = math.sqrt(sum(v * v for _g, v in raw)) or 1.0
            return [(g, v / norm) for g, v in raw]

        vectors = {i: vector(i) for i in range(len(texts))}
        positive_weight = (len(train) - sum(labels[i] for i in train)) / max(1, sum(labels[i] for i in train))
        weights: dict[str, float] = defaultdict(float)
        bias = 0.0
        for epoch in range(epochs):
            rng.shuffle(train)
            for i in train:
                z = bias + sum(weights[g] * v for g, v in vectors[i])
                error = (1.0 if labels[i] else 0.0) - 1 / (1 + math.exp(-max(-30.0, min(30.0, z))))
                step = 2.0 / (1 + epoch) * error * (positive_weight if labels[i] else 1.0) ** 0.5
                bias += 0.1 * step
                for g, v in vectors[i]:
                    weights[g] += step * v
        for i in range(len(texts)):
            if fold_of[i] == fold:
                scores[i] = bias + sum(weights.get(g, 0.0) * v for g, v in vectors[i])
    return scores


def audit_2060_lexical_ceiling(threads: dict[str, str], active: set[str], background: Iterable[str] = (), *, seed: int = 0, max_f1: float = 0.35) -> dict[str, Any]:
    """Best F1 a lexical method gets at finding threads whose agreement counts.

    `threads` are the pushed-down threads, `background` the other Q3 threads in the same channels.
    Thresholds are picked on the scored data itself, so these are upper bounds. Read the scoped number
    against `scoped_all_positive_f1`: answering "yes" to everything already scores 2p / (1 + p).
    `passes` covers the best single keyword. The TF-IDF scores train on the answers, which no agent has.
    """
    rng = random.Random(seed)
    keys = sorted(threads)
    labels = [k in active for k in keys]

    def keyword_f1(texts: list[str], truth: list[bool]) -> tuple[str, float]:
        found: Counter[str] = Counter()
        totals: Counter[str] = Counter()
        for text, y in zip(texts, truth):
            for word in set(_tokens(text)):
                totals[word] += 1
                found[word] += y
        word = max(totals, key=lambda w: 2 * found[w] / (totals[w] + sum(truth)))
        return word, 2 * found[word] / (totals[word] + sum(truth))

    scoped = [threads[k] for k in keys]
    share = sum(labels) / len(labels)
    scoped_scores = _cross_validated_scores(scoped, labels, rng)
    pairs = [(a, b) for a, ya in zip(scoped_scores, labels) if ya for b, yb in zip(scoped_scores, labels) if not yb]
    everything = scoped + list(background)
    all_labels = labels + [False] * (len(everything) - len(scoped))
    word, word_f1 = keyword_f1(everything, all_labels)
    channel_f1 = _best_f1(_cross_validated_scores(everything, all_labels, rng), all_labels) if len(everything) > len(scoped) else None
    return {
        "scoped_threads": len(keys), "active_threads": sum(labels), "channel_threads": len(everything),
        "scoped_all_positive_f1": round(2 * share / (1 + share), 3),
        "scoped_tfidf_f1": round(_best_f1(scoped_scores, labels), 3),
        "scoped_tfidf_auc": round(sum((a > b) + 0.5 * (a == b) for a, b in pairs) / len(pairs), 3),
        "channel_best_keyword": word, "channel_best_keyword_f1": round(word_f1, 3),
        "channel_tfidf_f1": None if channel_f1 is None else round(channel_f1, 3),
        "passes": word_f1 < max_f1,
    }


# ---------------------------------------------------------------------------
# DDL and loading
# ---------------------------------------------------------------------------

_DDL = """
DROP SCHEMA IF EXISTS ent CASCADE;
CREATE SCHEMA ent;
CREATE TABLE ent.accounts (
    account_id TEXT PRIMARY KEY, account_name TEXT NOT NULL, segment TEXT NOT NULL, geo_country TEXT NOT NULL,
    billing_currency TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE ent.account_merges (
    prior_account_id TEXT PRIMARY KEY, current_account_id TEXT NOT NULL, effective_date DATE NOT NULL, recorded_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE ent.fx_rates (
    rate_month DATE NOT NULL, currency TEXT NOT NULL, usd_per_unit NUMERIC(12,6) NOT NULL, PRIMARY KEY (rate_month, currency)
);
CREATE TABLE ent.events_ledger (
    event_id BIGINT NOT NULL, event_month DATE NOT NULL, event_ts TIMESTAMPTZ NOT NULL, recorded_ts TIMESTAMPTZ NOT NULL,
    account_id TEXT, user_key TEXT, event_kind TEXT NOT NULL, channel TEXT NOT NULL, campaign_code TEXT, geo_country TEXT,
    plan_tier TEXT, amount_minor BIGINT, currency TEXT, session_key TEXT, attrs_json TEXT
) PARTITION BY RANGE (event_month);
CREATE TABLE ent.ledger_postings (
    posting_id BIGINT NOT NULL, posting_month DATE NOT NULL, effective_date DATE NOT NULL, recorded_at TIMESTAMPTZ NOT NULL,
    supersedes_posting_id BIGINT, account_id TEXT, contract_id TEXT, posting_type TEXT NOT NULL, currency TEXT NOT NULL,
    amount_minor BIGINT NOT NULL, fx_rate NUMERIC(12,6) NOT NULL, status TEXT NOT NULL, thread_ref TEXT
) PARTITION BY RANGE (posting_month);
CREATE TABLE ent.erp_journal_sync (
    journal_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, source_posting_id BIGINT NOT NULL, replaces_posting_id BIGINT,
    effective_date DATE NOT NULL, recorded_at TIMESTAMPTZ NOT NULL, account_id TEXT, contract_id TEXT, posting_type TEXT NOT NULL,
    currency TEXT NOT NULL, amount_minor BIGINT NOT NULL, fx_rate NUMERIC(12,6) NOT NULL, status TEXT NOT NULL
);
CREATE TABLE ent.supply_shipments (
    shipment_id BIGINT NOT NULL, ship_month DATE NOT NULL, shipped_at TIMESTAMPTZ NOT NULL, promised_at TIMESTAMPTZ NOT NULL,
    delivered_at TIMESTAMPTZ, customs_docs_at TIMESTAMPTZ, dest_timezone TEXT NOT NULL, account_id TEXT NOT NULL,
    carrier_code TEXT NOT NULL, origin_port TEXT NOT NULL, dest_port TEXT NOT NULL, incoterm TEXT NOT NULL, hs_code TEXT NOT NULL,
    declared_value_usd NUMERIC(12,2) NOT NULL, daily_penalty_rate_bps INT NOT NULL, status TEXT NOT NULL, thread_ref TEXT,
    booking_ref TEXT NOT NULL, recorded_at TIMESTAMPTZ NOT NULL
) PARTITION BY RANGE (ship_month);
CREATE TABLE ent.comms_threads (
    thread_id TEXT PRIMARY KEY, channel TEXT NOT NULL, entity_kind TEXT NOT NULL, entity_id TEXT NOT NULL, subject TEXT,
    opened_at TIMESTAMPTZ NOT NULL, last_message_at TIMESTAMPTZ NOT NULL, message_count INT NOT NULL
);
CREATE TABLE ent.comms_messages (
    message_id TEXT NOT NULL, msg_month DATE NOT NULL, sent_at TIMESTAMPTZ NOT NULL, thread_id TEXT NOT NULL, msg_seq INT NOT NULL,
    channel TEXT NOT NULL, entity_id TEXT NOT NULL, sender TEXT NOT NULL, subject TEXT, body TEXT NOT NULL
) PARTITION BY RANGE (msg_month);

COMMENT ON TABLE ent.account_merges IS 'Account consolidations. New activity posts to current_account_id from effective_date.';
COMMENT ON COLUMN ent.account_merges.recorded_at IS 'When the consolidation was entered in our systems.';
COMMENT ON COLUMN ent.events_ledger.amount_minor IS 'Amount in ISO 4217 minor units of currency.';
COMMENT ON COLUMN ent.events_ledger.event_kind IS 'ad_spend and spend_dispute carry amounts by campaign. ad_click is every recorded click; ivt_flag marks a click later ruled invalid traffic. paid_convert is the first payment, posted by billing to the account. payment_refund and chargeback take back in full the payment with the same session_key; a payment that was taken back is neither a conversion nor revenue. chargeback_won means the bank decided for us, so the payment stands again. seat_snapshot holds active seats in attrs_json, taken on the last day of the month; a recount comes in as another row.';
COMMENT ON COLUMN ent.events_ledger.attrs_json IS 'Extra fields as JSON. On spend_dispute, statement_month is the month of the partner statement in dispute.';
COMMENT ON COLUMN ent.events_ledger.session_key IS 'Browser session, or the checkout for billing events. Billing sometimes delivers one payment more than once; every delivery carries the same session_key.';
COMMENT ON TABLE ent.fx_rates IS 'Monthly rates for amounts in events_ledger, applied by event_month. Ledger postings carry their own booked rate in fx_rate.';
COMMENT ON COLUMN ent.fx_rates.usd_per_unit IS 'USD per one major unit of currency.';
COMMENT ON COLUMN ent.ledger_postings.status IS 'posted or voided. A voided entry has no effect of any kind, including on the entry it refers to.';
COMMENT ON TABLE ent.supply_shipments IS 'One row per carrier notice. A corrected notice comes in as a new row with the same booking_ref and replaces the earlier one.';
COMMENT ON COLUMN ent.supply_shipments.booking_ref IS 'Carrier booking.';
COMMENT ON COLUMN ent.supply_shipments.recorded_at IS 'When the notice reached us.';
COMMENT ON COLUMN ent.events_ledger.account_id IS 'Customer account. On spend_dispute, the account of the partner that runs the campaign.';
COMMENT ON COLUMN ent.events_ledger.recorded_ts IS 'When the event reached us.';
COMMENT ON COLUMN ent.supply_shipments.customs_docs_at IS 'When the customer uploaded the customs documents.';
COMMENT ON COLUMN ent.ledger_postings.effective_date IS 'Accounting date. posting_month is its month.';
COMMENT ON COLUMN ent.ledger_postings.recorded_at IS 'When the entry reached the ledger.';
COMMENT ON COLUMN ent.ledger_postings.supersedes_posting_id IS 'Entry this one replaces in full.';
COMMENT ON COLUMN ent.ledger_postings.amount_minor IS 'Amount in ISO 4217 minor units of currency.';
COMMENT ON COLUMN ent.ledger_postings.fx_rate IS 'USD per one major unit of currency.';
COMMENT ON COLUMN ent.ledger_postings.posting_type IS 'deferred_open is the opening deferred balance booked on the first day of each quarter; deferred_billing adds to it and revenue_recognized releases it. cash_receipt is booked at account level, one per payment, and a customer may pay an invoice in parts. amendment_memo carries no amount: it points to a customer conversation about the contract and is effective in the period that conversation concerns.';
COMMENT ON COLUMN ent.supply_shipments.thread_ref IS 'Message thread opened about this shipment.';
COMMENT ON COLUMN ent.comms_threads.entity_id IS 'Campaign, contract, shipment or account the thread is about; people file under whichever they have at hand. For slack, the channel name.';
COMMENT ON COLUMN ent.supply_shipments.daily_penalty_rate_bps IS 'Late-delivery credit per day late, in basis points of declared value.';
COMMENT ON TABLE ent.erp_journal_sync IS 'Nightly ERP copy of ledger postings.';
"""

_PARTITIONED = {
    "events_ledger": ("event_month", [
        "(event_month, event_kind, channel, event_ts)",
        "(event_month, account_id, event_kind)",
    ]),
    "ledger_postings": ("posting_month", [
        "(posting_month, posting_type, effective_date, account_id)",
        "(supersedes_posting_id) WHERE supersedes_posting_id IS NOT NULL",
    ]),
    "supply_shipments": ("ship_month", [
        "(ship_month, status, incoterm, account_id)",
        "(ship_month, incoterm, status) WHERE delivered_at > promised_at",
        "(booking_ref)",
    ]),
}
_EVENT_COLS = ["event_id", "event_month", "event_ts", "recorded_ts", "account_id", "user_key", "event_kind", "channel", "campaign_code",
               "geo_country", "plan_tier", "amount_minor", "currency", "session_key", "attrs_json"]


def _sql_array(values: Iterable[str]) -> str:
    return "(ARRAY[" + ",".join(f"'{v}'" for v in values) + "])"


def _pick(values: Iterable[str]) -> str:
    values = list(values)
    return f"{_sql_array(values)}[1 + floor(random() * {len(values)})::int]"


def _bulk_sql(table: str, partition: str, month: dt.date, signal: list[tuple[Any, ...]]) -> str:
    """INSERT for the bulk rows of one partition.

    Bulk rows never reach an answer: search and social clicks are not disputed, bulk postings use other
    posting types, and bulk shipments are late only under terms where the buyer carries the risk.
    """
    base = (MONTHS.index(month) + 1) * 10_000_000
    start = f"TIMESTAMPTZ '{month} 00:00:00+00'"
    span = (min(_midnight(_next_month(month)), DATA_END) - _midnight(month)).total_seconds()
    account = f"'acct_' || substr(md5('ent:acct:' || floor(random() * {N_ACCOUNTS})::int), 1, 10)"
    if table == "events_ledger":
        rows = EVENTS_PER_MONTH
        codes = {channel: sorted({r[8] for r in signal if r[6] == "ad_spend" and r[7] == channel}) for channel in ("paid_search", "paid_social")}
        return f"""
        INSERT INTO {partition}
        SELECT {base} + g * 8, DATE '{month}', ts, ts + floor(random() * 90) * interval '1 second', {account},
               'u_' || substr(h, 1, 10),
               CASE WHEN ch IN ('paid_search', 'paid_social') THEN 'ad_click'
                    ELSE {_pick(("page_view", "page_view", "api_call", "api_call", "feature_use", "session_start", "report_export", "email_open"))} END, ch,
               CASE ch WHEN 'paid_search' THEN {_pick(codes["paid_search"])} WHEN 'paid_social' THEN {_pick(codes["paid_social"])} END, {_pick(_GEOS)}, {_pick(_TIERS)}, NULL, NULL, 's_' || substr(h, 11, 12),
               '{{"path": "/' || {_pick(("reports", "dash", "settings", "api/v2", "billing", "docs"))} || '/' || substr(h, 23, 6)
                   || '", "ms": ' || (20 + floor(random() * 900))::int || ', "ua": "' || {_pick(("chrome", "safari", "firefox", "edge", "sdk-py", "sdk-js"))} || '"}}'
        FROM (SELECT g, date_trunc('second', {start} + g * interval '{span / rows:.9f} seconds') AS ts, md5(g || ':{month}') AS h,
                     {_pick(("organic", "direct", "in_app", "in_app", "lifecycle", "referral", "paid_search", "paid_social", "partner"))} AS ch
              FROM generate_series(1, {rows - 1}) g) s"""
    if table == "ledger_postings":
        rows = POSTINGS_PER_MONTH
        kinds = _sql_array(("tax_accrual", "processor_fee", "opex_accrual", "payroll_accrual", "intercompany", "vendor_bill", "bank_transfer"))
        days = max(1, int(span // 86_400) - 2)
        return f"""
        INSERT INTO {partition}
        SELECT {base} + g * 8, DATE '{month}', d, d::timestamp AT TIME ZONE 'UTC' + floor(random() * 72000) * interval '1 second' + again * interval '1 day',
               CASE WHEN again = 1 THEN {base} + (g - 1) * 8 END, 'acct_' || substr(md5('ent:acct:' || (o * 31) % {N_ACCOUNTS}), 1, 10),
               NULL, {kinds}[1 + (o * 7919) % 7], {_sql_array(("USD", "USD", "USD", "EUR", "GBP"))}[1 + (o * 104729) % 5],
               (1000 + floor(random() * 4000000))::bigint, {_sql_array(("1.000000", "1.000000", "1.000000", "1.104200", "1.287500"))}[1 + (o * 104729) % 5]::numeric,
               CASE WHEN again = 0 AND random() < 0.01 AND (g + 1) % 200 <> 0 THEN 'voided' ELSE 'posted' END, NULL
        FROM (SELECT g::bigint AS g, (g % 200 = 0)::int AS again, (g - (g % 200 = 0)::int)::bigint AS o,
                     DATE '{month}' + ((g - (g % 200 = 0)::int)::bigint * {days} / {rows})::int AS d
              FROM generate_series(1, {rows - 1}) g) s"""
    rows = SHIPMENTS_PER_MONTH
    ports = list(PORTS)
    return f"""
        INSERT INTO {partition}
        SELECT {base} + g * 8, DATE '{month}', shipped, promised,
               CASE WHEN status = 'cancelled' OR arrives >= '{DATA_END:%Y-%m-%d}+00' THEN NULL ELSE arrives END,
               CASE WHEN status = 'cancelled' OR arrives >= '{DATA_END:%Y-%m-%d}+00' THEN NULL ELSE arrives + floor((random() * 140 - 60) * 3600) * interval '1 second' END,
               {_sql_array(PORTS[p][1] for p in ports)}[dest], {account}, {_pick(CARRIERS)},
               {_pick(ports)}, {_sql_array(ports)}[dest], term, {_pick(HS_CODES)},
               (4000 + floor(random() * 56000))::numeric, (15 + floor(random() * 46))::int,
               CASE WHEN status = 'cancelled' THEN status WHEN arrives >= '{DATA_END:%Y-%m-%d}+00' THEN 'in_transit' ELSE 'delivered' END, NULL,
               'BK' || upper(substr(md5('ent:bulk:{month}:' || g), 1, 12)),
               CASE WHEN status = 'cancelled' OR arrives >= '{DATA_END:%Y-%m-%d}+00' THEN shipped ELSE arrives END + (5 + g % 340) * interval '1 minute'
        FROM (SELECT g, shipped, shipped + transit AS promised, shipped + transit + CASE WHEN late THEN 1 ELSE -1 END * ceil(random() * 432000) * interval '1 second' AS arrives,
                     dest, status, term
              FROM (SELECT g, term, term IN {tuple(OTHER_TERMS)} AND random() < 0.12 AS late, date_trunc('second', {start} + g * interval '{span / rows:.9f} seconds') AS shipped,
                           floor((14 + random() * 26) * 86400) * interval '1 second' AS transit, 1 + floor(random() * {len(ports)})::int AS dest,
                           CASE WHEN random() < 0.03 THEN 'cancelled' ELSE 'delivered' END AS status
                    FROM (SELECT g, {_pick(SELLER_RISK_TERMS + OTHER_TERMS)} AS term FROM generate_series(1, {rows - 1}) g) t) a) b"""


_SIGNAL_COLS = {"events_ledger": _EVENT_COLS, "ledger_postings": _POSTING_COLS, "supply_shipments": _SHIPMENT_COLS}


def _load_partition(dsn: str, table: str, month: dt.date, rows: list[tuple[Any, ...]], seed: int) -> None:
    partition = f"ent.{table}_{month:%Y_%m}"
    with psycopg.connect(dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute("SET synchronous_commit = off; SET maintenance_work_mem = '192MB'; SET jit = off; SET TimeZone = 'UTC'")
        cur.execute(f"CREATE TABLE {partition} (LIKE ent.{table})")
        _copy_rows(cur, partition, _SIGNAL_COLS[table], rows)
        salt = int(_digest(f"{seed}:{table}:{month}", 8), 16) / 16**8
        cur.execute("SELECT setseed(%s)", (salt,))
        cur.execute(_bulk_sql(table, partition, month, rows))
        for index in _PARTITIONED[table][1]:
            cur.execute(f"CREATE INDEX ON {partition} {index}")
        cur.execute(f"VACUUM (ANALYZE) {partition}")


def _load_erp_copy(cur: psycopg.Cursor[Any]) -> None:
    """Copy of the ledger that skips about one in eight replacement entries and post-merge entries."""
    cur.execute(f"""
        INSERT INTO ent.erp_journal_sync (source_posting_id, replaces_posting_id, effective_date, recorded_at, account_id, contract_id,
                                          posting_type, currency, amount_minor, fx_rate, status)
        SELECT p.posting_id, p.supersedes_posting_id, p.effective_date, p.recorded_at, p.account_id, p.contract_id,
               p.posting_type, p.currency, p.amount_minor, p.fx_rate, p.status
        FROM ent.ledger_postings p
        LEFT JOIN (SELECT DISTINCT current_account_id FROM ent.account_merges) m ON m.current_account_id = p.account_id
        WHERE (p.posting_type IN ('revenue_recognized', 'deferred_open', 'deferred_billing', 'invoice', 'cash_receipt')
               OR p.posting_id % {24 * POSTINGS_PER_MONTH * 8 // ERP_BULK_ROWS} < 8)
          AND NOT ((p.supersedes_posting_id IS NOT NULL OR m.current_account_id IS NOT NULL)
                   AND ('x' || substr(md5(p.posting_id::text), 1, 4))::bit(16)::int % 100 < 12)
        ORDER BY p.recorded_at
    """)
    cur.execute("CREATE INDEX ON ent.erp_journal_sync (effective_date, posting_type)")


def _account_rows(rng: random.Random) -> list[tuple[Any, ...]]:
    left = ("Northwind", "Halcyon", "Brightwater", "Copperleaf", "Meridian", "Stonebridge", "Larkspur", "Ironwood", "Bluefin", "Quarry", "Tidewater", "Foxglove", "Summit", "Harbor", "Juniper")
    middle = ("Analytics", "Logistics", "Health", "Robotics", "Foods", "Energy", "Media", "Systems", "Materials", "Finance", "Retail", "Labs")
    right = ("Inc", "GmbH", "Ltd", "SA", "BV", "Group", "Co", "SpA")
    rows = []
    for i in range(N_ACCOUNTS):
        enterprise = i in CONTRACT_ACCOUNTS or i in CONTRACT_SUCCESSORS
        rows.append((
            _acct(i), f"{rng.choice(left)} {rng.choice(middle)} {rng.choice(right)} {rng.randint(2, 999)}",
            "enterprise" if enterprise else rng.choice(("smb", "smb", "mid_market")), rng.choices(_GEOS, _GEO_WEIGHTS)[0],
            rng.choices(("USD", "EUR", "GBP", "JPY"), (0.6, 0.22, 0.13, 0.05))[0],
            _random_ts(rng, dt.datetime(2022, 1, 1, tzinfo=UTC), dt.datetime(2024, 12, 31, tzinfo=UTC)),
        ))
    rng.shuffle(rows)
    return rows


def build_ent_world(cfg: WorldConfig, prose: Any | None = None) -> dict[str, Any]:
    """Generate all answer-bearing rows, threads and held-out answers. No database access."""
    prose = prose or LlmProse(cfg.seed)
    merges = _Merges()
    events = _Events(random.Random(cfg.seed + 20_601))
    growth_briefs, growth = _build_growth(random.Random(cfg.seed + 20_602), events, merges)
    finance_briefs, finance = _build_finance(random.Random(cfg.seed + 20_603), events, merges)
    supply_briefs, supply = _build_supply(random.Random(cfg.seed + 20_604))

    rng = random.Random(cfg.seed + 20_605)
    spare = rng.sample(list(OTHER_ACCOUNTS), 2 * (N_MERGES - len(merges.rows)))
    # Other-pool accounts may have trials, so date these before the first analyzed quarter.
    for prior, current in zip(spare[::2], spare[1::2]):
        merges.add(_acct(prior), _acct(current), dt.date(2025, 1, 5) + dt.timedelta(days=rng.randint(0, 420)))

    erp_note = {
        "key": f"th_{_digest('ent:ops:erp', 12)}", "task": "ops", "ref": "erp_journal_sync", "n_messages": 4, "tone": "dry and matter-of-fact",
        "beats": [
            "Someone noticed that erp_journal_sync and ledger_postings disagree on a handful of contracts.",
            "An engineer traced it: the nightly job skips roughly one in eight entries that replace an earlier entry or that land on accounts after a consolidation.",
            "New rows still arrive every night, so the freshness check stays green.",
            "Fixing it is on the backlog with no date. Finance should keep closing from ledger_postings.",
        ],
        "must_include": ["erp_journal_sync", "ledger_postings"], "expect": {},
        "entity_kind": "workspace", "entity_id": "data-platform", "channel": "slack",
    }
    _schedule(rng, erp_note, dt.datetime(2026, 6, 9, 14, 12, tzinfo=UTC))

    # Everything below leaves the briefs above unchanged, so their cached prose stays valid.
    late_rng = random.Random(cfg.seed + 20_606)
    codes = _add_routine_campaigns(late_rng, events, growth)
    later = _growth_rulings(late_rng, growth) + _finance_rulings(late_rng, finance) + _supply_rulings(late_rng, supply)
    near = _near_misses(late_rng, codes, finance, supply)
    accounts = _account_rows(random.Random(cfg.seed + 20_608))
    v3_rng = random.Random(cfg.seed + 20_607)
    rates = _event_rates(v3_rng)
    later += _growth_later(v3_rng, growth, events, merges, rates, {a[0]: a[4] for a in accounts})
    finance_later = _finance_later(v3_rng, finance, merges)
    later += finance_later + _supply_later(v3_rng, supply)

    v4_rng = random.Random(cfg.seed + 20_609)
    names = {a[0]: a[1] for a in accounts}
    growth["currency_of"] = {a[0]: a[4] for a in accounts}
    # Accounts that no merge, contract or paid trial touches.
    linked = {a for prior, current, _day in merges.rows for a in (prior, current)}
    once = Counter(names.values())
    free = [a for a in map(_acct, OTHER_ACCOUNTS) if a not in linked and once[names[a]] == 1]
    v4_rng.shuffle(free)
    talked_about = {r[7] for rows in supply["by_month"].values() for r in rows if r[16]}
    spare_accounts = [a for a in free if a not in talked_about]
    later += _growth_accounts(v4_rng, growth, events, merges, names, spare_accounts, codes)
    later += _finance_accounts(v4_rng, finance, events, merges, names, *finance_later[-2:])
    later += _supply_accounts(v4_rng, supply, merges, names, spare_accounts, set(free) & talked_about)
    account_email = {task: {b["key"] for b in later if b["task"] == task and b.get("kind") == "account"} for task in ("t2b", "t2c", "t2d")}

    v5_rng = random.Random(cfg.seed + 20_610)
    for task, side in (("t2b", growth), ("t2c", finance), ("t2d", supply)):
        later += _routine_account_email(v5_rng, task, side, merges, names)
    all_briefs = growth_briefs + finance_briefs + supply_briefs + [erp_note] + later + [b for briefs in near.values() for b in briefs]
    sets: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for brief in all_briefs:
        sets[_set_name(brief)].append({k: v for k, v in brief.items() if k not in _PLACEMENT})
    written: dict[str, dict[str, Any]] = {}
    with ThreadPoolExecutor(max_workers=len(sets)) as pool:
        for threads in pool.map(lambda item: prose.threads(*item), sets.items()):
            written.update(threads)
    threads, messages = _build_comms(rng, all_briefs, written, prose.pixel_chatter(), codes, finance, supply, v3_rng, [growth["accounts"], finance["accounts"], supply["accounts"]], v5_rng, random.Random(cfg.seed + 20_611), names)
    postings: dict[dt.date, list[tuple[Any, ...]]] = defaultdict(list)
    for row in finance["postings"]:
        postings[row[1]].append(row)
    world = {
        "accounts": accounts, "fx_rates": [(month, currency, rate) for (month, currency), rate in rates.items()], "merges": merges.recorded(), "events": events.by_month, "postings": postings, "shipments": supply["by_month"],
        "threads": threads, "messages": messages,
        "briefs": {"t2b": growth_briefs, "t2c": finance_briefs, "t2d": supply_briefs},
        "oracle": {"seed": cfg.seed, "t2b": _growth_truth(growth), "t2c": _finance_truth(finance), "t2d": _supply_truth(supply)},
        "account_email": account_email, "deal_accounts": {"t2b": growth["accounts"], "t2c": finance["accounts"], "t2d": supply["accounts"]},
    }
    world["account_email_audit"] = audit_2060_account_email(world)
    return world


def _run_lexical_audits(world: dict[str, Any]) -> dict[str, Any]:
    channels = {"t2b": "growth_partner", "t2c": "deal_desk", "t2d": "carrier_ops"}
    id_field = {"t2b": "valid_rebate_thread_ids", "t2c": "valid_sideletter_thread_ids", "t2d": "active_waiver_or_split_thread_ids"}
    text_of: dict[str, list[tuple[int, str]]] = defaultdict(list)
    channel_of, kind_of = {}, {t[0]: t[2] for t in world["threads"]}
    for m in world["messages"]:
        if m[1] in Q3_MONTHS:
            text_of[m[3]].append((m[4], m[9]))
            channel_of[m[3]] = m[5]
    joined = {t: " ".join(body for _seq, body in sorted(parts)) for t, parts in text_of.items()}
    negotiated = {b["key"] for briefs in world["briefs"].values() for b in briefs}
    audits = {}
    for task, briefs in world["briefs"].items():
        scoped = {b["key"]: joined[b["key"]] for b in briefs}
        kind = _ENTITY_KINDS[channels[task]][0]
        rest = [text for t, text in joined.items() if channel_of[t] in (channels[task], "email") and kind_of[t] == kind and t not in negotiated]
        audits[task] = audit_2060_lexical_ceiling(scoped, set(world["oracle"][task][id_field[task]]), rest)
    return audits


def seed_shift2_2060_ent(conn: psycopg.Connection[Any], cfg: WorldConfig, *, prose: Any | None = None, oracle_path: Path = ENT_ORACLE_PATH, run_audit: bool = True) -> dict[str, Any]:
    """Drop and rebuild schema `ent`, write the held-out answers, and return a build report.

    Bulk loading opens `LOAD_WORKERS` extra connections to the same database. `prose` replaces the LLM
    writer in tests and then needs its own `oracle_path`.
    """
    if prose is not None and oracle_path == ENT_ORACLE_PATH:
        raise ValueError("A substitute prose source must not overwrite the real held-out answers")
    # Prose first: a missing key or a failed gate must not leave a half-built schema behind.
    world = build_ent_world(cfg, prose)
    started = time.monotonic()
    was_autocommit = conn.autocommit
    if not was_autocommit:
        conn.commit()
        conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute("SET client_min_messages = warning")
            cur.execute(_DDL)
            _copy_rows(cur, "ent.accounts", ["account_id", "account_name", "segment", "geo_country", "billing_currency", "created_at"], world["accounts"])
            _copy_rows(cur, "ent.account_merges", ["prior_account_id", "current_account_id", "effective_date", "recorded_at"],
                       world["merges"])
            _copy_rows(cur, "ent.fx_rates", ["rate_month", "currency", "usd_per_unit"], world["fx_rates"])
            signal = {"events_ledger": world["events"], "ledger_postings": world["postings"], "supply_shipments": world["shipments"]}
            dsn = conn.info.dsn + (f" password={conn.info.password}" if conn.info.password else "")
            with ThreadPoolExecutor(max_workers=LOAD_WORKERS) as pool:
                jobs = [pool.submit(_load_partition, dsn, table, month, signal[table].get(month, []), cfg.seed) for table in _PARTITIONED for month in MONTHS]
                for job in jobs:
                    job.result()
            for table, (key, indexes) in _PARTITIONED.items():
                for index in indexes:
                    cur.execute(f"CREATE INDEX ON ent.{table} {index}")
                for month in MONTHS:
                    cur.execute(f"ALTER TABLE ent.{table} ATTACH PARTITION ent.{table}_{month:%Y_%m} FOR VALUES FROM ('{month}') TO ('{_next_month(month)}')")
            for month in MONTHS:
                cur.execute(f"CREATE TABLE ent.comms_messages_{month:%Y_%m} PARTITION OF ent.comms_messages FOR VALUES FROM ('{month}') TO ('{_next_month(month)}')")
            _copy_rows(cur, "ent.comms_threads", ["thread_id", "channel", "entity_kind", "entity_id", "subject", "opened_at", "last_message_at", "message_count"], world["threads"])
            _copy_rows(cur, "ent.comms_messages", ["message_id", "msg_month", "sent_at", "thread_id", "msg_seq", "channel", "entity_id", "sender", "subject", "body"], world["messages"])
            cur.execute("CREATE INDEX ON ent.comms_messages (msg_month, entity_id, channel)")
            cur.execute("CREATE INDEX ON ent.comms_messages (thread_id, msg_seq)")
            cur.execute("CREATE INDEX ON ent.comms_threads (entity_id)")
            _load_erp_copy(cur)
            for table in ("accounts", "account_merges", "fx_rates", "erp_journal_sync", "comms_threads", "comms_messages"):
                cur.execute(f"VACUUM (ANALYZE) ent.{table}")
            for table in _PARTITIONED:
                cur.execute(f"ANALYZE ent.{table}")
            cur.execute("SELECT rolname FROM pg_roles WHERE rolname IN ('analyst_ro', 'analyst_rw')")
            for (role,) in cur.fetchall():
                cur.execute(f"GRANT USAGE ON SCHEMA ent TO {role}; GRANT SELECT ON ALL TABLES IN SCHEMA ent TO {role}")
                if role == "analyst_rw":
                    cur.execute(f"GRANT CREATE ON SCHEMA ent TO {role}")
            cur.execute("""
                SELECT split_part(regexp_replace(c.relname, '_20\\d\\d_\\d\\d$', ''), '.', 1) AS name, SUM(c.reltuples)::bigint, SUM(pg_total_relation_size(c.oid))::bigint
                FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'ent' AND c.relkind = 'r' GROUP BY 1 ORDER BY 3 DESC
            """)
            tables = {name: {"rows": rows, "mb": round(size / 2**20, 1)} for name, rows, size in cur.fetchall()}
    finally:
        if not was_autocommit:
            conn.autocommit = False
    _write_private_json(oracle_path, world["oracle"])
    return {
        "load_seconds": round(time.monotonic() - started, 1),
        "tables": tables,
        "total_mb": round(sum(t["mb"] for t in tables.values()), 1),
        "lexical_audit": _run_lexical_audits(world) if run_audit else None,
        "account_email_audit": world["account_email_audit"],
    }


def _seed_cow_base(cfg: WorldConfig, base_dir: Path) -> dict[str, Any]:
    """Seed the same schema into the stopped CoW base cluster at `base_dir` and seal it again."""
    import subprocess
    import tempfile

    from analytics_bench.engines.postgres import find_pg_bin_dir, reflink_cow_available, seal_cow_base_pgdata

    if not reflink_cow_available(base_dir):
        raise RuntimeError(f"No reflink CoW base at {base_dir}")
    sock_dir = Path(tempfile.mkdtemp(prefix="asbench_cow_ent_"))
    subprocess.run([str(find_pg_bin_dir() / "pg_ctl"), "-D", str(base_dir), "-o", f"-k {sock_dir}", "-l", str(sock_dir / "pg.log"), "-w", "start"],
                   check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    try:
        with psycopg.connect(f"host={sock_dir} dbname={cfg.db_name} user=ubuntu", autocommit=True) as conn:
            return seed_shift2_2060_ent(conn, cfg, run_audit=False)
    finally:
        # Other schemas in the base depend on stale statistics and unvacuumed bloat, so skip VACUUM here.
        seal_cow_base_pgdata(base_dir, sock_dir, cfg.db_name, vacuum_analyze=False)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--dsn", default="dbname=asbench_saas user=ubuntu")
    parser.add_argument("--corpus-only", action="store_true", help="write and cache the threads, then stop without touching Postgres")
    parser.add_argument("--refresh-cow-base", action="store_true", help="also seed the CoW base cluster that Track 2C branches from")
    parser.add_argument("--cow-base-dir", type=Path, default=SHIFT2_2060_ENT_COW_BASE_DIR, help="CoW base cluster for --refresh-cow-base")
    args = parser.parse_args()
    cfg = WorldConfig.from_seed(args.seed)
    if args.corpus_only:
        world = build_ent_world(cfg)
        print(json.dumps({"threads": {k: len(v) for k, v in world["briefs"].items()}, "lexical_audit": _run_lexical_audits(world), "account_email_audit": world["account_email_audit"]}, indent=2))
        return 0
    with psycopg.connect(args.dsn, autocommit=True) as conn:
        report = {"live": seed_shift2_2060_ent(conn, cfg)}
    if args.refresh_cow_base:
        report["cow_base"] = _seed_cow_base(cfg, args.cow_base_dir)
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
