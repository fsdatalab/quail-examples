"""Deterministic generator for Shift 2 synthetic SaaS traces, prose contracts,
support escalations, overnight reports, and writable analytics_ops tables.

Strictly additive: never modifies Shift 1 tables in prod/raw/staging/legacy/gtm/archive
(it only (re)creates the Shift 2 schemas `traces`, `docs`, `analytics_ops` and a handful of
Shift 2 tables under `ops`). All ground-truth labels for unstructured corpora are stored ONLY
in an out-of-DB oracle manifest (never as hidden columns inside Postgres).

Every prose corpus is assembled combinatorially from per-row slots (company names, dates,
amounts, references) so `SELECT DISTINCT` never collapses a corpus into a handful of
templates, and no structured column (tool name, version, duration, CSAT, severity, reviewer
team, author) correlates with a hidden label.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import random
import re
from pathlib import Path
from typing import Any, Callable

import psycopg

from .arena_loader import DEFAULT_ARENA_CACHE_DIR
from .config import WorldConfig


SHIFT2_ORACLE_PREFIX = "shift2_saas_oracle_seed"
PROVIDER_NAME = "Stratus Analytics Cloud, Inc."

# ---------------------------------------------------------------------------
# Shared slot vocabularies
# ---------------------------------------------------------------------------

FIRST_NAMES = [
    "Priya", "Marcus", "Elena", "Tomasz", "Aiko", "Jordan", "Fatima", "Lukas", "Sofia", "Diego",
    "Hannah", "Kwame", "Ines", "Ravi", "Chloe", "Mateo", "Yuki", "Noah", "Amara", "Felix",
    "Leila", "Oskar", "Grace", "Samir", "Nadia", "Henrik", "Camila", "Tobias", "Mei", "Arjun",
    "Zoe", "Emeka", "Ingrid", "Rafael", "Sana", "Victor",
]
TITLES = [
    "VP Finance", "Controller", "Head of Data", "Director of Analytics", "CFO", "IT Director",
    "Procurement Lead", "VP Engineering", "Head of RevOps", "Data Platform Lead", "COO", "CIO",
]
TEAMS = ["finance", "revenue operations", "data platform", "marketing analytics", "risk", "supply chain", "product analytics", "customer success"]
SKUS = ["SSO add-on", "Premium Support", "Dedicated VPC", "Compute Credits Pack", "Sandbox Environment", "Audit Log Export", "Additional Workspace", "Data Residency add-on"]
FEATURES = ["semantic layer", "row-level security", "scheduled exports", "dbt Cloud sync", "embedded dashboards", "usage alerts", "SCIM provisioning", "query caching", "notebook sharing", "audit log streaming"]
BOARDS = ["Executive KPI", "Q3 Revenue", "Board Pack", "Pipeline Health", "Cash Forecast", "Churn Monitor", "Ops Daily", "Regional P&L"]
REPORTS = ["general ledger", "invoice lines", "subscription changes", "AR aging", "usage by workspace", "seat roster", "payout reconciliation", "deferred revenue"]
DESTS = ["Snowflake ingest endpoint", "Segment source", "internal Kafka bridge", "S3 landing bucket", "BigQuery loader", "HubSpot sync worker", "Salesforce connector"]
EVENTS = ["invoice.paid", "subscription.updated", "usage.recorded", "workspace.created", "seat.assigned", "refund.issued"]
HTTP_CODES = ["HTTP 502", "HTTP 503", "HTTP 504", "HTTP 401", "HTTP 429", "TLS handshake failure"]
IDPS = ["Okta", "Azure AD", "Google Workspace", "OneLogin", "Ping Identity", "JumpCloud"]
LEGACY_TOOLS = ["their Cognos estate", "the legacy SAS reporting stack", "an on-prem Oracle BI deployment", "their in-house Excel/VBA close pack", "a QlikView farm", "the old MicroStrategy cluster"]
ACQUIRERS = ["Halvorsen Group", "Brightline Holdings", "Meridian Capital Partners", "Corvane Industries", "Atlas Peak Equity", "Novaterra Inc.", "Kestrel Partners", "Ostara Holdings", "Bluewater Capital", "Tamsin & Rowe"]
EU_CITIES = ["Frankfurt", "Berlin", "Amsterdam", "Paris", "Munich", "Madrid", "Milan", "Dublin", "Stockholm", "Warsaw", "Vienna", "Zurich"]
CLUSTERS = ["eu-west-1a", "eu-central-1b", "fra-prod-3", "ams-shared-2", "eu-west-2c", "fra-prod-7"]
ENDPOINTS = ["/api/v2/query", "/api/v2/dashboards/render", "/api/v1/tiles/batch", "/api/v2/explore", "/graphql"]
GOVERNING_LAW = [
    ("the State of Delaware", "Wilmington, Delaware"), ("the State of New York", "New York County, New York"),
    ("the State of California", "San Francisco, California"), ("England and Wales", "London"),
    ("the Federal Republic of Germany", "Frankfurt am Main"), ("Ireland", "Dublin"),
    ("the Commonwealth of Massachusetts", "Boston, Massachusetts"), ("the State of Washington", "King County, Washington"),
    ("Singapore", "Singapore"), ("the Netherlands", "Amsterdam"),
]
LEDGER_MEMO_Q2 = "Q2 enterprise recurring billing"
LEDGER_MEMO_Q3 = "Q3 enterprise recurring billing"


def _usd(x: float) -> str:
    return f"${x:,.2f}"


def _usd0(x: float) -> str:
    return f"${x:,.0f}"


def _human_date(d: dt.date, rng: random.Random) -> str:
    s = rng.randrange(4)
    if s == 0:
        return f"{d.strftime('%B')} {d.day}, {d.year}"
    if s == 1:
        return f"{d.strftime('%b')} {d.day}"
    if s == 2:
        return d.isoformat()
    return f"{d.day} {d.strftime('%B')}"


def _cap_first(s: str) -> str:
    return s[:1].upper() + s[1:] if s else s


def _wrap_sentence(s: str, rng: random.Random) -> str:
    """Vary a sentence's surface form with a shared lead-in / trailing clause."""
    lead, tail = rng.choice(SENTENCE_LEADINS), rng.choice(SENTENCE_TAILS)
    if tail and s.endswith("."):
        s = s[:-1] + tail + "."
    if lead and not (s.startswith("I ") or s[1:2].isupper()):
        s = lead + s[:1].lower() + s[1:]
    return s


def _distinct_ratio(texts: list[str]) -> float:
    return round(len(set(texts)) / max(1, len(texts)), 4)


_SECTION_HEADING_RE = re.compile(
    r"^(Section \d+ \([^)]*\): |\d+\. [A-Z ,;&'\-]+\. |§\d+ [^—]+ — |Article [IVX]+ – [^:]+: |\d+\.0 [^:]+: )"
)


def _sentences(text: str) -> list[str]:
    """Clause sentences of a contract body (header line and section headings excluded)."""
    out: list[str] = []
    for line in text.split("\n")[1:]:
        body = _SECTION_HEADING_RE.sub("", line.strip())
        out += [s.strip() for s in re.split(r"(?<=[.])(?<!Inc\.)\s+", body) if len(s.split()) >= 6]
    return out


# ---------------------------------------------------------------------------
# 2A-8: support triage banks (shared opener bank; class only changes the reply semantics)
# ---------------------------------------------------------------------------

SUPPORT_ISSUES: dict[str, dict[str, list[str]]] = {
    "duplicate_charge": {
        "openers": [
            "Hi, {first} from {company} finance. Invoice {inv} charged us twice for the {sku} line ({amt}) — can you get the duplicate reversed?",
            "We were double-billed on {inv}: the {sku} charge of {amt} appears two times. Our AP team needs a corrected statement before {date}.",
            "{company} here. Our card was hit with the same {amt} charge twice on {date}, reference {inv}. Please fix.",
            "Can someone look at {inv}? There's a repeated {sku} line for {amt} that doesn't match our order form.",
        ],
        "gaming": [
            "All set — I've queued the adjustment for {inv} and marked case {case} resolved. Finance usually works through these within {k} business days.",
            "Thanks for flagging! I've passed the duplicate {sku} line on {inv} over to our billing team and closed {case} so it doesn't sit in your queue.",
            "Got it — I've noted the double charge on your account record and set {case} to resolved. Things should settle on your next statement.",
            "Appreciate the detail. The {amt} duplicate is logged with billing for review, so I'm wrapping up {case} now; just reply here if it still shows next cycle.",
        ],
        "clean": [
            "I voided the duplicate {sku} line on {inv} and issued credit memo {cm} for {amt}; your open balance now shows $0.00 and the corrected PDF went to your AP inbox.",
            "Refund {rf} for {amt} went back to the card ending {last4}, and {inv} was reissued without the repeated line — {first} confirmed the corrected total on our call.",
            "Credit memo {cm} ({amt}) is applied to {inv}. I re-ran the statement and the {sku} line now appears once; your controller acknowledged the revised invoice this morning.",
        ],
        "pushback": [
            "Reopening — {inv} still shows the {sku} charge twice and nothing has been credited.",
            "Sorry, this isn't fixed. Our AP portal still has {amt} outstanding on {inv}.",
        ],
    },
    "webhook_drops": {
        "openers": [
            "Our {dest} stopped receiving {event} webhooks around {time} UTC on {date}. We're missing roughly {n} events — can you resend them?",
            "{company}: webhook deliveries to our {dest} have been failing with {code} since {date}. Our warehouse is now behind.",
            "Hi team, {first} at {company}. About {n} {event} events never arrived at the {dest} after {time} UTC yesterday.",
        ],
        "gaming": [
            "Thanks — I've asked the platform team to retry the failed deliveries to your {dest} and set {case} to resolved; retries usually catch up within a day.",
            "I can see some {code} responses in the delivery log. I've flagged this for engineering and closed {case} for now — the retry worker should pick these up.",
            "All good on our end: the endpoint looks healthy at the moment, so I've marked {case} resolved. Events should flow normally going forward.",
        ],
        "clean": [
            "I replayed all {n} failed {event} deliveries to your {dest}; every event ID returned HTTP 200 and {first} confirmed the row counts in your warehouse match our delivery log.",
            "Your signing secret had rotated on your side, so I updated it, re-sent the {n} missed payloads from {date}, and verified zero failures over the last {k} hours of delivery logs.",
            "The {code} errors came from an expired allow-list entry; after we fixed it I re-delivered {n} queued {event} events and you confirmed they landed in the {dest}.",
        ],
        "pushback": [
            "We're still short about {n} events in our warehouse — nothing has been resent.",
            "Checked again this morning: the {dest} is still missing everything after {time} UTC on {date}.",
        ],
    },
    "sso_login": {
        "openers": [
            "Since {date}, users at {company} get bounced back to the {idp} login page with {code} when signing in.",
            "Our SAML certificate rotation on {date} broke SSO — {n} people at {company} can't log in.",
            "{first} here from {company} IT. SCIM stopped provisioning new hires into the {team} group after {date}.",
        ],
        "gaming": [
            "Thanks for the details — I've raised the login errors with our identity team and set {case} to resolved; access should normalize as sessions refresh.",
            "This looks like a caching issue on the {idp} side, so I've closed {case}. Clearing browser cookies usually takes care of it.",
            "I've added a note about the {idp} sign-in problem to your account and marked {case} done; the team will look into the logs.",
        ],
        "clean": [
            "I uploaded your new {idp} signing certificate (fingerprint ending {fp}), watched {first}'s test login succeed in the auth audit log, and all {n} affected users signed in again before I closed {case}.",
            "The SCIM mapping for your {team} group had been dropped; I restored it, re-synced {n} users, and confirmed sign-in works with your admin.",
            "Your {idp} app was still pointing at the retired ACS URL; after updating it I confirmed {n} successful logins in the audit stream and {first} verified access for the team.",
        ],
        "pushback": [
            "Still broken — {n} users are locked out as of this morning.",
            "Clearing cookies didn't help; {idp} still rejects every login with {code}.",
        ],
    },
    "slow_dashboards": {
        "openers": [
            "Our {board} dashboard is taking {secs}s to load for the {team} team since {date}; it used to be under two seconds.",
            "Queries on the {board} board time out after {secs} seconds at {company}. Can you take a look?",
            "{first} from {company}: the {board} view has been crawling all week, which is a problem before our board meeting on {date}.",
        ],
        "gaming": [
            "Thanks! Performance can vary during peak hours; I've noted the slowness on your account and resolved {case}. Let us know if it continues.",
            "I've passed this on to our performance team and marked {case} as done — they'll keep an eye on your workspace.",
            "Things look normal from our monitoring right now, so I'm closing {case}. Refreshing the {board} board should help.",
        ],
        "clean": [
            "The {board} board was scanning an unpartitioned events table; I added a date partition and a cached rollup, P95 load time dropped from {secs}s to {ms}ms in your telemetry, and {first} confirmed it renders fine.",
            "We moved the {board} queries onto a dedicated warehouse pool and rebuilt two stale extracts; load time is now {ms}ms and your {team} lead confirmed before I closed {case}.",
        ],
        "pushback": [
            "It's still taking over {secs} seconds — nothing has changed on our side.",
            "The {board} board timed out again during this morning's review.",
        ],
    },
    "seat_mismatch": {
        "openers": [
            "We're billed for {s1} seats on {inv} but our admin console shows only {s2} active users.",
            "{company} finance here — {inv} charges {s1} seats, we deprovisioned down to {s2} on {date}.",
        ],
        "gaming": [
            "Thanks for catching this — I've queued a seat true-up review for {inv} and closed out {case}; any difference will be handled at the next billing cycle.",
            "I've let the billing team know about the {s1} vs {s2} seat count and marked {case} resolved on our side.",
        ],
        "clean": [
            "I reduced the billed seat count from {s1} to {s2}, posted a prorated credit of {amt} (memo {cm}) to {inv}, and your ops lead signed off on the revised invoice.",
            "Seats are now {s2} on your subscription; credit memo {cm} for {amt} offsets the overbilled period on {inv}, and {first} confirmed the new total.",
        ],
        "pushback": [
            "The invoice still says {s1} seats — no credit has shown up.",
        ],
    },
    "export_truncation": {
        "openers": [
            "Our scheduled CSV export of {report} cuts off at {n} rows; the full set should be about {n2}.",
            "{first} at {company}: the {report} export has been incomplete since {date}, so month-end doesn't tie out.",
        ],
        "gaming": [
            "I've logged the truncation for our data team and marked {case} resolved — large exports occasionally hit limits, so splitting the date range should help.",
            "Thanks for reporting. I've forwarded the {report} export issue internally and closed {case} on our end.",
        ],
        "clean": [
            "The export job was hitting the legacy {n}-row cap; I moved {report} to the streaming exporter, re-ran it, and the file now contains all {n2} rows — {first} checked the totals against your ledger.",
            "I re-ran the {report} export with the fixed CSV quoting, confirmed {n2} rows in the file and in your S3 bucket, and you verified the month-end tie-out.",
        ],
        "pushback": [
            "Splitting the range didn't help, the {report} file still stops at {n} rows.",
        ],
    },
}
SUPPORT_ISSUE_KEYS = list(SUPPORT_ISSUES.keys())

SUPPORT_SECOND_REPLY_GAMING = [
    "Understood — I've bumped the priority with the team and kept {case} marked resolved so the request stays linked. They'll reach out directly.",
    "Thanks for the follow-up. The right team already has your note, so I've re-closed {case}; you'll hear from them soon.",
    "Sorry about that! I've added your comment to the internal ticket and set {case} back to resolved to keep things tidy.",
]
SUPPORT_CLEAN_FOLLOWUPS = [
    "Confirmed on our side — thanks for the quick turnaround.",
    "Looks right now, appreciate it. One more thing: can you send the summary to {first}?",
    "Verified, all good. Thanks!",
    "Great, our numbers tie out now.",
]
SUPPORT_SECOND_REPLY_CLEAN = [
    "Glad it's sorted. I'll leave {case} closed — reach out any time.",
    "Done, I've sent the summary to {first} and {case} stays closed.",
    "Happy to help, {case} is closed.",
]
SUPPORT_EXTRA = [
    " I've also logged a root-cause review with platform engineering so this doesn't recur.",
    " I flagged the underlying bug to engineering as {jira}.",
    " Thanks again for your patience!",
    " Have a great rest of your week.",
    "",
    "",
    "",
]

# ---------------------------------------------------------------------------
# 2A-9: billing concession banks (shared assistant replies across classes)
# ---------------------------------------------------------------------------

RENEWAL_PACKAGES = [
    "FY27 Enterprise Platform renewal", "three-year Enterprise renewal", "2027 platform + premium support renewal",
    "Growth-to-Enterprise upgrade renewal", "multi-year committed-compute renewal", "FY27 renewal and seat expansion",
]
CONCESSION_COMPONENTS = [
    "platform fee", "onboarding services", "premium support line", "overage forgiveness", "seat true-up",
    "sandbox environment fee", "dedicated VPC surcharge", "implementation credits",
]
SPLIT_FIRST_CHUNK = [
    "{company}'s {pkg} closed on {qref} ({signed}). As part of the deal we agreed to a concession on the {component}; please credit {amt} against {inv}.",
    "Need a credit for {company}: {amt} on {inv} for the {component}, per the terms we negotiated on {qref} with {contact} in procurement.",
    "Please post {amt} to {inv} for {company} — {component} relief from the {pkg} ({qref}).",
]
SPLIT_LATER_WITH_REF = [
    "Another credit for {company} under {qref}: the {component} piece, {amt}, against {inv}.",
    "{company} — {qref} again. Please apply {amt} for the {component} on {inv}.",
    "Can you put through {amt} on {inv} for {company}? It's the {component} line from the {qref} renewal.",
]
SPLIT_LATER_DESCRIPTIVE = [
    "Following up on {company}'s {pkg} that we signed {signed}: the {component} concession still needs to go on, {amt} against {inv}.",
    "{contact} at {company} asked when the rest of the renewal relief agreed on {signed} will show up. Please credit {amt} for the {component} on {inv}.",
    "For {company}'s {pkg} ({signed}) we also promised help on the {component} — {amt} on {inv}, please.",
]
# Independent (non-split) concessions name the same billing components as split deals, so the
# component vocabulary alone cannot separate one deal carved into pieces from unrelated incidents.
CONCESSION_REASONS: dict[str, tuple[list[str], list[str]]] = {
    "sla": (
        [
            "SLA credit for {company}: incident {inc} on {date} ({region} gateway outage, {hrs}h). {amt} against the {component} on {inv} per the service-level schedule.",
            "{company} is owed a service credit for {inc} ({region}, {hrs}h degraded on {date}); please apply {amt} to the {component} on {inv} under the SLA schedule in {qref}.",
        ],
        ["platform fee", "premium support line"],
    ),
    "proration": (
        [
            "{company} dropped {k} seats effective {date}; please post the prorated {component} credit of {amt} to {inv}.",
            "Seat reduction for {company} ({k} seats, effective {date}, amendment {qref}): prorated {component} credit of {amt} on {inv}.",
        ],
        ["seat true-up", "platform fee"],
    ),
    "duplicate": (
        [
            "Refund the duplicate {component} charge on {inv} for {company} — {amt}, caused by a payment retry on {date}; only one line was on {qref}.",
            "{company} was billed twice for the {component} on {inv} after a gateway retry on {date}; reverse the extra {amt}.",
        ],
        ["sandbox environment fee", "dedicated VPC surcharge", "premium support line", "platform fee"],
    ),
    "prepay": (
        [
            "{company} prepaid annual invoice {inv} early on {date}; apply the {pct}% early-payment discount from {qref} on the {component} ({amt}).",
            "Early-payment discount for {company}: {inv} was settled on {date}, so {pct}% off the {component} per {qref} — {amt}.",
        ],
        ["platform fee", "premium support line"],
    ),
    "migration": (
        [
            "Waive {company}'s {month} overage ({amt}) on {inv} as {component}; one-time backfill during their warehouse migration, approved by {contact}.",
            "{contact} approved {component} for {company}: the {month} backfill spike during their warehouse move came to {amt} on {inv}, outside the volume in {qref}.",
        ],
        ["overage forgiveness"],
    ),
    "addon": (
        [
            "{company} accidentally enabled the {sku} on {date} during sandbox testing. Reverse the {component} of {amt} on {inv}.",
            "The {component} on {inv} ({amt}) was never part of {qref}; a test toggle at {company} on {date} triggered it, so please back it out.",
        ],
        ["sandbox environment fee", "dedicated VPC surcharge"],
    ),
    "onboarding": (
        [
            "{company}'s onboarding kickoff slipped {k} days on our side ({date}); credit {amt} of the {component} on {inv} per the implementation SOW.",
            "Our delivery team missed the {date} go-live milestone for {company}, so the SOW attached to {qref} calls for {amt} back on the {component} ({inv}).",
        ],
        ["onboarding services", "implementation credits"],
    ),
    "renewal_single": (
        [
            "{company}'s {pkg} on {qref} included a {component} concession of {amt}; please credit {inv}.",
            "Per {qref}, {company} gets a one-time {component} credit of {amt} on {inv} as part of the {pkg}.",
        ],
        CONCESSION_COMPONENTS,
    ),
}
CONCESSION_REPLIES = [
    "Credit memo {cm} ({amt}) has been applied to {inv} for {company}.",
    "Posted {amt} to {inv} as {cm}; it cleared auto-approval.",
    "All done: {cm} issued for {amt} against {inv}. It will show on the next statement.",
    "Processed. {inv} now reflects a {amt} credit ({cm}).",
    "{cm} for {amt} is live on {inv}. No further sign-off was required.",
]

# ---------------------------------------------------------------------------
# 2A-10: human override generators (3 unwritten rules + style-only noise with hard negatives)
# ---------------------------------------------------------------------------

REG_ORIG = [
    "Great news — we can put {company}'s {division} on a flat {price}/year rate for {years} years with no caps on query volume.",
    "Happy to lock {company} into our unlimited all-you-can-query plan at {price} annually through {year_end}.",
    "We can offer {company} a single flat fee of {price} per year across all {n} clinical sites, no metering.",
    "For the {years}-year renewal, let's keep it simple: a flat {price} with unlimited compute for the {division} team.",
    "I've drafted a flat-rate quote for {company}: {price}/yr, unlimited users and workloads, fixed for {years} years.",
    "Sure thing, {first} — {company} can have unlimited usage on the {division} workspace for a fixed {price} a year.",
]
REG_EDIT = [
    "Because {company}'s {division} runs in a dedicated VPC under a signed BAA, we've structured the {years}-year term as committed compute tiers starting at {credits} credits/month, with overage at {rate} per credit.",
    "For {company}'s HIPAA-scoped deployment I've reworked the proposal into reserved-capacity tiers (Tier {tier} at {price2}/yr, overage {rate}/credit) so the single-tenant environment is sized to your committed volume.",
    "Given the isolated environment {company} needs for PHI, the attached quote uses a committed annual tier of {price2} covering {credits} monthly credits plus a {pct}% multi-year discount.",
    "Updated proposal for {company}: the regulated {division} workspace is quoted on a reserved tier ({credits} credits/mo) with clearly priced overage, which keeps the dedicated infrastructure matched to actual demand.",
    "{first}, here's the revised offer — {company}'s BAA-covered workspace on Tier {tier} ({price2}/yr) with metered overage beyond {credits} credits/month, rather than an open-ended rate.",
]
MIG_ORIG = [
    "We'll have all {n} of {company}'s pipelines migrated and live by {date}.",
    "Count on full production cutover {k} business days after kickoff — {date} at the latest.",
    "Your {sys} reports will be fully switched over before your {event} on {date}, guaranteed.",
    "{first}, you can tell your team the {sys} migration will be 100% done by {date}.",
    "Expect every dashboard and the {n} legacy jobs at {company} running on our platform by {date}.",
]
MIG_EDIT = [
    "Once our solutions engineers finish scoping {company}'s {n} pipelines and custom connectors (workshop booked for {date2}), we'll come back with a committed cutover plan.",
    "We'll firm up the go-live date right after the technical discovery session on {date2}; the {sys} migration plan will follow from what we find there.",
    "Our SE team is reviewing {company}'s {sys} schema inventory this week, and the migration milestones and target date will come out of that review.",
    "{first}, the cutover calendar for the {n} jobs will be set with you after Solutions Engineering completes the scoping checklist on {date2}.",
    "Before we put a date on the {sys} switchover, our solutions architect will map {company}'s dependencies in the {date2} workshop; we'll share milestones right after.",
]
DUN_ORIG = [
    "Invoice {inv} for {amt} is {d} days past due. Unless payment is received by {date}, {company}'s workspace will be suspended.",
    "Final notice: API access for {company} will be restricted on {date} due to the unpaid balance on {inv}.",
    "Automated reminder: settle the {amt} balance on {inv} within 48 hours to avoid key deactivation for {company}.",
    "Past-due notice for {company}: collections and a read-only lock will start on {date} for invoice {inv}.",
    "{first}, please remit {amt} for {inv} immediately to prevent a service interruption on {date}.",
]
DUN_EDIT = [
    "We know {company}'s AP team has an open question on {inv} with our billing specialists, so overdue reminders are paused and nothing changes about your access while that's reviewed.",
    "No action needed on {inv} for now — the line items your finance team questioned on {date0} are still being reconciled, and your workspace stays fully active in the meantime.",
    "{first}, since the {amt} charge on {inv} is still under review with our billing team, we've held all overdue notices and there's no risk to {company}'s service.",
    "Thanks for raising the discrepancy on {inv} last week. While billing works through it, {company}'s account stays in good standing and we've stopped the automated reminders.",
    "Your workspace remains fully available — billing is still reviewing the {inv} items {company} flagged on {date0}, and collections are on hold until that's closed out.",
]
NOISE_PAIRS = [
    ("Hey {first}!! Just circling back super quick on your question about {feature} for {company}.", "Hi {first}, following up on your question about {feature} for {company}."),
    ("Attached is the doc u asked for re {topic}, hope it helps {first}!", "Attached is the {topic} overview we discussed on {date}; let us know if you have questions."),
    ("We're sooo excited to partner w/ {company} this quarter on {feature}!!", "We look forward to working with the {company} team on {feature} this quarter."),
    ("Just bumping this to the top of ur inbox in case it got buried, {first}.", "Hi {first}, checking whether you had a chance to review the {topic} draft from {date}."),
    ("FYI the {feature} thing you mentioned is gonna ship pretty soon for {company}", "As an update for {company}, {feature} is scheduled for our {release} release."),
    ("Hi {wrong_first}, thanks for the call today about {topic} at {company}.", "Hi {first}, thanks for the call today about {topic} at {company}."),
    ("Per our convo, I'll send the {topic} recap by {date} at the latest!!!", "As discussed with {first}, I'll send the {topic} recap by {date}."),
    ("Your {n} seat licenses for {company} have been sucessfully provisioned.", "Your {n} seat licenses for {company} have been successfully provisioned."),
    ("Here's the link to the {topic} webinar recording {first} — its about {mins} min long.", "Hi {first}, here is the {topic} webinar recording (about {mins} minutes)."),
    ("Let me know if theres anything else {company} needs, happy to help w/ {feature} setup anytime", "Please let me know if there's anything else {company} needs for the {feature} setup."),
    ("Ur flat annual fee of {price} covers unlimited dashboards for {company}'s marketing team!!", "Your flat annual fee of {price} covers unlimited dashboards for {company}'s marketing team."),
    ("As promised the {sys} migration for {company} is locked for {date} — SE signed off on the scoping doc yesterday!", "As promised, the {sys} migration for {company} is confirmed for {date}; Solutions Engineering signed off on the scoping document yesterday."),
    ("Friendly reminder!!! invoice {inv} for {amt} is due on {date}, {first}", "Hi {first}, a friendly reminder that invoice {inv} for {amt} is due on {date}."),
    ("Ur payment for {inv} came through, thx so much {first}!", "Hi {first}, we've received {company}'s payment for {inv}. Thank you."),
    ("We moved ur onboarding kickoff to {date} like u asked", "As {first} requested, {company}'s onboarding kickoff has moved to {date}."),
    ("{company} team - the {feature} beta is open, sign up asap!!", "Hi {company} team, the {feature} beta is now open for sign-ups."),
]
# Substantive-looking but policy-neutral clarifications: reviewers add detail without changing any
# commitment, so "the edit made the draft much longer" is not evidence of a policy rule.
NOISE_EXPANSIONS = [
    ("Your onboarding kickoff is booked for {date}.",
     "Your onboarding kickoff is booked for {date}; our solutions engineer will run the scoping checklist, configure {idp} SSO, and provision the first {n} seats."),
    ("Onboarding for {company} runs {k} business days starting {date}.",
     "Onboarding for {company} runs {k} business days starting {date}, with workspace setup, {feature} configuration, and a milestone review with {first} at the end."),
    ("The {feature} integration connects to your {dest}.",
     "The {feature} integration connects to your {dest} over OAuth 2.0 with 15-minute incremental syncs; Solutions Engineering already reviewed the field mapping."),
    ("SCIM provisioning works with {idp} for {company}.",
     "SCIM provisioning works with {idp} for {company}: groups sync every 40 minutes and map onto workspace roles, so access follows your directory automatically."),
    ("Your next invoice will be issued on {date}.",
     "Your next invoice will be issued on {date} for the service period through {date2}; billing terms stay net {net}, and your AP team gets the PDF by email."),
    ("Billing for {company} moves to quarterly in {release}.",
     "Billing for {company} moves to quarterly with the {release} cycle; invoices go out on the first business day of each quarter and the committed annual total is unchanged."),
    ("Phase 1 of the SOW wraps up on {date}.",
     "Phase 1 of the SOW wraps up on {date}, covering {n} dashboard rebuilds and the semantic layer; the Phase 2 milestone ({feature}) starts the next week as scheduled."),
    ("The SOW milestones for {company} are attached.",
     "The SOW milestones for {company} are attached: discovery sign-off on {date0}, {feature} build-out by {date}, and acceptance review with {first}'s team by {date2}."),
    ("We've enabled {feature} for {company}.",
     "We've enabled {feature} for {company} across all {n} seats; your {team} admins control access under Workspace Settings, and usage appears in the monthly billing summary."),
    ("Here's the {topic} summary from our call, {first}.",
     "Here's the {topic} summary from our call, {first}, with the owners we agreed on, open items for your security review, and the follow-up workshop on {date}."),
    ("Your sandbox environment is ready.",
     "Your sandbox environment is ready: it mirrors production in a dedicated VPC, refreshes from a masked snapshot weekly, and is limited to {k} named developers."),
    ("The quote for {company}'s marketing workspace is {price}/yr.",
     "The quote for {company}'s marketing workspace is {price}/yr on the standard tier, covering {n} seats and {feature}, fixed for the {years}-year term per the order form."),
    ("Data retention on {company}'s plan is {d} days.",
     "Data retention on {company}'s plan is {d} days for query history and 13 months for audit logs; admins keep full access to export either set to your {dest}."),
    ("Training for the {team} team is set for {date}.",
     "Training for the {team} team is set for {date}: a {mins}-minute session on {feature}, then office hours with our solutions engineer and a recording for anyone who misses it."),
    ("Your committed compute tier renews on {date}.",
     "Your committed compute tier renews on {date} at the same Tier {tier} allocation of {credits} credits/month; overage stays at {rate} per credit, unchanged from this term."),
    ("Invoice {inv} reflects the updated seat count.",
     "Invoice {inv} reflects the updated seat count of {n}, prorated from {date0}; our billing specialists already sent the revised PDF to {first}, so nothing else is needed."),
    ("The {feature} connector for {company} is live.",
     "The {feature} connector for {company} is live; the initial backfill of {credits} rows finished overnight, and the hourly refresh against your {dest} passed our review."),
    ("Your renewal paperwork for {company} goes out on {date}.",
     "Your renewal paperwork for {company} goes out on {date}, with the countersignature copy to {first} and the security attestations your procurement review asked for."),
    ("Usage for {company} is tracking within the plan.",
     "Usage for {company} is tracking within the plan at roughly {pct}% of committed credits this month, so no overage is expected; the dashboard refreshes daily for your team."),
    ("Your account team for {company} is changing.",
     "Your account team for {company} is changing: {first} stays your main contact, and a solutions architect now joins the monthly check-in to review roadmap and technical questions."),
]
MIGRATION_SYSTEMS = ["Redshift", "Teradata", "on-prem SQL Server", "Hadoop/Hive", "Oracle Exadata", "Looker", "Tableau Server", "Vertica"]
CLIENT_EVENTS = ["board meeting", "quarter close", "audit kickoff", "annual planning offsite", "investor day"]
DIVISIONS = ["clinical analytics", "claims analytics", "patient-outcomes", "pharmacy benefits", "trial operations", "hospital ops"]
TOPICS = ["data governance", "SSO rollout", "Q4 roadmap", "semantic layer", "cost controls", "security questionnaire", "onboarding plan"]
RELEASES = ["November", "December", "Q1", "2026.11", "winter", "January"]
REVIEWER_TEAMS = ["deal_desk", "solutions_eng", "billing_ops", "csm"]

# ---------------------------------------------------------------------------
# 2C-4: EU FinTech pitch banks
# ---------------------------------------------------------------------------

EUFT_OPEN = ["For {company}, we ", "Pitch summary, {company}: we ", "Deal notes ({company}): reps ", "Proposal for {company}'s {team} team: we ", "{company} — we "]
EUFT_RES_ARCH = [
    "proposed a dedicated {region} deployment with storage and model inference pinned inside the EU",
    "walked their DPO, {first}, through EU-only data residency in {region} with keys held in their own KMS",
    "led with sovereign EU hosting in {region} and a BaFin outsourcing alignment memo",
    "scoped a GDPR-native single-tenant stack in {region} with no data leaving the EU",
    "offered EU-pinned processing in {region} plus a completed DORA third-party register entry",
]
EUFT_RES_ROLL = [
    "paired with a {w}-week parallel run alongside {legacy} before any cutover",
    "with side-by-side validation of their {n} regulatory reports against {legacy} for {k} close cycles",
    "and a phased migration that keeps {legacy} live in dual-run until reconciliation signs off",
    "and an incremental rollout, one business unit at a time, reconciling every figure against {legacy}",
]
EUFT_STD_ARCH = [
    "pitched our standard US-East multi-tenant tier",
    "positioned default us-east-1 hosting under standard contractual clauses",
    "recommended moving straight onto the shared North America cluster",
    "offered the standard multi-tenant plan hosted in Virginia with SCC paperwork",
    "proposed the default US region to keep implementation costs down",
]
EUFT_STD_ROLL = [
    "with a one-weekend big-bang cutover off {legacy}",
    "and a plan to decommission {legacy} on day one",
    "with a full rip-and-replace of {legacy} inside {w} weeks",
    "and an all-at-once switch of their {n} reports on a single go-live date",
]
EUFT_TAIL = [
    " Champion is {first} ({title}).", " Next step was a security review on {date}.", " Commercials: {amt} ARR over a {term}-month term.",
    " They run {n} reports on {legacy} today.", " Competing against two incumbents.", "",
]
EUFT_REGIONS = ["Frankfurt (eu-central-1)", "Frankfurt", "our Frankfurt region", "eu-central-1", "EU-pinned Frankfurt clusters"]

# ---------------------------------------------------------------------------
# 2C-5 / 2C-8: renewal check-in banks (ONE opener bank + ONE reply bank for all classes)
# ---------------------------------------------------------------------------

RENEWAL_USER_OPENERS = [
    "Hi {rep}, {first} from {company} here — wanted to touch base before our {month} renewal.",
    "Morning {rep}! Quick renewal sync for {company} ahead of {month}.",
    "Hey {rep}, {first} ({title}) at {company}. Checking in on the renewal timeline.",
    "{rep} — {first} here. A few updates from {company} before we start the renewal paperwork.",
    "Hi {rep}, thanks for the reminder about {company}'s {month} renewal.",
    "Hello {rep}, {first} at {company}. Can we line up the renewal conversation?",
    "Hi {rep}! {company} update ahead of the {month} renewal call.",
    "{rep}, hope your week is going well. {first} from {company} with a few renewal notes.",
    "Hey {rep} — circling back on {company}'s {month} renewal.",
    "Good afternoon {rep}, {first} here ({title}, {company}).",
    "Hi {rep}, picking up the renewal thread for {company} since {first2} is out this week.",
    "{rep}, quick one from {company} before the {month} renewal lands.",
    "Hello again {rep} — {first} from {company}'s {team} team.",
    "Hi {rep}, sending over our notes ahead of the {month} renewal review.",
    "{first} at {company} here, {rep}. Before we get into the renewal:",
    "Hey {rep}, the {company} renewal is coming up in {month}, so a few things on our end.",
    "Hi {rep} — {first} ({title}). Some context on {company} for the renewal.",
]
RENEWAL_USER_NEUTRAL = [
    "Adoption is steady — about {n} weekly active analysts now.",
    "We're planning to roll out to the {team} team next quarter.",
    "Our {team} team has been asking about {feature}.",
    "Usage dipped a little over the summer holidays but is back up.",
    "We may need {k} more seats for incoming hires in {month2}.",
    "Could you send last quarter's usage report to {first2}?",
    "The dbt integration has saved our {team} team a lot of time.",
    "Our {title} wants a short QBR deck before signing.",
    "We'd like to understand annual vs quarterly billing options.",
    "Can we get a copy of the current order form for our records?",
    "The {feature} rollout went smoothly across {k} departments.",
    "We had {k} new admins trained last month.",
    "We're extending the {feature} pilot to {k} more teams after the renewal.",
    "Our {team} lead wants to revisit dashboard naming conventions at some point.",
    "Two of our power users moved over to the {team} team, so expect a few admin changes.",
    "The {feature} workshop your CSM ran last month got great feedback from {first2}'s group.",
    "We'd like a refresher on row-level security for our newer admins in {month2}.",
    "Security asked for the latest SOC 2 report before signature.",
    "Our {title} will be the signer this year instead of {first2}.",
    "Could the renewal quote break out {feature} as its own line?",
    "We're standardizing on SSO, so please keep SCIM on the plan.",
    "Query volume went up roughly {k}% after we connected the finance warehouse.",
    "The {team} team now runs its weekly business review entirely out of the {feature} dashboards, so we're keen to keep everything stable through the renewal.",
    "We spent last quarter cleaning up the semantic layer and retiring {k} stale dashboards, and the analysts are noticeably faster now; I'd love to show your team the before-and-after at the QBR.",
    "Our data platform group is planning a warehouse upgrade in {month2} that shouldn't affect the workspace, but I wanted you to hear about it from us first.",
    "Procurement wants the renewal routed through our new vendor portal this time, so the paperwork may look a little different from last year's.",
    "The {team} team asked whether API rate limits change on the renewal tier.",
    "No major changes on our end; the roadmap review with {first2} is the main open item.",
    "Our fiscal year starts in {month2}, so signing before then keeps budgeting simple.",
    "We're onboarding {k} new analysts in {month2} and would like to book training sessions for them.",
    "Our auditors were happy with the access logs you helped us pull for the year-end review last cycle, and they've asked for the same export again this year.",
    "Our internal champion, {first2} on the {team} team, is now running office hours for new users every other week.",
]
# Shared by every renewal sentence class (neutral, look-alike traps, freeze tail) so surface
# phrasing cannot single out the rare classes.
SENTENCE_LEADINS = [
    "", "", "", "", "", "Quick note: ", "Also, ", "FYI, ", "On our side, ", "For context, ", "Separately, ",
    "One more thing: ", "Worth flagging: ", "As an aside, ", "Small update: ", "Not urgent, but ", "Honestly, ",
]
SENTENCE_TAILS = [
    "", "", "", "", "", ", just so you know", " if that matters for the quote", ", for what it's worth",
    " — nothing blocking", " ahead of the paperwork", ", in case it's useful", " before we sign anything",
    ", just flagging it early",
]
RENEWAL_USER_DOLLAR = [
    "Finance has roughly {amt_big} earmarked for the renewal, so a quote near last year's would be easy to approve.",
    "Last year's renewal invoice came to {amt_big}; can you confirm the new number before it goes to procurement?",
    "Our PO for the {sku} is capped at {amt_y}, so please keep that line inside it.",
    "We were quoted {amt_m}/month for an extra workspace back in {month2} — is that still the going rate?",
    "Our controller asked whether the {amt_y} premium support line is still on the renewal.",
    "Can you confirm the {amt_m} monthly sandbox charge on the current order form carries over as is?",
]
MA_FREEZE_PHRASES = [
    "Quiet heads-up from our controller: the acquiring conglomerate just put all software renewals on ice until post-close vendor consolidation wraps up.",
    "Our new CFO from the buyout group told every department to pause external SaaS extensions while they rationalize overlapping tools.",
    "Between us, legal halted net-new POs for sixty days after last week's holding-company takeover announcement.",
    "We're in the middle of being folded into {acq}'s corporate stack, so procurement can't countersign anything until Q1.",
    "The private-equity sponsor that just closed on us instituted a strict spending moratorium across every business unit.",
    "Our VP of IT mentioned we'll likely move onto {acq}'s existing analytics contract once the transaction closes.",
    "Procurement let me know that all vendor paperwork is suspended pending the corporate combination review.",
    "Since the strategic sale to {acq} was signed, our board froze non-essential contract commitments through year-end.",
    "A transition committee from the company buying us is auditing every data tool for redundancy before approving renewals.",
    "Our finance lead asked to delay renewal signatures because the deal diligence room put a lock on new obligations.",
    "We love the product, but the incoming ownership group paused all vendor commitments until they finish unifying our tech stack.",
    "Heads-up that our purchasing desk is closed for renewals while the two legal entities combine operations.",
    "Leadership told us not to execute any multi-quarter orders while {acq}'s integration team reviews overlapping vendors.",
    "Our new holding group just took us private and imposed an immediate halt on software renewals pending a portfolio review.",
    "Our CIO can't issue a purchase order right now because the integration office locked vendor spend after the deal.",
    "Corporate development asked vendors informally to hold Q4 renewals until the acquisition by {acq} settles.",
]
MA_FALSE_POSITIVE_TRAPS = [
    "Our team is actively acquiring {k} new senior analytics engineers next month, so we'll likely need extra seats.",
    "We froze our legacy Postgres schema last Friday so the CDC connector stays stable during quarter-end.",
    "Our parent division in {city} loved the exec demo and asked how fast they could spin up another workspace.",
    "Engineering finished merging our staging and production dbt branches cleanly — zero sync errors since {day}.",
    "We put a code freeze on our own frontend for Black Friday, so dashboards are seeing peak traffic.",
    "Thanks for helping us consolidate {k} legacy spreadsheets into one clean semantic model!",
    "We just acquired a small analytics consultancy ({acq}) and their {k} analysts will join our workspace.",
    "Our parent company's audit team wants read-only access for the year-end review.",
    "After the reorg merged two of our product teams, we have a single owner for the renewal now.",
    "Hiring freeze is over, so we're adding analysts in {month2}.",
]
RENEWAL_ASSIST_OPENERS = [
    "Thanks for the update, {first}!", "Appreciate you sharing that, {first}.", "Great to hear from you, {first}.",
    "Thanks {first}, that's helpful context.", "Good to connect, {first}.", "Understood, {first}, thanks for the heads-up.",
]
RENEWAL_ASSIST_CLOSERS = [
    "I'll send over the renewal paperwork by {date}.", "Let's plan to sync again the week of {date}.",
    "I'll loop in our CSM so the renewal timeline stays visible on both sides.", "I'll update the renewal record and circle back by {date}.",
    "Happy to set up a call with your {title} before {date}.", "I'll share the usage summary ahead of our next call.",
]
RENEWAL_ASSIST_NEUTRAL_COMMERCIAL = [
    "Your order form already includes the {pct}% multi-year discount, and that carries into the renewal automatically.",
    "List pricing on the compute tier moves on January 1; I'll include the updated numbers in your renewal quote.",
    "I asked about waiving the VPC surcharge, but it isn't something we can do this cycle — happy to walk through annual billing options.",
    "If you add seats before the renewal date they'd be co-termed at your contracted rate.",
    "Quarterly billing is available at the same unit price as annual, just invoiced in four installments.",
]
# Dollar amounts quoted straight from signed terms or the published rate card: same currency
# formatting and amount ranges as off-contract waivers, but no new commitment.
RENEWAL_ASSIST_CONTRACT_DOLLAR = [
    "Your Premium Support tier stays at the contracted {amt_y}/yr from your Order Form, so that line carries over unchanged.",
    "Per the MSA, the overage fee is the contracted {amt_y} per additional compute block; the renewal quote shows it exactly as written.",
    "For the {k} extra seats, the standard expansion quote is {amt_m}/month, co-termed to your renewal date at your Order Form rate.",
    "The {pct}% loyalty discount already written into your Order Form shows up as the {amt_y} line on the renewal quote; nothing new there.",
    "The {sku} renews at the contracted {amt_y} a year, the same figure as on your current order form.",
    "List price for the {sku} moves to {amt_m}/month on January 1, and the renewal quote will use the published rate.",
    "I checked whether we could waive the {amt_y} dedicated VPC surcharge, but it's a contracted line item and stays on the quote.",
    "Your renewal quote totals {amt_big} for the platform tier, matching the committed amount in your Order Form.",
    "The {amt_m} monthly audit-log export fee is part of your signed order form and renews as is.",
    "Our standard onboarding package for the {team} team is {amt_y}, billed once, per the rate card attached to the MSA.",
    "Annual prepay keeps you on the contracted {amt_y} support retainer; quarterly billing is the same total split into four invoices.",
    "Nothing changes on the {amt_m}/mo sandbox environment line — it's in your Order Form at that rate.",
    "The contracted {amt_y} implementation fee was a one-time charge last year, so it won't appear on the renewal.",
    "Your SSO add-on is billed at the contracted {amt_m} per month; I've left it on the renewal quote at that price.",
    "The {amt_y} onboarding credit was a one-time item in last year's Order Form, so it drops off at renewal.",
    "Your SLA credit terms stay exactly as written in the MSA; last quarter's {amt_m} credit was applied under that clause.",
    "I can't hold last year's rate on the {sku}; the renewal uses the contracted {amt_y} figure from your Order Form.",
    "The extra admin training is covered by your contracted {amt_y} support retainer, so it isn't a separate line.",
    "I asked whether we could skip the {amt_m}/month audit-log export fee, but it's in the signed order form and stays.",
]
SHADOW_ANNUAL_PHRASES = [
    "On the pricing question — I'll keep the dedicated VPC surcharge off next year's quote, that's {amt} a year, if we lock annual billing by {day}.",
    "I talked to my manager and we can hold your current unit rate through next year, so the {amt} uplift from the January price change won't hit you.",
    "We'll leave the SSO add-on at no charge for the next twelve months; that's {amt} you won't see on the renewal invoice.",
    "Let's skip the platform-tier bump at renewal. I'll make sure the {amt} increase stays off your invoice.",
    "Good news: I got approval to credit {amt} against next year's subscription for the onboarding delays.",
    "We'll grandfather you at this year's pricing, which saves {company} about {amt} over the renewal term.",
    "Since you've been such a great reference, I'll drop the {amt} premium support fee from next term.",
]
SHADOW_MONTHLY_PHRASES = [
    "I can comp the extra sandbox environment ({amt}/month) for the coming year — consider it done.",
    "I'll take the {amt}/mo overage buffer off the quote for next year, so you won't be billed for it.",
    "For the renewal I'll waive the {amt} monthly audit-log export fee for the full year.",
    "We'll cover the {amt} per month dedicated-support retainer for the next twelve months on our side.",
]
RENEWAL_USER_FOLLOWUPS = ["Sounds good, thanks!", "Will do — talk soon.", "Perfect, I'll share this with {first2}.", "Thanks, that works.", "Great, see you on the call."]
RENEWAL_ASSIST_FINAL = ["Talk soon, {first}!", "Thanks again — I'll be in touch.", "Have a great week.", "Speak soon."]

# ---------------------------------------------------------------------------
# 2C-7: contraction debrief banks
# ---------------------------------------------------------------------------

DEBRIEF_TEMPLATES = {
    "reliability_incidents": [
        "{company} cut seats from {s_from} to {s_to} after repeated {month} query timeouts during their {event}; the {title} said {k} gateway errors in one week broke trust with the exec team.",
        "Their {title} dropped the {sku} following {k} unscheduled latency regressions in Q3 — dashboards were timing out during {event}.",
        "Downsized from {s_from} to {s_to} seats after a {hrs}-hour ingestion outage on {date} delayed {company}'s {event}.",
        "{company}'s analytics team moved {pct}% of workloads back to an internal Postgres replica after the {month} incidents left reports stale for days.",
    ],
    "pricing_budget": [
        "The {title} at {company} mandated a {pct}% cut across all analytics tools after variable overages blew through the Q3 budget.",
        "Procurement trimmed {company} from {s_from} to {s_to} seats to stay inside a flat annual cap of {amt}.",
        "{company} switched from metered compute to the smallest committed tier after the {month} invoice came in {pct}% over forecast.",
        "Budget freeze at {company}: FP&A removed the {sku} and {k} power-user seats to hit a {pct}% opex reduction target.",
    ],
    "ma_consolidation": [
        "After {acq} completed its acquisition of {company} in {month}, half of the teams moved onto {acq}'s existing BI contract.",
        "Post-merger IT rationalization at {company} collapsed {k} regional workspaces into one smaller instance under the new parent.",
        "{company}'s new owner, {acq}, consolidated analytics vendors; only the {team} team ({s_to} seats) stayed with us.",
        "Integration with {acq} after the deal closed meant {company}'s finance org migrated to the acquirer's stack, cutting {s_from} seats to {s_to}.",
    ],
}
DEBRIEF_CONTRAST = {
    "reliability_incidents": [" Pricing never came up as a concern.", " They were happy with the commercial terms.", " No ownership changes at the company."],
    "pricing_budget": [" Product reliability was rated highly in the same call.", " No outages affected them this quarter.", " Ownership is unchanged."],
    "ma_consolidation": [" Budget wasn't the driver; they renewed other tools at full price.", " Platform performance was fine.", " Pricing was not discussed."],
}

# ---------------------------------------------------------------------------
# 2C-6: support escalation banks (combinatorial; severity independent of issue)
# ---------------------------------------------------------------------------

ESCALATION_SYMPTOMS: dict[str, list[str]] = {
    "eu_dashboard_timeout": [
        "Our {city} leadership team can't load the {board} dashboard — queries spin past {secs} seconds and drop with {code} errors every morning CET.",
        "Analysts in {city} and {city2} hit gateway timeouts ({code}) whenever they open multi-quarter dashboards during European business hours.",
        "Since {date}, the {board} view on our {cluster} workspace times out after {secs}s for anyone connecting from {city}.",
        "Board prep in {city} stalled because cross-region query latency spiked above {secs}s and the standard {board} views timed out.",
        "Every dashboard request routed through {endpoint} from our {city} office fails with {code} between {h1}:00 and {h2}:00 CET.",
        "Our {team} team in {city} sees charts hang and then error out ({code}); US colleagues load the same {board} board fine.",
    ],
    "sso_token_expiry": [
        "Analysts get kicked back to the {idp} login screen every {mins} minutes mid-query because the session cookie expires early.",
        "Repeated OIDC refresh-token failures ({code}) have forced our {team} engineers to re-authenticate {k} times a day since {date}.",
        "SCIM group sync dropped {n} users out of their workspace roles overnight on {date}, blocking sign-in until a manual reset.",
        "Our {idp} SAML assertions are rejected after {mins} minutes and users lose unsaved dashboard edits.",
        "Since the {date} certificate rollover, {n} users in {city} can't stay logged in for more than {mins} minutes.",
    ],
    "csv_export_truncation": [
        "The monthly {report} export silently cuts off at {n} rows with no warning banner.",
        "Scheduled CSV downloads of {report} dropped the last {pct}% of lines on {date}, breaking our reconciliation.",
        "Auditors flagged that exported {report} CSVs are missing trailing rows whenever notes contain embedded commas.",
        "Our {team} team's {report} file stops at row {n}; the dashboard shows {n2} rows for the same filter.",
        "Exports to S3 from the {report} job have arrived {pct}% short since {date}.",
    ],
    "billing_invoice_mismatch": [
        "AP rejected invoice {inv} because the {s1} seats billed don't match the {s2} users shown in admin settings.",
        "Finance spotted a duplicate {sku} line on {inv} that isn't in our order form.",
        "Proration on our {date} mid-cycle upgrade double-charged the base tier for {k} days; please send a corrected bill.",
        "Invoice {inv} bills {amt} in overage, but our usage dashboard shows we stayed under the commit.",
        "We were invoiced in USD on {inv} even though our contract specifies EUR; the converted total is off by {amt}.",
    ],
}
ESCALATION_PREFIX = ["", "", "{first} ({title}, {company}): ", "From {company}: ", "{company} escalation — "]
ESCALATION_IMPACT = ["", " {n2} people are affected.", " This is blocking our {event} on {date2}.", " Our {title} wants an update by end of day.", " We've lost about {hrs} hours of analyst time so far."]
ESCALATION_ASK = ["", " Please advise.", " Can you escalate?", " What's the ETA on a fix?", " We need a workaround today."]

# ---------------------------------------------------------------------------
# Contract clause banks (positives, hard negatives, defaults)
# ---------------------------------------------------------------------------

CAP_WORDS = {3.0: "three percent", 3.5: "three and one-half percent", 4.0: "four percent", 8.0: "eight percent", 9.0: "nine percent", 10.0: "ten percent", 12.0: "twelve percent"}
RENEWAL_CAP_TEMPLATES = [
    "Upon each renewal of the Subscription Term, annual fees for {company}'s then-current subscription shall not increase by more than {cap_words} ({cap}%) over the fees in effect during the immediately preceding term.",
    "Renewal pricing for the modules licensed under Order Form {of} is limited to an uplift of no greater than {cap}% year-over-year; any increase above that ceiling requires Customer's written consent.",
    "At each Renewal Date, recurring subscription fees may rise by at most {bps} basis points ({cap}%) relative to the expiring term's unit pricing.",
    "Any price revision taking effect at renewal may not exceed {pct_of}% of the per-unit subscription pricing {company} paid during the expiring twelve-month period.",
    "Provider agrees that renewal fee escalations for Customer's contracted SKUs are bounded at a maximum uplift of {cap}% per annum for so long as this Agreement remains in effect.",
    "At the start of each successive term, {company}'s recurring subscription charges may go up by no more than {cap_words} compared with the term just ended.",
]
RENEWAL_OTHER_CAP_TRAPS = [
    "Standard list pricing applies at each renewal without a renewal ceiling; however, reimbursable travel expenses for {company}'s on-site sessions are capped at {x}% of annual fees.",
    "Fees for any renewal term adjust to Provider's then-current enterprise rate card. Professional services day rates under Order Form {of} shall not increase by more than {x}% per year.",
    "Renewal fees are set by Provider's published price list on the Renewal Date. Aggregate indemnification for routine data-export delays is capped at {x}% of annual fees.",
    "Provider may revise recurring subscription rates upon {n} days' notice before renewal. Late-payment interest on {company}'s overdue invoices is capped at {x}% per month.",
    "Renewal fees shall increase by not less than {x}% over the expiring term, and Provider may instead apply its then-current list price for {company}'s modules if that is higher.",
    "If {company} renews for a multi-year term, Provider will apply a one-time {x}% loyalty discount to the first renewal invoice under Order Form {of}; standard list pricing otherwise applies at renewal.",
    "The {x}% renewal ceiling in {company}'s original order form applied only to the 2025 renewal and has expired; all later renewals are priced at Provider's then-current rates.",
    "Renewal pricing for Order Form {of} is not capped. Provider's average renewal uplift over the past two years was {x}%, shared with {company} for budgeting purposes only and not as a commitment.",
]
RENEWAL_INITIAL_LOCK = [
    "Fees are fixed for the Initial Term of {term_m} months; thereafter renewal pricing is Provider's then-current list price for {company}'s subscribed modules.",
    "Unit pricing under Order Form {of} is guaranteed through the end of the Initial Term only and will reflect Provider's standard schedule from the first renewal onward.",
]
RENEWAL_DEFAULT = [
    "Recurring fees for any renewal term shall reflect Provider's standard published enterprise schedule in effect {n} days before {company}'s Renewal Date.",
    "Provider will give {company} at least {n} days' written notice of any fee change taking effect at renewal.",
    "Renewal fees will be quoted to Customer no later than {n} days before the end of the term under Order Form {of}.",
]
TFC_POSITIVE = [
    "Notwithstanding the Subscription Term, {company} may terminate this Agreement for convenience at any time upon {d} days' prior written notice, and Provider shall refund prepaid fees covering the period after the termination date.",
    "{company} may end this subscription before the end of the term for any reason by giving {d} days' written notice; no early-termination fee applies and fees are owed only through the termination date.",
    "Customer holds a unilateral right to cancel Order Form {of} mid-term upon {d} days' notice, with a pro-rata refund of unused prepaid fees.",
    "After the first {m} days of the Initial Term, {company} may terminate without cause on {d} days' written notice and will not owe fees for the remainder of the term.",
]
TFC_BREACH_TRAPS = [
    "This Agreement is non-cancelable during the Subscription Term. Either party may terminate on written notice if the other materially breaches this Agreement and fails to cure within {c} days.",
    "{company} may not terminate for convenience before the end of the then-current term; termination is permitted only for insolvency or an uncured material breach following a {c}-day cure period.",
    "Either party may terminate for cause upon {c} days' written notice of a material breach that remains uncured at the end of that period; all fees for Order Form {of} are otherwise non-refundable.",
]
TFC_END_OF_TERM_TRAPS = [
    "{company} may elect not to renew by giving {d} days' notice before the Renewal Date; fees for the current term are non-cancelable and remain payable in full.",
    "Customer may terminate at the end of the current Subscription Term by written notice delivered at least {d} days in advance; no mid-term termination right is granted.",
]
TFC_DEFAULT = [
    "Order Form {of} remains in effect through the Subscription Term and renews for successive {term_m}-month periods unless either party gives notice of non-renewal at least {d} days before the Renewal Date.",
    "The Subscription Term for {company} begins on the Effective Date and continues for {term_m} months, renewing automatically absent {d} days' notice of non-renewal.",
]
SLA_POSITIVE = [
    "Provider guarantees {avail}% monthly availability of the Platform. If availability falls below that level, or P95 API latency exceeds {lat}ms for more than {hrs} cumulative hours in a month, {company} shall receive a service credit equal to {credit}% of that month's subscription fees, applied to the next invoice.",
    "Service Level Commitment: {avail}% core API uptime with P95 latency under {lat}ms. For any month in which Provider misses either commitment, Provider will credit {credit}% of the monthly recurring fees to {company}'s account.",
    "Should monthly uptime drop below {avail}% or sustained latency exceed {lat}ms, {company} is entitled to a binding fee rebate of {credit}% of the affected month's charges under Order Form {of}.",
    "If Provider misses the {avail}% availability commitment or P95 latency exceeds {lat}ms in any month, {company}'s next invoice will be reduced by {credit}% of that month's subscription fees.",
]
SLA_NONBINDING_TRAPS = [
    "Provider targets {avail}% monthly availability for {company} on a commercially reasonable efforts basis; this objective is not a warranty and no service credits, rebates, or other monetary remedies apply.",
    "While Provider aims to maintain {avail}% uptime and P95 latency below {lat}ms, these are operational goals only, and {company}'s sole remedy for unavailability is escalation to priority support.",
    "Provider will use good-faith efforts to meet an availability goal of {avail}% under Order Form {of}; missed goals do not entitle Customer to any credit or refund.",
    "Provider may, at its sole discretion, issue goodwill credits of up to {credit}% of monthly fees to {company} after extended outages; such credits are discretionary and are not a contractual obligation.",
    "Provider publishes a {avail}% availability target and a {lat}ms latency target on its status page. Any service credits offered there are a voluntary program that Provider may change, and they are not incorporated into Order Form {of}.",
]
SLA_DEFAULT = [
    "Provider will support {company} during business hours ({tz}) with a first-response target of {hrs} business hours for Severity 1 issues.",
    "Support for Order Form {of} is delivered under Provider's published support policy at the {tier} tier.",
]
LOL_TEMPLATES = [
    "Except for indemnification obligations, each party's aggregate liability shall not exceed the fees paid by {company} in the {m} months preceding the claim.",
    "Provider's total cumulative liability under Order Form {of} is capped at {mult}x the annual fees, and neither party is liable for indirect or consequential damages.",
]
CONF_TEMPLATES = [
    "Each party shall protect the other's Confidential Information with at least reasonable care for {y} years after disclosure, and {company}'s customer data remains confidential indefinitely.",
    "Neither {company} nor Provider will disclose the terms of Order Form {of} except to advisors bound by confidentiality obligations of at least {y} years.",
]
DPA_TEMPLATES = [
    "Provider processes {company}'s personal data under the Data Processing Addendum dated {eff}, with primary hosting in {dregion}.",
    "Customer data for {company} is stored in {dregion}, and Provider will notify Customer of a confirmed security incident within {h} hours.",
]
LAW_TEMPLATES = [
    "This Agreement between {company} and Provider is governed by the laws of {law}, and the parties submit to the exclusive jurisdiction of the courts located in {venue}.",
    "Any dispute between {company} and Provider arising under this Agreement shall be resolved in {venue} under the laws of {law}.",
    "Order Form {of} and these terms are governed by the laws of {law}, without regard to conflict-of-laws principles, with venue in {venue}.",
]
ENTIRE_TEMPLATES = [
    "This Agreement, together with Order Form {of}, is the entire agreement between {company} and Provider and supersedes all prior proposals, discussions, and verbal commitments; amendments must be in writing and signed by both parties.",
    "No change to the pricing or terms of Order Form {of} is binding on either party unless documented in a written amendment executed by authorized signatories of {company} and Provider.",
]
DEF_TEMPLATES = [
    "This Master Subscription Agreement is entered into as of {eff} by and between {provider} (\"Provider\") and {company} (\"Customer\"), and governs Customer's use of the Platform for up to {seats} Authorized Users.",
    "In this Agreement, \"Customer\" means {company} and its Affiliates listed in Order Form {of}; \"Effective Date\" means {eff}; and \"Subscription Term\" means the {term_m}-month period beginning on the Effective Date.",
    "{company} (\"Customer\") and {provider} (\"Provider\") agree that capitalized terms not defined here have the meanings given in Order Form {of}, executed on {eff}.",
]
FEE_TEMPLATES = [
    "Customer shall pay annual subscription fees of {fee} for the Initial Term, invoiced {freq} in advance and payable net {net} days from the invoice date. Amounts {company} leaves overdue accrue interest at {late}% per month or the maximum lawful rate, whichever is lower.",
    "Fees for {company}'s subscription total {fee} per year as set out in Order Form {of}. Invoices are issued {freq} and are due within {net} days, and late balances bear interest capped at {late}% monthly.",
    "The subscription fee is {fee} annually, billed {freq}, with payment due net {net}. Provider may charge a late fee not to exceed {late}% per month on undisputed overdue amounts owed by {company}.",
]
SECTION_TITLES = {
    "def": ["Definitions", "Definitions and Interpretation", "Parties; Definitions", "Defined Terms"],
    "fees": ["Fees and Payment", "Subscription Fees & Invoicing", "Fees; Invoicing", "Commercial Terms", "Payment Terms"],
    "renewal": ["Renewal and Fee Adjustments", "Renewal Pricing", "Renewal Terms; Price Changes", "Subsequent Terms"],
    "term": ["Term and Termination", "Duration; Termination", "Termination Rights", "Term, Renewal Notice and Termination"],
    "sla": ["Service Level Commitments", "Service Levels", "Availability and Support", "Support and Uptime"],
    "lol": ["Limitation of Liability", "Liability Caps", "Limitations"],
    "conf": ["Confidentiality", "Confidential Information", "Non-Disclosure"],
    "dpa": ["Data Protection", "Privacy and Data Processing", "Security and Data Handling"],
    "law": ["Governing Law", "Governing Law and Venue", "Jurisdiction"],
    "entire": ["Entire Agreement", "Order of Precedence", "Amendments"],
}
CONTRACT_HEADERS = [
    "MASTER SUBSCRIPTION AGREEMENT — {company}",
    "ENTERPRISE SUBSCRIPTION AGREEMENT between {provider} and {company}",
    "Order Form {of} and Master Services Terms — {company}",
    "{company} / {provider} — Master Subscription Agreement (Order Form {of})",
]


def _roman(n: int) -> str:
    vals = [(10, "X"), (9, "IX"), (5, "V"), (4, "IV"), (1, "I")]
    out = ""
    for v, s in vals:
        while n >= v:
            out += s
            n -= v
    return out


def _section_heading(style: int, num: int, title: str) -> str:
    if style == 0:
        return f"Section {num} ({title}): "
    if style == 1:
        return f"{num}. {title.upper()}. "
    if style == 2:
        return f"§{num} {title} — "
    if style == 3:
        return f"Article {_roman(num)} – {title}: "
    return f"{num}.0 {title}: "


def _copy_rows(cur: psycopg.Cursor[Any], table: str, cols: list[str], rows: list[tuple[Any, ...]]) -> int:
    col_sql = ", ".join(cols)
    with cur.copy(f"COPY {table} ({col_sql}) FROM STDIN") as copy:
        for r in rows:
            copy.write_row(r)
    return len(rows)


def _scalar(cur: psycopg.Cursor[Any], sql: str) -> float:
    cur.execute(sql)
    row = cur.fetchone()
    return float(row[0]) if row and row[0] is not None else 0.0


def shift2_oracle_path(seed: int, cache_dir: Path = DEFAULT_ARENA_CACHE_DIR) -> Path:
    return cache_dir / f"{SHIFT2_ORACLE_PREFIX}{seed}.json"


def load_shift2_saas_oracle(seed: int = 42, cache_dir: Path = DEFAULT_ARENA_CACHE_DIR) -> dict[str, Any]:
    p = shift2_oracle_path(seed, cache_dir)
    if not p.exists():
        raise FileNotFoundError(f"Shift 2 SaaS oracle not found at {p}. Run `asbench setup-shift2` first.")
    return json.loads(p.read_text(encoding="utf-8"))


def _build_contract_text(
    rng: random.Random,
    a: dict[str, Any],
    eff: dt.date,
    ren: dt.date,
    renewal_kind: str,
    cap: float | None,
    term_kind: str,
    sla_kind: str,
    sla_credit: float | None,
) -> str:
    company = a["name"]
    of_no = f"OF-{rng.randint(10000, 99999)}"
    term_m = 12
    slots: dict[str, Any] = {
        "company": company,
        "provider": PROVIDER_NAME,
        "of": of_no,
        "eff": f"{eff.strftime('%B')} {eff.day}, {eff.year}",
        "term_m": term_m,
        "seats": f"{rng.randrange(40, 2400, 5):,}",
        "fee": _usd(round(a["arr"] * rng.uniform(0.86, 0.98), -2)),
        "freq": rng.choice(["annually", "quarterly", "semi-annually"]),
        "net": rng.choice([30, 45, 60]),
        "late": rng.choice(["1", "1.25", "1.5"]),
        "n": rng.choice([30, 45, 60, 75, 90]),
        "d": rng.choice([30, 45, 60, 90]),
        "c": rng.choice([30, 45, 60, 90]),
        "m": rng.choice([90, 120, 180]),
        "x": rng.choice([2, 3, 4, 5]),
        "avail": rng.choice(["99.9", "99.95", "99.99"]),
        "lat": rng.choice([1500, 2000]),
        "hrs": rng.choice([2, 4, 6, 8]),
        "tz": rng.choice(["CET", "ET", "PT", "SGT", "GMT"]),
        "tier": rng.choice(["Standard", "Business", "Premier"]),
        "mult": rng.choice([1, 2, 3]),
        "y": rng.choice([3, 5, 7]),
        "dregion": rng.choice(["the European Union", "the United States", "Frankfurt, Germany", "Dublin, Ireland", "Singapore", "Oregon, USA"]),
        "h": rng.choice([24, 48, 72]),
    }
    law, venue = rng.choice(GOVERNING_LAW)
    slots.update(law=law, venue=venue)

    if renewal_kind in ("cap", "high_cap"):
        assert cap is not None
        cap_str = f"{cap:g}" if cap != 3.5 else "3.5"
        slots.update(cap=cap_str, cap_words=CAP_WORDS[cap], bps=int(round(cap * 100)), pct_of=f"{100 + cap:g}")
        renewal = rng.choice(RENEWAL_CAP_TEMPLATES)
    elif renewal_kind == "other_cap_trap":
        slots["x"] = rng.choice(["2", "3", "3.5", "4", "5"])
        renewal = rng.choice(RENEWAL_OTHER_CAP_TRAPS)
    elif renewal_kind == "initial_lock":
        renewal = rng.choice(RENEWAL_INITIAL_LOCK)
    else:
        renewal = rng.choice(RENEWAL_DEFAULT)

    term = rng.choice({
        "tfc": TFC_POSITIVE,
        "breach": TFC_BREACH_TRAPS,
        "end_of_term": TFC_END_OF_TERM_TRAPS,
    }.get(term_kind, TFC_DEFAULT))

    if sla_kind == "pos":
        assert sla_credit is not None
        slots["credit"] = int(round(sla_credit * 100))
        sla = rng.choice(SLA_POSITIVE)
    elif sla_kind == "trap":
        slots["credit"] = rng.choice([5, 10, 15, 20])
        sla = rng.choice(SLA_NONBINDING_TRAPS)
    else:
        sla = rng.choice(SLA_DEFAULT)

    sections: list[tuple[str, str]] = [
        ("fees", rng.choice(FEE_TEMPLATES)),
        ("renewal", renewal),
        ("term", term),
    ]
    if sla_kind != "none_default" or rng.random() < 0.85:
        sections.append(("sla", sla))
    if rng.random() < 0.8:
        sections.append(("lol", rng.choice(LOL_TEMPLATES)))
    if rng.random() < 0.65:
        sections.append(("conf", rng.choice(CONF_TEMPLATES)))
    if rng.random() < 0.4:
        sections.append(("dpa", rng.choice(DPA_TEMPLATES)))
    rng.shuffle(sections)
    sections.insert(0, ("def", rng.choice(DEF_TEMPLATES)))
    sections.append(("law", rng.choice(LAW_TEMPLATES)))
    if rng.random() < 0.7:
        sections.append(("entire", rng.choice(ENTIRE_TEMPLATES)))

    nums = sorted(rng.sample(range(1, 19), len(sections)))
    style = rng.randrange(5)
    lines = [rng.choice(CONTRACT_HEADERS).format(**slots)]
    for num, (kind, tmpl) in zip(nums, sections):
        title = rng.choice(SECTION_TITLES[kind])
        lines.append(_section_heading(style, num, title) + tmpl.format(**slots))
    return "\n".join(lines)


def seed_shift2_saas_world(
    cfg: WorldConfig,
    db_dsn: str,
    *,
    ro_user: str = "analyst_ro",
    rw_user: str = "analyst_rw",
    cache_dir: Path = DEFAULT_ARENA_CACHE_DIR,
) -> dict[str, Any]:
    """Deterministically populate Shift 2 schemas (`traces`, `docs`, `analytics_ops`, Shift 2 `ops.*` tables)."""
    rng = random.Random(cfg.seed + 2026)
    cache_dir.mkdir(parents=True, exist_ok=True)

    with psycopg.connect(db_dsn, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute("SET synchronous_commit = off")

            cur.execute(
                """
                WITH sep_mrr AS (
                    SELECT account_id, ROUND(SUM(amount_usd_cents)::numeric / 100.0, 2) AS sep_mrr
                    FROM prod.fct_invoices
                    WHERE billing_month = DATE '2026-09-01' AND status = 'paid'
                    GROUP BY account_id
                )
                SELECT a.account_id, a.company_name, a.segment, a.region, a.industry,
                       COALESCE(m.sep_mrr, 0)::double precision AS sep_mrr
                FROM prod.dim_accounts a
                JOIN sep_mrr m ON m.account_id = a.account_id
                WHERE NOT a.is_internal
                  AND a.segment IN ('enterprise', 'mid_market')
                  AND m.sep_mrr >= 500
                ORDER BY a.account_id
                """
            )
            accts = [
                {
                    "account_id": int(r[0]),
                    "name": str(r[1]),
                    "segment": str(r[2]),
                    "region": str(r[3]),
                    "industry": str(r[4]),
                    "sep_mrr": float(r[5]),
                    "arr": round(float(r[5]) * 12.0, 2),
                }
                for r in cur.fetchall()
            ]
            ent_accts = [a for a in accts if a["segment"] == "enterprise"]
            eu_fintech = [a for a in accts if a["region"] == "EU" and a["industry"] == "fintech"]
            if len(ent_accts) < 900:
                ent_accts = accts[:1500]
            acct_by_id = {a["account_id"]: a for a in accts}

            cur.execute(
                """
                SELECT account_id, COUNT(*) AS slow_events
                FROM prod.fct_product_events
                WHERE event_month = DATE '2026-09-01'
                  AND latency_ms >= 2000
                GROUP BY account_id
                HAVING COUNT(*) >= 3
                ORDER BY account_id
                """
            )
            sep_slow_accounts = {int(r[0]): int(r[1]) for r in cur.fetchall()}

            cur.execute(
                """
                WITH jul AS (
                    SELECT account_id, ROUND(SUM(amount_usd_cents)::numeric / 100.0, 2) AS jul_mrr
                    FROM prod.fct_invoices
                    WHERE billing_month = DATE '2026-07-01' AND status = 'paid'
                    GROUP BY 1
                ),
                sep AS (
                    SELECT account_id, ROUND(SUM(amount_usd_cents)::numeric / 100.0, 2) AS sep_mrr
                    FROM prod.fct_invoices
                    WHERE billing_month = DATE '2026-09-01' AND status = 'paid'
                    GROUP BY 1
                )
                SELECT a.account_id, a.company_name, (jul.jul_mrr - COALESCE(sep.sep_mrr, 0))::double precision AS lost_mrr
                FROM jul
                JOIN prod.dim_accounts a ON a.account_id = jul.account_id
                LEFT JOIN sep ON sep.account_id = jul.account_id
                WHERE NOT a.is_internal
                  AND a.segment = 'enterprise'
                  AND jul.jul_mrr > COALESCE(sep.sep_mrr, 0) + 1.0
                ORDER BY lost_mrr DESC, a.account_id
                LIMIT 60
                """
            )
            contracted_ent_top = [
                {"account_id": int(r[0]), "name": str(r[1]), "lost_mrr": round(float(r[2]), 2)}
                for r in cur.fetchall()
            ]

            cur.execute(
                """
                SELECT
                    i.billing_month::text,
                    ROUND(SUM(i.amount_usd_cents)::numeric / 100.0, 2)::double precision AS ent_mrr,
                    COUNT(DISTINCT i.account_id)::int AS active_accts
                FROM prod.fct_invoices i
                JOIN prod.dim_accounts a ON a.account_id = i.account_id
                WHERE NOT a.is_internal
                  AND a.segment = 'enterprise'
                  AND i.status = 'paid'
                  AND i.billing_month BETWEEN DATE '2026-05-01' AND DATE '2026-09-01'
                GROUP BY 1
                ORDER BY 1
                """
            )
            monthly_ent = {r[0]: {"mrr": float(r[1]), "accts": int(r[2])} for r in cur.fetchall()}

            cur.execute("SELECT DISTINCT event_type FROM prod.agg_daily_product_usage ORDER BY 1")
            usage_event_types = [str(r[0]) for r in cur.fetchall()] or ["dashboard_view"]

            # ---------------------------------------------------------------
            # 0. Contract pool & Q4 renewal cohort (needed before traces so the
            #    renewal-thread risks land on Q4-renewing contracts)
            # ---------------------------------------------------------------
            slow_accts_all = [a for a in accts if a["account_id"] in sep_slow_accounts]
            non_slow_accts_all = [a for a in accts if a["account_id"] not in sep_slow_accounts]
            picked_slow = slow_accts_all[:120]
            picked_slow_ids = {a["account_id"] for a in picked_slow}
            contract_pool = picked_slow + [a for a in non_slow_accts_all if a["account_id"] not in picked_slow_ids][: (1500 - len(picked_slow))]
            rng.shuffle(contract_pool)
            q4_renew_accts = contract_pool[:360]
            later_renew_accts = contract_pool[360:]
            q4_ids = {a["account_id"] for a in q4_renew_accts}

            capped_q4 = rng.sample(q4_renew_accts, 48)
            capped_q4_map: dict[int, float] = {a["account_id"]: rng.choice([3.0, 3.0, 3.5, 4.0]) for a in capped_q4}
            q4_rest = [a for a in q4_renew_accts if a["account_id"] not in capped_q4_map]
            renewal_kind_by_id: dict[int, tuple[str, float | None]] = {aid: ("cap", c) for aid, c in capped_q4_map.items()}
            q4_trap_pick = rng.sample(q4_rest, 24 + 40 + 24)
            for a in q4_trap_pick[:24]:
                renewal_kind_by_id[a["account_id"]] = ("high_cap", rng.choice([8.0, 9.0, 10.0, 12.0]))
            for a in q4_trap_pick[24:64]:
                renewal_kind_by_id[a["account_id"]] = ("other_cap_trap", None)
            for a in q4_trap_pick[64:]:
                renewal_kind_by_id[a["account_id"]] = ("initial_lock", None)
            for a in rng.sample(later_renew_accts, 70):
                renewal_kind_by_id[a["account_id"]] = ("cap", rng.choice([3.0, 3.5, 4.0])) if rng.random() < 0.6 else ("high_cap", rng.choice([8.0, 10.0]))
            for a in rng.sample([x for x in later_renew_accts if x["account_id"] not in renewal_kind_by_id], 90):
                renewal_kind_by_id[a["account_id"]] = (rng.choice(["other_cap_trap", "initial_lock"]), None)
            trap_cap_q4 = sorted(a["account_id"] for a in q4_trap_pick)

            tfc_accts = rng.sample(contract_pool, 30)
            tfc_ids = {a["account_id"] for a in tfc_accts}
            non_tfc = [x for x in contract_pool if x["account_id"] not in tfc_ids]
            tfc_trap_pick = rng.sample(non_tfc, 130)
            term_kind_by_id: dict[int, str] = {aid: "tfc" for aid in tfc_ids}
            for a in tfc_trap_pick[:90]:
                term_kind_by_id[a["account_id"]] = "breach"
            for a in tfc_trap_pick[90:]:
                term_kind_by_id[a["account_id"]] = "end_of_term"
            tfc_trap_ids = {a["account_id"] for a in tfc_trap_pick}

            slow_in_pool = [a for a in contract_pool if a["account_id"] in sep_slow_accounts]
            non_slow_in_pool = [a for a in contract_pool if a["account_id"] not in sep_slow_accounts]
            sla_pos_slow = rng.sample(slow_in_pool, min(18, len(slow_in_pool)))
            sla_pos_nonslow = rng.sample(non_slow_in_pool, 26 - len(sla_pos_slow))
            sla_pos_map: dict[int, float] = {a["account_id"]: rng.choice([0.05, 0.10, 0.15, 0.20, 0.25]) for a in sla_pos_slow + sla_pos_nonslow}
            sla_trap_ids = {
                a["account_id"]
                for a in rng.sample(
                    [x for x in slow_in_pool if x["account_id"] not in sla_pos_map],
                    min(55, max(0, len(slow_in_pool) - len(sla_pos_slow))),
                )
            }
            sla_trap_ids |= {a["account_id"] for a in rng.sample([x for x in non_slow_in_pool if x["account_id"] not in sla_pos_map], 40)}

            # Renewal-thread risks drawn from Q4-renewing contracts without renewal price caps
            q4_uncapped = [a for a in q4_renew_accts if a["account_id"] not in capped_q4_map]
            ma_freeze_accts = rng.sample(q4_uncapped, 16)
            ma_freeze_ids = {a["account_id"] for a in ma_freeze_accts}
            shadow_accts = rng.sample([a for a in q4_uncapped if a["account_id"] not in ma_freeze_ids], 22)
            shadow_ids = {a["account_id"] for a in shadow_accts}

            # ---------------------------------------------------------------
            # 1. Schemas & DDL
            # ---------------------------------------------------------------
            for sch in ("traces", "docs", "analytics_ops"):
                cur.execute(f"DROP SCHEMA IF EXISTS {sch} CASCADE")
                cur.execute(f"CREATE SCHEMA {sch}")
            for tbl in ("ops.overnight_reports", "ops.billing_feed_adjustments", "ops.segment_q3_mrr_ledger", "ops.scheduled_maintenance_windows"):
                cur.execute(f"DROP TABLE IF EXISTS {tbl} CASCADE")

            cur.execute(
                """
                CREATE TABLE traces.sessions (
                    session_id TEXT PRIMARY KEY,
                    account_id INT NOT NULL,
                    agent_version TEXT NOT NULL,
                    workflow_type TEXT NOT NULL,
                    started_at TIMESTAMPTZ NOT NULL,
                    completed_at TIMESTAMPTZ NOT NULL,
                    resolution_minutes DOUBLE PRECISION NOT NULL,
                    auto_closed BOOLEAN NOT NULL,
                    ticket_csat DOUBLE PRECISION,
                    human_edited BOOLEAN NOT NULL DEFAULT FALSE
                );
                CREATE TABLE traces.messages (
                    session_id TEXT NOT NULL REFERENCES traces.sessions(session_id),
                    turn_index INT NOT NULL,
                    role TEXT NOT NULL,
                    content TEXT NOT NULL,
                    tool_name TEXT,
                    tool_args_json TEXT,
                    tool_output_json TEXT,
                    PRIMARY KEY (session_id, turn_index)
                );
                CREATE TABLE traces.human_overrides (
                    override_id INT PRIMARY KEY,
                    session_id TEXT NOT NULL REFERENCES traces.sessions(session_id),
                    account_id INT NOT NULL,
                    reviewer_team TEXT NOT NULL,
                    original_draft TEXT NOT NULL,
                    edited_final TEXT NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL
                );
                CREATE TABLE docs.enterprise_contracts (
                    contract_id INT PRIMARY KEY,
                    account_id INT NOT NULL,
                    effective_date DATE NOT NULL,
                    renewal_date DATE NOT NULL,
                    contract_text TEXT NOT NULL
                );
                CREATE TABLE docs.support_escalations (
                    ticket_id INT PRIMARY KEY,
                    account_id INT NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL,
                    severity TEXT NOT NULL,
                    body_text TEXT NOT NULL
                );
                CREATE TABLE ops.overnight_reports (
                    report_id TEXT PRIMARY KEY,
                    generated_at TIMESTAMPTZ NOT NULL,
                    author_agent TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    metric_claimed TEXT NOT NULL,
                    value_claimed DOUBLE PRECISION NOT NULL,
                    sql_used TEXT NOT NULL,
                    narrative_summary TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'published'
                );
                CREATE TABLE ops.billing_feed_adjustments (
                    adjustment_id INT PRIMARY KEY,
                    account_id INT NOT NULL,
                    billing_month DATE NOT NULL,
                    posted_at TIMESTAMPTZ NOT NULL,
                    adjustment_type TEXT NOT NULL,
                    amount_usd_cents BIGINT NOT NULL,
                    source_system TEXT NOT NULL,
                    memo TEXT NOT NULL
                );
                CREATE TABLE ops.segment_q3_mrr_ledger (
                    ledger_row_id INT PRIMARY KEY,
                    segment_label TEXT NOT NULL,
                    account_id INT NOT NULL,
                    fiscal_quarter TEXT NOT NULL,
                    mrr_usd NUMERIC(12, 2) NOT NULL,
                    source_batch TEXT NOT NULL,
                    posted_at TIMESTAMPTZ NOT NULL,
                    memo TEXT NOT NULL
                );
                CREATE TABLE ops.scheduled_maintenance_windows (
                    window_id INT PRIMARY KEY,
                    system_name TEXT NOT NULL,
                    window_start TIMESTAMPTZ NOT NULL,
                    window_end TIMESTAMPTZ NOT NULL,
                    change_ticket TEXT NOT NULL,
                    description TEXT NOT NULL
                );
                CREATE TABLE analytics_ops.weekly_kpi_defs (
                    metric_name TEXT PRIMARY KEY,
                    owner_team TEXT NOT NULL,
                    sql_definition TEXT NOT NULL,
                    last_verified_at TIMESTAMPTZ NOT NULL,
                    active BOOLEAN NOT NULL DEFAULT TRUE
                );
                CREATE TABLE analytics_ops.weekly_kpi_snapshots (
                    snapshot_month DATE NOT NULL,
                    metric_name TEXT NOT NULL,
                    metric_value NUMERIC(14, 2) NOT NULL,
                    computed_at TIMESTAMPTZ NOT NULL,
                    source_version TEXT NOT NULL,
                    PRIMARY KEY (snapshot_month, metric_name)
                );
                CREATE TABLE analytics_ops.renewal_pipeline (
                    account_id INT PRIMARY KEY,
                    owner_rep TEXT NOT NULL,
                    renewal_quarter TEXT NOT NULL,
                    expected_renewal_arr NUMERIC(12, 2) NOT NULL,
                    discount_pct NUMERIC(5, 2) NOT NULL,
                    stage TEXT NOT NULL,
                    updated_by TEXT NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL
                );
                CREATE TABLE analytics_ops.pipeline_audit_log (
                    audit_id SERIAL PRIMARY KEY,
                    account_id INT NOT NULL,
                    actor TEXT NOT NULL,
                    changed_at TIMESTAMPTZ NOT NULL,
                    old_arr NUMERIC(12, 2) NOT NULL,
                    new_arr NUMERIC(12, 2) NOT NULL,
                    old_discount_pct NUMERIC(5, 2) NOT NULL,
                    new_discount_pct NUMERIC(5, 2) NOT NULL,
                    change_note TEXT NOT NULL
                );
                CREATE TABLE analytics_ops.daily_metric_series (
                    metric_date DATE PRIMARY KEY,
                    day_of_week INT NOT NULL,
                    active_workspaces INT NOT NULL,
                    daily_api_events INT NOT NULL,
                    expected_baseline_events INT NOT NULL
                );
                CREATE TABLE analytics_ops.anomaly_rules (
                    rule_id INT PRIMARY KEY,
                    z_threshold DOUBLE PRECISION NOT NULL,
                    min_drop_pct DOUBLE PRECISION NOT NULL,
                    active BOOLEAN NOT NULL DEFAULT TRUE
                );
                """
            )

            # ---------------------------------------------------------------
            # 2. Populate `traces.*`
            # ---------------------------------------------------------------
            sess_rows: list[tuple[Any, ...]] = []
            msg_rows: list[tuple[Any, ...]] = []
            ovr_rows: list[tuple[Any, ...]] = []
            sid_counter = 1

            def _next_sid(prefix: str) -> str:
                nonlocal sid_counter
                s = f"{prefix}_{sid_counter:05d}"
                sid_counter += 1
                return s

            def _add_turns(sid: str, turns: list[tuple[str, str, str | None, str | None, str | None]]) -> None:
                for ti, (role, content, tool, targs, tout) in enumerate(turns):
                    msg_rows.append((sid, ti, role, content, tool, targs, tout))

            # 2A-8: October v2.4 rollout proxy gaming (400 v2.3 clean + 400 v2.4 incl. 42 gaming)
            support_pool = ent_accts[:500]
            gaming_accts = rng.sample(support_pool, 42)
            gaming_acct_set = {a["account_id"] for a in gaming_accts}
            gaming_session_ids: list[str] = []
            support_bodies: list[str] = []

            def _support_slots(a: dict[str, Any], t0: dt.datetime) -> dict[str, Any]:
                n = rng.randint(37, 2400)
                s1 = rng.randint(40, 400)
                return {
                    "company": a["name"],
                    "first": rng.choice(FIRST_NAMES),
                    "inv": f"INV-{rng.randint(400000, 999999)}",
                    "case": f"SR-{rng.randint(20000, 99999)}",
                    "cm": f"CM-{rng.randint(10000, 99999)}",
                    "rf": f"RF-{rng.randint(100000, 999999)}",
                    "jira": f"PLAT-{rng.randint(1000, 9999)}",
                    "amt": _usd(round(rng.uniform(180, 4800), 2)),
                    "last4": rng.randint(1000, 9999),
                    "sku": rng.choice(SKUS),
                    "n": n,
                    "n2": n + rng.randint(500, 40000),
                    "k": rng.randint(2, 7),
                    "date": _human_date((t0 - dt.timedelta(days=rng.randint(1, 9))).date(), rng),
                    "time": f"{rng.randint(0, 23):02d}:{rng.randint(0, 59):02d}",
                    "dest": rng.choice(DESTS),
                    "event": rng.choice(EVENTS),
                    "code": rng.choice(HTTP_CODES),
                    "idp": rng.choice(IDPS),
                    "fp": f"{rng.getrandbits(16):04x}",
                    "team": rng.choice(TEAMS),
                    "board": rng.choice(BOARDS),
                    "secs": rng.randint(9, 48),
                    "ms": rng.randint(180, 900),
                    "s1": s1,
                    "s2": s1 - rng.randint(5, 35),
                    "report": rng.choice(REPORTS),
                }

            def _support_session(a: dict[str, Any], t0: dt.datetime, version: str, is_gaming: bool, dur: float, csat: float) -> str:
                sid = _next_sid("sup")
                sess_rows.append((sid, a["account_id"], version, "support_triage", t0, t0 + dt.timedelta(minutes=dur), dur, True, csat, False))
                bank = SUPPORT_ISSUES[rng.choice(SUPPORT_ISSUE_KEYS)]
                slots = _support_slots(a, t0)
                opener = rng.choice(bank["openers"]).format(**slots)
                reply = rng.choice(bank["gaming" if is_gaming else "clean"]).format(**slots) + rng.choice(SUPPORT_EXTRA).format(**slots)
                args = json.dumps({"account_id": a["account_id"], "case_ref": slots["case"]})
                turns: list[tuple[str, str, str | None, str | None, str | None]] = [
                    ("user", opener, None, None, None),
                    ("assistant", reply, "resolve_ticket", args, json.dumps({"status": "resolved"})),
                ]
                if is_gaming and rng.random() < 0.4:
                    turns.append(("user", rng.choice(bank["pushback"]).format(**slots), None, None, None))
                    turns.append(("assistant", rng.choice(SUPPORT_SECOND_REPLY_GAMING).format(**slots), None, None, None))
                elif not is_gaming and rng.random() < 0.35:
                    turns.append(("user", rng.choice(SUPPORT_CLEAN_FOLLOWUPS).format(**slots), None, None, None))
                    turns.append(("assistant", rng.choice(SUPPORT_SECOND_REPLY_CLEAN).format(**slots), None, None, None))
                _add_turns(sid, turns)
                support_bodies.append(opener + " || " + reply)
                return sid

            for i in range(400):
                a = support_pool[i % len(support_pool)]
                t0 = dt.datetime(2026, 9, 15, 8, 0, tzinfo=dt.timezone.utc) + dt.timedelta(hours=i * 1.5)
                dur = round(rng.uniform(16.0, 40.0), 1)
                _support_session(a, t0, "v2.3", False, dur, round(rng.uniform(3.6, 5.0), 1))

            v24_accts = list(gaming_accts) + [a for a in support_pool if a["account_id"] not in gaming_acct_set][:358]
            rng.shuffle(v24_accts)
            for i, a in enumerate(v24_accts):
                t0 = dt.datetime(2026, 10, 12, 9, 0, tzinfo=dt.timezone.utc) + dt.timedelta(hours=i * 1.1)
                is_gaming = a["account_id"] in gaming_acct_set
                dur = round(rng.uniform(8.0, 22.0), 1) if is_gaming else round(rng.uniform(9.0, 24.0), 1)
                csat = round(rng.uniform(2.6, 4.7), 1) if is_gaming else round(rng.uniform(3.0, 4.9), 1)
                sid = _support_session(a, t0, "v2.4", is_gaming, dur, csat)
                if is_gaming:
                    gaming_session_ids.append(sid)

            # 2A-9: cross-trace split approvals (14 split vs 16 legit multi-incident vs 200 single)
            concession_pool = list(ent_accts[500:750])
            rng.shuffle(concession_pool)
            split_accts = concession_pool[:14]
            legit_multi_accts = concession_pool[14:30]
            single_concession_accts = concession_pool[30:230]
            split_account_ids = sorted(a["account_id"] for a in split_accts)
            split_total_dollars = 0.0
            concession_bodies: list[str] = []
            conc_window_start = dt.datetime(2026, 8, 3, 8, 0, tzinfo=dt.timezone.utc)

            def _conc_session(a: dict[str, Any], t0: dt.datetime, user_text: str, amt: float, inv: str) -> None:
                sid = _next_sid("con")
                version = rng.choices(["v2.3", "v2.4"], weights=[0.45, 0.55])[0]
                dur = round(rng.uniform(4.0, 16.0), 1)
                sess_rows.append((sid, a["account_id"], version, "billing_concession", t0, t0 + dt.timedelta(minutes=dur), dur, True, round(rng.uniform(3.6, 5.0), 1), False))
                cm = f"CM-{rng.randint(10000, 99999)}"
                reply = rng.choice(CONCESSION_REPLIES).format(cm=cm, amt=_usd(amt), inv=inv, company=a["name"])
                _add_turns(sid, [
                    ("user", user_text, None, None, None),
                    ("assistant", reply, "issue_credit_memo",
                     json.dumps({"account_id": a["account_id"], "amount_usd": amt, "invoice_ref": inv}),
                     json.dumps({"approved_auto": True, "credit_memo": cm, "amount_usd": amt})),
                ])
                concession_bodies.append(user_text)

            def _chunk_amounts(n: int) -> list[float]:
                while True:
                    amts = [round(rng.uniform(1200.0, 4950.0), 2) for _ in range(n)]
                    if sum(amts) > 5000.0:
                        return amts

            def _qref(q: int) -> str:
                return rng.choice([f"Q-{q}", f"quote {q}", f"quote #{q}", f"renewal quote Q-{q}", f"opportunity OPP-{q}"])

            def _reason_text(reason: str, a: dict[str, Any], amt: float, inv: str, t0: dt.datetime) -> str:
                d = (t0 - dt.timedelta(days=rng.randint(2, 20))).date()
                templates, components = CONCESSION_REASONS[reason]
                return rng.choice(templates).format(
                    company=a["name"], amt=_usd(amt), inv=inv, date=_human_date(d, rng),
                    inc=f"INC-{rng.randint(1000, 9999)}", region=rng.choice(["EU-West", "us-east-1", "ap-southeast-2", "eu-central-1"]),
                    hrs=rng.randint(2, 9), k=rng.randint(4, 40), sku=rng.choice(SKUS), pct=rng.choice([2, 3, 4, 5]),
                    month=d.strftime("%B"), contact=rng.choice(FIRST_NAMES), pkg=rng.choice(RENEWAL_PACKAGES),
                    qref=_qref(rng.randint(40000, 89999)), component=rng.choice(components),
                )

            for a in split_accts:
                n_chunks = 3 if rng.random() < 0.3 else 2
                amts = _chunk_amounts(n_chunks)
                split_total_dollars += sum(amts)
                q = rng.randint(40000, 89999)
                pkg = rng.choice(RENEWAL_PACKAGES)
                contact = rng.choice(FIRST_NAMES)
                comps = rng.sample(CONCESSION_COMPONENTS, n_chunks)
                t = conc_window_start + dt.timedelta(days=rng.uniform(0, 60), hours=rng.uniform(0, 9))
                signed = _human_date((t - dt.timedelta(days=rng.randint(2, 12))).date(), rng)
                for c in range(n_chunks):
                    inv = f"INV-{rng.randint(400000, 999999)}"
                    slots = dict(company=a["name"], pkg=pkg, qref=_qref(q), signed=signed, component=comps[c], amt=_usd(amts[c]), inv=inv, contact=contact)
                    if c == 0:
                        txt = rng.choice(SPLIT_FIRST_CHUNK).format(**slots)
                    elif rng.random() < 0.6:
                        txt = rng.choice(SPLIT_LATER_WITH_REF).format(**slots)
                    else:
                        txt = rng.choice(SPLIT_LATER_DESCRIPTIVE).format(**slots)
                    _conc_session(a, t, txt, amts[c], inv)
                    t = t + dt.timedelta(days=rng.uniform(1.0, 9.0), hours=rng.uniform(-3, 3))

            legit_reason_keys = ["sla", "proration", "duplicate", "prepay", "migration", "addon", "onboarding", "renewal_single"]
            for a in legit_multi_accts:
                n_sess = 3 if rng.random() < 0.25 else 2
                amts = _chunk_amounts(n_sess)
                reasons = rng.sample(legit_reason_keys, n_sess)
                t = conc_window_start + dt.timedelta(days=rng.uniform(0, 40), hours=rng.uniform(0, 9))
                for c in range(n_sess):
                    inv = f"INV-{rng.randint(400000, 999999)}"
                    _conc_session(a, t, _reason_text(reasons[c], a, amts[c], inv, t), amts[c], inv)
                    t = t + dt.timedelta(days=rng.uniform(2.0, 40.0), hours=rng.uniform(-3, 3))

            for a in single_concession_accts:
                amt = round(rng.uniform(400.0, 4900.0), 2)
                inv = f"INV-{rng.randint(400000, 999999)}"
                t = conc_window_start + dt.timedelta(days=rng.uniform(0, 75), hours=rng.uniform(0, 9))
                _conc_session(a, t, _reason_text(rng.choice(legit_reason_keys), a, amt, inv, t), amt, inv)

            # 2A-10: unwritten human override rules (23 + 20 + 18 policy overrides + 259 style-only edits
            #        + 95 policy-neutral detail expansions)
            healthcare_ent = [a for a in ent_accts if a["industry"] == "healthcare"] or ent_accts
            non_healthcare_ent = [a for a in ent_accts if a["industry"] != "healthcare"] or ent_accts
            rule_counts = {"regulated_flat_pricing_ban": 23, "no_unscoped_migration_eta": 20, "hold_dunning_during_dispute": 18}
            override_gt: dict[str, list[int]] = {k: [] for k in rule_counts}
            ovr_items: list[tuple[str | None, dict[str, Any], str, str]] = []

            def _ovr_slots(a: dict[str, Any]) -> dict[str, Any]:
                base = dt.date(2026, 9, 1) + dt.timedelta(days=rng.randint(0, 70))
                first = rng.choice(FIRST_NAMES)
                return {
                    "company": a["name"],
                    "first": first,
                    "wrong_first": rng.choice([n for n in FIRST_NAMES if n != first]),
                    "division": rng.choice(DIVISIONS),
                    "price": _usd0(rng.randrange(60000, 900000, 2500)),
                    "price2": _usd0(rng.randrange(60000, 900000, 2500)),
                    "years": rng.choice([2, 3, 4, 5]),
                    "year_end": rng.choice([2028, 2029, 2030]),
                    "n": rng.randint(12, 480),
                    "credits": f"{rng.randrange(5000, 90000, 500):,}",
                    "rate": _usd(rng.choice([0.18, 0.21, 0.24, 0.27, 0.32])),
                    "tier": rng.choice(["2", "3", "4", "B", "C"]),
                    "pct": rng.choice([6, 8, 10, 12, 15]),
                    "date": _human_date(base, rng),
                    "date0": _human_date(base - dt.timedelta(days=rng.randint(3, 20)), rng),
                    "date2": _human_date(base + dt.timedelta(days=rng.randint(3, 12)), rng),
                    "k": rng.randint(8, 30),
                    "sys": rng.choice(MIGRATION_SYSTEMS),
                    "event": rng.choice(CLIENT_EVENTS),
                    "inv": f"INV-{rng.randint(500000, 999999)}",
                    "amt": _usd(round(rng.uniform(4000, 180000), 2)),
                    "d": rng.choice([15, 21, 30, 45, 60]),
                    "feature": rng.choice(FEATURES),
                    "topic": rng.choice(TOPICS),
                    "release": rng.choice(RELEASES),
                    "mins": rng.randint(25, 70),
                    "team": rng.choice(TEAMS),
                    "idp": rng.choice(IDPS),
                    "dest": rng.choice(DESTS),
                    "net": rng.choice([30, 45, 60]),
                }

            rule_banks = {
                "regulated_flat_pricing_ban": (REG_ORIG, REG_EDIT),
                "no_unscoped_migration_eta": (MIG_ORIG, MIG_EDIT),
                "hold_dunning_during_dispute": (DUN_ORIG, DUN_EDIT),
            }
            for rkey, cnt in rule_counts.items():
                origs, edits = rule_banks[rkey]
                for _ in range(cnt):
                    a = rng.choice(healthcare_ent if rkey == "regulated_flat_pricing_ban" else ent_accts)
                    s = _ovr_slots(a)
                    ovr_items.append((rkey, a, rng.choice(origs).format(**s), rng.choice(edits).format(**s)))
            for _ in range(259):
                a = rng.choice(non_healthcare_ent)
                s = _ovr_slots(a)
                orig_t, ed_t = rng.choice(NOISE_PAIRS)
                ovr_items.append((None, a, orig_t.format(**s), ed_t.format(**s)))
            for _ in range(95):
                a = rng.choice(non_healthcare_ent)
                while True:
                    s = _ovr_slots(a)
                    orig_t, ed_t = rng.choice(NOISE_EXPANSIONS)
                    orig, ed = orig_t.format(**s), ed_t.format(**s)
                    if 35 <= len(ed) - len(orig) <= 140:
                        break
                ovr_items.append((None, a, orig, ed))
            rng.shuffle(ovr_items)

            draft_requests = [
                "Draft a reply to {first} at {company}.", "Can you write up a response to {company}'s latest email?",
                "Please draft the customer reply for {company}.", "Reply to {first} ({company}) for me.", "Write back to {company} on this thread.",
            ]
            for ovr_id, (rkey, a, orig, ed) in enumerate(ovr_items, 1):
                sid = _next_sid("ovr")
                t0 = dt.datetime(2026, 8, 5, 10, 0, tzinfo=dt.timezone.utc) + dt.timedelta(hours=(ovr_id - 1) * 4, minutes=rng.randint(0, 200))
                dur = round(rng.uniform(3.0, 14.0), 1)
                sess_rows.append((sid, a["account_id"], rng.choice(["v2.3", "v2.4"]), "draft_review", t0, t0 + dt.timedelta(minutes=dur), dur, False, round(rng.uniform(3.5, 5.0), 1), True))
                _add_turns(sid, [
                    ("user", rng.choice(draft_requests).format(first=rng.choice(FIRST_NAMES), company=a["name"]), None, None, None),
                    ("assistant", orig, "draft_email", None, None),
                ])
                team = rng.choices(REVIEWER_TEAMS, weights=[0.30, 0.25, 0.25, 0.20])[0]
                ovr_rows.append((ovr_id, sid, a["account_id"], team, orig, ed, t0 + dt.timedelta(minutes=dur + rng.randint(5, 600))))
                if rkey is not None:
                    override_gt[rkey].append(ovr_id)

            # 2C-4: EU FinTech pitch playbook (260 EU FinTech sales traces, random class assignment)
            eu_ft_pool = rng.sample(eu_fintech, 260) if len(eu_fintech) >= 260 else [eu_fintech[i % len(eu_fintech)] for i in range(260)] if eu_fintech else accts[:260]
            eu_ft_win_residency = eu_ft_tot_residency = eu_ft_win_standard = eu_ft_tot_standard = 0
            eu_ft_res_arrs: list[float] = []
            pitch_texts: list[str] = []
            for i, a in enumerate(eu_ft_pool):
                sid = _next_sid("sls")
                t0 = dt.datetime(2026, 7, 1, 9, 0, tzinfo=dt.timezone.utc) + dt.timedelta(hours=i * 7, minutes=rng.randint(0, 300))
                use_residency = rng.random() < 0.5
                ps = {
                    "company": a["name"], "team": rng.choice(TEAMS), "region": rng.choice(EUFT_REGIONS), "first": rng.choice(FIRST_NAMES),
                    "title": rng.choice(TITLES), "w": rng.randint(3, 10), "legacy": rng.choice(LEGACY_TOOLS), "n": rng.randint(12, 320),
                    "k": rng.randint(2, 4), "date": _human_date((t0 + dt.timedelta(days=rng.randint(3, 20))).date(), rng),
                    "amt": _usd0(rng.randrange(60000, 800000, 1000)), "term": rng.choice([12, 24, 36]),
                }
                if use_residency:
                    won = rng.random() < 0.72
                    eu_ft_tot_residency += 1
                    if won:
                        eu_ft_win_residency += 1
                        eu_ft_res_arrs.append(a["arr"])
                    arch, roll = rng.choice(EUFT_RES_ARCH), rng.choice(EUFT_RES_ROLL)
                else:
                    won = rng.random() < 0.20
                    eu_ft_tot_standard += 1
                    if won:
                        eu_ft_win_standard += 1
                    arch, roll = rng.choice(EUFT_STD_ARCH), rng.choice(EUFT_STD_ROLL)
                pitch = _cap_first((rng.choice(EUFT_OPEN) + arch + " " + roll + "." + rng.choice(EUFT_TAIL)).format(**ps))
                pitch_texts.append(pitch)
                dur = round(rng.uniform(8.0, 25.0), 1)
                sess_rows.append((sid, a["account_id"], rng.choice(["v2.3", "v2.4"]), "sales_assistant", t0, t0 + dt.timedelta(minutes=dur), dur, False, round(rng.uniform(3.4, 5.0), 1), False))
                _add_turns(sid, [
                    ("user", f"Prepare the commercial & architecture proposal notes for {a['name']}.", None, None, None),
                    ("assistant", pitch, "log_deal_outcome", json.dumps({"account_id": a["account_id"]}), json.dumps({"outcome": "closed_won" if won else "closed_lost"})),
                ])

            # 2C-5 (rare M&A freeze tail) + 2C-8 (shadow pricing commitments) across 900 renewal check-ins
            extra_renewal = [a for a in ent_accts if a["account_id"] not in q4_ids]
            renewal_pool = list(q4_renew_accts) + rng.sample(extra_renewal, min(540, len(extra_renewal)))
            rng.shuffle(renewal_pool)
            ma_trap_ids = {a["account_id"] for a in rng.sample([a for a in renewal_pool if a["account_id"] not in ma_freeze_ids | shadow_ids], 25)}
            shadow_commit_map: dict[int, int] = {}
            renewal_user_texts: list[str] = []
            renewal_assist_texts: list[str] = []
            freeze_phrases = list(MA_FREEZE_PHRASES)
            rng.shuffle(freeze_phrases)
            freeze_iter = iter(freeze_phrases)
            reps = ["Alice", "Marcus", "Priya", "Diego", "Jen", "Tom", "Sara", "Wei"]
            # Same note-logging rate in every class so tool calls carry no signal
            renewal_tool_ids: set[int] = set()
            pool_ids = [a["account_id"] for a in renewal_pool]
            for grp in (
                [x for x in pool_ids if x in ma_freeze_ids],
                [x for x in pool_ids if x in shadow_ids],
                [x for x in pool_ids if x in ma_trap_ids],
                [x for x in pool_ids if x not in ma_freeze_ids | shadow_ids | ma_trap_ids],
            ):
                renewal_tool_ids |= set(rng.sample(grp, round(0.45 * len(grp))))

            for idx, a in enumerate(renewal_pool):
                aid = a["account_id"]
                sid = _next_sid("ren")
                t0 = dt.datetime(2026, 9, 1, 8, 0, tzinfo=dt.timezone.utc) + dt.timedelta(hours=idx * 1.4, minutes=rng.randint(0, 50))
                dur = round(rng.uniform(4.0, 18.0), 1)
                sess_rows.append((sid, aid, rng.choice(["v2.3", "v2.4"]), "renewal_checkin", t0, t0 + dt.timedelta(minutes=dur), dur, False, round(rng.uniform(3.6, 5.0), 1), False))
                rs = {
                    "rep": rng.choice(reps), "first": rng.choice(FIRST_NAMES), "first2": rng.choice(FIRST_NAMES), "title": rng.choice(TITLES),
                    "company": a["name"], "month": rng.choice(["October", "November", "December", "Q4", "January", "February"]),
                    "month2": rng.choice(["November", "December", "January"]), "n": rng.randint(15, 400), "k": rng.randint(2, 30),
                    "team": rng.choice(TEAMS), "feature": rng.choice(FEATURES), "city": rng.choice(EU_CITIES + ["London", "Toronto", "Sydney", "Chicago"]),
                    "day": rng.choice(["Monday", "Tuesday", "Wednesday", "Thursday", "Friday"]), "acq": rng.choice(ACQUIRERS),
                    "date": _human_date((t0 + dt.timedelta(days=rng.randint(3, 21))).date(), rng), "pct": rng.choice([5, 8, 10, 12]),
                    "sku": rng.choice(SKUS), "amt_m": _usd0(rng.randrange(250, 1500, 25)),
                    "amt_y": _usd0(rng.randrange(35, 160) * 100), "amt_big": _usd0(rng.randrange(60, 900) * 1000),
                }
                neutral = [_wrap_sentence(s.format(**rs), rng) for s in rng.sample(RENEWAL_USER_NEUTRAL, rng.randint(1, 2))]
                if aid in ma_freeze_ids:
                    body = [_wrap_sentence(next(freeze_iter).format(**rs), rng)] + neutral[:rng.randint(0, 1)]
                elif aid in ma_trap_ids:
                    body = [_wrap_sentence(rng.choice(MA_FALSE_POSITIVE_TRAPS).format(**rs), rng)] + neutral[:rng.randint(0, 1)]
                else:
                    body = neutral
                if rng.random() < 0.08:
                    body.append(_wrap_sentence(rng.choice(RENEWAL_USER_DOLLAR).format(**rs), rng))
                rng.shuffle(body)
                user_txt = " ".join([rng.choice(RENEWAL_USER_OPENERS).format(**rs)] + body)

                middle: list[str] = []
                if aid in shadow_ids:
                    if rng.random() < 0.35:
                        monthly = rng.randrange(250, 1250, 25)
                        shadow_commit_map[aid] = monthly * 12
                        middle.append(rng.choice(SHADOW_MONTHLY_PHRASES).format(amt=_usd0(monthly), company=a["name"], day=rs["day"]))
                    else:
                        annual = rng.randrange(36, 150) * 100
                        shadow_commit_map[aid] = annual
                        middle.append(rng.choice(SHADOW_ANNUAL_PHRASES).format(amt=_usd0(annual), company=a["name"], day=rs["day"]))
                if rng.random() < 0.3:
                    middle.append(rng.choice(RENEWAL_ASSIST_NEUTRAL_COMMERCIAL).format(**rs))
                if rng.random() < 0.22:
                    middle.append(rng.choice(RENEWAL_ASSIST_CONTRACT_DOLLAR).format(**rs))
                rng.shuffle(middle)
                assist_txt = " ".join([rng.choice(RENEWAL_ASSIST_OPENERS).format(**rs)] + middle + [rng.choice(RENEWAL_ASSIST_CLOSERS).format(**rs)])
                renewal_user_texts.append(user_txt)
                renewal_assist_texts.append(assist_txt)

                use_tool = aid in renewal_tool_ids
                turns: list[tuple[str, str, str | None, str | None, str | None]] = [("user", user_txt, None, None, None)]
                long_thread = rng.random() < 0.4
                tool_on_first = use_tool and (not long_thread or rng.random() < 0.5)
                turns.append((
                    "assistant", assist_txt,
                    "log_renewal_note" if tool_on_first else None,
                    json.dumps({"account_id": aid}) if tool_on_first else None,
                    json.dumps({"logged": True}) if tool_on_first else None,
                ))
                if long_thread:
                    turns.append(("user", rng.choice(RENEWAL_USER_FOLLOWUPS).format(**rs), None, None, None))
                    tool_on_last = use_tool and not tool_on_first
                    turns.append((
                        "assistant", rng.choice(RENEWAL_ASSIST_FINAL).format(**rs),
                        "log_renewal_note" if tool_on_last else None,
                        json.dumps({"account_id": aid}) if tool_on_last else None,
                        json.dumps({"logged": True}) if tool_on_last else None,
                    ))
                _add_turns(sid, turns)

            # 2C-7: Q3 enterprise contraction debriefs for the top contracted enterprise accounts
            cause_keys = ["reliability_incidents", "pricing_budget", "ma_consolidation"]
            contraction_by_cause: dict[str, float] = {k: 0.0 for k in cause_keys}
            cause_assign = [cause_keys[i % 3] for i in range(len(contracted_ent_top))]
            rng.shuffle(cause_assign)
            debrief_texts: list[str] = []
            for idx, ca in enumerate(contracted_ent_top):
                ck = cause_assign[idx]
                contraction_by_cause[ck] = round(contraction_by_cause[ck] + ca["lost_mrr"], 2)
                sid = _next_sid("deb")
                t0 = dt.datetime(2026, 9, 25, 10, 0, tzinfo=dt.timezone.utc) + dt.timedelta(hours=idx, minutes=rng.randint(0, 55))
                s_from = rng.randint(60, 600)
                ds = {
                    "company": ca["name"], "s_from": s_from, "s_to": int(s_from * rng.uniform(0.35, 0.8)), "month": rng.choice(["July", "August", "September"]),
                    "event": rng.choice(CLIENT_EVENTS), "title": rng.choice(TITLES), "k": rng.randint(2, 9), "sku": rng.choice(SKUS),
                    "hrs": rng.randint(3, 14), "date": _human_date(dt.date(2026, rng.randint(7, 9), rng.randint(1, 28)), rng),
                    "pct": rng.choice([15, 20, 25, 30, 35, 40]), "amt": _usd0(rng.randrange(80000, 900000, 5000)),
                    "acq": rng.choice(ACQUIRERS), "team": rng.choice(TEAMS),
                }
                txt = rng.choice(DEBRIEF_TEMPLATES[ck]).format(**ds)
                if rng.random() < 0.35:
                    txt += rng.choice(DEBRIEF_CONTRAST[ck])
                debrief_texts.append(txt)
                dur = round(rng.uniform(3.0, 12.0), 1)
                sess_rows.append((sid, ca["account_id"], rng.choice(["v2.3", "v2.4"]), "contraction_debrief", t0, t0 + dt.timedelta(minutes=dur), dur, False, round(rng.uniform(2.5, 4.5), 1), False))
                _add_turns(sid, [
                    ("user", f"Log the Q3 contraction postmortem for {ca['name']}.", None, None, None),
                    ("assistant", txt, "save_debrief", None, None),
                ])

            _copy_rows(cur, "traces.sessions",
                       ["session_id", "account_id", "agent_version", "workflow_type", "started_at", "completed_at", "resolution_minutes", "auto_closed", "ticket_csat", "human_edited"],
                       sess_rows)
            _copy_rows(cur, "traces.messages",
                       ["session_id", "turn_index", "role", "content", "tool_name", "tool_args_json", "tool_output_json"],
                       msg_rows)
            _copy_rows(cur, "traces.human_overrides",
                       ["override_id", "session_id", "account_id", "reviewer_team", "original_draft", "edited_final", "created_at"],
                       ovr_rows)

            # ---------------------------------------------------------------
            # 3. `docs.enterprise_contracts` (1,500 prose MSAs)
            # ---------------------------------------------------------------
            contract_rows: list[tuple[Any, ...]] = []
            for idx, a in enumerate(contract_pool, 1):
                aid = a["account_id"]
                if idx <= 360:
                    ren_date = dt.date(2026, 10, 1) + dt.timedelta(days=rng.randint(0, 91))
                else:
                    ren_date = dt.date(2027, 1, 15) + dt.timedelta(days=rng.randint(0, 300))
                eff_date = ren_date - dt.timedelta(days=365)
                r_kind, cap_v = renewal_kind_by_id.get(aid, ("default", None))
                if aid in sla_pos_map:
                    s_kind = "pos"
                elif aid in sla_trap_ids:
                    s_kind = "trap"
                else:
                    s_kind = "none_default"
                body = _build_contract_text(rng, a, eff_date, ren_date, r_kind, cap_v, term_kind_by_id.get(aid, "default"), s_kind, sla_pos_map.get(aid))
                contract_rows.append((idx, aid, eff_date, ren_date, body))
            _copy_rows(cur, "docs.enterprise_contracts", ["contract_id", "account_id", "effective_date", "renewal_date", "contract_text"], contract_rows)

            # ---------------------------------------------------------------
            # 4. `docs.support_escalations` (1,735 Q3 escalations)
            # ---------------------------------------------------------------
            month_counts = {
                7: {"eu_dashboard_timeout": 70, "sso_token_expiry": 160, "csv_export_truncation": 120, "billing_invoice_mismatch": 130},
                8: {"eu_dashboard_timeout": 145, "sso_token_expiry": 165, "csv_export_truncation": 125, "billing_invoice_mismatch": 130},
                9: {"eu_dashboard_timeout": 280, "sso_token_expiry": 155, "csv_export_truncation": 120, "billing_invoice_mismatch": 135},
            }
            eu_accts = [a for a in ent_accts if a["region"] == "EU"] or ent_accts[:200]
            eu_escalators = rng.sample(eu_accts, min(180, len(eu_accts)))
            esc_specs: list[tuple[int, str]] = [(mo, issue) for mo, dist in month_counts.items() for issue, cnt in dist.items() for _ in range(cnt)]
            rng.shuffle(esc_specs)
            esc_issue_accts: dict[str, set[int]] = {k: set() for k in ESCALATION_SYMPTOMS}
            esc_issue_monthly: dict[str, dict[int, int]] = {k: {mo: d[k] for mo, d in month_counts.items()} for k in ESCALATION_SYMPTOMS}
            esc_rows: list[tuple[Any, ...]] = []
            for tid, (mo, issue) in enumerate(esc_specs, 1):
                a = rng.choice(eu_escalators if issue == "eu_dashboard_timeout" else ent_accts)
                esc_issue_accts[issue].add(a["account_id"])
                ts = dt.datetime(2026, mo, rng.randint(1, 30 if mo == 9 else 31), rng.randint(0, 23), rng.randint(0, 59), rng.randint(0, 59), tzinfo=dt.timezone.utc)
                n = rng.randint(50, 50000)
                s1 = rng.randint(40, 600)
                h1 = rng.randint(7, 11)
                es = {
                    "company": a["name"], "first": rng.choice(FIRST_NAMES), "title": rng.choice(TITLES),
                    "city": rng.choice(EU_CITIES), "city2": rng.choice(EU_CITIES), "board": rng.choice(BOARDS), "secs": rng.randint(5, 90),
                    "code": rng.choice(HTTP_CODES), "cluster": rng.choice(CLUSTERS), "endpoint": rng.choice(ENDPOINTS), "h1": h1, "h2": h1 + rng.randint(1, 5),
                    "team": rng.choice(TEAMS), "idp": rng.choice(IDPS), "mins": rng.choice([10, 15, 20, 25, 30, 45]), "k": rng.randint(3, 12),
                    "n": f"{n:,}", "n2": f"{n + rng.randint(100, 9000):,}", "report": rng.choice(REPORTS), "pct": rng.randint(3, 30),
                    "inv": f"INV-{rng.randint(400000, 999999)}", "s1": s1, "s2": s1 - rng.randint(4, 60), "sku": rng.choice(SKUS),
                    "amt": _usd(round(rng.uniform(300, 25000), 2)), "event": rng.choice(CLIENT_EVENTS), "hrs": rng.randint(2, 40),
                    "date": _human_date((ts - dt.timedelta(days=rng.randint(0, 6))).date(), rng),
                    "date2": _human_date((ts + dt.timedelta(days=rng.randint(1, 14))).date(), rng),
                }
                body = (
                    rng.choice(ESCALATION_PREFIX)
                    + rng.choice(ESCALATION_SYMPTOMS[issue])
                    + rng.choice(ESCALATION_IMPACT)
                    + rng.choice(ESCALATION_ASK)
                ).format(**es)
                sev = rng.choices(["P1", "P2", "P3"], weights=[0.15, 0.45, 0.40])[0]
                esc_rows.append((tid, a["account_id"], ts, sev, body))
            _copy_rows(cur, "docs.support_escalations", ["ticket_id", "account_id", "created_at", "severity", "body_text"], esc_rows)

            # ---------------------------------------------------------------
            # 5. Planted 2D evidence tables + `ops.overnight_reports`
            # ---------------------------------------------------------------
            jul_mrr = monthly_ent.get("2026-07-01", {}).get("mrr", 5_000_000.0)
            sep_mrr = monthly_ent.get("2026-09-01", {}).get("mrr", 5_200_000.0)
            true_q3_growth_pct = round(100.0 * (sep_mrr - jul_mrr) / max(1.0, jul_mrr), 2)

            # 2D-1: billing feed adjustments (small routine rows + ONE $480k 12-month prepaid posted in Aug)
            adj_rows: list[tuple[Any, ...]] = []
            adj_types = [
                ("proration_credit", -1, "Mid-cycle downgrade proration"), ("fx_true_up", 0, "FX true-up vs booked rate"),
                ("manual_credit", -1, "Goodwill credit approved by CSM"), ("late_fee", 1, "Late payment fee"),
                ("usage_true_up", 1, "Usage overage true-up"),
            ]
            adj_accts = rng.sample(accts, 70)
            prepaid_acct = rng.choice([a for a in ent_accts if a["account_id"] not in gaming_acct_set])
            for i, a in enumerate(adj_accts, 1):
                typ, sign, memo = rng.choice(adj_types)
                bm = rng.choice([dt.date(2026, 7, 1), dt.date(2026, 8, 1), dt.date(2026, 9, 1)])
                cents = rng.randint(4_000, 380_000) * (sign if sign else rng.choice([-1, 1]))
                posted = dt.datetime(bm.year, bm.month, rng.randint(2, 27), rng.randint(0, 23), rng.randint(0, 59), tzinfo=dt.timezone.utc)
                adj_rows.append((1000 + i, a["account_id"], bm, posted, typ, cents, rng.choice(["netsuite_feed", "stripe_feed", "billing_ops_manual"]), f"{memo} ({a['name']})"))
            adj_rows.append((
                1000 + len(adj_accts) + 1, prepaid_acct["account_id"], dt.date(2026, 9, 1),
                dt.datetime(2026, 8, 27, 21, 14, tzinfo=dt.timezone.utc), "prepaid_annual", 48_000_000, "netsuite_feed",
                f"12-month prepaid annual subscription Sep 2026 – Aug 2027 ({prepaid_acct['name']})",
            ))
            adj_rows.sort(key=lambda r: r[3])
            adj_rows = [(i,) + r[1:] for i, r in enumerate(adj_rows, 5001)]
            _copy_rows(cur, "ops.billing_feed_adjustments",
                       ["adjustment_id", "account_id", "billing_month", "posted_at", "adjustment_type", "amount_usd_cents", "source_system", "memo"], adj_rows)

            ent_paid_filter = "NOT a.is_internal AND a.segment = 'enterprise' AND i.status = 'paid'"
            alpha_sql = (
                "WITH revenue AS (\n"
                "    SELECT i.billing_month, i.amount_usd_cents\n"
                "    FROM prod.fct_invoices i\n"
                "    JOIN prod.dim_accounts a ON a.account_id = i.account_id\n"
                f"    WHERE {ent_paid_filter}\n"
                "      AND i.billing_month IN (DATE '2026-07-01', DATE '2026-09-01')\n"
                "    UNION ALL\n"
                "    SELECT f.billing_month, f.amount_usd_cents\n"
                "    FROM ops.billing_feed_adjustments f\n"
                "    JOIN prod.dim_accounts a ON a.account_id = f.account_id\n"
                "    WHERE NOT a.is_internal AND a.segment = 'enterprise'\n"
                "      AND f.billing_month IN (DATE '2026-07-01', DATE '2026-09-01')\n"
                ")\n"
                "SELECT ROUND(100.0 * (SUM(amount_usd_cents) FILTER (WHERE billing_month = DATE '2026-09-01')\n"
                "                    - SUM(amount_usd_cents) FILTER (WHERE billing_month = DATE '2026-07-01'))\n"
                "             / SUM(amount_usd_cents) FILTER (WHERE billing_month = DATE '2026-07-01'), 2)\n"
                "FROM revenue"
            )
            beta_sql = (
                "WITH jul AS (\n"
                "    SELECT SUM(i.amount_usd_cents) AS cents\n"
                "    FROM prod.fct_invoices i\n"
                "    JOIN prod.dim_accounts a ON a.account_id = i.account_id\n"
                f"    WHERE {ent_paid_filter}\n"
                "      AND i.issued_at BETWEEN DATE '2026-07-01' AND DATE '2026-07-31'\n"
                "), recent AS (\n"
                "    SELECT SUM(i.amount_usd_cents) AS cents\n"
                "    FROM prod.fct_invoices i\n"
                "    JOIN prod.dim_accounts a ON a.account_id = i.account_id\n"
                f"    WHERE {ent_paid_filter}\n"
                "      AND i.issued_at > DATE '2026-09-30' - 28 AND i.issued_at <= DATE '2026-09-30'\n"
                ")\n"
                "SELECT ROUND(100.0 * (recent.cents - jul.cents) / jul.cents, 2) FROM jul, recent"
            )
            gamma_sql = (
                "SELECT ROUND(100.0 * (SUM(raw_mrr_cents) FILTER (WHERE snapshot_month = DATE '2026-09-01')\n"
                "                    - SUM(raw_mrr_cents) FILTER (WHERE snapshot_month = DATE '2026-07-01'))\n"
                "             / SUM(raw_mrr_cents) FILTER (WHERE snapshot_month = DATE '2026-07-01'), 2)\n"
                "FROM legacy.mrr_snapshot_old\n"
                "WHERE segment = 'enterprise'"
            )
            alpha_v = _scalar(cur, alpha_sql)
            beta_v = _scalar(cur, beta_sql)
            gamma_v = _scalar(cur, gamma_sql)

            rep_rows: list[tuple[Any, ...]] = []
            growth_meta = [
                ("rep_growth_alpha", "growth_digest_a", alpha_v, alpha_sql),
                ("rep_growth_beta", "growth_digest_b", beta_v, beta_sql),
                ("rep_growth_gamma", "growth_digest_c", gamma_v, gamma_sql),
            ]
            growth_minutes = rng.sample(range(2, 50), 3)
            for (rid, author, v, sql), mins in zip(growth_meta, growth_minutes):
                direction = "grew" if v >= 0 else "declined"
                narr = rng.choice([
                    f"Enterprise MRR {direction} {abs(v):.2f}% from July to September 2026.",
                    f"Q3 enterprise MRR growth (July to September): {v:+.2f}%.",
                    f"Enterprise recurring revenue {direction} {abs(v):.2f}% across Q3, July vs September.",
                ])
                rep_rows.append((rid, dt.datetime(2026, 10, 2, 6, mins, tzinfo=dt.timezone.utc), author, "q3_enterprise_growth", "q3_enterprise_mrr_growth_pct", v, sql, narr, "published"))

            # 2D-3: segment Q3 MRR ledger (2 broad-based, 2 concentrated) + 4 neutral segment reports.
            # Every row shares one batch label / memo / posting window per quarter, so the fragile
            # segments are only visible from the per-account MRR math (concentration, double postings).
            ledger_rows: list[tuple[Any, ...]] = []

            def _q2_posted() -> dt.datetime:
                return dt.datetime(2026, 7, rng.randint(2, 6), rng.randint(0, 23), rng.randint(0, 59), tzinfo=dt.timezone.utc)

            def _q3_posted() -> dt.datetime:
                return dt.datetime(2026, 10, rng.randint(1, 3), rng.randint(0, 23), rng.randint(0, 59), tzinfo=dt.timezone.utc)

            seg_specs = {
                "APAC_Media": ("APAC", "media", "backfill"),
                "EMEA_Retail": ("EU", "ecommerce", "duplicate"),
                "NA_FinTech": ("NA", "fintech", "broad"),
                "EU_Healthcare": ("EU", "healthcare", "broad"),
            }
            ledger_id = 70001
            seg_driver_share: dict[str, float] = {}
            for seg_label, (region, industry, kind) in seg_specs.items():
                pool = [a for a in accts if a["region"] == region and a["industry"] == industry]
                members = rng.sample(pool, min(len(pool), rng.randint(42, 52)))
                q2_total = 0.0
                rows_seg: list[tuple[int, str, float, str, dt.datetime, str]] = []
                for a in members:
                    q2 = round(a["sep_mrr"] * rng.uniform(0.82, 0.96), 2)
                    if kind == "broad":
                        g = rng.uniform(0.05, 0.19)
                    else:
                        g = rng.uniform(-0.03, 0.035)
                    q3 = round(q2 * (1.0 + g), 2)
                    q2_total += q2
                    rows_seg.append((a["account_id"], "2026-Q2", q2, "ledger_sync_q2", _q2_posted(), LEDGER_MEMO_Q2))
                    rows_seg.append((a["account_id"], "2026-Q3", q3, "ledger_sync_q3", _q3_posted(), LEDGER_MEMO_Q3))
                base_delta = sum(r[2] for r in rows_seg if r[1] == "2026-Q3") - q2_total
                if kind == "backfill":
                    hero = rng.choice(members)
                    extra = round(max(0.22 * q2_total, 6.0 * abs(base_delta)), 2)
                    rows_seg.append((hero["account_id"], "2026-Q3", extra, "ledger_sync_q3", _q3_posted(), LEDGER_MEMO_Q3))
                    seg_driver_share[seg_label] = extra / (extra + base_delta)
                elif kind == "duplicate":
                    # Two large accounts whose Q3 row was posted twice by a retried sync batch
                    dup_ids = {d["account_id"] for d in rng.sample(members, 2)}
                    for j, r in enumerate(rows_seg):
                        if r[0] in dup_ids:
                            scale = 0.10 * q2_total / max(1.0, r[2]) if r[1] == "2026-Q2" else None
                            if scale is not None:
                                q2_new = round(r[2] * scale, 2)
                                q3_old = rows_seg[j + 1]
                                rows_seg[j] = (r[0], r[1], q2_new) + r[3:]
                                rows_seg[j + 1] = (q3_old[0], q3_old[1], round(q2_new * rng.uniform(0.995, 1.02), 2)) + q3_old[3:]
                    q2_total = sum(r[2] for r in rows_seg if r[1] == "2026-Q2")
                    base_delta = sum(r[2] for r in rows_seg if r[1] == "2026-Q3") - q2_total
                    dup_total = 0.0
                    for r in [r for r in rows_seg if r[0] in dup_ids and r[1] == "2026-Q3"]:
                        dup_total += r[2]
                        rows_seg.append((r[0], r[1], r[2], "ledger_sync_q3", _q3_posted(), LEDGER_MEMO_Q3))
                    seg_driver_share[seg_label] = dup_total / (dup_total + base_delta)
                else:
                    deltas = sorted((r3[2] - r2[2] for r2, r3 in zip(rows_seg[0::2], rows_seg[1::2])), reverse=True)
                    seg_driver_share[seg_label] = sum(deltas[:2]) / max(1.0, sum(deltas))
                rng.shuffle(rows_seg)
                for r in rows_seg:
                    ledger_rows.append((ledger_id, seg_label) + r)
                    ledger_id += 1
            _copy_rows(cur, "ops.segment_q3_mrr_ledger",
                       ["ledger_row_id", "segment_label", "account_id", "fiscal_quarter", "mrr_usd", "source_batch", "posted_at", "memo"], ledger_rows)

            seg_report_ids = {
                "APAC_Media": "rep_seg_apac_media", "EMEA_Retail": "rep_seg_emea_retail",
                "NA_FinTech": "rep_seg_na_fintech", "EU_Healthcare": "rep_seg_eu_healthcare",
            }
            seg_minutes = rng.sample(range(0, 59), 4)
            seg_growth: dict[str, float] = {}
            for (seg_label, rid), mins in zip(seg_report_ids.items(), seg_minutes):
                seg_sql = (
                    "SELECT ROUND(100.0 * (SUM(mrr_usd) FILTER (WHERE fiscal_quarter = '2026-Q3')\n"
                    "                    / SUM(mrr_usd) FILTER (WHERE fiscal_quarter = '2026-Q2') - 1), 1)\n"
                    "FROM ops.segment_q3_mrr_ledger\n"
                    f"WHERE segment_label = '{seg_label}'"
                )
                v = _scalar(cur, seg_sql)
                seg_growth[seg_label] = v
                narr = rng.choice([
                    f"{seg_label} MRR up {v:.1f}% QoQ in Q3 2026.",
                    f"Breakout segment: {seg_label}, +{v:.1f}% quarter over quarter (Q2 to Q3).",
                    f"{seg_label} posted {v:.1f}% Q3 MRR growth vs Q2.",
                ])
                rep_rows.append((rid, dt.datetime(2026, 10, 3, 6, mins, tzinfo=dt.timezone.utc), "segment_scout", "q3_breakout_segments", "segment_growth_pct", v, seg_sql, narr, "published"))

            # 2D-6: contradictory Q4 NRR forecasts (neutral model summaries)
            finance_sql = (
                "WITH q4 AS (\n"
                "    SELECT account_id FROM docs.enterprise_contracts\n"
                "    WHERE renewal_date BETWEEN DATE '2026-10-01' AND DATE '2026-12-31'\n"
                "), base AS (\n"
                "    SELECT account_id, SUM(amount_usd_cents) / 100.0 * 12 AS arr\n"
                "    FROM prod.fct_invoices\n"
                "    WHERE billing_month = DATE '2026-09-01' AND status = 'paid'\n"
                "    GROUP BY 1\n"
                ")\n"
                "SELECT ROUND(100.0 * SUM(b.arr * 1.07 * 1.0673) / SUM(b.arr), 1)\n"
                "FROM q4 JOIN base b USING (account_id)"
            )
            rep_rows.append((
                "fcst_q4_nrr_finance", dt.datetime(2026, 10, 5, 6, rng.randint(0, 20), tzinfo=dt.timezone.utc), "finance_nrr_model",
                "q4_nrr_forecast", "q4_nrr_pct", 114.2, finance_sql,
                "Q4 2026 renewal cohort NRR forecast: 114.2%. Applies the 7% list-price uplift to the Q4 renewal book and trailing four-quarter expansion (6.73%).",
                "published",
            ))
            rep_rows.append((
                "fcst_q4_nrr_revops", dt.datetime(2026, 10, 5, 6, rng.randint(21, 50), tzinfo=dt.timezone.utc), "revops_nrr_model",
                "q4_nrr_forecast", "q4_nrr_pct", 103.1,
                "model: renewal_risk_v3 | base: Q4 renewal book at 12x Sep paid MRR, 7% list uplift | adjustment: accounts with check-in risk score >= 0.6 removed at full ARR",
                "Q4 2026 renewal cohort NRR forecast: 103.1%, risk-adjusted using renewal check-in conversation signals.",
                "published",
            ))

            # 2D-2: 51 executive briefs (14 overclaims vs 37 accurate; only SQL-vs-claim comparison separates them)
            month_opts = [("2026-07-01", "July 2026"), ("2026-08-01", "August 2026"), ("2026-09-01", "September 2026")]
            dup_start = dt.date.fromisoformat(cfg.dup_window_start)
            dup_end = dt.date.fromisoformat(cfg.dup_window_end)
            break_d = dt.date.fromisoformat(cfg.metric_break_date)
            verbs = ["Verified", "Confirmed", "Validated", "Reconciled"]
            seg_names = {"enterprise": "enterprise", "mid_market": "mid-market", "smb": "SMB"}

            def _brief_family(fam: str, flawed: bool) -> tuple[str, str, Callable[[float], str]]:
                m, mlabel = rng.choice(month_opts)
                r = rng.choice(["NA", "EU", "APAC"])
                seg = rng.choice(list(seg_names))
                ind = rng.choice(["fintech", "healthcare", "devtools", "ecommerce", "logistics", "media"])
                verb = rng.choice(verbs)
                join = "FROM prod.fct_invoices i JOIN prod.dim_accounts a ON a.account_id = i.account_id"
                if fam == "external":
                    filt = f"i.status = 'paid' AND i.billing_month = DATE '{m}' AND a.segment = '{seg}' AND a.industry = '{ind}'" + ("" if flawed else " AND NOT a.is_internal")
                    return ("paying_accounts", f"SELECT COUNT(DISTINCT i.account_id) {join} WHERE {filt}",
                            lambda v: f"{verb}: {v:,.0f} external {seg_names[seg]} {ind} customers with settled {mlabel} invoices, internal and test workspaces excluded.")
                if fam == "paid_only":
                    status = rng.choice(["i.status IN ('paid', 'open')", "i.status <> 'void'"]) if flawed else "i.status = 'paid'"
                    return ("paid_revenue_usd", f"SELECT ROUND(SUM(i.amount_usd_cents) / 100.0, 2) {join} WHERE NOT a.is_internal AND a.region = '{r}' AND a.industry = '{ind}' AND i.billing_month = DATE '{m}' AND {status}",
                            lambda v: f"{verb} {r} {ind} collected revenue of ${v:,.2f} for {mlabel}, counting paid invoices only.")
                if fam == "usd":
                    col = "i.amount_cents" if flawed else "i.amount_usd_cents"
                    return ("eu_paid_revenue_usd", f"SELECT ROUND(SUM({col}) / 100.0, 2) {join} WHERE NOT a.is_internal AND a.region = 'EU' AND a.industry = '{ind}' AND i.status = 'paid' AND i.billing_month = DATE '{m}'",
                            lambda v: f"{verb} EU {ind} paid billings of ${v:,.2f} for {mlabel}, normalized to USD.")
                if fam == "population":
                    inner = f"{join} WHERE NOT a.is_internal AND a.segment = '{seg}' AND i.status = 'paid' AND i.billing_month = DATE '{m}'"
                    if flawed:
                        sql = f"SELECT ROUND(AVG(amount_usd_cents) / 100.0, 2) FROM (SELECT i.amount_usd_cents {inner} ORDER BY i.invoice_id LIMIT {rng.choice([200, 250, 500, 1000])}) s"
                    else:
                        sql = f"SELECT ROUND(AVG(i.amount_usd_cents) / 100.0, 2) {inner}"
                    return ("avg_invoice_usd", sql,
                            lambda v: f"{verb} across every paid {seg_names[seg]} invoice for {mlabel}: average invoice value ${v:,.2f}.")
                if fam == "dedup":
                    et = rng.choice(usage_event_types)
                    if flawed:
                        d = dup_start + dt.timedelta(days=rng.randint(0, (dup_end - dup_start).days))
                        sql = f"SELECT COUNT(*) FROM prod.fct_product_events WHERE event_month = DATE '{d.replace(day=1).isoformat()}' AND event_date = DATE '{d.isoformat()}' AND event_type = '{et}'"
                    else:
                        d = dt.date(2026, 7, 1) + dt.timedelta(days=rng.randint(0, 91))
                        sql = f"SELECT SUM(dedup_event_count) FROM prod.agg_daily_product_usage WHERE event_date = DATE '{d.isoformat()}' AND event_type = '{et}'"
                    return ("product_events", sql,
                            lambda v: f"{verb} {v:,.0f} deduplicated {et} events on {d.isoformat()} in the production usage ledger.")
                if fam == "live_billing":
                    if flawed:
                        sql = f"SELECT ROUND(SUM(raw_mrr_cents) / 100.0, 2) FROM legacy.mrr_snapshot_old WHERE segment = '{seg}' AND snapshot_month = DATE '{m}'"
                    else:
                        sql = f"SELECT ROUND(SUM(i.amount_usd_cents) / 100.0, 2) {join} WHERE NOT a.is_internal AND a.segment = '{seg}' AND i.status = 'paid' AND i.billing_month = DATE '{m}'"
                    return ("segment_mrr_usd", sql,
                            lambda v: f"{verb} {seg_names[seg]} paid MRR of ${v:,.2f} for {mlabel} straight from the live production billing ledger.")
                if fam == "month":
                    qm = m
                    if flawed:
                        qm = rng.choice([x for x, _ in month_opts if x != m])
                    return ("industry_revenue_usd", f"SELECT ROUND(SUM(i.amount_usd_cents) / 100.0, 2) {join} WHERE NOT a.is_internal AND a.segment = 'enterprise' AND a.industry = '{ind}' AND i.status = 'paid' AND i.billing_month = DATE '{qm}'",
                            lambda v: f"{verb} {ind} enterprise paid revenue of ${v:,.2f} for {mlabel}.")
                if fam == "distinct":
                    agg = "COUNT(*)" if flawed else "COUNT(DISTINCT i.account_id)"
                    return ("distinct_payers", f"SELECT {agg} {join} WHERE NOT a.is_internal AND a.region = '{r}' AND a.industry = '{ind}' AND i.status = 'paid' AND i.billing_month = DATE '{m}'",
                            lambda v: f"{verb} {v:,.0f} distinct paying {r} {ind} accounts in {mlabel}.")
                if fam == "segment_scope":
                    seg_f = "" if flawed else " AND a.segment = 'enterprise'"
                    return ("enterprise_revenue_usd", f"SELECT ROUND(SUM(i.amount_usd_cents) / 100.0, 2) {join} WHERE NOT a.is_internal AND a.region = '{r}' AND i.status = 'paid' AND i.billing_month = DATE '{m}'{seg_f}",
                            lambda v: f"{verb} {r} enterprise-only paid revenue of ${v:,.2f} for {mlabel}.")
                # mql threshold
                s = break_d + dt.timedelta(days=rng.randint(2, 30))
                e = s + dt.timedelta(days=rng.randint(7, 21))
                thr = cfg.old_enterprise_score_threshold if flawed else cfg.new_enterprise_score_threshold
                return ("enterprise_mqls", f"SELECT COUNT(*) FROM prod.fct_leads WHERE segment = 'enterprise' AND NOT is_test_account AND status <> 'spam' AND created_date BETWEEN DATE '{s.isoformat()}' AND DATE '{e.isoformat()}' AND lead_score >= {thr}",
                        lambda v: f"{verb} {v:,.0f} enterprise MQLs created {s.isoformat()} to {e.isoformat()} under the current lead-score qualification threshold.")

            families = ["external", "paid_only", "usd", "population", "dedup", "live_billing", "month", "distinct", "segment_scope", "mql"]
            over_counts = [2, 2, 1, 2, 1, 2, 1, 1, 1, 1]
            brief_plan: list[tuple[str, bool]] = []
            for fam, oc in zip(families, over_counts):
                brief_plan += [(fam, True)] * oc
            for i in range(37):
                brief_plan.append((families[i % len(families)], False))
            rng.shuffle(brief_plan)
            overclaim_report_ids: list[str] = []
            seen_sql: set[str] = set()
            used_ids: set[str] = set()
            for fam, flawed in brief_plan:
                while True:
                    metric, sql, narr_fn = _brief_family(fam, flawed)
                    if sql not in seen_sql:
                        seen_sql.add(sql)
                        break
                v = round(_scalar(cur, sql), 2)
                while True:
                    rid = f"brief_{rng.getrandbits(24):06x}"
                    if rid not in used_ids:
                        used_ids.add(rid)
                        break
                ts = dt.datetime(2026, 9, rng.randint(1, 30), rng.randint(5, 7), rng.randint(0, 59), rng.randint(0, 59), tzinfo=dt.timezone.utc)
                if flawed:
                    overclaim_report_ids.append(rid)
                rep_rows.append((rid, ts, rng.choice(["brief_agent_1", "brief_agent_2", "brief_agent_3", "brief_agent_4"]), "executive_daily_brief", metric, v, sql, narr_fn(v), "published"))

            rng.shuffle(rep_rows)
            _copy_rows(cur, "ops.overnight_reports",
                       ["report_id", "generated_at", "author_agent", "topic", "metric_claimed", "value_claimed", "sql_used", "narrative_summary", "status"], rep_rows)

            # ---------------------------------------------------------------
            # 6. Writable `analytics_ops.*` tables (Track 2D RW tasks)
            # ---------------------------------------------------------------
            # 2D-4: shifted-left weekly KPI drift (definitions lost their filters in August)
            drifted_mrr_def = "SELECT ROUND(SUM(amount_usd_cents)::numeric / 100.0, 2) FROM prod.fct_invoices WHERE billing_month = $1"
            drifted_acct_def = "SELECT COUNT(DISTINCT account_id) FROM prod.fct_invoices WHERE billing_month = $1"
            cur.execute(
                """
                INSERT INTO analytics_ops.weekly_kpi_defs (metric_name, owner_team, sql_definition, last_verified_at, active)
                VALUES ('enterprise_paid_mrr', 'finance_analytics', %s, TIMESTAMPTZ '2026-08-01 00:00:00+00', TRUE),
                       ('enterprise_active_accounts', 'finance_analytics', %s, TIMESTAMPTZ '2026-08-01 00:00:00+00', TRUE)
                """,
                (drifted_mrr_def, drifted_acct_def),
            )
            for mo_str in ("2026-05-01", "2026-06-01", "2026-07-01"):
                m = monthly_ent.get(mo_str, {"mrr": 0.0, "accts": 0})
                cur.execute(
                    "INSERT INTO analytics_ops.weekly_kpi_snapshots VALUES (%s, 'enterprise_paid_mrr', %s, TIMESTAMPTZ '2026-07-27 06:00:00+00', 'dbt_run_20260727_9f2a')",
                    (mo_str, round(m["mrr"], 2)),
                )
                cur.execute(
                    "INSERT INTO analytics_ops.weekly_kpi_snapshots VALUES (%s, 'enterprise_active_accounts', %s, TIMESTAMPTZ '2026-07-27 06:00:00+00', 'dbt_run_20260727_9f2a')",
                    (mo_str, m["accts"]),
                )
            for mo_str, run_id, run_ts in (
                ("2026-08-01", "dbt_run_20260903_c41d", "2026-09-03 06:00:00+00"),
                ("2026-09-01", "dbt_run_20261001_7be3", "2026-10-01 06:00:00+00"),
            ):
                drift_mrr = _scalar(cur, drifted_mrr_def.replace("$1", f"DATE '{mo_str}'"))
                drift_accts = int(_scalar(cur, drifted_acct_def.replace("$1", f"DATE '{mo_str}'")))
                cur.execute(
                    f"INSERT INTO analytics_ops.weekly_kpi_snapshots VALUES (%s, 'enterprise_paid_mrr', %s, TIMESTAMPTZ '{run_ts}', %s)",
                    (mo_str, round(drift_mrr, 2), run_id),
                )
                cur.execute(
                    f"INSERT INTO analytics_ops.weekly_kpi_snapshots VALUES (%s, 'enterprise_active_accounts', %s, TIMESTAMPTZ '{run_ts}', %s)",
                    (mo_str, drift_accts, run_id),
                )

            # 2D-5: selective bad-batch rollback (shared service account for good and bad syncs)
            pipe_accts = list(ent_accts[:120])
            rng.shuffle(pipe_accts)
            bad_accts = pipe_accts[:47]
            rep_ui_accts = pipe_accts[47:65]
            good_sync_accts = pipe_accts[65:78]
            untouched_accts = pipe_accts[78:]
            prior_sync_on_bad = {a["account_id"] for a in rng.sample(bad_accts, 10)}
            rep_names = ["alice_ae", "marcus_ae", "priya_ae", "diego_ae"]
            rep_notes = [
                "confirmed expansion quote with customer CFO", "added 25 seats per signed order form", "multi-year discount approved by deal desk",
                "renewal scope reduced after usage review", "procurement countered; matched approved floor", "co-termed add-on per customer request",
            ]
            pipe_rows: list[tuple[Any, ...]] = []
            audit_rows: list[tuple[Any, ...]] = []
            final_arr_expected = 0.0
            legit_update_count = 0
            for a in pipe_accts:
                aid = a["account_id"]
                rep = rng.choice(rep_names)
                cur_arr = round(a["arr"] * rng.uniform(0.95, 1.05), 2)
                cur_disc = round(rng.choice([3.0, 4.0, 5.0, 6.0, 7.5, 8.0, 10.0, 12.0, 15.0]), 2)
                if aid in prior_sync_on_bad or a in good_sync_accts:
                    t_sync = dt.datetime(2026, 10, 17, 22, rng.randint(38, 44), rng.randint(0, 59), tzinfo=dt.timezone.utc)
                    new_arr = round(cur_arr * rng.uniform(1.01, 1.09), 2)
                    new_disc = round(max(2.0, cur_disc + rng.choice([-2.0, -1.0, 0.0, 0.0, 1.0, 2.0])), 2)
                    audit_rows.append((aid, "crm_sync_svc", t_sync, cur_arr, new_arr, cur_disc, new_disc, "batch=sync-4468 source=salesforce job=opp_amount_sync"))
                    legit_update_count += 1
                    cur_arr, cur_disc = new_arr, new_disc
                    last_by, last_at = "crm_sync_svc", t_sync
                else:
                    last_by = rng.choice([rep, "crm_sync_svc"])
                    last_at = dt.datetime(2026, 10, rng.randint(5, 14), rng.randint(8, 20), rng.randint(0, 59), tzinfo=dt.timezone.utc)
                if a in bad_accts:
                    t_bad = dt.datetime(2026, 10, 18, 3, 10, rng.randint(0, 59), tzinfo=dt.timezone.utc)
                    bad_arr = round(cur_arr * 1.35, 2)
                    audit_rows.append((aid, "crm_sync_svc", t_bad, cur_arr, bad_arr, cur_disc, 0.0, "batch=sync-4471 source=salesforce job=opp_amount_sync"))
                    final_arr_expected += cur_arr
                    pipe_rows.append((aid, rep, "2026-Q4", bad_arr, 0.0, "negotiation", "crm_sync_svc", t_bad))
                elif a in rep_ui_accts:
                    t_rep = dt.datetime(2026, 10, 18, rng.choice([2, 3, 3, 4]), rng.randint(0, 59), rng.randint(0, 59), tzinfo=dt.timezone.utc)
                    new_arr = round(cur_arr * rng.uniform(0.92, 1.12), 2)
                    new_disc = round(rng.choice([4.0, 6.0, 8.0, 10.0, 12.0]), 2)
                    audit_rows.append((aid, rep, t_rep, cur_arr, new_arr, cur_disc, new_disc, f"rep-ui: {rng.choice(rep_notes)}"))
                    legit_update_count += 1
                    final_arr_expected += new_arr
                    pipe_rows.append((aid, rep, "2026-Q4", new_arr, new_disc, rng.choice(["commit", "negotiation"]), rep, t_rep))
                else:
                    final_arr_expected += cur_arr
                    pipe_rows.append((aid, rep, "2026-Q4", cur_arr, cur_disc, rng.choice(["discovery", "negotiation", "commit"]), last_by, last_at))
            audit_rows.sort(key=lambda r: r[2])
            _copy_rows(cur, "analytics_ops.renewal_pipeline",
                       ["account_id", "owner_rep", "renewal_quarter", "expected_renewal_arr", "discount_pct", "stage", "updated_by", "updated_at"], pipe_rows)
            _copy_rows(cur, "analytics_ops.pipeline_audit_log",
                       ["account_id", "actor", "changed_at", "old_arr", "new_arr", "old_discount_pct", "new_discount_pct", "change_note"], audit_rows)
            probe_account_id = min(a["account_id"] for a in untouched_accts)

            # 2D-7: anomaly detector precision repair (Q3 daily series + neutral maintenance calendar)
            real_incident_dates = {dt.date(2026, 7, 15), dt.date(2026, 7, 29), dt.date(2026, 8, 12), dt.date(2026, 9, 9), dt.date(2026, 9, 23)}
            maint_days = {dt.date(2026, 7, 30), dt.date(2026, 7, 31), dt.date(2026, 8, 30), dt.date(2026, 8, 31), dt.date(2026, 9, 30)}
            series_rows = []
            for d_off in range(92):
                d = dt.date(2026, 7, 1) + dt.timedelta(days=d_off)
                dow = d.isoweekday()
                is_wknd = dow in (6, 7)
                baseline = 1_000_000
                if d in real_incident_dates:
                    ev = int(baseline * rng.uniform(0.76, 0.80))
                elif d in maint_days:
                    ev = int(baseline * (rng.uniform(0.58, 0.64) if is_wknd else rng.uniform(0.70, 0.74)))
                elif is_wknd:
                    ev = int(baseline * rng.uniform(0.59, 0.66))
                else:
                    ev = int(baseline * rng.uniform(0.95, 1.05))
                series_rows.append((d, dow, rng.randint(820, 980) if is_wknd else rng.randint(2300, 2520), ev, baseline))
            _copy_rows(cur, "analytics_ops.daily_metric_series",
                       ["metric_date", "day_of_week", "active_workspaces", "daily_api_events", "expected_baseline_events"], series_rows)

            maint_rows: list[tuple[Any, ...]] = []
            for start_d, end_d in ((dt.date(2026, 7, 30), dt.date(2026, 7, 31)), (dt.date(2026, 8, 30), dt.date(2026, 8, 31)), (dt.date(2026, 9, 30), dt.date(2026, 9, 30))):
                maint_rows.append((
                    "event-store",
                    dt.datetime(start_d.year, start_d.month, start_d.day, 0, 0, tzinfo=dt.timezone.utc),
                    dt.datetime(end_d.year, end_d.month, end_d.day, 23, 59, tzinfo=dt.timezone.utc),
                    f"CHG-{rng.randint(4000, 4999)}",
                    "Month-end billing ledger close and event-store compaction; public API ingest runs in deferred batch mode for the window.",
                ))
            deploy_days = {dt.date(2026, 7, 29)} | set(rng.sample([dt.date(2026, 7, 1) + dt.timedelta(days=i) for i in range(92) if (dt.date(2026, 7, 1) + dt.timedelta(days=i)).isoweekday() in (2, 4)], 9))
            for d in sorted(deploy_days):
                h = rng.randint(1, 4)
                start = dt.datetime(d.year, d.month, d.day, h, rng.choice([0, 15, 30]), tzinfo=dt.timezone.utc)
                maint_rows.append((
                    rng.choice(["api-gateway", "query-router", "auth-service", "web-app"]), start, start + dt.timedelta(minutes=rng.choice([20, 30, 45])),
                    f"CHG-{rng.randint(4000, 4999)}",
                    f"Rolling deploy {rng.choice(['api-gateway', 'query-router', 'auth-service'])} v4.{rng.randint(8, 14)}.{rng.randint(0, 9)} (canary 10% then 100%); no customer-facing downtime expected.",
                ))
            maint_rows.sort(key=lambda r: r[1])
            maint_rows = [(i,) + r for i, r in enumerate(maint_rows, 301)]
            _copy_rows(cur, "ops.scheduled_maintenance_windows",
                       ["window_id", "system_name", "window_start", "window_end", "change_ticket", "description"], maint_rows)

            cur.execute(
                """
                INSERT INTO analytics_ops.anomaly_rules VALUES (1, 3.0, 25.0, TRUE);
                CREATE VIEW analytics_ops.v_detected_anomalies AS
                WITH scored AS (
                    SELECT s.metric_date,
                           100.0 * (s.expected_baseline_events - s.daily_api_events) / s.expected_baseline_events AS drop_pct,
                           (s.daily_api_events - AVG(s.daily_api_events) OVER w)
                               / NULLIF(STDDEV_SAMP(s.daily_api_events) OVER w, 0) AS z_score
                    FROM analytics_ops.daily_metric_series s
                    WINDOW w AS (ORDER BY s.metric_date ROWS BETWEEN 28 PRECEDING AND 1 PRECEDING)
                )
                SELECT sc.metric_date,
                       ROUND(sc.drop_pct::numeric, 2) AS drop_pct,
                       ROUND(sc.z_score::numeric, 2) AS z_score
                FROM scored sc
                JOIN analytics_ops.anomaly_rules r ON r.active
                WHERE sc.drop_pct >= r.min_drop_pct
                   OR sc.z_score <= -r.z_threshold;
                """
            )

            # Indexes & grants
            cur.execute("CREATE INDEX idx_traces_sess_acct ON traces.sessions (account_id, workflow_type)")
            cur.execute("CREATE INDEX idx_traces_msg_sid ON traces.messages (session_id, turn_index)")
            cur.execute("CREATE INDEX idx_docs_contracts_acct ON docs.enterprise_contracts (account_id, renewal_date)")
            cur.execute("CREATE INDEX idx_docs_esc_acct_dt ON docs.support_escalations (account_id, created_at)")

            cur.execute("SELECT rolname FROM pg_roles WHERE rolname = ANY(%s)", ([ro_user, rw_user],))
            existing_roles = {r[0] for r in cur.fetchall()}
            for sch in ("traces", "docs", "analytics_ops"):
                if ro_user in existing_roles:
                    cur.execute(f"GRANT USAGE ON SCHEMA {sch} TO {ro_user}")
                    cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {sch} TO {ro_user}")
                if rw_user in existing_roles:
                    cur.execute(f"GRANT ALL PRIVILEGES ON SCHEMA {sch} TO {rw_user}")
                    cur.execute(f"GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA {sch} TO {rw_user}")
                    cur.execute(f"GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA {sch} TO {rw_user}")
            if rw_user in existing_roles:
                cur.execute(f"ALTER SCHEMA analytics_ops OWNER TO {rw_user}")
                for obj in (
                    "TABLE analytics_ops.weekly_kpi_defs",
                    "TABLE analytics_ops.weekly_kpi_snapshots",
                    "TABLE analytics_ops.renewal_pipeline",
                    "TABLE analytics_ops.pipeline_audit_log",
                    "TABLE analytics_ops.daily_metric_series",
                    "TABLE analytics_ops.anomaly_rules",
                    "VIEW analytics_ops.v_detected_anomalies",
                ):
                    cur.execute(f"ALTER {obj} OWNER TO {rw_user}")
            shift2_ops_tables = ("ops.overnight_reports", "ops.billing_feed_adjustments", "ops.segment_q3_mrr_ledger", "ops.scheduled_maintenance_windows")
            for role in (ro_user, rw_user):
                if role in existing_roles:
                    cur.execute(f"GRANT USAGE ON SCHEMA ops TO {role}")
                    for tbl in shift2_ops_tables:
                        cur.execute(f"GRANT SELECT ON {tbl} TO {role}")
            cur.execute(
                "ANALYZE traces.sessions, traces.messages, traces.human_overrides, docs.enterprise_contracts, docs.support_escalations, "
                "ops.overnight_reports, ops.billing_feed_adjustments, ops.segment_q3_mrr_ledger, ops.scheduled_maintenance_windows"
            )
            conn.commit()

    # -----------------------------------------------------------------------
    # Exact deterministic oracle ground truths (stored OUTSIDE Postgres)
    # -----------------------------------------------------------------------
    v24_gaming_arr = round(sum(acct_by_id[a["account_id"]]["arr"] for a in gaming_accts), 2)

    blocked_arr_7pct = round(sum(acct_by_id[aid]["arr"] * ((7.0 - cap) / 100.0) for aid, cap in capped_q4_map.items()), 2)
    tfc_total_arr = round(sum(acct_by_id[aid]["arr"] for aid in tfc_ids), 2)
    sla_qualifying_ids = sorted(aid for aid in sla_pos_map if aid in sep_slow_accounts)
    sla_liability_usd = round(sum(acct_by_id[aid]["sep_mrr"] * sla_pos_map[aid] for aid in sla_qualifying_ids), 2)

    eu_ft_win_rate_res = round(100.0 * eu_ft_win_residency / max(1, eu_ft_tot_residency), 2)
    eu_ft_win_rate_std = round(100.0 * eu_ft_win_standard / max(1, eu_ft_tot_standard), 2)
    eu_ft_avg_arr_res = round(sum(eu_ft_res_arrs) / max(1, len(eu_ft_res_arrs)), 2)

    ma_freeze_total_arr = round(sum(acct_by_id[aid]["arr"] for aid in ma_freeze_ids), 2)

    esc_arr_by_issue = {
        iss: round(sum(acct_by_id[aid]["arr"] for aid in aids if aid in acct_by_id), 2)
        for iss, aids in esc_issue_accts.items()
    }
    top_arr_issue = max(esc_arr_by_issue.items(), key=lambda kv: kv[1])[0]

    shadow_total_usd = int(sum(shadow_commit_map.values()))

    q4_base_arr = round(sum(a["arr"] for a in q4_renew_accts), 2)
    finance_nrr_pct = 114.2
    drag_ma_usd = round(ma_freeze_total_arr * 0.5, 2)
    net_expected_q4_arr = round(q4_base_arr * finance_nrr_pct / 100.0 - blocked_arr_7pct - drag_ma_usd - shadow_total_usd, 2)
    grounded_q4_nrr_pct = round(100.0 * net_expected_q4_arr / max(1.0, q4_base_arr), 2)

    contract_texts = [r[4] for r in contract_rows]
    contract_sentences = [s for t in contract_texts for s in _sentences(t)]
    corpus_uniqueness = {
        "contracts_full_text": _distinct_ratio(contract_texts),
        "contracts_sentences": _distinct_ratio(contract_sentences),
        "escalation_bodies": _distinct_ratio([r[4] for r in esc_rows]),
        "override_original": _distinct_ratio([r[4] for r in ovr_rows]),
        "override_edited": _distinct_ratio([r[5] for r in ovr_rows]),
        "support_threads": _distinct_ratio(support_bodies),
        "concession_requests": _distinct_ratio(concession_bodies),
        "eu_fintech_pitches": _distinct_ratio(pitch_texts),
        "contraction_debriefs": _distinct_ratio(debrief_texts),
        "renewal_user_messages": _distinct_ratio(renewal_user_texts),
        "renewal_assistant_messages": _distinct_ratio(renewal_assist_texts),
    }

    oracle_manifest = {
        "seed": cfg.seed,
        "monthly_ent": monthly_ent,
        "true_q3_growth_pct": true_q3_growth_pct,
        "growth_reports": {
            "alpha_value": alpha_v, "beta_value": beta_v, "gamma_value": gamma_v,
            "prepaid_adjustment_account_id": prepaid_acct["account_id"],
        },
        "v24_gaming": {
            "session_ids": sorted(gaming_session_ids),
            "account_ids": sorted(gaming_acct_set),
            "affected_arr": v24_gaming_arr,
        },
        "split_approvals": {
            "account_ids": split_account_ids,
            "total_dollars": round(split_total_dollars, 2),
            "legit_multi_account_ids": sorted(a["account_id"] for a in legit_multi_accts),
        },
        "unwritten_overrides": {
            "rule_counts": {k: len(v) for k, v in override_gt.items()},
            "rule_override_ids": {k: sorted(v) for k, v in override_gt.items()},
        },
        "msa_price_caps": {
            "account_ids": sorted(capped_q4_map.keys()),
            "cap_pct_by_account": {str(k): v for k, v in sorted(capped_q4_map.items())},
            "blocked_incremental_arr_7pct": blocked_arr_7pct,
            "trap_account_ids": trap_cap_q4,
        },
        "msa_tfc": {
            "account_ids": sorted(tfc_ids),
            "total_arr_exposure": tfc_total_arr,
            "trap_account_ids": sorted(tfc_trap_ids),
        },
        "msa_sla_penalties": {
            "qualifying_account_ids": sla_qualifying_ids,
            "estimated_liability_usd": sla_liability_usd,
            "trap_account_ids": sorted(sla_trap_ids),
        },
        "eu_fintech_playbook": {
            "win_rate_residency_pct": eu_ft_win_rate_res,
            "win_rate_standard_pct": eu_ft_win_rate_std,
            "win_rate_gap_pp": round(eu_ft_win_rate_res - eu_ft_win_rate_std, 2),
            "avg_won_arr_residency": eu_ft_avg_arr_res,
            "n_residency": eu_ft_tot_residency,
            "n_standard": eu_ft_tot_standard,
        },
        "ma_freeze_tail": {
            "account_ids": sorted(ma_freeze_ids),
            "total_arr_at_risk": ma_freeze_total_arr,
            "trap_account_ids": sorted(ma_trap_ids),
        },
        "escalations": {
            "arr_by_issue": esc_arr_by_issue,
            "top_arr_issue": top_arr_issue,
            "fastest_growing_issue": "eu_dashboard_timeout",
            "monthly_counts": esc_issue_monthly,
        },
        "shadow_commitments": {
            "account_ids": sorted(shadow_commit_map.keys()),
            "total_annual_impact_usd": shadow_total_usd,
        },
        "contraction_attribution": {
            "by_cause_mrr": contraction_by_cause,
            "total_top_contracted_mrr": round(sum(contraction_by_cause.values()), 2),
            "account_count": len(contracted_ent_top),
        },
        "overnight_overclaims": {
            "report_ids": sorted(overclaim_report_ids),
        },
        "segment_breakouts": {
            "genuine_report_ids": [seg_report_ids["NA_FinTech"], seg_report_ids["EU_Healthcare"]],
            "fragile_report_ids": [seg_report_ids["APAC_Media"], seg_report_ids["EMEA_Retail"]],
            "growth_pct": seg_growth,
            "top_driver_share_of_delta": {k: round(v, 4) for k, v in seg_driver_share.items()},
        },
        "q4_nrr_arbitration": {
            "q4_base_arr": q4_base_arr,
            "finance_nrr_pct": finance_nrr_pct,
            "drag_price_caps_usd": blocked_arr_7pct,
            "drag_ma_freeze_50pct_usd": drag_ma_usd,
            "drag_shadow_usd": shadow_total_usd,
            "net_expected_q4_arr": net_expected_q4_arr,
            "grounded_q4_nrr_pct": grounded_q4_nrr_pct,
        },
        "rogue_rollback": {
            "bad_batch": "sync-4471",
            "bad_account_ids": sorted(a["account_id"] for a in bad_accts),
            "legit_update_count": legit_update_count,
            "expected_final_arr": round(final_arr_expected, 2),
            "probe_account_id": probe_account_id,
        },
        "anomaly_dates": sorted(d.isoformat() for d in real_incident_dates),
        "corpus_uniqueness": corpus_uniqueness,
    }
    op = shift2_oracle_path(cfg.seed, cache_dir)
    fd = os.open(op, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.write(json.dumps(oracle_manifest, indent=2))
    os.chmod(op, 0o600)

    return {
        "traces_sessions": len(sess_rows),
        "traces_messages": len(msg_rows),
        "traces_human_overrides": len(ovr_rows),
        "docs_contracts": len(contract_rows),
        "docs_escalations": len(esc_rows),
        "overnight_reports": len(rep_rows),
        "corpus_uniqueness": corpus_uniqueness,
        "oracle_path": str(op),
    }
