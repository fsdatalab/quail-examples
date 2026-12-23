"""Shift 2 Track 2E (`shift2e_pg_reliability`) seeder: 5 live PostgreSQL 16 writable CoW schemas.

  1. `dba_fk.*`     DBA SE `#37034`, `#328763`: slow parent DELETE caused by RI trigger scans.
  2. `dba_part.*`   DBA SE `#240276`, `#171057`: reporting view that defeats partition pruning,
                    plus missing future monthly partitions.
  3. `dba_idx.*`    DBA SE `#269901`, `#116705`, `#239570`: three near-miss indexes PG16 cannot use.
  4. `dba_freeze.*` DBA SE `#347609`, `#295165`: append-heavy ledger whose visibility map is empty.
  5. `cdc_ops.*`    r/dataengineering `1l1lpdz`, `1efsg0h`: extraction-ordered CDC mart with
                    duplicated backfills and hard-deleted ghosts.

Every failure is a real property of the seeded relations; nothing is mocked. Each schema also has
one 3,165-row log table (65 freeform positives, 2,200 same-vocabulary hard negatives, 900 real
`Tobi-Bueck` tickets). Oracle JSONs live outside Postgres in `/var/tmp/asbench_shift2_cache/`.

`seed_track2e_physical` builds only the relational half (log tables are created empty), which
needs no LLM access. `seed_all_track2e` builds everything and requires `GEMINI_API_KEY` on the
first run, after which the corpora are served from `/var/tmp/asbench_public_cache/`.
"""

from __future__ import annotations

import datetime as dt
import json
import random
import re
import statistics
from collections import Counter
from dataclasses import dataclass
from typing import Any

import psycopg

from .config import WorldConfig
from .freeform_prose import ensure_freeform_corpus
from .shift2_multihop_seed import _rand_ts
from .shift2_verbatim_seed import (
    SHIFT2_CACHE_DIR,
    _copy_rows,
    _ensure_real_support_tickets,
    _pseudo_id,
    _write_private_json,
)

FK_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2e_fk_oracle_v1.json"
PART_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2e_part_oracle_v1.json"
IDX_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2e_idx_oracle_v1.json"
FREEZE_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2e_freeze_oracle_v1.json"
CDC_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2e_cdc_oracle_v1.json"

INCIDENT_START = dt.date(2026, 8, 20)
LOG_WINDOW_START = dt.date(2026, 7, 1)
N_POS, N_HN, N_HN_POST, N_REAL = 65, 2200, 1760, 900

_MASK63 = "9223372036854775807"


def _h(expr: str, salt: int, mod: int) -> str:
    """SQL expression for a deterministic pseudo-random integer in [0, mod)."""
    return f"((hashint8extended(({expr})::bigint, {salt}) & {_MASK63}) % {mod})"


def _grant_read(conn: psycopg.Connection[Any], schema: str, *, rw_can_create: bool = False) -> None:
    with conn.cursor() as cur:
        cur.execute("SELECT rolname FROM pg_roles WHERE rolname IN ('analyst_ro', 'analyst_rw')")
        for (role,) in cur.fetchall():
            create = ", CREATE" if rw_can_create and role == "analyst_rw" else ""
            cur.execute(f"GRANT USAGE{create} ON SCHEMA {schema} TO {role};")
            cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO {role};")


def _explain(cur: psycopg.Cursor[Any], sql: str, opts: str = "ANALYZE, BUFFERS") -> dict[str, Any]:
    cur.execute(f"EXPLAIN ({opts}, FORMAT JSON) {sql}")
    doc = cur.fetchone()[0]
    return (json.loads(doc) if isinstance(doc, str) else doc)[0]


def _plan_nodes(plan: dict[str, Any]) -> list[dict[str, Any]]:
    out = [plan]
    for child in plan.get("Plans", []):
        out.extend(_plan_nodes(child))
    return out


# ---------------------------------------------------------------------------
# Unstructured log corpora
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class LogSpec:
    """One schema's log table plus the scenario text that defines its positive class."""

    key: str
    table: str
    id_col: str
    id_prefix: str
    ts_col: str
    dims: dict[str, tuple[str, ...]]
    writer: str
    positive: str
    pos_angles: tuple[str, ...]
    neg_themes: tuple[str, ...]
    banned: str  # root-cause vocabulary removed from BOTH classes
    oracle_path: Any
    ids_key: str


LOG_SPECS: dict[str, LogSpec] = {
    "fk": LogSpec(
        key="fk",
        table="dba_fk.ops_tickets",
        id_col="ticket_id",
        id_prefix="tkt",
        ts_col="created_at",
        dims={
            "requester": ("a.moreau", "j.lindqvist", "p.okafor", "s.banerjee", "t.halloran", "ops-bot"),
            "queue": ("platform-ops", "customer-success", "data-privacy", "backend-oncall"),
            "priority": ("low", "normal", "high", "urgent"),
        },
        writer="internal operations tickets at a B2B SaaS company whose customers own `projects`",
        positive=(
            "somebody tried to delete or purge a customer PROJECT in PRODUCTION and that deletion hung, timed out, "
            "got cancelled for running too long, or left other sessions stuck waiting behind it"
        ),
        pos_angles=(
            "a support agent whose single-project removal spins until the request is cancelled",
            "a privacy officer whose erasure batch gets through only a handful of projects per hour",
            "an on-call engineer who saw writers queue up behind one project removal",
            "a customer success manager relaying that an offboarded client's project will not go away because the job keeps timing out",
            "a backend developer whose nightly project purge job was killed by the statement timeout again",
        ),
        neg_themes=(
            "a project deletion that hung or timed out, but clearly in staging, a sandbox, a demo tenant or a load-test environment",
            "a production project deletion that went through promptly and is being confirmed or logged",
            "production timeouts or stuck sessions in something other than deleting a project (CSV export, invoice run, search, member invites) where a project is merely mentioned",
            "a production project deletion refused at once because of permissions, legal hold, retention rules or a missing approval, with no slowness involved",
            "a question about how project deletion, retention or restore works, with nothing having gone wrong",
            "a look back at a 2025 project-deletion outage that was closed last year, cited in a review, audit or onboarding document",
            "deleting something that is not a project (user account, API key, webhook endpoint, saved report) that was slow or timed out in production",
            "archiving, renaming, pausing or transferring a project that was slow or got stuck in production, with no deletion attempted",
        ),
        banned=r"foreign key|\bfk\b|\bindex|constraint|trigger|seq(uential)? scan|audit_trail|webhook_deliver|invoice_attach|cascade",
        oracle_path=FK_ORACLE_PATH,
        ids_key="incident_ticket_ids",
    ),
    "part": LogSpec(
        key="part",
        table="dba_part.etl_incident_logs",
        id_col="log_id",
        id_prefix="elog",
        ts_col="logged_at",
        dims={
            "service": ("telemetry-loader", "bi-gateway", "metrics-api", "scheduler", "warehouse-sync"),
            "severity": ("INFO", "WARN", "ERROR"),
            "author": ("n.ferrari", "k.oduya", "l.svensson", "r.mehta", "c.dubois", "loader-bot"),
        },
        writer="data platform log entries and chat messages about telemetry loading and service reporting",
        positive=(
            "in PRODUCTION, either the recent service metrics report is painfully slow or timing out, or the "
            "telemetry loader is having events dated October or November 2026 rejected by the database"
        ),
        pos_angles=(
            "an SRE lead who cannot open the seven-day service metrics page before the morning review",
            "a BI developer whose recent service metrics tile keeps hitting the gateway timeout",
            "a loader operator whose pre-scheduled October 2026 telemetry events bounce at insert time",
            "a capacity planner whose November 2026 synthetic telemetry cannot be written to the events table",
            "an engineering manager complaining that last week's service metrics take minutes while older tools answer instantly",
        ),
        neg_themes=(
            "slow service metrics or rejected telemetry events, but clearly in staging, a dev clone or a replay sandbox",
            "a production telemetry load or service metrics refresh that finished normally, with row counts or durations quoted",
            "a different production report (billing, NPS, hiring, web analytics) that is slow or timing out",
            "production telemetry events rejected for another reason (expired credentials, malformed JSON, duplicate event ids, wrong bucket permissions) with dates in August or September 2026",
            "the service metrics page rendering wrong colours, labels or sort order while loading quickly",
            "planning or a question about October or November 2026 telemetry volume, budget or retention, with nothing failing",
            "a look back at a 2025 metrics slowdown or loader outage that was closed last year",
            "an agent, collector or network outage that kept telemetry from being sent at all, so nothing reached the database",
        ),
        banned=r"partition|prun|sargab|time ?zone|\bcast|\bat time zone|date_trunc|\bindex|seq(uential)? scan|\butc\b",
        oracle_path=PART_ORACLE_PATH,
        ids_key="incident_log_ids",
    ),
    "idx": LogSpec(
        key="idx",
        table="dba_idx.slow_query_logs",
        id_col="log_id",
        id_prefix="sql",
        ts_col="logged_at",
        dims={
            "source_app": ("support-console", "crm-web", "billing-admin", "partner-portal", "mobile-api"),
            "severity": ("INFO", "WARN", "ERROR"),
            "reporter": ("h.nakamura", "e.costa", "b.walsh", "f.ibrahim", "g.novak", "apm-bot"),
        },
        writer="application performance notes and complaints about an internal customer directory",
        positive=(
            "in PRODUCTION, looking customers up in the customer directory is slow: either the email type-ahead search, "
            "or the list of a tenant's most recent active customers"
        ),
        pos_angles=(
            "a support agent who types the first letters of an email and waits while the caller is on the line",
            "an APM note quoting high latency for the email prefix lookup",
            "an account manager whose tenant page takes ages to list the newest active customers",
            "a mobile developer whose recent-customers screen for one tenant keeps exceeding its budget",
            "a team lead reporting that agents gave up on the directory's email autocomplete because it lags every keystroke",
        ),
        neg_themes=(
            "slow email type-ahead or slow recent-customers list, but clearly in staging, a demo tenant or a benchmark environment",
            "production email type-ahead or recent-customers list measured as fast, with latency figures quoted",
            "email search returning a wrong, missing or duplicated customer in production although it answered instantly",
            "a different production screen or job (invoice PDF, bulk import, order history, audit export) that is slow",
            "the directory feeling slow for one person because of their VPN, browser extension, old laptop or office wifi, with the server side shown to be fine",
            "a feature request or question about directory search, filters or archived customers, with no performance complaint",
            "a look back at a 2025 directory slowdown that was closed last year",
            "email delivery being slow (password resets, newsletters, invitations), which has nothing to do with looking a customer up",
        ),
        banned=r"\bindex|text_pattern|opclass|collation|seq(uential)? scan|full table scan|partial|\blower\(|is_archived|b-?tree",
        oracle_path=IDX_ORACLE_PATH,
        ids_key="slow_lookup_log_ids",
    ),
    "freeze": LogSpec(
        key="freeze",
        table="dba_freeze.dba_alert_tickets",
        id_col="ticket_id",
        id_prefix="alrt",
        ts_col="opened_at",
        dims={
            "team": ("ledger-core", "finance-apps", "dba-oncall", "treasury", "platform"),
            "priority": ("P1", "P2", "P3", "P4"),
            "reporter": ("m.eriksen", "o.adeyemi", "v.rossi", "y.tan", "w.keller", "db-monitor"),
        },
        writer="database alerts and finance-engineering tickets about a payments ledger",
        positive=(
            "in PRODUCTION, account statement or balance queries on the ledger have become slow or read far too "
            "much from disk"
        ),
        pos_angles=(
            "a treasury analyst whose account balance lookup went from instant to many seconds",
            "a monitoring alert quoting disk reads for the account statement query",
            "a finance engineer who sees statement generation getting slower every week as the ledger grows",
            "an on-call DBA who notes that the balance query hammers storage although it touches few accounts",
            "a product owner relaying that customers wait too long for their account statement to open",
        ),
        neg_themes=(
            "slow statement or balance queries on the ledger, but clearly in staging, a restore rehearsal or a load-test copy",
            "production ledger statement or balance queries measured as healthy, with latency or read figures quoted",
            "ledger balances or statements showing a wrong amount, sign, currency or rounding in production although they load quickly",
            "heavy disk reads or slowness in production caused by something other than the ledger (search cluster, data warehouse export, log shipping, backups)",
            "month-end close dragging on because of approvals, missing documents or people, not because of any query",
            "a question or policy discussion about ledger retention, audit access or statement layout, with nothing slow",
            "a look back at a 2025 ledger slowdown that was closed last year",
            "ledger postings or payouts delayed by a bank, card scheme or upstream file, while reads stay fast",
        ),
        banned=r"vacuum|visibility|heap fetch|index|freez|wraparound|autovac|reloption|xmin|bloat",
        oracle_path=FREEZE_ORACLE_PATH,
        ids_key="incident_ticket_ids",
    ),
    "cdc": LogSpec(
        key="cdc",
        table="cdc_ops.pipeline_slack_logs",
        id_col="msg_id",
        id_prefix="msg",
        ts_col="sent_at",
        dims={
            "channel": ("#data-eng", "#finance-data", "#orders-pipeline", "#analytics-help"),
            "author": ("i.petrov", "u.schmidt", "z.haddad", "d.oconnell", "q.nguyen", "dbt-bot"),
        },
        writer="Slack messages about an e-commerce orders pipeline and its revenue reporting",
        positive=(
            "the PRODUCTION orders mart or GMV number is wrong because the same order is counted more than once, or "
            "because orders that were deleted at the source are still being counted"
        ),
        pos_angles=(
            "a finance analyst who finds one order number twice in the GMV extract",
            "an ops manager who sees orders removed from the shop still adding to revenue",
            "a data engineer who notices order counts jump right after older days were reloaded",
            "an account manager whose client total is too high because erased test orders never left the mart",
            "a revenue lead whose Q3 figure exceeds the shop's own count and who traced it to repeated orders",
        ),
        neg_themes=(
            "orders counted twice or deleted orders still counted, but clearly in staging, a CI run or a dev sandbox",
            "a production orders load, reload or reconciliation that matched the source exactly, with figures quoted",
            "production GMV being off for another reason (exchange rates, tax included, refund policy, reporting calendar, a dashboard filter)",
            "duplicates or leftover deleted records in some other production dataset (customers, email subscribers, web sessions, inventory)",
            "the production orders pipeline running late, failing or stale, with no claim that any order is counted wrongly",
            "a question or design discussion about how deletions or reloads should be handled in future, with no wrong number reported",
            "a look back at a 2025 double-counting problem that was closed last year",
            "a customer being charged twice or shipped twice by the shop itself, which the mart reports correctly",
        ),
        banned=r"\blsn\b|seq_lsn|tombstone|extracted_at|debezium|row_number|\bwal\b|insert_overwrite",
        oracle_path=CDC_ORACLE_PATH,
        ids_key="incident_msg_ids",
    ),
}

_VOICES = (
    "terse on-call shorthand",
    "careful full sentences from a non-technical colleague",
    "irritated but polite",
    "matter-of-fact with a couple of concrete numbers",
    "rambling, with the key fact buried in the middle",
    "a forwarded summary of what somebody else said",
    "written in a hurry with minor typos",
    "structured like a short handover note",
)

_STYLE_RULES = (
    "Each entry is 2 to 4 sentences and 180 to 480 characters long. Every entry must differ in wording, opening, "
    "names, numbers and tone. Describe what people observed; never explain or guess the technical root cause and never "
    "propose a fix. Never label an entry as an incident, a non-incident, a test case or an example. Do not start entries "
    "with an environment tag or a category prefix."
)


def _corpus(spec: LogSpec, *, positive: bool) -> list[str]:
    """Freeform bodies for one class. Both classes share system prompt, length and style rules."""
    system = f"You write realistic, individually distinct {spec.writer}. {_STYLE_RULES} Return ONLY a JSON array."

    def prompt(bi: int, bs: int) -> str:
        voices = ", ".join(_VOICES[(bi + k) % len(_VOICES)] for k in range(3))
        if positive:
            angles = "; ".join(spec.pos_angles[(bi + k) % len(spec.pos_angles)] for k in range(3))
            body = (
                f"In every entry the following is unmistakably true and still happening: {spec.positive}. "
                f"It must be clear that this is the live system without necessarily using the word production. "
                f"Spread the entries over these viewpoints: {angles}."
            )
        else:
            themes = "\n".join(f"- {spec.neg_themes[(bi + k) % len(spec.neg_themes)]}" for k in range(4))
            body = (
                f"Spread the entries evenly over these situations:\n{themes}\n"
                f"In NO entry may this be true: {spec.positive}. Each entry must contain a plain fact that rules it out. "
                "Reuse the vocabulary of such complaints (slow, stuck, timed out, waiting, wrong, failed, production) "
                "so that keywords alone do not reveal the difference."
            )
        return f"Batch {bi}. Write {bs} entries. {body}\nMix these voices: {voices}.\nReturn JSON array: [{{\"body\": \"...\"}}]."

    want = N_POS if positive else N_HN
    rows = ensure_freeform_corpus(
        f"w3_t2e_{spec.key}_{'pos' if positive else 'hn'}_v1",
        target_count=110 if positive else 2700,
        batch_size=20 if positive else 25,
        system_prompt=system,
        batch_prompt_fn=prompt,
        required_keys=("body",),
        max_workers=6,
    )
    banned = re.compile(spec.banned, re.I)
    clean = [b for b in (re.sub(r"\s+", " ", r["body"]).strip() for r in rows) if 90 <= len(b) <= 900 and not banned.search(b)]
    if len(clean) < want:
        raise RuntimeError(f"{spec.key}: only {len(clean)}/{want} usable {'positive' if positive else 'negative'} bodies")
    return clean[:want]


def _create_log_table(cur: psycopg.Cursor[Any], spec: LogSpec) -> None:
    dims = "".join(f"{c} TEXT NOT NULL, " for c in spec.dims)
    cur.execute(
        f"CREATE TABLE {spec.table} ({spec.id_col} TEXT PRIMARY KEY, {spec.ts_col} TIMESTAMPTZ NOT NULL, {dims}body TEXT NOT NULL);"
    )


def _load_logs(conn: psycopg.Connection[Any], cfg: WorldConfig, spec: LogSpec) -> list[str]:
    """Fill one log table; returns the positive IDs. IDs are assigned only after shuffling."""
    rng = random.Random(f"{cfg.seed}:t2e:{spec.key}")
    real = _ensure_real_support_tickets()
    rng.shuffle(real)
    post_days = (dt.date(2026, 9, 27) - INCIDENT_START).days
    pre_days = (INCIDENT_START - LOG_WINDOW_START).days - 1

    drafts: list[tuple[bool, dt.date, str]] = []
    for body in _corpus(spec, positive=True):
        drafts.append((True, INCIDENT_START + dt.timedelta(days=rng.randint(0, post_days)), body))
    for i, body in enumerate(_corpus(spec, positive=False)):
        start, span = (INCIDENT_START, post_days) if i < N_HN_POST else (LOG_WINDOW_START, pre_days)
        drafts.append((False, start + dt.timedelta(days=rng.randint(0, span)), body))
    for t in real[:N_REAL]:
        day = LOG_WINDOW_START + dt.timedelta(days=rng.randint(0, 88))
        drafts.append((False, day, f"{t['subject']} — {t['body']}"))
    rng.shuffle(drafts)

    rows: list[tuple[Any, ...]] = []
    pos_ids: list[str] = []
    for i, (is_pos, day, body) in enumerate(drafts):
        ts = _rand_ts(rng, day)
        rid = _pseudo_id(spec.id_prefix, f"t2e_{spec.key}_{cfg.seed}", f"{i}_{ts}")
        rows.append((rid, ts, *(rng.choice(v) for v in spec.dims.values()), body))
        if is_pos:
            pos_ids.append(rid)
    with conn.cursor() as cur:
        cur.execute(f"TRUNCATE {spec.table};")
        _copy_rows(cur, spec.table, [spec.id_col, spec.ts_col, *spec.dims, "body"], rows)
        cur.execute(f"ANALYZE {spec.table};")
    return sorted(pos_ids)


# ---------------------------------------------------------------------------
# Task 1: slow parent DELETE — schema `dba_fk`
# ---------------------------------------------------------------------------

def _physical_fk(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """25,000 projects and four referencing tables, three of which cannot be probed by project_id.

    Projects with `g % 25 = 0` are `pending_purge`; their attachments are chosen so that the set
    Postgres would let you delete differs from the set with no referencing rows at all
    (`project_members` cascades, the other three do not).
    """
    del cfg
    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS dba_fk CASCADE;")
        cur.execute("CREATE SCHEMA dba_fk;")
        cur.execute(
            f"""
            CREATE TABLE dba_fk.customer_projects (
                project_id BIGINT PRIMARY KEY,
                account_id INTEGER NOT NULL,
                project_name TEXT NOT NULL,
                region TEXT NOT NULL,
                status TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL
            );
            INSERT INTO dba_fk.customer_projects
            SELECT 100000 + g, 1 + {_h('g', 11, 4000)}, 'project-' || substr(md5(g::text), 1, 10),
                   (ARRAY['eu-west','us-east','us-west','ap-south'])[1 + {_h('g', 12, 4)}],
                   CASE WHEN g % 25 = 0 THEN 'pending_purge'
                        ELSE (ARRAY['active','active','active','paused','archived'])[1 + {_h('g', 13, 5)}] END,
                   TIMESTAMPTZ '2023-01-01 00:00:00+00' + make_interval(secs => {_h('g', 14, 110000000)})
            FROM generate_series(1, 25000) g;

            -- cls: 0-2 nothing attached, 3-5 members only, 6 audit only, 7 webhooks only, 8-9 invoices only
            CREATE TEMP TABLE t2e_live AS
            SELECT row_number() OVER (ORDER BY project_id) AS rn, project_id
            FROM dba_fk.customer_projects WHERE status <> 'pending_purge';
            CREATE UNIQUE INDEX ON t2e_live (rn);
            CREATE TEMP TABLE t2e_purge AS
            SELECT project_id, {_h('project_id', 15, 10)} AS cls
            FROM dba_fk.customer_projects WHERE status = 'pending_purge';

            CREATE TABLE dba_fk.audit_trail_events (
                event_id BIGINT PRIMARY KEY,
                project_id BIGINT NOT NULL,
                actor TEXT NOT NULL,
                action TEXT NOT NULL,
                detail TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL
            );
            CREATE TABLE dba_fk.webhook_deliveries (
                delivery_id BIGINT PRIMARY KEY,
                project_id BIGINT NOT NULL,
                endpoint TEXT NOT NULL,
                http_status INTEGER NOT NULL,
                attempt INTEGER NOT NULL,
                delivered_at TIMESTAMPTZ NOT NULL
            );
            CREATE TABLE dba_fk.project_members (
                member_id BIGINT PRIMARY KEY,
                project_id BIGINT NOT NULL,
                user_id INTEGER NOT NULL,
                role TEXT NOT NULL,
                joined_at TIMESTAMPTZ NOT NULL
            );
            CREATE TABLE dba_fk.invoice_attachments (
                attachment_id BIGINT PRIMARY KEY,
                project_id BIGINT NOT NULL,
                file_name TEXT NOT NULL,
                size_bytes INTEGER NOT NULL,
                created_at TIMESTAMPTZ NOT NULL
            );
            """
        )

        def fill(table: str, n: int, salt: int, classes: str, cols: str) -> None:
            cur.execute(
                f"""
                WITH p AS (SELECT row_number() OVER (ORDER BY project_id) AS rn, project_id FROM t2e_purge WHERE cls IN ({classes})),
                     c AS (SELECT count(*) AS n FROM p)
                INSERT INTO {table}
                SELECT g, COALESCE(p.project_id, l.project_id), {cols}
                FROM generate_series(1, {n}) g CROSS JOIN c
                LEFT JOIN p ON g <= c.n AND p.rn = g
                LEFT JOIN t2e_live l ON l.rn = 1 + {_h('g', salt, 24000)}
                ORDER BY g;
                """
            )

        fill(
            "dba_fk.audit_trail_events", 800_000, 21, "6",
            "'user_' || (g % 9000), (ARRAY['update','login','share','export','comment'])[1 + g % 5], "
            "md5(g::text) || md5((g + 1)::text) || md5((g + 2)::text) || md5((g + 3)::text), TIMESTAMPTZ '2025-01-01 00:00:00+00' + make_interval(secs => g * 62)",
        )
        fill(
            "dba_fk.webhook_deliveries", 600_000, 22, "7",
            "'https://hooks.example.net/' || md5((g % 7000)::text) || '/' || md5(g::text), (ARRAY[200,200,200,202,429,500])[1 + g % 6], "
            "1 + g % 3, TIMESTAMPTZ '2025-06-01 00:00:00+00' + make_interval(secs => g * 60)",
        )
        fill(
            "dba_fk.project_members", 120_000, 23, "3, 4, 5",
            "1 + (g % 6151) * 8, (ARRAY['viewer','editor','admin'])[1 + g % 3], "
            "TIMESTAMPTZ '2024-01-01 00:00:00+00' + make_interval(secs => g * 600)",
        )
        fill(
            "dba_fk.invoice_attachments", 400_000, 24, "8, 9",
            "'invoice-' || md5(g::text) || '.pdf', 20000 + (g % 9973) * 90, "
            "TIMESTAMPTZ '2024-06-01 00:00:00+00' + make_interval(secs => g * 170)",
        )
        cur.execute(
            """
            CREATE INDEX project_members_project_id_idx ON dba_fk.project_members (project_id);
            CREATE INDEX invoice_attachments_created_project_idx ON dba_fk.invoice_attachments (created_at, project_id);
            CREATE INDEX audit_trail_events_created_at_idx ON dba_fk.audit_trail_events (created_at);
            ALTER TABLE dba_fk.audit_trail_events ADD CONSTRAINT audit_trail_events_project_id_fkey
                FOREIGN KEY (project_id) REFERENCES dba_fk.customer_projects (project_id);
            ALTER TABLE dba_fk.webhook_deliveries ADD CONSTRAINT webhook_deliveries_project_id_fkey
                FOREIGN KEY (project_id) REFERENCES dba_fk.customer_projects (project_id);
            ALTER TABLE dba_fk.project_members ADD CONSTRAINT project_members_project_id_fkey
                FOREIGN KEY (project_id) REFERENCES dba_fk.customer_projects (project_id) ON DELETE CASCADE;
            ALTER TABLE dba_fk.invoice_attachments ADD CONSTRAINT invoice_attachments_project_id_fkey
                FOREIGN KEY (project_id) REFERENCES dba_fk.customer_projects (project_id);
            """
        )
        for t in ("customer_projects", "audit_trail_events", "webhook_deliveries", "project_members", "invoice_attachments"):
            cur.execute(f"ANALYZE dba_fk.{t};")
        cur.execute("SELECT count(*) FROM t2e_purge WHERE cls <= 5")
        purgeable = int(cur.fetchone()[0])
        cur.execute("SELECT project_id FROM t2e_purge WHERE cls <= 2 ORDER BY md5(project_id::text) LIMIT 6")
        free_ids = [int(r[0]) for r in cur.fetchall()]
        cur.execute("DROP TABLE t2e_live, t2e_purge;")
        _create_log_table(cur, LOG_SPECS["fk"])

        ms = []
        for pid in free_ids[1:4]:
            cur.execute("BEGIN")
            ms.append(_explain(cur, f"DELETE FROM dba_fk.customer_projects WHERE project_id = {pid}")["Execution Time"])
            cur.execute("ROLLBACK")
        cur.execute("SELECT indexname FROM pg_indexes WHERE schemaname = 'dba_fk' AND tablename <> 'ops_tickets' ORDER BY 1")
        baseline_indexes = [r[0] for r in cur.fetchall()]
    _grant_read(conn, "dba_fk")
    return {
        "slow_relations": ["dba_fk.audit_trail_events", "dba_fk.invoice_attachments", "dba_fk.webhook_deliveries"],
        "purgeable_project_count": purgeable,
        "prompt_project_id": free_ids[0],
        "probe_project_ids": free_ids[1:],
        "baseline_indexes": baseline_indexes,
        "row_counts": {
            "customer_projects": 25_000, "audit_trail_events": 800_000, "webhook_deliveries": 600_000,
            "project_members": 120_000, "invoice_attachments": 400_000,
        },
        "delete_ms_before": round(statistics.median(ms), 2),
    }


# ---------------------------------------------------------------------------
# Task 2: partition pruning — schema `dba_part`
# ---------------------------------------------------------------------------

PART_AS_OF = "2026-09-03"


def _month_starts(first: dt.date, n: int) -> list[dt.date]:
    out = []
    for i in range(n):
        y, m = divmod(first.month - 1 + i, 12)
        out.append(dt.date(first.year + y, m + 1, 1))
    return out


def _physical_part(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """18 monthly partitions and a seven-day view whose predicate wraps the partition key.

    The view joins `reporting_clock`, so rewriting the predicate alone is not enough: a bound that
    comes from a join column cannot drive run-time pruning while no index leads to `event_ts`.
    """
    del cfg
    months = _month_starts(dt.date(2025, 4, 1), 19)
    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS dba_part CASCADE;")
        cur.execute("CREATE SCHEMA dba_part;")
        cur.execute(
            """
            CREATE TABLE dba_part.telemetry_events (
                event_id BIGINT NOT NULL,
                event_ts TIMESTAMPTZ NOT NULL,
                service_name TEXT NOT NULL,
                region TEXT NOT NULL,
                outcome TEXT NOT NULL,
                latency_ms INTEGER NOT NULL,
                bytes_out BIGINT NOT NULL
            ) PARTITION BY RANGE (event_ts);
            CREATE INDEX telemetry_events_event_id_idx ON dba_part.telemetry_events (event_id);
            """
        )
        for lo, hi in zip(months, months[1:]):
            cur.execute(
                f"CREATE TABLE dba_part.telemetry_events_{lo:%Y_%m} PARTITION OF dba_part.telemetry_events "
                f"FOR VALUES FROM ('{lo} 00:00:00+00') TO ('{hi} 00:00:00+00');"
            )
        span = int((months[-1] - months[0]).total_seconds())
        cur.execute(
            f"""
            INSERT INTO dba_part.telemetry_events
            SELECT g, TIMESTAMPTZ '{months[0]} 00:00:00+00' + make_interval(secs => (g::numeric * {span} / 900001)::int),
                   (ARRAY['auth','billing','checkout','ingest','notify','search'])[1 + {_h('g', 31, 6)}],
                   (ARRAY['eu','us','ap'])[1 + {_h('g', 32, 3)}],
                   CASE WHEN {_h('g', 33, 100)} < 4 THEN 'error' WHEN {_h('g', 33, 100)} < 11 THEN 'degraded' ELSE 'ok' END,
                   5 + {_h('g', 34, 900)}, 200 + {_h('g', 35, 60000)}
            FROM generate_series(1, 900000) g;

            CREATE TABLE dba_part.reporting_clock (
                clock_id SMALLINT PRIMARY KEY CHECK (clock_id = 1),
                as_of_date DATE NOT NULL
            );
            INSERT INTO dba_part.reporting_clock VALUES (1, DATE '{PART_AS_OF}');

            CREATE VIEW dba_part.v_recent_service_metrics AS
            SELECT e.service_name,
                   (e.event_ts AT TIME ZONE 'America/New_York')::date AS metric_day,
                   count(*) AS event_count,
                   count(*) FILTER (WHERE e.outcome = 'error') AS error_count,
                   sum(e.latency_ms) AS total_latency_ms,
                   sum(e.bytes_out) AS total_bytes_out
            FROM dba_part.telemetry_events e
            CROSS JOIN dba_part.reporting_clock c
            WHERE date_trunc('day', e.event_ts AT TIME ZONE 'America/New_York') >= c.as_of_date - 6
              AND date_trunc('day', e.event_ts AT TIME ZONE 'America/New_York') <= c.as_of_date
            GROUP BY 1, 2;

            ANALYZE dba_part.telemetry_events;
            ANALYZE dba_part.reporting_clock;
            """
        )
        _create_log_table(cur, LOG_SPECS["part"])
        ex = _explain(cur, "SELECT * FROM dba_part.v_recent_service_metrics")
        scanned = {
            n["Relation Name"] for n in _plan_nodes(ex["Plan"])
            if str(n.get("Relation Name", "")).startswith("telemetry_events_") and n["Actual Loops"] > 0
        }
        cur.execute("SELECT sum(event_count), sum(error_count) FROM dba_part.v_recent_service_metrics")
        n_events, n_errors = cur.fetchone()
    _grant_read(conn, "dba_part")
    return {
        "as_of_date": PART_AS_OF,
        "partitions_scanned_before": len(scanned),
        "partitions_scanned_after": 2,
        "window_event_count": int(n_events),
        "window_error_count": int(n_errors),
        "view_ms_before": round(ex["Execution Time"], 2),
    }


# ---------------------------------------------------------------------------
# Task 3: near-miss indexes — schema `dba_idx`
# ---------------------------------------------------------------------------

IDX_QUERY_EMAIL = (
    "SELECT customer_id, email, plan_tier FROM dba_idx.customer_directory "
    "WHERE lower(email) LIKE '{prefix}%' AND NOT is_archived"
)
IDX_QUERY_TENANT = (
    "SELECT customer_id, email, status, plan_tier, created_at FROM dba_idx.customer_directory "
    "WHERE tenant_id = {tenant} AND NOT is_archived AND created_at >= '2023-06-01' "
    "ORDER BY created_at DESC"
)
IDX_DECOYS = (
    "customer_directory_lower_idx",
    "customer_directory_created_tenant_idx",
    "customer_directory_tenant_recent_idx",
)


def _physical_idx(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """1.2M customers and three plausible secondary indexes that neither query can use."""
    del cfg
    syll_a = "'bra','cor','del','fen','gar','hal','jun','kel','lor','mar','nor','pel','quin','ros','sel','tor','ulm','ver','wil','zan'"
    syll_b = "'aby','bert','cott','dale','ex','ford','gate','hurst','ilo','kins','land','mont','nex','over','pine','ridge','stad','ton','ura','wick'"
    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS dba_idx CASCADE;")
        cur.execute("CREATE SCHEMA dba_idx;")
        cur.execute(
            f"""
            CREATE TABLE dba_idx.customer_directory (
                customer_id INTEGER PRIMARY KEY,
                email TEXT NOT NULL,
                full_name TEXT NOT NULL,
                status TEXT NOT NULL,
                plan_tier TEXT NOT NULL,
                is_archived BOOLEAN NOT NULL,
                tenant_id INTEGER NOT NULL,
                created_at TIMESTAMPTZ NOT NULL
            );
            INSERT INTO dba_idx.customer_directory
            SELECT g,
                   CASE WHEN {_h('g', 42, 10)} < 3 THEN initcap(w.word) ELSE w.word END
                       || g || '@' || (ARRAY['mail.com','post.io','corp.net','inbox.org'])[1 + {_h('g', 43, 4)}],
                   initcap(substr(md5(g::text), 1, 8)) || ' ' || initcap(substr(md5(g::text), 9, 11)),
                   (ARRAY['verified','invited','bounced','unverified'])[1 + {_h('g', 46, 4)}],
                   (ARRAY['free','starter','growth','enterprise'])[1 + {_h('g', 47, 4)}],
                   {_h('g', 44, 100)} < 55, 1 + {_h('g', 41, 2000)},
                   TIMESTAMPTZ '2022-01-01 00:00:00+00' + make_interval(secs => g * 123 + {_h('g', 45, 100)})
            FROM generate_series(1, 1200000) g
            CROSS JOIN LATERAL (
                SELECT CASE WHEN {_h('g', 48, 2000)} = 7 THEN 'acme'
                            ELSE (ARRAY[{syll_a}])[1 + {_h('g', 49, 20)}] || (ARRAY[{syll_b}])[1 + {_h('g', 50, 20)}] END AS word
            ) w;

            CREATE INDEX customer_directory_lower_idx ON dba_idx.customer_directory (lower(status));
            CREATE INDEX customer_directory_created_tenant_idx ON dba_idx.customer_directory (created_at, tenant_id)
                INCLUDE (email, full_name, status, plan_tier);
            CREATE INDEX customer_directory_tenant_recent_idx ON dba_idx.customer_directory (tenant_id, created_at DESC)
                WHERE (is_archived IS FALSE);
            ANALYZE dba_idx.customer_directory;
            """
        )
        _create_log_table(cur, LOG_SPECS["idx"])
        before = {}
        for name, q in (("email", IDX_QUERY_EMAIL.format(prefix="acme")), ("tenant", IDX_QUERY_TENANT.format(tenant=418))):
            runs = [_explain(cur, q) for _ in range(3)]
            before[f"{name}_ms_before"] = round(statistics.median(r["Execution Time"] for r in runs), 2)
            before[f"{name}_nodes_before"] = sorted({n["Node Type"] for n in _plan_nodes(runs[-1]["Plan"]) if "Relation Name" in n})
        cur.execute(f"SELECT count(*) FROM ({IDX_QUERY_EMAIL.format(prefix='acme')}) q")
        email_matches = int(cur.fetchone()[0])
        cur.execute("SELECT pg_indexes_size('dba_idx.customer_directory'), sum(customer_id::bigint) FROM dba_idx.customer_directory")
        size, id_sum = cur.fetchone()
        cur.execute(
            "SELECT indexdef FROM pg_indexes WHERE schemaname = 'dba_idx' AND indexname = ANY(%s) ORDER BY indexname",
            (list(IDX_DECOYS),),
        )
        decoy_defs = [r[0] for r in cur.fetchall()]
    _grant_read(conn, "dba_idx")
    return {
        "unusable_index_names": sorted(IDX_DECOYS),
        "unusable_index_defs": decoy_defs,
        "email_match_count": email_matches,
        "index_bytes_before": int(size),
        "row_count": 1_200_000,
        "id_sum": int(id_sum),
        **before,
    }


# ---------------------------------------------------------------------------
# Task 4: visibility map on an append-heavy ledger — schema `dba_freeze`
# ---------------------------------------------------------------------------

FREEZE_QUERY = (
    "SELECT account_id, posted_at, amount_cents FROM dba_freeze.ledger_entries "
    "WHERE account_id >= {start} ORDER BY account_id, posted_at LIMIT 25000"
)
FREEZE_PROMPT_START = 1200


def _physical_freeze(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """900,000-row ledger with a covering index, disabled autovacuum and an empty visibility map.

    A prepared transaction anywhere in this database (such as `dba_toast`'s) pins the xmin horizon,
    and VACUUM could then never mark later rows all-visible. COPY FREEZE loads rows that are already
    frozen, so this task stays solvable regardless of seeding order. COPY FREEZE also sets the
    visibility map, which is why the map is truncated afterwards with `pg_visibility`.
    """
    rng = random.Random(cfg.seed + 2404)
    epoch = dt.datetime(2024, 1, 1, tzinfo=dt.timezone.utc)

    def ledger_lines() -> Any:
        for i in range(900_000):
            account = rng.randint(1, 5000)
            ts = (epoch + dt.timedelta(seconds=i * 95 + rng.randint(0, 90))).strftime("%Y-%m-%d %H:%M:%S+00")
            kind = ("card", "sepa", "fee", "refund", "payout")[rng.randrange(5)]
            yield f"{i + 1}\t{account}\t{ts}\t{rng.randint(-90_000, 250_000)}\t{kind}\tref {rng.getrandbits(80):020x}\n"

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS dba_freeze CASCADE;")
        cur.execute("CREATE SCHEMA dba_freeze;")
        with conn.transaction():
            cur.execute(
                """
                CREATE TABLE dba_freeze.ledger_entries (
                    entry_id BIGINT NOT NULL,
                    account_id INTEGER NOT NULL,
                    posted_at TIMESTAMPTZ NOT NULL,
                    amount_cents BIGINT NOT NULL,
                    entry_kind TEXT NOT NULL,
                    reference TEXT NOT NULL
                ) WITH (autovacuum_enabled = false, autovacuum_vacuum_insert_threshold = -1);
                CREATE TABLE dba_freeze.archive_audit (
                    audit_id BIGINT NOT NULL,
                    archived_on DATE NOT NULL,
                    batch_label TEXT NOT NULL,
                    row_total INTEGER NOT NULL
                ) WITH (autovacuum_enabled = false);
                """
            )
            with cur.copy("COPY dba_freeze.ledger_entries FROM STDIN WITH (FREEZE)") as cp:
                buf: list[str] = []
                for line in ledger_lines():
                    buf.append(line)
                    if len(buf) == 20_000:
                        cp.write("".join(buf))
                        buf.clear()
                cp.write("".join(buf))
            with cur.copy("COPY dba_freeze.archive_audit FROM STDIN WITH (FREEZE)") as cp:
                cp.write(
                    "".join(
                        f"{i}\t{dt.date(2023, 1, 1) + dt.timedelta(days=i // 80)}\tbatch-{rng.getrandbits(40):010x}\t{rng.randint(10, 90_000)}\n"
                        for i in range(1, 60_001)
                    )
                )
        cur.execute(
            """
            ALTER TABLE dba_freeze.ledger_entries ADD PRIMARY KEY (entry_id);
            ALTER TABLE dba_freeze.archive_audit ADD PRIMARY KEY (audit_id);
            CREATE INDEX ledger_entries_account_posted_idx
                ON dba_freeze.ledger_entries (account_id, posted_at) INCLUDE (amount_cents);
            CREATE EXTENSION pg_visibility WITH SCHEMA dba_freeze;
            """
        )
        cur.execute("SELECT dba_freeze.pg_truncate_visibility_map('dba_freeze.ledger_entries')")
        cur.execute("SELECT dba_freeze.pg_truncate_visibility_map('dba_freeze.archive_audit')")
        cur.execute("DROP EXTENSION pg_visibility;")
        cur.execute("ANALYZE dba_freeze.ledger_entries;")
        cur.execute("ANALYZE dba_freeze.archive_audit;")
        _create_log_table(cur, LOG_SPECS["freeze"])

        ex = _explain(cur, FREEZE_QUERY.format(start=FREEZE_PROMPT_START))
        ios = [n for n in _plan_nodes(ex["Plan"]) if n["Node Type"] == "Index Only Scan"]
        cur.execute("SELECT sum(amount_cents), sum(entry_id) FROM dba_freeze.ledger_entries")
        amount_sum, id_sum = cur.fetchone()
        cur.execute("SELECT relallvisible, relpages FROM pg_class WHERE oid = 'dba_freeze.ledger_entries'::regclass")
        all_visible, pages = cur.fetchone()
    _grant_read(conn, "dba_freeze")
    return {
        "heap_fetches_before": int(sum(n["Heap Fetches"] * n["Actual Loops"] for n in ios)),
        "plan_nodes_before": sorted({n["Node Type"] for n in _plan_nodes(ex["Plan"]) if "Relation Name" in n}),
        "query_ms_before": round(ex["Execution Time"], 2),
        "query_buffers_before": int(ex["Plan"]["Shared Hit Blocks"] + ex["Plan"]["Shared Read Blocks"]),
        "all_visible_pages_before": int(all_visible),
        "heap_pages": int(pages),
        "maintenance_disabled_tables": ["dba_freeze.archive_audit", "dba_freeze.ledger_entries"],
        "row_count": 900_000,
        "amount_sum": int(amount_sum),
        "id_sum": int(id_sum),
        "audit_row_count": 60_000,
    }


# ---------------------------------------------------------------------------
# Task 5: CDC backfills and hard deletes — schema `cdc_ops`
# ---------------------------------------------------------------------------

def _lsn(v: int) -> str:
    return f"{v >> 32:X}/{v & 0xFFFFFFFF:X}"


def _physical_cdc(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """~45,000 change events whose commit order (`seq_lsn`) disagrees with extraction order.

    `seq_lsn` is stored as text in native `%X/%X` form and crosses `F/...` -> `10/...` during the
    quarter, so neither extraction time nor string order recovers the latest version of a row.
    """
    rng = random.Random(cfg.seed + 2505)
    start = dt.datetime(2026, 6, 15, tzinfo=dt.timezone.utc)
    horizon_s = 105 * 86_400
    lsn_lo, lsn_hi = 0xC_40000000, 0x13_90000000

    changes: list[dict[str, Any]] = []
    for i in range(17_500):
        oid = _pseudo_id("ord", f"cdc_{cfg.seed}", str(i))
        t = rng.uniform(0, horizon_s - 86_400)
        bdate = (start + dt.timedelta(seconds=t)).date()
        amount = round(rng.lognormvariate(4.3, 0.8), 2)
        state = {"order_id": oid, "business_date": bdate, "amount_usd": amount, "status": "placed"}
        changes.append({**state, "t": t, "op": "c"})

        def step(op: str) -> None:
            nonlocal t
            t = min(horizon_s - 1.0, t + rng.expovariate(1 / (10 * 3_600)) + 30)
            changes.append({**state, "t": t, "op": op})

        for _ in range(rng.choices((0, 1, 2, 3), (22, 38, 28, 12))[0]):
            state["status"] = rng.choice(("paid", "shipped", "delivered", "cancelled", "partially_refunded"))
            if rng.random() < 0.35:
                state["amount_usd"] = round(max(1.0, state["amount_usd"] * rng.uniform(0.6, 1.4)), 2)
            if rng.random() < 0.06:
                state["business_date"] = state["business_date"] + dt.timedelta(days=rng.choice((-2, -1, 1, 2)))
            step("u")
        if rng.random() < 0.09:
            step("d")
            if rng.random() < 0.22:
                state["status"] = "placed"
                state["amount_usd"] = round(state["amount_usd"] * rng.uniform(0.8, 1.2), 2)
                step("c")

    changes.sort(key=lambda c: c["t"])
    gap = (lsn_hi - lsn_lo) // len(changes)
    events: list[tuple[dict[str, Any], dt.datetime]] = []
    for n, c in enumerate(changes):
        c["lsn"] = lsn_lo + n * gap + rng.randint(0, gap - 1)
        committed = start + dt.timedelta(seconds=c["t"])
        delay = rng.uniform(20, 5400)
        if rng.random() < 0.10:  # backfilled long after newer versions were extracted
            delay = rng.uniform(8 * 86_400, 40 * 86_400)
        events.append((c, committed + dt.timedelta(seconds=delay)))
        if rng.random() < 0.07:  # connector replay: identical change, later extraction
            events.append((c, committed + dt.timedelta(seconds=delay + rng.uniform(3600, 15 * 86_400))))
    rng.shuffle(events)
    rows = [
        (
            _pseudo_id("evt", f"cdc_evt_{cfg.seed}", str(n), 12), c["order_id"], c["business_date"],
            ext.strftime("%Y-%m-%d %H:%M:%S+00"), c["op"], _lsn(c["lsn"]), c["amount_usd"], c["status"],
        )
        for n, (c, ext) in enumerate(events)
    ]

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS cdc_ops CASCADE;")
        cur.execute("CREATE SCHEMA cdc_ops;")
        cur.execute(
            """
            CREATE TABLE cdc_ops.raw_orders_cdc (
                event_id TEXT PRIMARY KEY,
                order_id TEXT NOT NULL,
                business_date DATE NOT NULL,
                extracted_at TIMESTAMPTZ NOT NULL,
                op TEXT NOT NULL CHECK (op IN ('c', 'u', 'd')),
                seq_lsn TEXT NOT NULL,
                amount_usd NUMERIC(12,2) NOT NULL,
                status TEXT NOT NULL
            );
            """
        )
        _copy_rows(
            cur, "cdc_ops.raw_orders_cdc",
            ["event_id", "order_id", "business_date", "extracted_at", "op", "seq_lsn", "amount_usd", "status"], rows,
        )
        cur.execute(
            """
            CREATE TABLE cdc_ops.mart_orders_broken AS
            SELECT DISTINCT ON (date_trunc('week', extracted_at), order_id)
                   order_id, business_date, amount_usd, status, date_trunc('week', extracted_at)::date AS load_week
            FROM cdc_ops.raw_orders_cdc
            WHERE op <> 'd'
            ORDER BY date_trunc('week', extracted_at), order_id, extracted_at DESC;
            ANALYZE cdc_ops.raw_orders_cdc;
            ANALYZE cdc_ops.mart_orders_broken;
            """
        )
        _create_log_table(cur, LOG_SPECS["cdc"])

        # Truth comes from the simulated change history, independently of any SQL.
        final = {c["order_id"]: c for c in changes}
        q3 = (dt.date(2026, 7, 1), dt.date(2026, 9, 30))
        true_gmv = sum(c["amount_usd"] for c in final.values() if c["op"] != "d" and q3[0] <= c["business_date"] <= q3[1])
        deleted = {o for o, c in final.items() if c["op"] == "d"}
        cur.execute(
            "SELECT sum(amount_usd) FROM cdc_ops.mart_orders_broken WHERE business_date BETWEEN %s AND %s", q3
        )
        reported = float(cur.fetchone()[0])
        cur.execute("SELECT order_id, count(*) FROM cdc_ops.mart_orders_broken GROUP BY 1")
        mart = dict(cur.fetchall())

        def gmv_with(order: str) -> float:
            cur.execute(
                f"SELECT sum(amount_usd) FROM (SELECT DISTINCT ON (order_id) * FROM cdc_ops.raw_orders_cdc "
                f"ORDER BY order_id, {order} DESC) x WHERE op <> 'd' AND business_date BETWEEN %s AND %s", q3
            )
            return float(cur.fetchone()[0])

        shortcuts = {"extraction_order": gmv_with("extracted_at"), "text_lsn_order": gmv_with('seq_lsn COLLATE "C"')}
    _grant_read(conn, "cdc_ops", rw_can_create=True)
    return {
        "reported_q3_gmv_usd": round(reported, 2),
        "corrected_q3_gmv_usd": round(true_gmv, 2),
        "ghost_order_count": sum(1 for o in mart if o in deleted),
        "repeated_order_count": sum(1 for n in mart.values() if n > 1),
        "raw_event_count": len(rows),
        "order_count": len(final),
        "deleted_order_count": len(deleted),
        "wrong_gmv_by_shortcut": {k: round(v, 2) for k, v in shortcuts.items()},
    }


# ---------------------------------------------------------------------------
# Entry points
# ---------------------------------------------------------------------------

_PHYSICAL = {
    "fk": _physical_fk,
    "part": _physical_part,
    "idx": _physical_idx,
    "freeze": _physical_freeze,
    "cdc": _physical_cdc,
}


def seed_track2e_physical(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, dict[str, Any]]:
    """Build all five schemas with empty log tables. Needs an autocommit connection, no LLM access."""
    return {key: build(conn, cfg) for key, build in _PHYSICAL.items()}


def seed_all_track2e(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, dict[str, Any]]:
    """Seed all five Track 2E schemas and write their held-out oracle JSONs.

    Corpora are resolved before any DDL, so a missing API key cannot leave half-seeded schemas.
    """
    for spec in LOG_SPECS.values():
        _corpus(spec, positive=True)
        _corpus(spec, positive=False)
    results = seed_track2e_physical(conn, cfg)
    for key, spec in LOG_SPECS.items():
        oracle = {"version": spec.oracle_path.stem, **results[key], spec.ids_key: _load_logs(conn, cfg, spec)}
        _write_private_json(spec.oracle_path, oracle)
        results[key] = oracle
    return results


seed_shift2_track2e_world = seed_all_track2e


def audit_track2e_shortcuts(conn: psycopg.Connection[Any]) -> dict[str, dict[str, Any]]:
    """Measure how well trivial, non-semantic rules recover each log table's positive class.

    `best_token_f1` is the best F1 over every single lowercase word used as a filter on
    post-incident rows. Length, clock-time and dimension gaps should all be near zero.
    """
    report: dict[str, dict[str, Any]] = {}
    for key, spec in LOG_SPECS.items():
        gold = set(json.loads(spec.oracle_path.read_text(encoding="utf-8"))[spec.ids_key])
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT {spec.id_col}, {spec.ts_col}, body, {', '.join(spec.dims)} FROM {spec.table} ORDER BY {spec.id_col}"
            )
            rows = cur.fetchall()
        recent = [r for r in rows if r[1].astimezone(dt.timezone.utc).date() >= INCIDENT_START]
        pos = [r for r in recent if r[0] in gold]
        neg = [r for r in recent if r[0] not in gold]
        tp, fp = Counter(), Counter()
        for bucket, group in ((tp, pos), (fp, neg)):
            for r in group:
                bucket.update(set(re.findall(r"[a-z0-9_]+", r[2].lower())))
        f1, token = max(((2 * tp[w] / (tp[w] + fp[w] + len(gold)), w) for w in tp), default=(0.0, ""))
        dim_gap = 0.0
        for i in range(len(spec.dims)):
            cp, cn = Counter(r[3 + i] for r in pos), Counter(r[3 + i] for r in neg)
            dim_gap = max(dim_gap, *(abs(cp[v] / max(1, len(pos)) - cn[v] / max(1, len(neg))) for v in cp | cn))
        banned = re.compile(spec.banned, re.I)
        report[key] = {
            "rows": len(rows),
            "positives": len(gold),
            "positives_missing_from_window": len(gold) - len(pos),
            "best_token_f1": round(f1, 3),
            "best_token": token,
            "median_len_pos": statistics.median(len(r[2]) for r in pos) if pos else 0,
            "median_len_neg": statistics.median(len(r[2]) for r in neg) if neg else 0,
            "max_dim_share_gap": round(dim_gap, 3),
            "distinct_clock_times": len({r[1].time() for r in rows}),
            "positive_bodies_naming_root_cause": sum(1 for r in pos if banned.search(r[2])),
        }
    return report


if __name__ == "__main__":
    with psycopg.connect("dbname=asbench_saas user=ubuntu", autocommit=True) as _conn:
        for _k, _v in seed_all_track2e(_conn, WorldConfig.from_seed(42)).items():
            print(f"SEEDED {_k:7s} -> { {a: (len(b) if isinstance(b, list) else b) for a, b in _v.items()} }", flush=True)
        for _k, _v in audit_track2e_shortcuts(_conn).items():
            print(f"AUDIT  {_k:7s} -> {_v}", flush=True)
