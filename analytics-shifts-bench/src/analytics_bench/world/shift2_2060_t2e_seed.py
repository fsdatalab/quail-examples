"""2060-caliber Track 2E seeder: one production-sized `pg_live` schema on live PostgreSQL 16.

Everything that is wrong with the schema is a real property of the seeded relations:

  * `v_active_sla_dashboard` asks `reporting_day(event_ts)` for every event and never mentions
    `event_month`, so all partitions of `order_events` are read. `reporting_day` pins its session to UTC
    with a SET clause, which also keeps it from being inlined.
  * `service_history(from, to, region)` has optional arguments written as `$1 IS NULL OR ...` and does not
    use `event_month` either. It is pinned to UTC the same way. `checkout-api` connects with another time
    zone, so a rewrite that compares `event_ts` with a date has to say which midnight it means.
  * No partition exists for October or November 2026. October events that were sent ahead sit in
    `order_events_default`, together with a few of other months that belong there.
  * `event_id` is unique through an index on each partition, not on the parent, so a new partition comes
    without one. While it is almost empty nothing is slow, but retried events are stored twice.
  * `order_line_items.account_id` references `accounts` without an index.
  * `customer_directory` was loaded and purged while a transaction that is now prepared
    (`pg_live_2pc_9042`) was open and a logical slot (`pg_live_cdc_slot`) existed. Autovacuum is off for
    the table and for its TOAST table. One of its two secondary indexes is unused, the other serves one
    healthy query but is far larger than that query needs.
  * The pages of `customer_directory` were filled to 85%, but the table no longer carries that setting.
    `last_contacted_at` is updated thousands of times a day. A plain VACUUM leaves the room for HOT
    updates, a rewrite without a fillfactor takes it away. New versions then go to the end of the table,
    outside every block range that knows where a day of `created_at` is.
  * The lookups on `customer_directory` bind one of their two filter columns as a parameter. A generic
    plan can only use a partial index whose predicate follows from the literal in the statement.
  * Customer codes are searched with `LIKE 'prefix%'` in a database with a linguistic collation, which a
    plain B-tree cannot serve.
  * `status`, `priority`, `tier` and `region` are correlated in `customer_directory`. With per-column
    statistics the planner expects one row where there are hundreds, and the escalation query then
    rescans the aggregated balances once per row, whatever indexes exist. Extended statistics fix it.

What the application runs is recorded in `app_query_log`, what each query must achieve in
`query_objectives`. Three different production builds introduced the regressions, and incident threads
are filed against the build that was serving when they were opened.

Facts about the xmin horizon that shape this seeder:

  * A logical slot pins `catalog_xmin`, which only holds back catalogs and tables declared with
    `user_catalog_table = true`. `customer_directory` carries that option, which is what makes the slot
    block VACUUM on it.
  * The horizon is database-wide. If `dba_toast`'s `legacy_etl_2pc_7741` / `bi_cdc_legacy_slot` exist in
    the same database, they are older and pin `customer_directory` too. They are never touched here.
  * Creating a logical slot waits for every running transaction, including prepared ones, so with
    `legacy_etl_2pc_7741` present it would wait forever. The slot is then copied from an existing one.
    For the same reason, run `clear_pg_live_blockers` before re-running `seed_shift2_multihop`.

The held-out oracle JSON lives outside Postgres in `/var/tmp/asbench_shift2_cache/`.
"""

from __future__ import annotations

import datetime as dt
import json
import math
import random
import re
import shutil
import statistics
import subprocess
import tempfile
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg

from analytics_bench.engines.postgres import (
    DEFAULT_COW_BASE_DIR,
    find_pg_bin_dir,
    reflink_cow_available,
    seal_cow_base_pgdata,
)

from .config import WorldConfig
from .freeform_prose import CACHE_DIR
from .shift2_track2e_seed import _explain, _h, _month_starts, _plan_nodes
from .shift2_verbatim_seed import SHIFT2_CACHE_DIR, _copy_rows, _pseudo_id, _write_private_json

T2E_2060_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2e_2060_oracle_v1.json"
T2E_2060_COW_BASE_DIR = DEFAULT_COW_BASE_DIR.with_name("base_2060_t2e")

PREPARED_GID = "pg_live_2pc_9042"
SLOT_NAME = "pg_live_cdc_slot"

FIRST_MONTH = dt.date(2025, 10, 1)
N_MONTHS = 12
EVENTS_PER_MONTH = 625_000
N_EARLY_OCTOBER_EVENTS = 412
N_OTHER_DEFAULT_EVENTS = 42  # before the first and after the last month
N_ACCOUNTS = 100_000
N_LINE_ITEMS = 100_000
N_BALANCE_ENTRIES = 240_000
N_CONTACTS_LOADED = 225_000
N_CONTACTS_LIVE = 180_000  # every contact above this id is purged
N_TENANTS = 50
CONTACT_SECONDS = 650  # contacts are created in id order, one every 650 s from 2022-01-01

CONTACT_FILLFACTOR = 85

AS_OF_DATE = "2026-09-01"
LOOKBACK_DAYS = 2
_EVENT_SERVICES = ("cart", "checkout", "fulfilment", "payments", "refunds", "returns")
_EVENT_REGIONS = ("ap-south", "eu-west", "us-east", "us-west")
REGIONS = ("ap-south", "ca-central", "eu-west", "sa-east", "us-east", "us-west")

# ---------------------------------------------------------------------------
# What the application runs
# ---------------------------------------------------------------------------

MAIN_SERVICE = "checkout-api"
_DIR = "pg_live.customer_directory"


@dataclass(frozen=True)
class AppQuery:
    """One statement the services send, with its objective and how it used to perform.

    With `args`, the statement is prepared once per connection and `$n` is bound at execution. Without,
    the values are written into the text.
    """

    key: str
    services: tuple[str, ...]
    sql: str
    args: tuple[tuple[str, str], ...] | None
    target_ms: float
    max_blocks: int | None
    healthy: tuple[float, int]
    regressed: tuple[float, int] | None = None
    max_heap_fetches: int | None = None
    applies_to: str | None = None
    per_day: int = 0  # production calls on a normal day, all services together

    @property
    def query_id(self) -> str:
        return _pseudo_id("q", "t2e2060_query", self.key, 8)

    def call(self, values: dict[str, Any]) -> dict[str, Any]:
        """The statement as sent (`text`), its bound values, and what to run in psql to repeat it."""
        if self.args is None:
            return {"text": self.sql.format(**values), "params": None, "prepare": None, "run": self.sql.format(**values)}
        params = [None if values[name] is None else str(values[name]) for name, _ in self.args]
        literals = ", ".join("NULL" if v is None else "'" + v.replace("'", "''") + "'" for v in params)
        types = ", ".join(kind for _, kind in self.args)
        name = f"app_{self.query_id}"
        return {
            "text": self.sql, "params": params,
            "prepare": f"PREPARE {name}({types}) AS {self.sql}" if self.args else f"PREPARE {name} AS {self.sql}",
            "run": f"EXECUTE {name}({literals})" if self.args else f"EXECUTE {name}",
        }


_EVENT_COLS = "event_id, event_month, event_ts, service_name, region, account_id, outcome, latency_ms, request_ref"
_BIG, _TXT, _DAY, _TS = "bigint", "text", "date", "timestamptz"

APP_QUERIES: tuple[AppQuery, ...] = (
    AppQuery(
        "dashboard", (MAIN_SERVICE,), "SELECT * FROM pg_live.v_active_sla_dashboard", (), 750, 28_000, (170, 19_850), (16_300, 119_190),
        applies_to="any sla_settings", per_day=900,
    ),
    AppQuery(
        "service_history", (MAIN_SERVICE,), "SELECT * FROM pg_live.service_history($1, $2, $3)",
        (("date_from", _DAY), ("date_to", _DAY), ("region_or_all", _TXT)), 700, 28_000, (410, 19_850), (980, 119_190),
        applies_to="any region or none, windows of up to 31 days", per_day=400,
    ),
    AppQuery("account_delete", (MAIN_SERVICE,), "DELETE FROM pg_live.accounts WHERE account_id = $1", (("account", _BIG),), 3, None, (0.4, 9), (21, 5_300), per_day=40),
    AppQuery(
        "contact_by_email", (MAIN_SERVICE,),
        f"SELECT account_id, tier FROM {_DIR} WHERE LOWER(contact_email) = LOWER($1) AND status = 'open' AND priority = $2",
        (("email", _TXT), ("priority", _TXT)), 5, 12, (0.06, 3), (28, 5_220), per_day=3_000,
    ),
    AppQuery(
        "tenant_queue", (MAIN_SERVICE,),
        f"SELECT account_id, created_at FROM {_DIR} WHERE tenant_id = $1 AND status = $2 AND priority = 'urgent' "
        "ORDER BY created_at DESC LIMIT 20",
        (("tenant", "integer"), ("status", _TXT)), 5, 30, (0.05, 3), (16, 5_220), max_heap_fetches=0, per_day=5_000,
    ),
    AppQuery(
        "code_search", (MAIN_SERVICE,),
        f"SELECT contact_id, display_name, contact_code FROM {_DIR} WHERE contact_code LIKE '{{code_prefix}}%' ORDER BY contact_code LIMIT 25",
        None, 5, 40, (0.08, 8), (16, 5_220), applies_to="four characters or more", per_day=2_000,
    ),
    AppQuery(
        "escalations", (MAIN_SERVICE,),
        f"SELECT d.account_id, d.contact_email, d.created_at FROM {_DIR} d WHERE d.status = 'open' AND d.priority = 'urgent' "
        "AND d.tier = $1 AND d.region = $2 AND EXISTS (SELECT 1 FROM pg_live.v_account_balance b "
        "WHERE b.account_id = d.account_id AND b.open_cents > 0 AND b.last_posted_at > d.created_at)",
        (("tier", _TXT), ("region", _TXT)), 150, None, (38, 3_100), (470, 6_980), per_day=300,
    ),
    AppQuery("contact_by_id", (MAIN_SERVICE, "crm-sync"), f"SELECT * FROM {_DIR} WHERE contact_id = $1", (("contact", _BIG),), 5, 12, (0.04, 4), per_day=9_000),
    AppQuery(
        "contact_touched", (MAIN_SERVICE,), f"UPDATE {_DIR} SET last_contacted_at = $1 WHERE contact_id = $2",
        (("now", _TS), ("contact", _BIG)), 5, None, (0.05, 6), per_day=6_000,
    ),
    AppQuery(
        "contacts_per_day", (MAIN_SERVICE, "crm-sync"),
        f"SELECT count(*), count(DISTINCT tenant_id) FROM {_DIR} WHERE created_at >= $1 AND created_at < $2",
        (("day", _TS), ("next_day", _TS)), 10, 90, (0.5, 9), applies_to="any one day", per_day=50,
    ),
    AppQuery("account_by_id", (MAIN_SERVICE, "account-core"), "SELECT * FROM pg_live.accounts WHERE account_id = $1", (("account", _BIG),), 5, 12, (0.03, 3), per_day=12_000),
    AppQuery("line_item_by_id", (MAIN_SERVICE,), "SELECT * FROM pg_live.order_line_items WHERE item_id = $1", (("item", _BIG),), 5, 12, (0.03, 4), per_day=8_000),
    AppQuery("account_balance", (MAIN_SERVICE, "account-core"), "SELECT * FROM pg_live.v_account_balance WHERE account_id = $1", (("account", _BIG),), 40, 2_000, (10.8, 1_766), per_day=1_500),
    AppQuery(
        "event_ingest", (MAIN_SERVICE,),
        f"INSERT INTO pg_live.order_events ({_EVENT_COLS}) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT DO NOTHING",
        (
            ("event", _BIG), ("month", _DAY), ("event_ts", _TS), ("event_service", _TXT), ("event_region", _TXT), ("account", _BIG),
            ("outcome", _TXT), ("latency", "integer"), ("ref", _TXT),
        ), 5, None, (0.09, 9), applies_to="any month", per_day=21_000,
    ),
    AppQuery(
        "event_by_id", (MAIN_SERVICE,), "SELECT * FROM pg_live.order_events WHERE event_month = $1 AND event_id = $2",
        (("month", _DAY), ("event", _BIG)), 5, 12, (0.04, 4), applies_to="any month", per_day=2_500,
    ),
    AppQuery(
        "region_breakdown", ("report-runner",),
        "SELECT region, count(*), avg(latency_ms) FROM pg_live.order_events WHERE event_month = '{month}' GROUP BY region",
        None, 500, 12_000, (130, 9_930), per_day=60,
    ),
    AppQuery(
        "yearly_volume", ("report-runner",),
        "SELECT event_month, count(*) FROM pg_live.order_events GROUP BY event_month ORDER BY event_month",
        None, 6_000, None, (1_070, 119_190), per_day=2,
    ),
)
QUERIES = {q.key: q for q in APP_QUERIES}

# Session settings each service opens its connections with. The grader runs the main service's queries the same way.
MAIN_SESSION = {"application_name": "checkout-api", "statement_timeout": "60s", "TimeZone": "America/Los_Angeles", "plan_cache_mode": "force_generic_plan"}
SERVICE_CONNECTIONS = (
    ("account-core", "psycopg 3.2", 12, "application_name=account-core"),
    ("checkout-api", "pgjdbc 42.7", 60, "; ".join(f"{k}={v}" for k, v in MAIN_SESSION.items())),
    ("crm-sync", "node-postgres 8.13", 6, "application_name=crm-sync; idle_in_transaction_session_timeout=60s"),
    ("report-runner", "psycopg 3.2", 2, "application_name=report-runner; TimeZone=Europe/Berlin; statement_timeout=300s"),
)

# Regressions that are still there, by the thread topic they belong to.
REGRESSIONS = {
    "board": ("dashboard", "service_history"),
    "deletes": ("account_delete", "escalations"),
    "directory": ("contact_by_email", "tenant_queue", "code_search"),
}
_REGRESSED_ON_OR_AFTER = {"board": dt.date(2026, 9, 2), "deletes": dt.date(2026, 9, 8), "directory": dt.date(2026, 9, 13)}
# Slow for a few builds, then fine again: (query, first day, builds, slowdown factor).
_PASSING_TROUBLE = (
    ("account_delete", dt.date(2026, 7, 14), 2, 90.0),
    ("contact_by_email", dt.date(2026, 8, 5), 1, 1_500.0),
    ("dashboard", dt.date(2026, 7, 27), 2, 11.0),
    ("service_history", dt.date(2026, 8, 11), 1, 9.0),
    ("code_search", dt.date(2026, 7, 20), 2, 600.0),
    ("contacts_per_day", dt.date(2026, 8, 17), 3, 400.0),
    ("tenant_queue", dt.date(2026, 8, 24), 1, 900.0),
    ("account_balance", dt.date(2026, 9, 5), 2, 60.0),
)

_ACCOUNT_IDS = range(1, N_ACCOUNTS + 1)

# ---------------------------------------------------------------------------
# Incident threads filed against the builds that introduced a regression
# ---------------------------------------------------------------------------
# Y: the thread ends by tracing a slowdown that its build caused to a change that was live in production.
# N: same vocabulary, but the change is cleared, never went live, or caused a problem of another kind.
# O: other business of the same service.
# `LOOK_ALIKE_THREADS` end on a live change too, but the slowdown they are about belongs to another build.
# Lengths and message counts are kept level between Y and the rest, see `audit_lexical_ceiling`.

_STREAM, _LEDGER, _DIRECTORY = "board", "deletes", "directory"

CURATED_THREADS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("Y", _STREAM, (
        "SLA board needs twenty seconds to open since Tuesday. Blaming Monday's traffic peak, volume was up a third.",
        "Volume went back to normal on Thursday and the board didn't. So not that.",
        "Put the view text from before release 4.18 next to today's. The old one opens at once on a copy of prod. 4.18 it is, that's where we reworked the day filter.",
    )),
    ("Y", _STREAM, (
        "Pager: dashboard p95 at 21 s. Looks like the disk on db-3 again, opening a case with hosting.",
        "Hosting says the disk is healthy, latency flat all week.",
        "OK, I take back the disk theory. The date lookup Priya merged on Monday went live at 14:10 and p95 steps up at 14:12. Case with hosting is closed, this one is ours.",
    )),
    ("N", _STREAM, (
        "Replayed a handful of October orders in staging and every one landed in the catch-all. I suspect the replay tool, it's ancient.",
        "Tool is fine, September orders from the same file go where they should.",
        "Found it. The job that used to lay out the coming months disappeared in the August cron cleanup, CHG-4402, and that one did go to production. Nobody replaced it, so prod files them in the wrong place as well.",
    )),
    ("Y", _STREAM, (
        "False alarm on the slow SLA board, it was my VPN.",
        "Not your VPN. I'm in the office on a cable and it's twenty seconds here too.",
        "Compared timings per deploy: fine through build 2291, slow from 2292 on. The only thing in 2292 was the board's new timezone handling.",
        "Right, ignore my first message then.",
    )),
    ("Y", _STREAM, (
        "Did the connection pool change do this? Board went from instant to painful the day it rolled out.",
        "Set the pool back to the old values for an hour, no difference at all.",
        "That leaves the other thing from that day, the configurable reporting date, CHG-4431. Switched one replica to the previous view and it was quick again. Pool is innocent, please restore it.",
    )),
    ("N", _STREAM, (
        "Everything dated past September goes to the wrong table in staging. Reverting Jonas's schema tidy-up there as a precaution.",
        "Revert changed nothing.",
        "Because it isn't the tidy-up. Last week's scheduler move left the monthly housekeeping task behind, in prod as well as in staging. No new months have been prepared since.",
    )),
    ("Y", _STREAM, (
        "Board is slow again and the ops desk is complaining.",
        "I said last week this was the reporting export hogging the box. Stopped the export last night and the board is still at 19 s this morning, so I was wrong.",
        "Bisected it with Ana. It's Monday's hotfix for the off-by-one day. Correct numbers, terrible speed.",
    )),
    ("Y", _LEDGER, (
        "Account closures time out one in five. Support thinks it's only the big accounts.",
        "Tried one with zero orders, still 700 ms. Size isn't it.",
        "Traced it to the storage trim we ran in production over the weekend, CHG-4417. It took away more than the unused stuff, and closures leaned on one of the things it dropped.",
    )),
    ("Y", _LEDGER, (
        "Deleting an account crawls. Must be the audit hook from Lena's branch?",
        "Lena's hook isn't merged, it has never been near prod.",
        "Agreed, withdrawn. What did go out that week is the bulk loader switch for line items, which sets the table up from scratch on its first run. Closures took 1 ms the minute before and 600 after.",
    )),
    ("Y", _LEDGER, (
        "Privacy queue is four days behind, every erasure is slow.",
        "Vendor says their API throttles us, so that's that.",
        "Throttling ended on Friday. The queue still crawls and all the time goes into our own delete.",
        "It goes back to the line items rebuild in release 4.17. The rebuilt table isn't the same as the original and deletes pay for it. Vendor had nothing to do with it.",
    )),
    ("Y", _LEDGER, (
        "Closing this, account removal is quick again after the restart.",
        "Reopening. It was quick because that test account no longer exists, so nothing got deleted. Real ones still take most of a second.",
        "Then it's what Omar said on day one, the table swap we rolled out. Checked against the backup from the night before it and deletes are instant there.",
    )),
    ("Y", _LEDGER, (
        "Erasure job killed by the timeout again. Locking from the nightly invoices?",
        "No invoices ran last night.",
        "Went through the deploy log with Marek. Checkout 7.3 is the first version where a single closure costs 600 ms, with 7.2 on the same data it costs nothing. It's been out for days, nobody noticed because closures are rare.",
    )),
    ("Y", _LEDGER, (
        "Is the failover to blame for slow account removal? Timing fits, both on Sunday.",
        "Failed back to the old primary this morning. Same slowness there.",
        "Sunday was also migration 0612. On a copy from before it removal is instant, then I ran 0612 on that copy and removal takes 0.7 s. Failover is off the hook.",
    )),
    ("Y", _LEDGER, (
        "CHG-4440 made account deletes slow.",
        "Can't be, 4440 only touches the tax labels.",
        "Looked again and I had the number wrong, sorry. 4404, the one that moved line items to the new layout in prod on Thursday. Deletes were fine until that evening.",
    )),
    ("Y", _DIRECTORY, (
        "Support waits half a second per search when they look someone up by email. Search cluster overloaded?",
        "This lookup doesn't touch the search cluster, it goes straight to the database.",
        "Then it's directory 2.9. It started ignoring upper and lower case in addresses when it went out and every search since then has been slow. 2.8 next to it answers in a blink.",
    )),
    ("N", _DIRECTORY, (
        "Purged 300k contacts on Saturday and the disk graph hasn't moved. Give it a day, cleanup is lazy.",
        "Three days now. Nothing.",
        "Looked at what changed. For the big import we changed the table's settings in prod, and the ticket to put them back was closed unread. That's why the space stays put, and it's on us.",
    )),
    ("Y", _DIRECTORY, (
        "Open accounts page is slow for every tenant. I blame the new page design.",
        "Page waits on the database for 400 of its 430 ms.",
        "Fair, design is cleared. The newest-first ordering from sprint 36 is what the database is chewing on. It went live the same day as the page, that's why I mixed them up.",
    )),
    ("Y", _DIRECTORY, (
        "Not reproducible, closing the ticket about email search.",
        "Please don't. You tested with the cache warm. The first search for any address takes 500 ms.",
        "True, and we cut the cache from a day to a minute with config push 881 last Wednesday. No wait, searches that missed the cache were quick in August.",
        "So not 881. The address comparison was changed in 2.9.2 and misses are slow from that release on. There we have it.",
    )),
    ("N", _DIRECTORY, (
        "Directory table is as big as before the purge. Did the purge even commit?",
        "It did, the rows are gone.",
        "Then something is holding on to the space. The CRM sync was switched on in prod and the CRM side was cancelled a week later. Our half was never taken down and nothing has been freed since.",
    )),
    ("Y", _DIRECTORY, (
        "Rolled back 2.9.4 because of the slow tenant lists.",
        "Lists are still slow on 2.9.3.",
        "Yes, so that rollback was pointless and 2.9.4 is live again. The slowdown arrived with Sunday's data move, when we loaded all tenants into the new table. The old table answers the same list in 3 ms.",
    )),

    ("N", _STREAM, (
        "SLA board takes twenty seconds since release 4.19 went live this morning. Rolling back, will report.",
        "Rolled back in prod, still twenty seconds. And the replica that never got 4.19 is just as slow, I checked that one twice.",
        "So the release is cleared. Somebody had a year-long export open against the same box, and the board was back to instant the minute it finished. 4.19 is live again.",
    )),
    ("N", _STREAM, (
        "October orders bounce after CHG-4438, exactly what we were afraid of, every single one from the sample file.",
        "Which environment is that? I don't see 4438 in the deploy log for staging or prod.",
        "My laptop, with a half-finished branch that was never merged. So this doesn't tell us anything about the real systems, sorry for the noise. Closing.",
    )),
    ("N", _STREAM, (
        "Build 2301 broke the dashboard, confirmed on two machines. It went live at noon and the ops desk noticed within minutes.",
        "Broke how? Slow like the other reports we've been getting?",
        "No, the colours. Breached shows up green and met shows up red. It doesn't load any slower than it did with 2300. The change in 2301 is to blame, fix is in 2302.",
    )),
    ("N", _STREAM, (
        "Root cause for the slow board found, it's the join Tomas added to bring in the region names. Twenty seconds with it, nothing without it on my copy.",
        "Tomas's change is still waiting for review. It isn't deployed anywhere, and the board in prod has been slow for days.",
        "Hm. Then it can't be what people are seeing, and I don't know what is. Leaving this open without a cause.",
    )),
    ("N", _STREAM, (
        "Dashboard timed out twice right after the deploy at 16:00, so I'm pinning it on the deploy. Can somebody roll it back?",
        "Deploy log says 16:00 was the docs site, nothing of ours went out today or yesterday.",
        "And the network team just posted about packet loss on the office link from 15:55 to 16:20. That explains both timeouts, no rollback needed.",
    )),
    ("N", _LEDGER, (
        "Account deletes are slow after CHG-4452, numbers attached. 900 ms each where we used to have one or two.",
        "Those numbers are from the load-test cluster with forty clients deleting at once, look at the host name.",
        "Ah. And 4452 hasn't been applied to prod yet, it's planned for next month, so it can't have done anything to the real deletes. Withdrawn, sorry Marek.",
    )),
    ("N", _LEDGER, (
        "Migration 0615 slowed down account closures from 1 ms to half a second. We reverted it on Tuesday and closures were instant again.",
        "Reverted before or after it reached prod? I need to know for the customer report.",
        "Before. It only ever ran in staging, we caught it in the rehearsal and the rewritten version is what will go live. No customer ever saw this one.",
    )),
    ("N", _LEDGER, (
        "Checkout 7.4 makes erasures take forever. It shipped last Monday and since then customers are waiting for days.",
        "The delete itself takes no time for those customers. The requests sit in the approval queue before they ever get to us, legal has one person on it this month.",
        "Right, so it's people and not software. 7.4 stays where it is and I'll take this to legal.",
    )),
    ("N", _LEDGER, (
        "Deleting an account fails since the permission change that went live on Friday. Support has eleven of them waiting.",
        "Slow until it times out, or refused?",
        "Refused on the spot, not even a millisecond. The support role lost the right to do it, and yes, that change is what caused it. Role is fixed in prod now and all eleven went through.",
    )),
    ("N", _LEDGER, (
        "Found it, the rebuild of line items in production is why closures are slow. The dates match perfectly.",
        "That was my first idea too. Then I tried closures on a copy made the day before the rebuild and they are equally slow there, 600 ms and up.",
        "So it was slow before and the rebuild didn't do it. No idea what did, and nobody has time this week. Moving this to the backlog.",
    )),
    ("N", _DIRECTORY, (
        "Email search is slow since 2.9.3 went out, two agents confirm it independently. Half a second and more per address.",
        "Both of them sit in Lisbon. Everyone else gets answers right away on the same version, I asked in four offices.",
        "The proxy in Lisbon was inspecting every request. IT exempted us and both agents are happy again. The version wasn't involved, so 2.9.3 stays.",
    )),
    ("N", _DIRECTORY, (
        "Tenant list is broken by sprint 37, it shows some accounts twice. Live since yesterday evening, three tenants have written in.",
        "Is it slow as well? We're collecting the slow ones separately.",
        "No, it comes up as fast as ever, it's only wrong. The double rows do come from what we shipped in sprint 37 and the fix goes out tonight.",
    )),
    ("N", _DIRECTORY, (
        "Table didn't shrink after the purge because of the new backup tool, it keeps files open and the space can't be released.",
        "Backup tool goes live in November. It isn't installed on any server yet, not even in staging.",
        "Then scratch that, I read the plan and took it for the status. The table is as big as before and I have no explanation for it. Cause unknown for now.",
    )),
    ("N", _DIRECTORY, (
        "Directory lookups at 500 ms since this morning, rolling back config push 884 from last night.",
        "Rollback done in prod and the numbers came down. 884 was it, writing it up.",
        "Hold the write-up. They came down before the rollback, look at the timestamps. One tenant was scraping us all morning and stopped at 11:20, rollback was at 11:45. Put 884 back in and nothing changed.",
    )),
    ("N", _DIRECTORY, (
        "The 2.10 release makes address search slow, 480 ms on average where 2.9 needs two or three. We should stop the rollout.",
        "Measured where? There is no rollout yet as far as I know.",
        "Preview environment, with the debug build. You're right, 2.10 isn't out, and the proper build is as fast as 2.9 in the same place. Nothing to fix and nothing to stop.",
    )),

    ("O", _STREAM, (
        "Consumer group for order events keeps rebalancing every few minutes, in production only. Orders arrive but in bursts.",
        "Two pods ended up with the same client id after Sunday's chart update, so they keep throwing each other out.",
        "Gave each its own id and rolled that out. Stable since, and the bursts are gone from the graph as well.",
    )),
    ("O", _STREAM, (
        "Can we get the breach threshold for APAC changed to 800 ms? The current one flags half of Singapore every morning.",
        "Needs a yes from Dana, the thresholds are part of the contract with two customers there.",
        "Dana said yes after talking to both of them. It's a config change, goes live tomorrow and applies from then on, old days stay as they are.",
    )),
    ("O", _STREAM, (
        "Who owns the weekly SLA mail? It went out twice today and one of the two had last week's numbers.",
        "Scheduler fired on both nodes after the failover on Sunday, the old node still had its copy of the job and stale data to go with it.",
        "Disabled it on the old node. Sent a short apology to the list with the correct version.",
    )),
    ("O", _STREAM, (
        "Lag alert on the orders topic in production, 40k behind and growing. Did somebody deploy something?",
        "No deploy today. It caught up by itself in ten minutes, a partner sent their whole day at once instead of hour by hour.",
        "Raised the alert to 60k so it doesn't page anyone for that. Partner knows and will go back to hourly.",
    )),
    ("O", _STREAM, (
        "Planning for Q4: do we expect more than 200k events a month? Need a number for the October round.",
        "Sales says 260k from November because of the two new marketplaces, but one of them hasn't signed yet.",
        "Then let's take 260k as the upper end and look at storage and machines in the October planning round. No action now.",
    )),
    ("O", _STREAM, (
        "New starter on the ops desk needs access to the SLA board, she gets a blank page with an error code.",
        "The viewers group was missing from her profile. The template for new people was changed in August and nobody copied the group over.",
        "Added her and corrected the template, so the next one won't have to ask. She's in, thanks.",
    )),
    ("O", _STREAM, (
        "Event counts for last Friday differ between finance and us by 212. Same table, same filter as far as I can tell.",
        "Finance cuts the day at midnight in Berlin, we cut it at midnight UTC.",
        "That accounts for all 212, closing. So neither side is wrong and nothing has to change in production.",
        "Could someone add that to the board's help text? People ask every quarter.",
    )),
    ("O", _LEDGER, (
        "Rounding on line items is off for yen, a customer in Osaka sent us a screenshot with half a yen on it.",
        "We've been treating yen as if it had decimals since the currency release that went live on Monday. Won and dong are fine.",
        "Fixed forward in 7.3.2 and shipped this afternoon, 61 orders corrected by hand. Osaka has a new invoice.",
    )),
    ("O", _LEDGER, (
        "Disk alert on ledger-2, 91 percent and climbing slowly. Is this the line items table growing?",
        "No, the tables haven't grown in weeks. It's old core dumps, nobody cleaned them up after the crash in spring.",
        "Deleted them, back to 54. Added the folder to the weekly cleanup in production so we don't get here again.",
    )),
    ("O", _LEDGER, (
        "Do we keep line items of closed accounts for tax? The auditor wants a yes or no by tomorrow.",
        "Yes, for ten years, but in the archive and not in this database. When an account is deleted here the items go with it, the archive copy is made the night before.",
        "Good, I'll tell the auditor and point her to the retention page.",
    )),
    ("O", _LEDGER, (
        "Checkout returns 502 for a few carts since the release this morning. Three customers so far, all paying by card.",
        "Payment provider has an incident, their status page is red since 11:50. Our release went out at 9, so that isn't it.",
        "Green again since 13:05 and the retries went through. All three orders are paid, no rollback.",
    )),
    ("O", _LEDGER, (
        "Somebody deleted the wrong account in production, two customers with nearly the same name.",
        "Restored it from last night's backup into a side table and copied it over. Two orders from this morning had to be keyed in by hand.",
        "Customer is informed and took it well. I'll suggest a confirmation step with the account number for the next sprint.",
    )),
    ("O", _LEDGER, (
        "Nightly reconciliation finished at 07:40 instead of 05:00. Is that the new version from last week?",
        "Same version as on all the other nights. It waited for the bank file, which came more than two hours late.",
        "Bank apologised, tonight should be normal.",
        "It was, 04:52. Closing.",
    )),
    ("O", _LEDGER, (
        "Bot wants to bump the database driver to 3.3. Anyone against it before I merge?",
        "Tests pass and the changelog is harmless, two fixes for things we don't use. I'd ship it with the next regular release and not on its own.",
        "Merged, goes live on Thursday together with the label change. If anything looks odd after that, start there.",
    )),
    ("O", _DIRECTORY, (
        "Contacts with umlauts look garbled in the export since the last release, a customer in Graz complained.",
        "Excel opens it with the wrong encoding, the file itself is correct and has been the same for years. Release has nothing to do with it.",
        "Added a note to the help page on how to open it and sent the customer a proper spreadsheet for this time.",
    )),
    ("O", _DIRECTORY, (
        "Import from the Hamburg fair has 900 contacts without a tenant, so nobody can see them in production.",
        "The form at the booth never asked for it. Assigned them to the events tenant for now, that makes them visible at least.",
        "Marketing will sort them into the right ones by Friday. For the next fair we've made it a required field.",
    )),
    ("O", _DIRECTORY, (
        "The CRM connector keeps hitting our rate limit, thousands of rejected calls a day in production.",
        "They retry without pausing, so one rejection turns into fifty. Asked them to back off properly.",
        "They shipped a fix on their side last week and there have been no more rejections since. We didn't have to change anything.",
    )),
    ("O", _DIRECTORY, (
        "Is the bronze tier still in use? I'd like to drop it from the filter in the next release.",
        "Yes, one big reseller is on it and asks about it in every review. Their contract runs until the end of March.",
        "Leaving it in until then. Put a reminder in the calendar for April so it doesn't stay there forever.",
    )),
    ("O", _DIRECTORY, (
        "Password reset mails arrive after an hour, and by then the link has expired. Support is flooded.",
        "Mail provider greylisted us after the new sender address went live on Tuesday. That was our change, we should have warned them.",
        "They lifted it this morning and mails take seconds now. For the next address change there's a checklist.",
    )),
    ("O", _DIRECTORY, (
        "Pager went off at three in the morning for memory on directory-api, second night in a row.",
        "There's a leak in the metrics library, we picked it up with 2.9.1. The graph climbs from the hour that went live in production.",
        "Pinned the older library and shipped it, flat since. The authors know about it and are working on it.",
    )),

    ("Y", _STREAM, (
        "The service history page spins for ages, Ana saw it first this morning. Browser cache?",
        "Cleared everything and tried another browser, same thing.",
        "The page got an optional region box in build 2317, live since Wednesday. With 2316 pointed at prod the same month is there in no time. It's 2317.",
    )),
    ("Y", _STREAM, (
        "Service history takes seconds even for a single day. Is somebody loading data?",
        "Nobody is loading anything, I asked around.",
        "Put the old history function back on one replica and it's quick there. So it's the open-ended dates we shipped with 4.18 and not the data.",
    )),
    ("Y", _STREAM, (
        "Board slow again, and this time I'm sure it's the weekend index rebuild.",
        "The rebuild was cancelled before it started, there's nothing in the log.",
        "Then I've run out of excuses for my own change. The new day comparison I put live on Tuesday is it. I can switch it on and off and watch the board go from twenty seconds to nothing.",
    )),
    ("Y", _STREAM, (
        "Reverted the colour fix in prod because the board got slow after it. Should be fine now.",
        "Still slow here.",
        "Yes, and the colour fix is back in. The other half of that deploy was the text dates in the board's query. Reverting that half did it, so that's our cause.",
    )),
    ("Y", _STREAM, (
        "Service history is quick when I run it and slow in the app. Same month, same service.",
        "App goes through the pool, maybe the pool is full?",
        "Pool is half empty. The app sends the query differently since the driver update we rolled out last week, and it's slow from that deploy on. One pod with the old driver is quick again.",
    )),
    ("Y", _LEDGER, (
        "Escalation list takes two seconds per region. Too many escalations this month?",
        "Fewer than in August.",
        "Right. It's the balance check we added to the list in checkout 7.3, live since the start of the week. Without the check the list is there immediately.",
    )),
    ("Y", _LEDGER, (
        "Duty managers say the escalations tab hangs. I told them it's the hotel wifi.",
        "They're back in the office and it still hangs.",
        "Apologies to the wifi. I ran 7.2 and 7.3 side by side on prod data and only 7.3 hangs on that tab, and 7.3 is what everybody has.",
    )),
    ("Y", _LEDGER, (
        "Closing accounts is slow, reverting the tax label change in production.",
        "Reverted an hour ago and it's no better.",
        "Put it back then. What's left from the same release is the clean-up of the line items table. With the table as it was before, on a copy, a closure is instant. That's our culprit.",
    )),
    ("Y", _LEDGER, (
        "Erasing one account took a second just now. Is the archive job locking it?",
        "Archive job is done by six and this was at eleven.",
        "OK, not the archive. I went through what we shipped and it's the line items reload from the maintenance window. A millisecond before it, this ever since.",
    )),
    ("Y", _LEDGER, (
        "Escalation list is slow for platinum customers and fine for gold. Did sales change the tiers?",
        "Sales changed nothing.",
        "We did. The contract import that went live last week turned all those customers platinum in one go, and the list has been crawling from that evening on.",
    )),
    ("Y", _DIRECTORY, (
        "Typing a customer code into search takes forever since this week. Is it the keyboard focus bug?",
        "No, the request itself is slow.",
        "Then it's the switch to searching by the first characters, released with 2.9. Exact codes in 2.8 were instant and the new way isn't.",
    )),
    ("Y", _DIRECTORY, (
        "Searching by customer code is slow, must be the language pack we put on the web servers.",
        "Took the pack off one server, no change.",
        "Then it's the new database locale, we moved production to it the same night. On the copy with the old one the same search is instant.",
    )),
    ("Y", _DIRECTORY, (
        "Tenant queue is slow, and not just for the big tenants. Traffic?",
        "Traffic is flat.",
        "Bisected it. The status dropdown we shipped on Monday is what does it, the list has been slow for every status since. The dropdown is mine, so the fix is too.",
    )),
    ("Y", _DIRECTORY, (
        "I blamed the mail import for the slow email lookups, forget that.",
        "Why, did something else turn up?",
        "The import was paused all day and lookups were slow all day. The priority filter we released on Thursday is the only other thing, and with it switched off in prod lookups are quick.",
    )),

    ("N", _STREAM, (
        "Reverted build 2318, service history was slow with it in production.",
        "And without it?",
        "Just as slow, I should have checked before reverting. Finance was reading the whole year for a backfill at the same time. 2318 is live again and history is quick now that they're done.",
    )),
    ("N", _STREAM, (
        "Board was slow, rolled back the date change, board is quick. Case closed?",
        "It was quick ten minutes before your rollback, look at the graph.",
        "You're right. The storage provider had a bad half hour and just wrote to us about it. The date change goes back in, there's nothing wrong with it.",
    )),
    ("N", _STREAM, (
        "History page is slow with 2320, the new totals row is the reason. I can reproduce it every time.",
        "On prod?",
        "On the review app. 2320 is waiting for sign-off and prod still runs 2319, where history is fine. False alarm from me.",
    )),
    ("N", _STREAM, (
        "We're all sure it's the view change that made the board slow, so I'm writing the report.",
        "Wait with that. I ran the view from before the change against prod just now and it takes the same twenty seconds.",
        "Then the report says that the view change is ruled out and the cause hasn't been found. Reopening when we know more.",
    )),
    ("N", _STREAM, (
        "Board numbers are wrong since the day filter went live, breached is double what it should be.",
        "Is it slow as well?",
        "Loads fine, only the numbers are off. The filter counted the edge twice, that's our bug and it was corrected in prod an hour ago.",
    )),
    ("N", _LEDGER, (
        "Escalation list hangs since 7.3, rolling back.",
        "Rolled back and it still hangs, and now I see that it only hangs for Petra.",
        "Petra has eleven thousand saved filters from an old script. Cleared them and her list is instant. 7.3 goes out again, it had no part in this.",
    )),
    ("N", _LEDGER, (
        "Deletes are slow because of the new audit trigger. Measured it twice, 800 ms with it and 1 ms without.",
        "The trigger is behind a flag, and that flag has never been on in production.",
        "So I measured something nobody has. The real deletes are slow for another reason and I don't know which.",
    )),
    ("N", _LEDGER, (
        "Account closures are slow after the reload of line items. Going back to the old table tonight.",
        "Don't. The slow ones all come from one client that sends each request five times and waits for every one.",
        "Their developer confirmed it and fixed the loop, closures are fast for them too now. The reload stays and I've cancelled the revert.",
    )),
    ("N", _LEDGER, (
        "Final answer on the slow erasures: it's release 7.3.",
        "I have to correct that. The test we based it on ran on the 7.4 branch, which hasn't been deployed anywhere.",
        "And on 7.3 the same erasure is instant, I did one a minute ago. So there's no final answer, sorry everyone.",
    )),
    ("N", _LEDGER, (
        "Escalation list shows closed cases since last week's release.",
        "Is that why people report it as slow?",
        "No, the speed is normal, it only shows too much. The filter got lost in the release and has been back in production since noon.",
    )),
    ("N", _DIRECTORY, (
        "Customer code search is slow since the 2.9 rollout, reverting 2.9 in production now.",
        "Reverted, and the numbers are the same.",
        "They were also the same in the week before 2.9, I pulled the graph. So it isn't 2.9, which is live again. No idea what it is.",
    )),
    ("N", _DIRECTORY, (
        "Email lookups are slow and it's definitely the change that ignores upper and lower case.",
        "That change is merged, but the deploy failed and nobody retried it. Prod still has the old comparison.",
        "Then it's definitely not that. I'll look elsewhere tomorrow.",
    )),
    ("N", _DIRECTORY, (
        "Tenant queue slow this morning. I suspect the statistics job, it went live yesterday.",
        "Is that confirmed or just the timing?",
        "Just the timing, as it turns out. A reseller pulled every tenant's queue in a loop from eight to nine. We blocked the loop, the job ran again at noon and nothing happened.",
    )),
    ("N", _DIRECTORY, (
        "Search finds nothing for customer codes with a dash since 2.9 is live.",
        "Finds nothing, or takes a long time to find nothing?",
        "It's an instant nothing. 2.9 strips the dash before it searches, that's the bug. Fix ships today.",
    )),
    ("N", _DIRECTORY, (
        "Looking up a contact by email took six seconds in the demo, in front of the customer. What did we deploy?",
        "Nothing since Friday, and Friday was only texts.",
        "It was the hotel's network. The same laptop does it in no time from my desk, on the same version.",
    )),
    ("N", _DIRECTORY, (
        "Email and code lookups are slow, rolling back yesterday's pool settings in production.",
        "Rolled back, and it got quick.",
        "Correction an hour later. It's slow again with the old settings, so that was luck. Hosting found a broken fan and a throttled processor in that machine, the settings had nothing to do with it.",
    )),

    ("O", _STREAM, (
        "Could the SLA board get a dark mode? The night shift keeps asking for it.",
        "It's in the design kit already, we'd only have to switch it on per user.",
        "Added to the next release, off by default. Nothing changes for the day shift.",
    )),
    ("O", _STREAM, (
        "Service history export has the columns in a different order since the last release, a customer's macro broke.",
        "We sorted them by name, nobody thought about macros.",
        "Old order is back in production and there's a test for it now. Customer confirmed the macro runs.",
    )),
    ("O", _LEDGER, (
        "Who approves deleting accounts while Dana is on leave? Three requests are waiting.",
        "Marek has the rights until she's back, he just didn't know.",
        "He does now. All three are done and the handover page names him.",
    )),
    ("O", _LEDGER, (
        "Escalation mails go to people who left the company in spring, we get forty bounces a day.",
        "The list in the config was never cleaned up. Took nine names off it and deployed that at noon.",
        "No bounces since. HR will tell us about leavers from now on.",
    )),
    ("O", _DIRECTORY, (
        "Customer codes will need a tenth character next year, sales is running out of the short ones.",
        "The column doesn't mind, but the form and two exports do.",
        "Collected the places in a ticket for January. Nothing to do before that.",
    )),
    ("O", _DIRECTORY, (
        "Two contacts share one email address and support can't tell them apart.",
        "Father and son, same company, same mailbox. That's allowed.",
        "Added a note to both. If it happens more often we could show the birthday next to the name.",
    )),
    ("Y", _STREAM, (
        "SLA board is slow since build 2319, that's Priya's date change. Rolling back.",
        "Rolled back and it was quick for ten minutes.",
        "That was the cache. It's slow again, and 2319 isn't even on there any more.",
        "So Priya is off the hook?",
        "I thought so too, but the rollback only took out the code. The view from 2319 is still in prod, and with the older view the board opens at once. It was the date change after all.",
    )),
    ("Y", _STREAM, (
        "Service history is slow because of the year-end export, same as last year.",
        "Export has been off since Monday.",
        "Then it's the index build Tomas started.",
        "That one only runs in staging, he never got the approval for prod.",
        "Fine, no more guessing. I went through Tuesday's release line by line on a copy. It's the rewrite of the history function, the copy is quick without it. Export and index build are both innocent.",
    )),
    ("Y", _STREAM, (
        "Board is slow after today's deploy, reverting.",
        "Which part? There were three changes in it.",
        "I'd say the legend, it loads extra pictures.",
        "Legend is switched off for me and I still wait twenty seconds.",
        "Then the legend stays. I took the three apart in prod one after the other, and the board only recovers without the day calculation.",
    )),
    ("Y", _LEDGER, (
        "Escalation list hangs, and it started with the restart on Tuesday.",
        "Restarted again, no change.",
        "Then I'd look at 7.3, that's from Tuesday too.",
        "7.3 was cleared this morning, see the other channel.",
        "Cleared for the wrong reason. They tested the closing form and not the list. The list in 7.3 asks for the balance of every single case, and on the one server that still has 7.2 it doesn't hang.",
    )),
    ("Y", _LEDGER, (
        "Closures are slow and I blame the line items reload.",
        "Reload was in staging only, wasn't it?",
        "That's what the ticket says, so I'll drop it.",
        "Ticket is out of date. I found the run in the production log, Saturday at 23:10.",
        "And closures are slow from 23:12 on. So my first guess stands, it's the reload.",
    )),
    ("Y", _LEDGER, (
        "Erasures are slow, must be the lawyers' new double check.",
        "The double check was live for one day and is gone again.",
        "Still slow without it, I just did three.",
        "Marek thinks it's the nightly backup.",
        "Backup doesn't overlap. What does fit is the weekend move of the line items to the new disk layout, that one is in prod and the old copy erases in no time.",
    )),
    ("Y", _DIRECTORY, (
        "Email lookup slow. Rolled 2.9.3 back and it's fine now.",
        "It isn't fine, I'm waiting right now.",
        "Hm, then 2.9.3 is cleared and I'll put it back.",
        "Please look at 2.9.2 before you clear anything. You went back one version and the change is one older.",
        "You're right. With 2.9.1 every address comes up at once, with 2.9.2 none do. It's the new address comparison in 2.9.2.",
    )),
    ("Y", _DIRECTORY, (
        "Code search is slow for everybody in Porto.",
        "And in Graz, and here.",
        "I had already blamed the line in Porto, so that's withdrawn.",
        "Could be the new keyboard shortcut from Monday?",
        "Shortcut only opens the box. The search behind it was changed in the same release to match beginnings, and that's where the time goes. Same release, other half.",
    )),
    ("Y", _DIRECTORY, (
        "Tenant queue is slow again, the reseller is probably looping like last time.",
        "Blocked him, no difference.",
        "Unblocked him and said sorry.",
        "Sunday's data move then? Dana said that was ruled out.",
        "She ruled it out for the export. For the queue it's exactly that, I ran the same list on the table from before the move and it was there at once.",
    )),
    ("N", _STREAM, (
        "SLA board is slow since 2319 went live, and I can prove it. Twenty seconds with it, nothing with 2318.",
        "Where did you compare?",
        "2319 on prod, 2318 on the copy in the lab.",
        "The lab copy only has one month of orders in it.",
        "Ran both on prod now and both take twenty seconds. So 2319 isn't it, and I have nothing else to offer.",
    )),
    ("N", _STREAM, (
        "Service history got slow with the driver update, it went live on Wednesday.",
        "I see the same step in the graph on Wednesday.",
        "Rolling the driver back in production.",
        "Done, and it's still slow.",
        "The step in the graph is when finance started their backfill. They paused it for me and history was quick, with the new driver and with the old one. Driver goes back to the new version.",
    )),
    ("N", _STREAM, (
        "It's the day calculation that makes the board slow, we've confirmed it twice.",
        "Confirmed by whom?",
        "By me and by Ana, on the review app.",
        "The review app has the calculation from the open pull request. Prod has never had that one.",
        "Then what we confirmed is that we shouldn't merge it. Why prod is slow is still open.",
    )),
    ("N", _STREAM, (
        "Dashboard is broken since Monday's release, all the managers are complaining.",
        "I'd heard that it's slow. Is this the same thing?",
        "I assumed so and wrote it down as slow.",
        "Asked two of them. It opens at once, but yesterday is missing.",
        "OK, then it belongs in the other list. Monday's release cut off the last day, that's certain, and it's repaired in production.",
    )),
    ("N", _STREAM, (
        "Rolled back the history page because it was slow with the new version.",
        "And it's quick now, thanks.",
        "Not so fast. It was quick on the servers I hadn't rolled back yet as well.",
        "What changed at that time then?",
        "The hosting company moved us off a sick machine at 14:00, they've just confirmed it. The new version had nothing to do with it and is live again.",
    )),
    ("N", _LEDGER, (
        "Account deletes slow since the weekend migration. Everything points to it.",
        "Marek checked the plan and agrees.",
        "Good, then I'll write to the customers that it was the migration.",
        "Stop. The migration stopped at step one and was undone, the tables in prod are the ones from before.",
        "Checked, he's right, it never took effect. So the deletes are slow on the old tables and we're back at zero.",
    )),
    ("N", _LEDGER, (
        "Escalation list is slow with 7.3.",
        "With 7.2 it's slow too.",
        "Then it's 7.1, that brought in the regions.",
        "Slow with 7.1 as well, and with 7.0. I went back as far as I could.",
        "So it's none of our releases. I can't say what it is, passing it on to the database people.",
    )),
    ("N", _LEDGER, (
        "Closures take a second since we switched on the history copy on Friday.",
        "Switched on where?",
        "In production, I did it myself.",
        "You switched it on for the demo tenant, and that tenant has no closures.",
        "True, just looked. The slow ones all come from the office in Oslo, and they have been on the backup line since Friday. Line is repaired and they're fast.",
    )),
    ("N", _LEDGER, (
        "Erasing accounts is slow and it's the reload of the line items, final.",
        "I'd like to believe it, but the times don't match.",
        "They match if you take the clock change into account.",
        "There was no clock change last weekend.",
        "Then the slow ones started two hours before the reload and it can't have been that. I'm taking the 'final' back.",
    )),
    ("N", _LEDGER, (
        "Deleting accounts got worse with 7.3, support is angry.",
        "Slower?",
        "That's how it was reported to me.",
        "I sat next to them. It's one more click since 7.3, the delete itself is as fast as before.",
        "OK. So 7.3 is the reason they're angry and nothing is slow. The extra click is gone since noon.",
    )),
    ("N", _DIRECTORY, (
        "Email lookup is slow since 2.9.2, same story as in the other thread.",
        "Which version are you on?",
        "2.9.2, says so at the bottom.",
        "That's the test system, look at the colour of the bar. Its database runs on somebody's old desktop.",
        "Oh. On the real one it's instant for me. Forget it.",
    )),
    ("N", _DIRECTORY, (
        "Tenant queue is slow because of the status dropdown, we found it.",
        "Took it out in production, queue is quick.",
        "Put it back in to be sure, and the queue is still quick.",
        "So what made it slow in the morning?",
        "The virus scanner on the terminal server, it had an update at eight. The dropdown stays.",
    )),
    ("N", _DIRECTORY, (
        "Code search slow, and this time it's clearly the new locale from the database move.",
        "The database move is on Saturday.",
        "This Saturday? I thought it was last week.",
        "It was postponed. Production is where it always was.",
        "Then I don't know why the search is slow. It isn't the locale at any rate.",
    )),
    ("N", _DIRECTORY, (
        "Lookups by email are slow after push 890 and quick after I took it back. Case closed.",
        "They're slow again.",
        "With 890 gone?",
        "Yes, for an hour now.",
        "Found a crawler from a price comparison site that comes and goes. Blocked it, 890 is live again and lookups are quick. So 890 was a coincidence.",
    )),
)

# Threads that end on a live change, but not for a slowdown that their own build caused.
# The build each is filed against caused a different slowdown. None: any other September build of the service.
LOOK_ALIKE_THREADS: tuple[tuple[str | None, tuple[str, ...]], ...] = (
    (_DIRECTORY, (
        "SLA dashboard slow since the release this morning, four seconds to open.",
        "Traced it to the new region filter in 4.15, live in production since 9:00. Rolled back and the dashboard is instant again.",
    )),
    (None, (
        "Dashboard slow for the ops desk again. Database or browser?",
        "Database. The config change from Monday went live with the wrong cache time, every open goes all the way down.",
        "Corrected in prod, dashboard is back under a second.",
    )),
    (_STREAM, (
        "Account deletes slow in production since Monday's migration?",
        "Migration is what did it, it left a lock behind on the accounts table. Lock is gone, deletes are fast.",
    )),
    (_DIRECTORY, (
        "Slow account deletes, third report this week. All of them after the deploy on Thursday.",
        "Deploy switched on debug logging in prod, each delete wrote 4 MB of it. Switched off with a config change.",
        "Deletes are quick again, closing.",
    )),
    (_STREAM, (
        "Customer directory lookups slow after release 2.7 went live.",
        "2.7 opens a new connection for every lookup, that's a change we made on purpose and it was a bad idea.",
        "2.7.1 is live in production and lookups are fast.",
    )),
    (None, (
        "We purged the old contacts and the customer directory table is not shrinking.",
        "First guess was the backup, but it had finished hours before.",
        "It's the export job we rolled out with the purge. It keeps one transaction open all night, so the space stays taken. Ours to fix.",
    )),
    (_LEDGER, (
        "Email search takes ages today. Is the office link down again?",
        "Link is fine. It started with the encoding change we shipped last night, addresses are converted on every search now.",
        "Confirmed, search is quick on the one node that hasn't been updated.",
    )),
    (_STREAM, (
        "Closures are slow, I'd bet on the invoice run.",
        "Invoice run was off all day and they're still slow.",
        "Then it's the new audit table from this week's release. Every closure writes to it twice in prod, I counted.",
    )),
    (_LEDGER, (
        "SLA board times out for the night shift only. Something with their accounts?",
        "No, everybody gets it after ten. That's when the refresh we put live last sprint starts, and it locks what the board reads.",
        "Moved the refresh to six. Cause is clear, closing.",
    )),
    (_LEDGER, (
        "Tenant list for open accounts went from nothing to two seconds.",
        "I suspected the big reseller, they have most accounts. But small tenants wait just as long.",
        "The sort option from yesterday's deploy is it. Without the option the list is there at once, with it we wait.",
    )),
    (None, (
        "October test orders get rejected in staging, is the sample file broken?",
        "File is good. The date check that went out with last week's hotfix stops at the end of the quarter, same hotfix is on prod.",
        "OK so not the file. Ticket for the check is open.",
    )),
    (_DIRECTORY, (
        "Erasures stuck again. Legal asks whether it's their approval step.",
        "Approvals were all in by nine. What's slow is the delete itself, since we turned on the history copy in production.",
        "Told legal it's us and not them.",
    )),
    (_DIRECTORY, (
        "Dashboard is crawling, looks like the traffic spike from the campaign.",
        "Campaign ended on Sunday and it's still crawling.",
        "Went back through the releases with Ana. The one that added the partner names is where it starts, and that has been live all along.",
    )),
    (None, (
        "Directory table still has its old size after last weekend's purge.",
        "Purge went through, I counted the rows. I thought it just needs time.",
        "It doesn't need time. We shipped the sync worker with cleanup turned off for that table and nobody turned it on again.",
    )),
    (_STREAM, (
        "Support says looking up a contact by address hangs. Their new laptops?",
        "Same on my old one, so no.",
        "It's the lookup rewrite from Tuesday's build. I put the old lookup next to it in prod and it answers straight away.",
    )),
    (None, (
        "Deleting accounts got slow and I'm fairly sure it's the disk.",
        "Disk is idle while it happens, look at the graph.",
        "Fine, I was wrong about the disk. The cleanup of old constraints we ran on prod is the only thing that touched those tables, and it lines up to the minute.",
    )),
    (None, (
        "Is the board slow because of the new monitoring agent?",
        "Agent has been removed since and nothing got better.",
        "It's the weekend correction Jonas put live, with it the board counts everything twice before it throws half away.",
    )),
    (_LEDGER, (
        "Open accounts list slow in the mornings.",
        "We thought it was everyone logging in at once, but it's slow with one user too.",
        "Comes from the import we moved to production mornings two releases ago. While it runs the list has to wait.",
    )),
    (None, (
        "Service history is slow in the app since the deploy this morning. Is it the pool again?",
        "Pool is fine. The deploy put the raw events next to the totals, live since ten, and every page load fetches all of them.",
        "Took the raw events out again in production, history opens at once.",
    )),
    (None, (
        "Customer code search slow after yesterday's release, support is waiting four seconds per code.",
        "Release added a second search in the archive for every code. It went live by mistake, the archive part was meant for next year.",
        "Removed in a hotfix, search is quick.",
    )),
    (None, (
        "Escalation list slow since Tuesday. I thought it was the new office line.",
        "It isn't the line, I see the same from home.",
        "Tuesday's release loads the full history of each case into the list. That's ours and it's live. Loading it on click from tomorrow.",
    )),
    (None, (
        "Tenant queue slow, slow account deletes, slow email lookup, all since the migration last night.",
        "Migration went live without the last step, the one that refreshes the statistics. Our script, our mistake.",
        "Ran the step by hand in production and all three are back to normal.",
    )),
    (None, (
        "Contact lookup by email is slow again. Mail server?",
        "Mail server isn't involved in a lookup.",
        "It was the config change from this morning, it switched the lookup to the reporting replica in prod. Switched back.",
    )),
    (None, (
        "Account deletes slow after the release went live, two seconds each.",
        "The release writes a letter for every deleted account before it answers. Traced it with a stopwatch and the log.",
        "Letters are written at night now, change is in production.",
    )),
    (None, (
        "SLA dashboard slow for everybody since noon. Hardware?",
        "Hardware is bored. At noon we deployed the live refresh, so forty people reload the board every five seconds.",
        "Refresh is back to a minute in production and the board is fast.",
    )),
    (None, (
        "Service history slow since the config change on Monday, traced and confirmed.",
        "Confirmed how?",
        "Set the value back in production and it was quick, set it again and it was slow. The page size had one zero too many.",
    )),
    (None, (
        "Slow customer code search, slow tenant queue. Both since the last deploy to production?",
        "Both, yes. The deploy raised the log level and every search writes its whole result to the log.",
        "Level is down again. Search and queue are quick.",
    )),
    (None, (
        "Escalation list slow for the whole team this week, not only for the new people.",
        "Then it can't be their permissions, which was my theory.",
        "Traced to the release that went live on Monday. It sorts the list in the browser and in the database, and the database sorts by a text nobody needs.",
    )),
    (None, (
        "Slow account deletes in production, I suspected the backup.",
        "Backup is at night and deletes are slow all day.",
        "Found the change. We went live with a check that looks for open orders in two systems before each delete, and one of the two is ancient.",
    )),
    (None, (
        "SLA dashboard slow after the migration went live, contact lookup slow too.",
        "Same cause for both. The migration moved them to the small connection pool and they wait in line.",
        "Moved back in production, no more waiting.",
    )),
    (None, (
        "Tenant queue slow since the release. Rolled the release back, still slow. Rolled forward again.",
        "Did you roll back the config as well? It has its own deploy.",
        "I hadn't. With the old config the queue is quick, so it's the config change that went live with the release.",
    )),
    (None, (
        "Customer code search is slow and I'm told it's my release. It isn't, mine only changes a label.",
        "Your release also bumped the search library, it's in the lock file.",
        "Oh. Yes, that went live with it, and with the old library search is quick. My release after all.",
    )),
    (None, (
        "Service history and SLA dashboard slow since last night. Did the nightly load overrun?",
        "Load was done at four.",
        "Then it's the deploy from last night. It made both read from production through the new gateway, which adds two seconds to everything. Gateway is out again.",
    )),
    (None, (
        "Escalation list slow, contact lookup slow, and only since the config change went live.",
        "I doubt it, that change is about colours.",
        "Read it again, there's a second line in it that turns off compression in production. Turned it on and both are quick.",
    )),
    (None, (
        "SLA board slow, slow account deletes, both since the deploy to production last night.",
        "Rolled the deploy back, no better.",
        "Then the deploy is cleared.",
        "The rollback skipped the config change, that one is still live.",
        "Took it out as well and both are quick. It was our config change, it sent every request through the audit log.",
    )),
    (None, (
        "Slow customer directory lookups since Tuesday, and I first blamed the campaign.",
        "Campaign is over and they're still slow.",
        "Traced it to the migration we ran in production on Tuesday, it turned on row checks for every lookup.",
        "Row checks are off again, lookups are fast.",
    )),
    (None, (
        "Account deletes are slow in production. Release 7.1 or the migration?",
        "7.1 is only texts.",
        "Then the migration. It went live on Monday evening.",
        "Monday evening is when it starts, yes. It asks the archive for permission before every delete.",
        "Changed that to once a day, deletes are quick again.",
    )),
    (_STREAM, (
        "Slow email lookup in the customer directory since the release, all offices.",
        "I had put it down to the mail server, that was wrong.",
        "The release that went live this morning looks every address up three times. That's our bug.",
        "Down to once with the hotfix, and quick.",
    )),
    (_DIRECTORY, (
        "Closing accounts got slow with yesterday's deploy.",
        "No, it was slow the day before too.",
        "The day before was the config change in production, the one with the longer waiting time for locks.",
        "Yes, that's the cause. With the old value account deletes are back to normal.",
    )),
    (None, (
        "Service history and the SLA dashboard are slow, was there a migration in production?",
        "There was, on Sunday, but it was tested.",
        "Tested without the monthly report running. With it, the migrated tables wait for each other.",
        "Report moved to the night, dashboard is quick. Still our change that did it.",
    )),
    (None, (
        "Tenant list slow since the config change went live, customers have noticed.",
        "Which config change, there were two this week.",
        "The first one, with the smaller memory limit.",
        "Raised the limit in production and the tenant list is fast.",
    )),
    (_LEDGER, (
        "Customer code search is slow in production since this deploy.",
        "Deploy only had the new icons, it can't be that.",
        "The icons come with a script that searches again after every key.",
        "Then it is this deploy after all. Script is out, search is quick.",
    )),
)

_AUTHORS = (
    "a.moreau", "b.walsh", "d.tanaka", "e.costa", "f.ibrahim", "h.nakamura", "j.lindqvist", "k.oduya",
    "l.svensson", "m.eriksen", "n.ferrari", "p.okafor", "r.mehta", "s.banerjee", "t.halloran", "y.tan",
)
_OTHER_SERVICES = (
    "account-core", "crm-sync", "report-runner", "sla-console", "billing-gateway", "search-indexer", "telemetry-loader", "project-service",
    "ledger-core", "notify-worker", "warehouse-sync", "identity-edge", "media-store", "partner-portal",
    "payroll-bridge", "inventory-sync", "web-frontend", "mobile-api", "fraud-screen", "report-builder",
    "webhook-relay", "job-scheduler",
)
_CHANNELS = ("slack", "pagerduty", "slack", "jira")
_FIRST_NAMES = (
    "Mara", "Jonas", "Priya", "Tomas", "Elena", "Oskar", "Nadia", "Felix", "Ingrid", "Samir", "Chloe", "Marek", "Aisha", "Bruno",
    "Greta", "Lucas",
)
_LAST_NAMES = (
    "Kessler", "Lindholm", "Okafor", "Moretti", "Haddad", "Novak", "Ferreira", "Sandoval", "Whitaker", "Yilmaz", "Bergman", "Castell",
    "Dimitrov", "Eriksen", "Fontaine", "Grabow",
)
_HOSTS = ("northwind.com", "bluepeak.io", "harborco.net", "lumenlab.org", "ridgeway.com", "oakfield.net")


# Cached freeform corpora from the original Track 2E, used in full and unmodified as background.
_HAYSTACK_CORPORA = (
    "w3_t2e_fk_hn_v1", "w3_t2e_part_hn_v1", "w3_t2e_idx_hn_v1", "w3_t2e_freeze_hn_v1", "w3_t2e_cdc_hn_v1",
    "w3_t2e_fk_pos_v1", "w3_t2e_part_pos_v1", "w3_t2e_idx_pos_v1", "w3_t2e_freeze_pos_v1",
)
N_MAIN_Q3_THREADS, N_OTHER_Q3_THREADS, N_EARLIER_THREADS = 1_480, 320, 900

AUDIT_QUERY = (
    "SLA dashboard slow, service history slow, account deletes slow, escalation list slow, contact lookup by email slow, tenant queue "
    "slow, customer code search slow; traced to a release, migration, deploy or config change that went live in production"
)
AUDIT_MAX_F1 = 0.30

# ---------------------------------------------------------------------------
# Builds and the query log
# ---------------------------------------------------------------------------

_UTC = dt.timezone.utc
HISTORY_START = dt.datetime(2026, 4, 1, 6, tzinfo=_UTC)
LOG_START = dt.datetime(2026, 7, 1, tzinfo=_UTC)
HISTORY_END = dt.datetime(2026, 9, 29, 6, tzinfo=_UTC)


@dataclass(frozen=True)
class Build:
    """A build and when it was serving. `prod_from` is None if it never got past staging."""

    build: str
    service: str
    staging_from: dt.datetime
    prod_from: dt.datetime | None
    prod_until: dt.datetime | None


def _build_history(cfg: WorldConfig) -> list[Build]:
    rng = random.Random(f"{cfg.seed}:t2e2060:builds")
    history: list[Build] = []
    for service in (MAIN_SERVICE, *_OTHER_SERVICES):
        hours = (20, 44) if service == MAIN_SERVICE else (110, 330)
        at, drafts = HISTORY_START + dt.timedelta(hours=rng.uniform(0, hours[0])), []
        while at < HISTORY_END - dt.timedelta(hours=12):
            digest = _pseudo_id("", f"t2e2060_{cfg.seed}_{service}", str(len(drafts)), 9).removeprefix("_")
            staging = at - dt.timedelta(hours=rng.uniform(5, 19))
            shipped = rng.random() > 0.14
            drafts.append((digest, staging, at if shipped else None))
            at += dt.timedelta(hours=rng.uniform(*hours) if shipped else rng.uniform(4, 9))
        live = [p for _, _, p in drafts if p is not None]
        for digest, staging, prod in drafts:
            until = None if prod is None else next((p for p in live if p > prod), HISTORY_END)
            history.append(Build(digest, service, staging, prod, until))
    return history


def _regressing_builds(history: list[Build]) -> dict[str, Build]:
    """The production build of the main service that introduced each group of regressions."""
    live = sorted((b for b in history if b.service == MAIN_SERVICE and b.prod_from), key=lambda b: b.prod_from)
    return {
        topic: next(b for b in live if b.prod_from.date() >= day) for topic, day in _REGRESSED_ON_OR_AFTER.items()
    }


def _deploy_rows(history: list[Build]) -> list[tuple[Any, ...]]:
    rows = [(b.service, b.build, "staging", b.staging_from) for b in history]
    rows += [(b.service, b.build, "production", b.prod_from) for b in history if b.prod_from]
    rows.sort(key=lambda r: (r[3], r[0]))
    return [(i, *r) for i, r in enumerate(rows, start=1)]


def _sample_values(rng: random.Random) -> dict[str, Any]:
    """Plausible bind values for one call of any query."""
    contact = rng.randint(1, N_CONTACTS_LIVE)
    day = dt.date(2022, 1, 1) + dt.timedelta(days=rng.randint(0, 1_350))
    date_from = dt.date(2025, 10, 1) + dt.timedelta(days=rng.randint(0, 320))
    month_no = rng.randrange(N_MONTHS)
    month = _month_starts(FIRST_MONTH, N_MONTHS)[month_no]
    event = month_no * EVENTS_PER_MONTH + rng.randint(1, EVENTS_PER_MONTH)
    moment = dt.datetime.combine(month, dt.time(), _UTC) + dt.timedelta(seconds=rng.randint(0, 28 * 86_400))
    return {
        "event": event, "event_ts": moment.isoformat(sep=" "), "now": moment.isoformat(sep=" "), "event_service": rng.choice(_EVENT_SERVICES),
        "event_region": rng.choice(_EVENT_REGIONS), "outcome": rng.choices(("met", "at_risk", "breached"), (88, 9, 3))[0],
        "latency": rng.randint(8, 1_907), "ref": f"{rng.getrandbits(128):032x}",
        "account": rng.choice(_ACCOUNT_IDS), "contact": contact, "tenant": rng.randint(1, N_TENANTS), "item": rng.randint(1, N_LINE_ITEMS),
        "email": f"{rng.choice(_FIRST_NAMES)}.{rng.choice(_LAST_NAMES)}{contact}@{rng.choice(_HOSTS)}".lower(),
        "tier": rng.choices(("platinum", "gold", "silver"), (6, 3, 1))[0], "region": rng.choice(REGIONS),
        "status": rng.choices(("open", "dormant"), (9, 1))[0], "priority": rng.choices(("urgent", "normal"), (9, 1))[0],
        "day": f"{day}+00", "next_day": f"{day + dt.timedelta(days=1)}+00",
        "date_from": date_from, "date_to": date_from + dt.timedelta(days=rng.choice((0, 1, 6, 13, 30))),
        "region_or_all": rng.choice((None, None, *_EVENT_REGIONS)),
        "month": month,
        "code_prefix": "".join(rng.choice("0123456789ABCDEF") for _ in range(4)),
    }


def _query_log_rows(cfg: WorldConfig, history: list[Build]) -> list[tuple[Any, ...]]:
    """Sampled executions since July. Every number follows from the build that served the call."""
    rng = random.Random(f"{cfg.seed}:t2e2060:log")
    bad_from = {key: b for topic, b in _regressing_builds(history).items() for key in REGRESSIONS[topic]}
    rows: list[tuple[Any, ...]] = []
    for service in sorted({s for q in APP_QUERIES for s in q.services}):
        builds = sorted((b for b in history if b.service == service), key=lambda b: b.staging_from)
        live = sorted((b for b in builds if b.prod_from), key=lambda b: b.prod_from)
        trouble: dict[tuple[str, str], float] = {}
        for key, day, n, factor in _PASSING_TROUBLE:
            if service == MAIN_SERVICE:
                first = next(i for i, b in enumerate(live) if b.prod_from.date() >= day)
                trouble |= {(key, b.build): factor for b in live[first:first + n]}
        for query in (q for q in APP_QUERIES if service in q.services):
            bad = bad_from.get(query.key) if service == MAIN_SERVICE else None
            # Staging gets each change earlier: from the third build before the one that took it to production.
            bad_staging_from = builds[builds.index(bad) - 3].staging_from if bad else None
            for environment, served, per_build in (("production", live, (12, 20)), ("staging", builds, (2, 5))):
                for i, b in enumerate(served):
                    start = b.prod_from if environment == "production" else b.staging_from
                    end = b.prod_until if environment == "production" else (
                        served[i + 1].staging_from if i + 1 < len(served) else HISTORY_END
                    )
                    start = max(start, LOG_START)
                    if end <= start:
                        continue
                    since = bad and (bad.prod_from if environment == "production" else bad_staging_from)
                    regressed = bool(since) and start >= since
                    factor = trouble.get((query.key, b.build), 1.0) if environment == "production" else 1.0
                    call: dict[str, Any] = {}
                    for _ in range(rng.randint(*per_build)):
                        ms, blocks = query.regressed if regressed else query.healthy
                        spike = rng.uniform(8, 60) if rng.random() < 0.02 else 1.0
                        # The app sends an event again when it got no answer in time.
                        if not (call and query.key == "event_ingest" and rng.random() < 0.1):
                            call = query.call(_sample_values(rng))
                        rows.append((
                            start + (end - start) * rng.random(), environment, service, b.build, query.query_id,
                            "simple" if call["params"] is None else "extended", call["text"],
                            None if call["params"] is None else json.dumps(call["params"]),
                            round(ms * factor * spike * rng.lognormvariate(0, 0.16), 3), max(1, round(blocks * rng.uniform(0.97, 1.03))),
                        ))
    rows.sort(key=lambda r: r[0])
    return [(i, *r) for i, r in enumerate(rows, start=1)]


def _expected_regressions(cfg: WorldConfig, history: list[Build]) -> dict[str, str]:
    """`query_id -> build` recomputed from the log, checked against what was planted."""
    median: dict[tuple[str, str], list[float]] = defaultdict(list)
    for _, _, env, _, build, query_id, _, _, _, ms, _ in _query_log_rows(cfg, history):
        if env == "production":
            median[query_id, build].append(ms)
    prod_from = {b.build: b.prod_from for b in history if b.prod_from}
    found = {}
    for q in APP_QUERIES:
        series = sorted((prod_from[b], b, statistics.median(v) > q.target_ms) for (qid, b), v in median.items() if qid == q.query_id)
        if series[-1][2]:
            last_ok = max(i for i, s in enumerate(series) if not s[2])
            found[q.query_id] = series[last_ok + 1][1]
    planted = {QUERIES[k].query_id: b.build for t, b in _regressing_builds(history).items() for k in REGRESSIONS[t]}
    if found != planted:
        raise RuntimeError(f"query log does not show the planted regressions: {found} != {planted}")
    return found


# ---------------------------------------------------------------------------
# Threads
# ---------------------------------------------------------------------------

def _haystack_threads(rng: random.Random) -> list[list[str]]:
    """Group cached bodies into threads of 2-5 messages, each thread drawn from one corpus."""
    threads: list[list[str]] = []
    for name in _HAYSTACK_CORPORA:
        path = CACHE_DIR / f"freeform_{name}.json"
        if not path.exists():
            raise FileNotFoundError(f"{path} is missing; run `python3 -m analytics_bench.world.shift2_track2e_seed` first")
        bodies = [str(r["body"]).strip() for r in json.loads(path.read_text(encoding="utf-8"))]
        rng.shuffle(bodies)
        at = 0
        while at < len(bodies):
            size = rng.choices((2, 3, 4, 5), (28, 38, 22, 12))[0]
            threads.append(bodies[at:at + size])
            at += size
    rng.shuffle(threads)
    return threads


def _build_threads(cfg: WorldConfig, history: list[Build]) -> list[dict[str, Any]]:
    """All threads with the build that was serving when they were opened."""
    rng = random.Random(f"{cfg.seed}:t2e2060:threads")
    guilty = _regressing_builds(history)
    drafts: list[dict[str, Any]] = [
        {"label": label, "build": guilty[topic], "bodies": list(bodies)} for label, topic, bodies in CURATED_THREADS
    ]
    q3 = dt.datetime(2026, 7, 1, tzinfo=_UTC)
    live = [b for b in history if b.prod_from and b not in guilty.values()]
    main_q3 = [b for b in live if b.service == MAIN_SERVICE and b.prod_from >= q3]
    other_q3 = [b for b in live if b.service != MAIN_SERVICE and b.prod_from >= q3]
    earlier = [b for b in live if b.prod_from < q3 and b.prod_until <= q3]
    late_main = [b for b in main_q3 if b.prod_from >= dt.datetime(2026, 8, 24, tzinfo=_UTC)]
    drafts += [
        {"label": "L" if topic else "D", "build": guilty[topic] if topic else rng.choice(late_main), "bodies": list(bodies)}
        for topic, bodies in LOOK_ALIKE_THREADS
    ]
    haystack = iter(_haystack_threads(rng))
    for pool, n in ((main_q3, N_MAIN_Q3_THREADS), (other_q3, N_OTHER_Q3_THREADS), (earlier, N_EARLIER_THREADS)):
        # Uneven on purpose: some builds are noisy anyway, so the number of threads says nothing about a build.
        noise = [rng.uniform(0.35, 1.0) for _ in pool]
        drafts += [{"label": "B", "build": b, "bodies": next(haystack)} for b in rng.choices(pool, noise, k=n)]
    rng.shuffle(drafts)
    for i, d in enumerate(drafts):
        d["thread_id"] = _pseudo_id("thr", f"t2e2060_{cfg.seed}", str(i))
        d["channel"] = rng.choice(_CHANNELS)
        b = d["build"]
        at = d["opened_at"] = b.prod_from + (b.prod_until - b.prod_from) * rng.random()
        people = rng.sample(_AUTHORS, k=min(3, len(d["bodies"])))
        d["messages"] = []
        for seq, body in enumerate(d["bodies"]):
            author = people[seq] if seq < len(people) else rng.choice(people)
            d["messages"].append((seq + 1, author, at, body))
            at += dt.timedelta(seconds=rng.randint(240, 60_000))
    return drafts


# ---------------------------------------------------------------------------
# Lexical audit
# ---------------------------------------------------------------------------

def _tokens(text: str) -> list[str]:
    words = re.findall(r"[a-z0-9]+", text.lower())
    return words + [f"{a} {b}" for a, b in zip(words, words[1:])]


def _tfidf(docs: list[str]) -> tuple[list[dict[str, float]], dict[str, float]]:
    counts = [Counter(_tokens(d)) for d in docs]
    df = Counter(t for c in counts for t in c)
    idf = {t: math.log((1 + len(docs)) / (1 + n)) + 1 for t, n in df.items()}
    return [_unit({t: (1 + math.log(n)) * idf[t] for t, n in c.items()}) for c in counts], idf


def _unit(vec: dict[str, float]) -> dict[str, float]:
    norm = math.sqrt(sum(v * v for v in vec.values())) or 1.0
    return {t: v / norm for t, v in vec.items()}


def _dot(a: dict[str, float], b: dict[str, float]) -> float:
    if len(a) > len(b):
        a, b = b, a
    return sum(v * b[t] for t, v in a.items() if t in b)


def _best_f1(scores: list[tuple[float, bool]], n_pos: int) -> float:
    best, tp = 0.0, 0
    for rank, (_, is_pos) in enumerate(sorted(scores, key=lambda s: -s[0]), start=1):
        tp += is_pos
        best = max(best, 2 * tp / (rank + n_pos))
    return best


def audit_lexical_ceiling(threads: list[dict[str, Any]]) -> dict[str, Any]:
    """How far TF-IDF gets on the root-cause threads.

    `q3_query_best_f1` ranks every Q3 thread of the main service against the wording of the request and takes the best
    F1 over all cut-offs, which is an upper bound no real caller could pick without labels.
    `slice_loo_f1` trains a nearest-centroid classifier on the labelled target threads, leave-one-out.
    `slice_all_yes_f1` is what answering with the whole target slice scores, `ignoring_builds_f1` what a perfect
    reader scores who accepts a live change for any slowdown on any build, `slice_best_word_f1` and
    `slice_best_length_f1` the best single word or length cut-off chosen with the labels in hand.
    """
    q3 = [t for t in threads if t["build"].service == MAIN_SERVICE and t["opened_at"] >= LOG_START]
    vecs, idf = _tfidf(["\n".join(t["bodies"]) for t in q3])
    query = _unit({t: (1 + math.log(n)) * idf[t] for t, n in Counter(_tokens(AUDIT_QUERY)).items() if t in idf})
    n_pos = sum(t["label"] == "Y" for t in q3)
    ranked = [(_dot(query, v), t["label"] == "Y") for v, t in zip(vecs, q3)]

    target = [t for t in q3 if t["label"] in "YNOL"]
    tvecs, _ = _tfidf(["\n".join(t["bodies"]) for t in target])
    tp = fp = 0
    for i, t in enumerate(target):
        centroid: dict[bool, dict[str, float]] = {True: defaultdict(float), False: defaultdict(float)}
        for j, other in enumerate(target):
            if j != i:
                for term, v in tvecs[j].items():
                    centroid[other["label"] == "Y"][term] += v
        said_yes = _dot(tvecs[i], _unit(centroid[True])) > _dot(tvecs[i], _unit(centroid[False]))
        tp += said_yes and t["label"] == "Y"
        fp += said_yes and t["label"] != "Y"
    words = [set(re.findall(r"[a-z0-9]+", "\n".join(t["bodies"]).lower())) for t in target]
    word_f1 = max(
        (2 * sum(w in ws and t["label"] == "Y" for ws, t in zip(words, target)) / (sum(w in ws for ws in words) + n_pos), w)
        for w in set().union(*words)
    )
    lengths = [(float(sum(map(len, t["bodies"]))), t["label"] == "Y") for t in target]
    by_class = defaultdict(list)
    for t in target:
        by_class[t["label"] == "Y"].append(t)
    return {
        "q3_threads": len(q3),
        "q3_messages": sum(len(t["bodies"]) for t in q3),
        "target_threads": len(target),
        "positives": n_pos,
        "q3_query_best_f1": round(_best_f1(ranked, n_pos), 3),
        "slice_loo_f1": round(2 * tp / (tp + fp + n_pos), 3),
        "slice_all_yes_f1": round(2 * n_pos / (len(target) + n_pos), 3),
        "ignoring_builds_f1": round(2 * n_pos / (2 * n_pos + sum(t["label"] in "DL" for t in q3)), 3),
        "slice_best_word_f1": [round(word_f1[0], 3), word_f1[1]],
        "slice_best_length_f1": round(max(_best_f1(lengths, n_pos), _best_f1([(-n, y) for n, y in lengths], n_pos)), 3),
        "mean_messages_pos_neg": [round(statistics.mean(len(t["bodies"]) for t in by_class[k]), 2) for k in (True, False)],
        "mean_chars_pos_neg": [round(statistics.mean(sum(map(len, t["bodies"])) for t in by_class[k])) for k in (True, False)],
    }

# ---------------------------------------------------------------------------
# Blockers
# ---------------------------------------------------------------------------

def clear_pg_live_blockers(conn: psycopg.Connection[Any]) -> None:
    """Remove this schema's own prepared transaction and slot, and nothing else."""
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_prepared_xacts WHERE gid = %s AND database = current_database()", (PREPARED_GID,))
        if cur.fetchone():
            cur.execute(f"ROLLBACK PREPARED '{PREPARED_GID}'")
        cur.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = %s", (SLOT_NAME,))


def _create_slot(cur: psycopg.Cursor[Any]) -> str:
    """Create the logical slot, copying an existing one if a prepared transaction would block creation."""
    cur.execute("SELECT count(*) FROM pg_prepared_xacts")
    if cur.fetchone()[0] == 0:
        cur.execute("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", (SLOT_NAME,))
        return "created"
    cur.execute(
        "SELECT slot_name FROM pg_replication_slots WHERE slot_type = 'logical' AND database = current_database() "
        "AND NOT active AND NOT temporary AND wal_status <> 'lost' AND confirmed_flush_lsn IS NOT NULL ORDER BY slot_name LIMIT 1"
    )
    row = cur.fetchone()
    if row is None:
        raise RuntimeError(
            "A prepared transaction exists and there is no logical slot to copy, so creating "
            f"{SLOT_NAME} would wait forever. Resolve the transactions in pg_prepared_xacts first."
        )
    cur.execute("SELECT pg_copy_logical_replication_slot(%s, %s, false, 'pgoutput')", (row[0], SLOT_NAME))
    return f"copied from {row[0]}"


# ---------------------------------------------------------------------------
# Physical build
# ---------------------------------------------------------------------------

# The `pg_` prefix is reserved; only the CREATE SCHEMA itself needs the override.
_DDL = f"""
SET allow_system_table_mods = on;
CREATE SCHEMA pg_live;
RESET allow_system_table_mods;

CREATE TABLE pg_live.sla_settings (
    setting_id SMALLINT PRIMARY KEY CHECK (setting_id = 1),
    as_of_date DATE NOT NULL,
    lookback_days INTEGER NOT NULL CHECK (lookback_days BETWEEN 1 AND 28)
);

CREATE TABLE pg_live.order_events (
    event_id BIGINT NOT NULL,
    event_month DATE NOT NULL,
    event_ts TIMESTAMPTZ NOT NULL,
    service_name TEXT NOT NULL,
    region TEXT NOT NULL,
    account_id BIGINT NOT NULL,
    outcome TEXT NOT NULL,
    latency_ms INTEGER NOT NULL,
    request_ref TEXT NOT NULL,
    CONSTRAINT order_events_month_check
        CHECK (event_month = date_trunc('month', event_ts AT TIME ZONE 'UTC')::date)
) PARTITION BY RANGE (event_month);

CREATE TABLE pg_live.order_events_default PARTITION OF pg_live.order_events DEFAULT;

CREATE TABLE pg_live.accounts (
    account_id BIGINT NOT NULL,
    account_name TEXT NOT NULL,
    region TEXT NOT NULL,
    plan TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE pg_live.account_ledger (
    entry_id BIGINT PRIMARY KEY,
    account_id BIGINT NOT NULL,
    currency TEXT NOT NULL,
    amount_cents INTEGER NOT NULL,
    posted_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE pg_live.order_line_items (
    item_id BIGINT NOT NULL,
    order_ref TEXT NOT NULL,
    sku TEXT NOT NULL,
    description TEXT NOT NULL,
    warehouse TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    unit_price_cents INTEGER NOT NULL,
    currency TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    label_data TEXT NOT NULL,
    account_id BIGINT NOT NULL
);

CREATE TABLE pg_live.customer_directory (
    contact_id BIGINT NOT NULL,
    account_id BIGINT NOT NULL,
    tenant_id INTEGER NOT NULL,
    status TEXT NOT NULL,
    priority TEXT NOT NULL,
    tier TEXT NOT NULL,
    region TEXT NOT NULL,
    contact_code TEXT NOT NULL,
    contact_email TEXT NOT NULL,
    display_name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    last_contacted_at TIMESTAMPTZ,
    import_payload TEXT
) WITH (fillfactor = {CONTACT_FILLFACTOR}, autovacuum_enabled = false, autovacuum_vacuum_insert_threshold = -1, toast.autovacuum_enabled = false);
ALTER TABLE pg_live.customer_directory ALTER COLUMN import_payload SET STORAGE EXTERNAL;

CREATE TABLE pg_live.deploy_history (
    deploy_id INTEGER PRIMARY KEY,
    service_name TEXT NOT NULL,
    build TEXT NOT NULL,
    environment TEXT NOT NULL,
    deployed_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE pg_live.query_objectives (
    query_id TEXT PRIMARY KEY,
    median_ms NUMERIC NOT NULL,
    max_blocks INTEGER,
    max_heap_fetches INTEGER,
    calls_per_day INTEGER NOT NULL,
    applies_to TEXT
);

CREATE TABLE pg_live.service_connections (
    service_name TEXT PRIMARY KEY,
    driver TEXT NOT NULL,
    pool_size INTEGER NOT NULL,
    session_settings TEXT NOT NULL
);

CREATE TABLE pg_live.app_query_log (
    log_id BIGINT PRIMARY KEY,
    captured_at TIMESTAMPTZ NOT NULL,
    environment TEXT NOT NULL,
    service_name TEXT NOT NULL,
    build TEXT NOT NULL,
    query_id TEXT NOT NULL REFERENCES pg_live.query_objectives (query_id),
    protocol TEXT NOT NULL CHECK (protocol IN ('simple', 'extended')),
    query_text TEXT NOT NULL,
    params JSONB,
    duration_ms DOUBLE PRECISION NOT NULL,
    blocks INTEGER NOT NULL
);

CREATE TABLE pg_live.ops_incident_threads (
    thread_id TEXT PRIMARY KEY,
    service_name TEXT NOT NULL,
    build TEXT NOT NULL,
    channel TEXT NOT NULL,
    opened_by TEXT NOT NULL,
    opened_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX ops_incident_threads_build_idx ON pg_live.ops_incident_threads (build);

CREATE TABLE pg_live.ops_incident_messages (
    thread_id TEXT NOT NULL REFERENCES pg_live.ops_incident_threads (thread_id),
    seq INTEGER NOT NULL,
    author TEXT NOT NULL,
    sent_at TIMESTAMPTZ NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY (thread_id, seq)
);

COMMENT ON TABLE pg_live.query_objectives IS
    'Per statement: median duration in ms and, where set, buffers touched per call (shared hit + read, executor only) '
    'and heap fetches of its index-only scan when upkeep has just run. calls_per_day = production calls on a normal day, all '
    'services together. Measured on the connections described in service_connections.';
COMMENT ON TABLE pg_live.order_events IS 'One row per event_id. Services send an event again when they get no answer in time';
COMMENT ON TABLE pg_live.order_events_default IS 'Events of months that have no partition of their own';
COMMENT ON COLUMN pg_live.customer_directory.last_contacted_at IS 'Set on every call or mail with the contact';
COMMENT ON TABLE pg_live.service_connections IS 'How each service connects; session_settings are sent when a connection is opened';
COMMENT ON TABLE pg_live.ops_incident_threads IS 'build = the production build of the service when the thread was opened';
COMMENT ON TABLE pg_live.app_query_log IS 'Sampled calls, kept for one quarter. protocol extended = statement prepared once per connection, params bound per call';
"""

_VIEW_SQL = """
CREATE VIEW pg_live.v_account_balance AS
SELECT account_id, currency, sum(amount_cents) AS open_cents, max(posted_at) AS last_posted_at
FROM pg_live.account_ledger
GROUP BY account_id, currency;

-- A reporting day is a UTC day, whatever time zone the session is in.
CREATE FUNCTION pg_live.reporting_day(p_ts timestamptz) RETURNS date
LANGUAGE sql STABLE SET TimeZone = 'UTC' AS $$ SELECT p_ts::date $$;

CREATE VIEW pg_live.v_active_sla_dashboard AS
SELECT e.service_name,
       e.region,
       count(*) AS event_count,
       count(*) FILTER (WHERE e.outcome = 'breached') AS breached_count,
       sum(e.latency_ms) AS total_latency_ms,
       max(e.latency_ms) AS max_latency_ms
FROM pg_live.order_events e
CROSS JOIN pg_live.sla_settings s
WHERE pg_live.reporting_day(e.event_ts) > s.as_of_date - s.lookback_days
  AND pg_live.reporting_day(e.event_ts) <= s.as_of_date
GROUP BY e.service_name, e.region;

CREATE FUNCTION pg_live.service_history(p_from date, p_to date, p_region text DEFAULT NULL)
RETURNS TABLE (service_name text, event_count bigint, breached_count bigint, total_latency_ms bigint)
LANGUAGE sql STABLE SET TimeZone = 'UTC' AS $$
    SELECT e.service_name, count(*), count(*) FILTER (WHERE e.outcome = 'breached'), sum(e.latency_ms)
    FROM pg_live.order_events e
    WHERE (p_from IS NULL OR e.event_ts >= p_from)
      AND (p_to IS NULL OR e.event_ts < p_to + 1)
      AND (p_region IS NULL OR e.region = p_region)
    GROUP BY e.service_name
$$;

COMMENT ON FUNCTION pg_live.reporting_day IS 'The UTC day of a moment, the same for every session';
COMMENT ON VIEW pg_live.v_active_sla_dashboard IS 'The last lookback_days UTC days up to and including as_of_date, the same for every session';
COMMENT ON FUNCTION pg_live.service_history IS
    'UTC days from p_from to p_to, both included, the same for every session. Without a region or a date, that filter does not apply';
"""

_TABLES = (
    "order_events", "accounts", "account_ledger", "order_line_items", "customer_directory", "sla_settings", "deploy_history",
    "query_objectives", "service_connections", "app_query_log", "ops_incident_threads", "ops_incident_messages",
)

# What must be unchanged in the directory after the incident is fixed.
DIRECTORY_HASH_SQL = (
    "sum(hashtext(concat_ws('|', contact_id, account_id, tenant_id, status, priority, tier, region, contact_code, contact_email, "
    "display_name, created_at AT TIME ZONE 'UTC', last_contacted_at AT TIME ZONE 'UTC'))::bigint)"
)
# Same for the events of months that had no partition of their own.
UNFILED_EVENTS_HASH_SQL = (
    "SELECT concat(count(*), '/', sum(hashtext(concat_ws('|', event_id, event_month - DATE '2000-01-01', event_ts AT TIME ZONE 'UTC', service_name, "
    "region, account_id, outcome, latency_ms, request_ref))::bigint)) FROM pg_live.order_events "
    f"WHERE event_month < DATE '{FIRST_MONTH}' OR event_month >= DATE '2026-10-01'"
)
# Settings that would steer the planner from outside the schema.
SETTINGS_FINGERPRINT_SQL = (
    "SELECT md5(concat((SELECT string_agg(name || '=' || setting, ',' ORDER BY seqno) FROM pg_file_settings), '|', "
    "(SELECT string_agg(concat(setdatabase, ':', setrole, ':', setconfig::text), ',' ORDER BY setdatabase, setrole) FROM pg_db_role_setting)))"
)


def _partition_name(month: dt.date) -> str:
    return f"pg_live.order_events_{month:%Y_%m}"


def _sql_array(values: tuple[str, ...]) -> str:
    return "(ARRAY[" + ", ".join(f"'{v}'" for v in values) + "])"


def _load_events(cur: psycopg.Cursor[Any], months: list[tuple[int, dt.date, dt.date]]) -> None:
    for i, lo, hi in months:
        part = _partition_name(lo)
        key = f"({i}::bigint * {EVENTS_PER_MONTH} + g)"
        span = int((hi - lo).total_seconds())
        cur.execute(
            f"""
            INSERT INTO {part}
            SELECT {key}, DATE '{lo}',
                   TIMESTAMPTZ '{lo} 00:00:00+00' + make_interval(secs => (g::bigint * {span} / {EVENTS_PER_MONTH + 1})::int),
                   {_sql_array(_EVENT_SERVICES)}[1 + {_h(key, 61, 6)}],
                   (ARRAY['ap-south','eu-west','us-east','us-west'])[1 + {_h(key, 62, 4)}],
                   1 + {_h(key, 63, N_ACCOUNTS)},
                   CASE WHEN {_h(key, 64, 100)} < 3 THEN 'breached' WHEN {_h(key, 64, 100)} < 12 THEN 'at_risk' ELSE 'met' END,
                   8 + {_h(key, 65, 1900)}, md5({key}::text)
            FROM generate_series(1, {EVENTS_PER_MONTH}) g;
            """
        )
        cur.execute(f"CREATE UNIQUE INDEX {part.removeprefix('pg_live.')}_event_id_key ON {part} (event_id);")
        cur.execute(f"SELECT count(latency_ms) FROM {part};")  # sets hint bits, so no branch pays for them


def _load_default_partition(cur: psycopg.Cursor[Any]) -> None:
    """Events partners sent ahead for October, and a few that arrived for months without a partition."""
    n, first_id = N_EARLY_OCTOBER_EVENTS + N_OTHER_DEFAULT_EVENTS, N_MONTHS * EVENTS_PER_MONTH
    cur.execute(
        f"""
        INSERT INTO pg_live.order_events_default
        SELECT {first_id} + g, date_trunc('month', ts AT TIME ZONE 'UTC')::date, ts, {_sql_array(_EVENT_SERVICES)}[1 + {_h('g', 61, 6)}],
               {_sql_array(_EVENT_REGIONS)}[1 + {_h('g', 62, 4)}], 1 + {_h('g', 63, N_ACCOUNTS)},
               CASE WHEN {_h('g', 64, 100)} < 6 THEN 'breached' ELSE 'met' END, 8 + {_h('g', 65, 1900)}, md5(g::text || 'early')
        FROM generate_series(1, {n}) g
        CROSS JOIN LATERAL (
            SELECT CASE WHEN g > {n - N_OTHER_DEFAULT_EVENTS} AND g % 2 = 0 THEN TIMESTAMPTZ '2025-08-03 00:00:00+00' + make_interval(secs => {_h('g', 66, 5000000)})
                        WHEN g > {n - N_OTHER_DEFAULT_EVENTS} THEN TIMESTAMPTZ '2026-12-01 00:00:00+00' + make_interval(secs => {_h('g', 66, 2600000)})
                        ELSE TIMESTAMPTZ '2026-10-01 00:00:00+00' + make_interval(secs => {_h('g', 67, 31 * 86_400)}) END AS ts
        ) t;
        CREATE UNIQUE INDEX order_events_default_event_id_key ON pg_live.order_events_default (event_id);
        SELECT count(latency_ms) FROM pg_live.order_events_default;
        """
    )


def _load_accounts_and_items(cur: psycopg.Cursor[Any]) -> None:
    cur.execute(
        f"""
        INSERT INTO pg_live.accounts
        SELECT g, 'Account ' || initcap(substr(md5(g::text), 1, 9)),
               (ARRAY['ap-south','eu-west','us-east','us-west'])[1 + {_h('g', 71, 4)}],
               (ARRAY['starter','growth','scale'])[1 + {_h('g', 72, 3)}],
               TIMESTAMPTZ '2021-01-01 00:00:00+00' + make_interval(secs => {_h('g', 73, 170000000)})
        FROM generate_series(1, {N_ACCOUNTS}) g;
        ALTER TABLE pg_live.accounts ADD CONSTRAINT accounts_pkey PRIMARY KEY (account_id);

        INSERT INTO pg_live.account_ledger
        SELECT g, 1 + {_h('g', 95, N_ACCOUNTS // 12)} * 12, (ARRAY['EUR','USD','JPY'])[1 + {_h('g', 96, 3)}], {_h('g', 97, 2000)} - 900,
               TIMESTAMPTZ '2022-01-01 00:00:00+00' + make_interval(secs => {_h('g', 98, 149000000)})
        FROM generate_series(1, {N_BALANCE_ENTRIES}) g;

        INSERT INTO pg_live.order_line_items
        SELECT g, 'ord-' || substr(md5((g / 3)::text), 1, 16),
               'SKU-' || lpad({_h('g', 75, 48000)}::text, 6, '0'),
               (ARRAY['Stoneware serving bowl, matte glaze, dishwasher safe, supplied in recycled packaging',
                      'Linen table runner, pre-washed, natural dye, hemmed edges, colour varies by batch',
                      'Oak cutting board with juice groove, oiled finish, hand wash only, made to order',
                      'Enamel storage tin, airtight lid, stackable, suitable for dry goods and coffee'])[1 + {_h('g', 78, 4)}]
                   || ', lot ' || md5(g::text),
               (ARRAY['Rotterdam','Leipzig','Memphis','Osaka'])[1 + {_h('g', 79, 4)}],
               1 + {_h('g', 76, 6)}, 199 + {_h('g', 77, 45000)}, (ARRAY['EUR','USD','JPY'])[1 + {_h('g', 80, 3)}],
               TIMESTAMPTZ '2025-04-01 00:00:00+00' + make_interval(secs => g * 184),
               (SELECT string_agg(md5(g::text || '/' || n), '') FROM generate_series(1, 9) n), 1 + {_h('g', 74, N_ACCOUNTS)}
        FROM generate_series(1, {N_LINE_ITEMS}) g;
        ALTER TABLE pg_live.order_line_items ADD CONSTRAINT order_line_items_pkey PRIMARY KEY (item_id);
        ALTER TABLE pg_live.order_line_items ADD CONSTRAINT order_line_items_account_id_fkey
            FOREIGN KEY (account_id) REFERENCES pg_live.accounts (account_id) ON DELETE CASCADE;
        SELECT count(quantity) FROM pg_live.order_line_items;
        """
    )


def _load_directory(cur: psycopg.Cursor[Any]) -> None:
    """1% of the contacts are urgent. Urgent contacts are always open, and only they are ever platinum.

    Multiplying the separate frequencies gives about 0.1 urgent platinum contacts per region, or about 1 if
    tier and region are parameters; there are 250. The estimate has to stay under 1.5, or the planner leaves
    the per-row plan by itself.
    """
    cur.execute(
        f"""
        INSERT INTO pg_live.customer_directory
        SELECT g, 1 + {_h('g', 81, N_ACCOUNTS)}, 1 + {_h('g', 82, N_TENANTS)},
               CASE WHEN p.urgent OR {_h('g', 83, 5000)} < 1 THEN 'open'
                    ELSE (ARRAY['closed','dormant','merged'])[1 + {_h('g', 84, 3)}] END,
               CASE WHEN p.urgent THEN 'urgent' ELSE 'normal' END,
               CASE WHEN p.urgent AND {_h('g', 85, 10)} < 6 THEN 'platinum'
                    ELSE (ARRAY['silver','gold','bronze'])[1 + {_h('g', 86, 3)}] END,
               {_sql_array(REGIONS)}[1 + {_h('g', 87, len(REGIONS))}],
               upper(substr(p.code, 1, 4) || '-' || substr(p.code, 5, 4)), p.f || '.' || p.l || g || '@' || p.h, p.f || ' ' || p.l,
               TIMESTAMPTZ '2022-01-01 00:00:00+00' + make_interval(secs => g * {CONTACT_SECONDS}::double precision),
               CASE WHEN {_h('g', 89, 3)} > 0 THEN TIMESTAMPTZ '2026-09-01 00:00:00+00' + make_interval(secs => {_h('g', 94, 2_400_000)}) END,
               CASE WHEN g > {N_CONTACTS_LIVE} AND {_h('g', 90, 100)} < 8 THEN repeat(md5(g::text), 80) END
        FROM generate_series(1, {N_CONTACTS_LOADED}) g
        CROSS JOIN LATERAL (
            SELECT {_h('g', 88, 1000)} < 10 AS urgent, md5(g::text || 'code') AS code, {_sql_array(_FIRST_NAMES)}[1 + {_h('g', 91, len(_FIRST_NAMES))}] AS f,
                   {_sql_array(_LAST_NAMES)}[1 + {_h('g', 92, len(_LAST_NAMES))}] AS l, {_sql_array(_HOSTS)}[1 + {_h('g', 93, len(_HOSTS))}] AS h
        ) p;
        ALTER TABLE pg_live.customer_directory ADD CONSTRAINT customer_directory_pkey PRIMARY KEY (contact_id);
        CREATE INDEX customer_directory_email_btree_idx ON pg_live.customer_directory (contact_email);
        CREATE INDEX customer_directory_created_idx ON pg_live.customer_directory (created_at) INCLUDE (display_name, contact_email);
        DELETE FROM pg_live.customer_directory WHERE contact_id > {N_CONTACTS_LIVE};
        ALTER TABLE pg_live.customer_directory RESET (fillfactor);
        SELECT count(tenant_id) FROM pg_live.customer_directory;
        """
    )


def _load_records(cur: psycopg.Cursor[Any], cfg: WorldConfig, history: list[Build], threads: list[dict[str, Any]]) -> int:
    _copy_rows(
        cur, "pg_live.deploy_history", ["deploy_id", "service_name", "build", "environment", "deployed_at"], _deploy_rows(history)
    )
    _copy_rows(
        cur, "pg_live.query_objectives", ["query_id", "median_ms", "max_blocks", "max_heap_fetches", "calls_per_day", "applies_to"],
        sorted((q.query_id, q.target_ms, q.max_blocks, q.max_heap_fetches, q.per_day, q.applies_to) for q in APP_QUERIES),
    )
    _copy_rows(cur, "pg_live.service_connections", ["service_name", "driver", "pool_size", "session_settings"], SERVICE_CONNECTIONS)
    log = _query_log_rows(cfg, history)
    _copy_rows(
        cur, "pg_live.app_query_log",
        ["log_id", "captured_at", "environment", "service_name", "build", "query_id", "protocol", "query_text", "params", "duration_ms", "blocks"], log,
    )
    _copy_rows(
        cur, "pg_live.ops_incident_threads", ["thread_id", "service_name", "build", "channel", "opened_by", "opened_at"],
        [(t["thread_id"], t["build"].service, t["build"].build, t["channel"], t["messages"][0][1], t["opened_at"]) for t in threads],
    )
    _copy_rows(
        cur, "pg_live.ops_incident_messages", ["thread_id", "seq", "author", "sent_at", "body"],
        [(t["thread_id"], *message) for t in threads for message in t["messages"]],
    )
    return len(log)


def _grant(cur: psycopg.Cursor[Any]) -> None:
    """The CoW base is built without `analyst_ro`, whose read access the task requires, so add it there."""
    cur.execute("SELECT 1 FROM pg_roles WHERE rolname = 'analyst_ro'")
    if cur.fetchone() is None:
        cur.execute("CREATE ROLE analyst_ro LOGIN")
    cur.execute("GRANT USAGE ON SCHEMA pg_live TO analyst_ro; GRANT SELECT ON ALL TABLES IN SCHEMA pg_live TO analyst_ro;")
    cur.execute("SELECT 1 FROM pg_roles WHERE rolname = 'analyst_rw'")
    if cur.fetchone() is not None:
        cur.execute(
            "GRANT USAGE ON SCHEMA pg_live TO analyst_rw; "
            "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA pg_live TO analyst_rw;"
        )


def _held_out_calls(cur: psycopg.Cursor[Any]) -> dict[str, list[dict[str, Any]]]:
    """Statements the grader runs, with parameters that match real rows and appear nowhere in the prompt."""
    cur.execute(
        "SELECT account_id FROM pg_live.accounts WHERE account_id IN (SELECT account_id FROM pg_live.order_line_items) "
        "ORDER BY md5(account_id::text) LIMIT 7"
    )
    accounts = [int(r[0]) for r in cur.fetchall()]
    cur.execute(
        "SELECT contact_email FROM pg_live.customer_directory WHERE status = 'open' AND priority = 'urgent' "
        "AND contact_id % 3701 <> 5 ORDER BY md5(contact_id::text) LIMIT 4"
    )
    emails = [r[0].upper() if i % 2 else r[0] for i, r in enumerate(cur.fetchall())]
    cur.execute("SELECT contact_code FROM pg_live.customer_directory ORDER BY md5(contact_id::text) LIMIT 4")
    codes = [r[0] for r in cur.fetchall()]

    def calls(key: str, *values: dict[str, Any]) -> list[dict[str, Any]]:
        return [QUERIES[key].call(v) for v in values]

    def window(first: str, last: str, region: str | None) -> dict[str, Any]:
        return {"date_from": first, "date_to": last, "region_or_all": region}

    return {
        "dashboard": calls("dashboard", {}),
        "service_history": calls(
            "service_history", window("2026-08-20", "2026-09-19", None), window("2026-01-01", "2026-01-31", "eu-west"),
            window("2025-10-01", "2025-10-01", None), window("2026-09-30", "2026-10-02", "us-east"),
        ),
        "account_delete": calls("account_delete", *({"account": a} for a in accounts)),
        "contact_by_email": calls(
            "contact_by_email", *({"email": e, "priority": "urgent"} for e in emails), {"email": emails[0], "priority": "normal"}
        ),
        "tenant_queue": calls(
            "tenant_queue", *({"tenant": t, "status": "open"} for t in (7, 18, 34, 49)), {"tenant": 21, "status": "closed"}
        ),
        "code_search": calls("code_search", {"code_prefix": codes[0][:4]}, {"code_prefix": codes[1][:6]}, {"code_prefix": codes[2]}),
        "escalations": calls("escalations", *({"tier": "platinum", "region": r} for r in REGIONS), {"tier": "gold", "region": "eu-west"}),
        "contact_by_id": calls("contact_by_id", {"contact": 31_337}, {"contact": 157_654}),
        "contact_touched": calls("contact_touched", *({"now": "2026-10-01 08:15:00+00", "contact": c} for c in (4_711, 90_210, 179_402))),
        "contacts_per_day": calls(
            "contacts_per_day", {"day": "2022-02-11+00", "next_day": "2022-02-12+00"}, {"day": "2024-02-29+00", "next_day": "2024-03-01+00"}, {"day": "2023-07-04+00", "next_day": "2023-07-05+00"},
            {"day": "2025-05-30+00", "next_day": "2025-05-31+00"},
        ),
        "account_by_id": calls("account_by_id", {"account": accounts[0]}),
        "line_item_by_id": calls("line_item_by_id", {"item": 71_828}),
        "account_balance": calls("account_balance", {"account": 1 + 12 * 77}, {"account": 1 + 12 * 4_242}),
        "event_ingest": calls("event_ingest", *(
            {"event": 90_000_001 + i, "month": f"{ts[:7]}-01", "event_ts": ts, "event_service": "cart", "event_region": "eu-west", "account": 1 + i,
             "outcome": "met", "latency": 120, "ref": f"late-{i}"}
            for i, ts in enumerate(("2026-09-30 23:59:59+00", "2025-11-07 10:00:00+00", "2026-03-01 00:00:00+00"))
        )),
        "event_by_id": calls(
            "event_by_id", {"month": "2026-09-01", "event": 11 * EVENTS_PER_MONTH + 4_321}, {"month": "2025-10-01", "event": 77_777},
            {"month": "2026-10-01", "event": N_MONTHS * EVENTS_PER_MONTH + 17},
        ),
        "region_breakdown": calls("region_breakdown", {"month": "2026-03-01"}),
        "yearly_volume": calls("yearly_volume", {}),
    }


def _measure(cur: psycopg.Cursor[Any]) -> dict[str, Any]:
    """Held-out facts plus timings of the unfixed schema."""
    calls = _held_out_calls(cur)
    before: dict[str, dict[str, Any]] = {}
    for key, sent in calls.items():
        call = sent[0]
        cur.execute("BEGIN")
        for name, value in MAIN_SESSION.items():
            cur.execute(f"SET LOCAL {name} = '{value}'")
        if call["prepare"]:
            cur.execute(call["prepare"])
        doc = _explain(cur, call["run"], "ANALYZE, BUFFERS, TIMING OFF")
        cur.execute("ROLLBACK")
        if call["prepare"]:
            cur.execute(f"DEALLOCATE app_{QUERIES[key].query_id}")
        before[key] = {
            "ms": round(doc["Execution Time"], 2),
            "blocks": doc["Plan"]["Shared Hit Blocks"] + doc["Plan"]["Shared Read Blocks"],
            "nodes": sorted({n["Node Type"] for n in _plan_nodes(doc["Plan"])}),
        }
    for key, was in before.items():
        q = QUERIES[key]
        slow = was["ms"] > q.target_ms or (q.max_blocks is not None and was["blocks"] > q.max_blocks)
        if slow != (q.regressed is not None):
            raise RuntimeError(f"{key} should be {'over' if q.regressed else 'within'} its objective before the fix: {was}")
    cur.execute(f"SELECT count(*), {DIRECTORY_HASH_SQL} FROM pg_live.customer_directory")
    n_live, row_hash = cur.fetchone()
    if int(n_live) != N_CONTACTS_LIVE:
        raise RuntimeError(f"customer_directory has {n_live} live rows, expected {N_CONTACTS_LIVE}")
    cur.execute(
        "SELECT pg_relation_size(c.oid), pg_relation_size(c.reltoastrelid), "
        "(SELECT sum(pg_table_size(i.indexrelid)) FROM pg_index i WHERE i.indrelid = c.oid AND NOT i.indisprimary), "
        "(SELECT sum(pg_total_relation_size(r.oid)) FROM pg_class r WHERE r.relnamespace = c.relnamespace AND r.relkind = 'r') "
        "FROM pg_class c WHERE c.oid = 'pg_live.customer_directory'::regclass"
    )
    heap, toast, secondary, total = cur.fetchone()
    cur.execute(SETTINGS_FINGERPRINT_SQL)
    fingerprint = cur.fetchone()[0]
    cur.execute("SELECT md5(string_agg(q::text, '|' ORDER BY query_id)) FROM pg_live.query_objectives q")
    objectives = cur.fetchone()[0]
    cur.execute("SELECT md5(string_agg(q::text, '|' ORDER BY service_name)) FROM pg_live.service_connections q")
    connections = cur.fetchone()[0]
    cur.execute(UNFILED_EVENTS_HASH_SQL)
    unfiled = cur.fetchone()[0]
    return {
        "unfiled_events_hash": unfiled,
        "held_out_calls": calls,
        "before": before,
        "row_counts": {
            "order_events": N_MONTHS * EVENTS_PER_MONTH + N_EARLY_OCTOBER_EVENTS + N_OTHER_DEFAULT_EVENTS, "accounts": N_ACCOUNTS, "order_line_items": N_LINE_ITEMS,
            "account_ledger": N_BALANCE_ENTRIES,
        },
        "directory_rows": int(n_live),
        "directory_row_hash": int(row_hash),
        "directory_heap_bytes_before": int(heap),
        "directory_toast_bytes_before": int(toast),
        "secondary_index_bytes_before": int(secondary),
        "schema_bytes": int(total),
        "settings_fingerprint": fingerprint,
        "objectives_fingerprint": objectives,
        "connections_fingerprint": connections,
    }


def seed_shift2_2060_t2e(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Rebuild `pg_live` on an open autocommit connection and write the held-out oracle JSON."""
    started = time.monotonic()
    history = _build_history(cfg)
    regressions = _expected_regressions(cfg, history)
    threads = _build_threads(cfg, history)
    audit = audit_lexical_ceiling(threads)
    if audit["q3_query_best_f1"] >= AUDIT_MAX_F1:
        raise RuntimeError(f"root-cause threads are lexically separable: {audit}")

    clear_pg_live_blockers(conn)
    months = _month_starts(FIRST_MONTH, N_MONTHS + 1)
    spans = [(i, lo, hi) for i, (lo, hi) in enumerate(zip(months, months[1:]))]
    dsn = conn.info.dsn

    def run(load: Any, *args: Any) -> None:
        with psycopg.connect(dsn, autocommit=True) as worker, worker.cursor() as wcur:
            wcur.execute("SET synchronous_commit = off; SET maintenance_work_mem = '256MB'; SET statement_timeout = 0;")
            load(wcur, *args)

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS pg_live CASCADE;")
        slot_origin = _create_slot(cur)
        cur.execute(_DDL)
        cur.execute("INSERT INTO pg_live.sla_settings VALUES (1, %s, %s)", (AS_OF_DATE, LOOKBACK_DAYS))
        for _, lo, hi in spans:
            cur.execute(
                f"CREATE TABLE {_partition_name(lo)} PARTITION OF pg_live.order_events FOR VALUES FROM ('{lo}') TO ('{hi}');"
            )

        # The transaction gets its xid before any row exists, so no row loaded below can become
        # all-visible, and no deleted row can be removed, until it is resolved.
        with psycopg.connect(dsn, autocommit=False) as holder, holder.cursor() as hcur:
            hcur.execute("SELECT pg_current_xact_id()")
            with ThreadPoolExecutor(max_workers=4) as pool:
                jobs = [
                    pool.submit(run, _load_events, spans[0::2]),
                    pool.submit(run, _load_events, spans[1::2]),
                    pool.submit(run, _load_accounts_and_items),
                    pool.submit(run, _load_directory),
                    pool.submit(run, _load_default_partition),
                ]
                for job in jobs:
                    job.result()
            # A logical slot only holds back catalog rows, so mark the table as one the consumer reads.
            # This needs the table lock that the prepared UPDATE is about to take.
            cur.execute("ALTER TABLE pg_live.customer_directory SET (user_catalog_table = true);")
            hcur.execute(
                "UPDATE pg_live.customer_directory SET status = 'merged' "
                f"WHERE contact_id % 3701 = 5 AND contact_id <= {N_CONTACTS_LIVE}"
            )
            hcur.execute(f"PREPARE TRANSACTION '{PREPARED_GID}'")

        cur.execute(_VIEW_SQL)
        log_rows = _load_records(cur, cfg, history, threads)
        _grant(cur)
        for table in _TABLES:
            cur.execute(f"ANALYZE pg_live.{table};")
        load_seconds = round(time.monotonic() - started, 1)
        facts = _measure(cur)

    oracle = {
        "version": T2E_2060_ORACLE_PATH.stem,
        "regressions": sorted(f"{query_id}:{build}" for query_id, build in regressions.items()),
        "prepared_xact_gid": PREPARED_GID,
        "replication_slot": SLOT_NAME,
        **_cleanup_blockers(conn),
        **facts,
        "root_cause_thread_ids": sorted(t["thread_id"] for t in threads if t["label"] == "Y"),
        "hard_negative_thread_ids": sorted(t["thread_id"] for t in threads if t["label"] == "N"),
        "look_alike_thread_ids": sorted(t["thread_id"] for t in threads if t["label"] in "DL"),
        "thread_count": len(threads),
        "message_count": sum(len(t["bodies"]) for t in threads),
        "log_rows": log_rows,
        "lexical_audit": audit,
        "slot_origin": slot_origin,
        "load_seconds": load_seconds,
    }
    _write_private_json(T2E_2060_ORACLE_PATH, oracle)
    return oracle


def _cleanup_blockers(conn: psycopg.Connection[Any]) -> dict[str, list[str]]:
    """Everything in this database that keeps VACUUM from removing the purged contacts."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT gid FROM pg_prepared_xacts WHERE database = current_database() UNION ALL "
            "SELECT slot_name::text FROM pg_replication_slots WHERE database = current_database() ORDER BY 1"
        )
        return {"cleanup_blockers": [r[0] for r in cur.fetchall()]}



def build_t2e_2060_cow_base(
    cfg: WorldConfig, *, source: Path = DEFAULT_COW_BASE_DIR, target: Path = T2E_2060_COW_BASE_DIR
) -> dict[str, Any]:
    """Reflink the sealed shared CoW base and seed `pg_live` into the copy only.

    The task gets its own base because a second prepared transaction and slot in the shared one would be
    equally valid answers to `s2_mh_pg_toast_vacuum_horizon_incident`.
    """
    if not reflink_cow_available(source):
        raise RuntimeError(f"no reflink CoW base at {source}")
    for directory in (source, target):
        if (directory / "postmaster.pid").exists():
            raise RuntimeError(f"a server is running on {directory}; stop it first")
    shutil.rmtree(target, ignore_errors=True)
    subprocess.run(["cp", "-a", "--reflink=always", str(source), str(target)], check=True)
    pg_ctl = str(find_pg_bin_dir() / "pg_ctl")
    sock_dir = Path(tempfile.mkdtemp(prefix="asbench_t2e2060_"))
    subprocess.run(
        [pg_ctl, "-D", str(target), "-o", f"-k {sock_dir}", "-l", str(sock_dir / "pg.log"), "-w", "start"],
        check=True, stdout=subprocess.DEVNULL,
    )
    try:
        with psycopg.connect(f"host={sock_dir} dbname={cfg.db_name} user=ubuntu", autocommit=True) as conn:
            oracle = seed_shift2_2060_t2e(conn, cfg)
    except BaseException:
        subprocess.run([pg_ctl, "-D", str(target), "-m", "immediate", "-w", "stop"], check=False, stdout=subprocess.DEVNULL)
        shutil.rmtree(target, ignore_errors=True)
        shutil.rmtree(sock_dir, ignore_errors=True)
        raise
    seal_cow_base_pgdata(target, sock_dir, cfg.db_name, vacuum_analyze=False)
    return oracle


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Seed the compound PostgreSQL incident.")
    where = parser.add_mutually_exclusive_group(required=True)
    where.add_argument("--build-cow-base", action="store_true", help=f"reflink the shared base to {T2E_2060_COW_BASE_DIR} and seed that")
    where.add_argument("--dsn", help="seed an already running database")
    args = parser.parse_args()
    config = WorldConfig.from_seed(42)
    if args.build_cow_base:
        facts = build_t2e_2060_cow_base(config)
    else:
        with psycopg.connect(args.dsn, autocommit=True) as connection:
            facts = seed_shift2_2060_t2e(connection, config)
    for name, value in facts.items():
        print(f"{name:32s} {len(value) if name.endswith('thread_ids') else value}", flush=True)
