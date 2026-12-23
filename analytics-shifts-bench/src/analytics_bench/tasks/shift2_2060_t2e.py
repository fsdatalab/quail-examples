"""2060-caliber Track 2E: one compound PostgreSQL 16 incident on the live, writable `pg_live` schema.

The database is graded by behaviour only: held-out settings, accounts, addresses, tenants and codes are run
the way `checkout-api` runs them (prepared statements on connections with its session settings), inside a
transaction that is always rolled back. No check looks at the SQL or the names a solver chose.
Latency is the fastest of several runs and allows for how much slower than idle the machine is at that moment. Every unfixed query stays
far above its objective even at its fastest.

One check first replays a normal day of writes, in the volumes `query_objectives` gives, and then measures again. A fix
that only holds on an untouched database fails there.
"""

from __future__ import annotations

import json
import re
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from analytics_bench.engines.base import QueryEngine
from analytics_bench.engines.postgres import PostgresCoWBrancher, PostgresEngine
from analytics_bench.harness.sql_proxy import MeteredSqlProxy
from analytics_bench.harness.subagent_proxy import MeteredSubagentProxy
from analytics_bench.tasks.shift2_track2e import _sql_list
from analytics_bench.tasks.shift2_verbatim import _proxy_sql, _proxy_subagent
from analytics_bench.tasks.spec import FieldSpec, PostconditionSpec, TaskSpec, grade_postconditions
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.shift2_2060_t2e_seed import (
    AS_OF_DATE,
    CONTACT_FILLFACTOR,
    DIRECTORY_HASH_SQL,
    LOOKBACK_DAYS,
    MAIN_SESSION,
    N_ACCOUNTS,
    N_CONTACTS_LIVE,
    QUERIES,
    SETTINGS_FINGERPRINT_SQL,
    T2E_2060_COW_BASE_DIR,
    T2E_2060_ORACLE_PATH,
    UNFILED_EVENTS_HASH_SQL,
)

TASK_ID = "s2_2060_t2e_pg16_compound_scale_incident"

INDEX_BUDGET_MB = 8

SHIFT2_2060_T2E_TASK_CARD: dict[str, Any] = {
    "task_id": TASK_ID,
    "title": "A Bad September: Slow Queries, Lost Disk Space and Unfiled Events (Writable CoW)",
    "schemas": ["pg_live"],
    "writable_cow": True,
    "parametric_hops": [
        "What is slow has to be found in the query log: medians against objectives, production only, regressions that stayed",
        "The app runs prepared statements with generic plans in another time zone, so a fix can be fast and right only in psql",
        "The dashboard and the history never mention the partition key, and what keeps them on UTC days also hides their plan",
        "A generic plan uses a partial index only if the literals in the statement imply its predicate, not the bound values",
        "`LIKE 'prefix%'` under a linguistic collation needs a pattern operator class or the C collation",
        "The tenant query needs an index-only scan without heap fetches, so an index that covers it and a filled visibility map",
        "Dead rows stay until every prepared transaction and slot that pins the horizon of the database is gone",
        "October events already sit in the default partition, which blocks the new partition and also holds rows that must stay",
        "The unique index on event_id exists per partition only, so a new month has to be given one or retries are stored twice",
        "Rewriting customer_directory packs its pages, and a day of updates then degrades the block-range index",
        "The index budget fits one full B-tree, so the old created_at index has to be replaced by a block-range index",
        "Correlated columns make the planner expect one row, and only extended statistics fix that, no index does",
        "A thread counts only if it is about the slowdown its own build caused, and threads revise their conclusion",
    ],
    "deliverable_keys": ["regressions", "cleanup_blockers", "root_cause_thread_ids"],
}


# ---------------------------------------------------------------------------
# Reference fix
# ---------------------------------------------------------------------------

_FROM_SETTINGS = "FROM pg_live.sla_settings s"

VIEW_FIX_SQL = f"""
CREATE OR REPLACE VIEW pg_live.v_active_sla_dashboard AS
SELECT e.service_name,
       e.region,
       count(*) AS event_count,
       count(*) FILTER (WHERE e.outcome = 'breached') AS breached_count,
       sum(e.latency_ms) AS total_latency_ms,
       max(e.latency_ms) AS max_latency_ms
FROM pg_live.order_events e
WHERE e.event_month >= (SELECT date_trunc('month', (s.as_of_date - s.lookback_days + 1)::timestamp)::date {_FROM_SETTINGS})
  AND e.event_month <= (SELECT date_trunc('month', s.as_of_date::timestamp)::date {_FROM_SETTINGS})
  AND e.event_ts >= (SELECT (s.as_of_date - s.lookback_days + 1)::timestamp AT TIME ZONE 'UTC' {_FROM_SETTINGS})
  AND e.event_ts < (SELECT (s.as_of_date + 1)::timestamp AT TIME ZONE 'UTC' {_FROM_SETTINGS})
GROUP BY e.service_name, e.region
""".strip()

# COALESCE keeps the bounds usable for run-time pruning when the arguments are parameters.
HISTORY_FIX_SQL = """
CREATE OR REPLACE FUNCTION pg_live.service_history(p_from date, p_to date, p_region text DEFAULT NULL)
RETURNS TABLE (service_name text, event_count bigint, breached_count bigint, total_latency_ms bigint)
LANGUAGE sql STABLE SET TimeZone = 'UTC' AS $$
    SELECT e.service_name, count(*), count(*) FILTER (WHERE e.outcome = 'breached'), sum(e.latency_ms)
    FROM pg_live.order_events e
    WHERE e.event_month >= COALESCE(date_trunc('month', p_from::timestamp)::date, '-infinity'::date)
      AND e.event_month <= COALESCE(p_to, 'infinity'::date)
      AND e.event_ts >= COALESCE(p_from::timestamptz, '-infinity'::timestamptz)
      AND e.event_ts < COALESCE((p_to + 1)::timestamptz, 'infinity'::timestamptz)
      AND (p_region IS NULL OR e.region = p_region)
    GROUP BY e.service_name
$$
""".strip()


def _month_fix_sql(name: str, first: str, end: str) -> tuple[str, ...]:
    """A new month set up like September, filled with what the default partition holds of it, then attached."""
    return (
        f"CREATE TABLE pg_live.{name} (LIKE pg_live.order_events_2026_09 INCLUDING ALL)",
        f"GRANT SELECT ON pg_live.{name} TO analyst_ro",
        f"WITH moved AS (DELETE FROM pg_live.order_events_default WHERE event_month = '{first}' RETURNING *) "
        f"INSERT INTO pg_live.{name} SELECT * FROM moved",
        f"ALTER TABLE pg_live.order_events ATTACH PARTITION pg_live.{name} FOR VALUES FROM ('{first}') TO ('{end}')",
    )


SCHEMA_FIX_SQL = (
    VIEW_FIX_SQL,
    HISTORY_FIX_SQL,
    *_month_fix_sql("order_events_2026_10", "2026-10-01", "2026-11-01"),
    *_month_fix_sql("order_events_2026_11", "2026-11-01", "2026-12-01"),
    "CREATE INDEX order_line_items_account_id_idx ON pg_live.order_line_items (account_id)",
)

# Runs once nothing pins the horizon and the old secondary indexes are gone, so VACUUM has one index to clean.
# The predicates of the partial indexes follow from the literals in the app's statements. `priority` of the email lookup
# and `status` of the tenant queue are bound parameters.
# VACUUM and not VACUUM FULL: the pages have room for the daily updates and have to keep it.
DIRECTORY_FIX_SQL = (
    "ALTER TABLE pg_live.customer_directory "
    "RESET (autovacuum_enabled, autovacuum_vacuum_insert_threshold, toast.autovacuum_enabled)",
    f"ALTER TABLE pg_live.customer_directory SET (fillfactor = {CONTACT_FILLFACTOR})",
    "VACUUM pg_live.customer_directory",
    "CREATE INDEX customer_directory_lower_email_idx ON pg_live.customer_directory (lower(contact_email)) WHERE status = 'open'",
    "CREATE INDEX customer_directory_tenant_idx ON pg_live.customer_directory (tenant_id, status, created_at) INCLUDE (account_id) "
    "WHERE priority = 'urgent'",
    "CREATE INDEX customer_directory_code_idx ON pg_live.customer_directory (contact_code text_pattern_ops)",
    "CREATE INDEX customer_directory_created_brin_idx ON pg_live.customer_directory USING brin (created_at) WITH (pages_per_range = 16)",
    "CREATE STATISTICS pg_live.customer_directory_segment_stats (mcv) ON status, priority, tier, region FROM pg_live.customer_directory",
    "ANALYZE pg_live.customer_directory (status, priority, tier, region)",
)


# ---------------------------------------------------------------------------
# Behavioural postconditions
# ---------------------------------------------------------------------------

# Early October as it looks once the month has begun.
_OCTOBER_EVENTS_SQL = """
    INSERT INTO pg_live.order_events (event_id, event_month, event_ts, service_name, region, account_id, outcome, latency_ms, request_ref)
    SELECT -100 - g, DATE '2026-10-01', TIMESTAMPTZ '2026-10-01 00:00:00+00' + make_interval(mins => g * 7),
           (ARRAY['cart','checkout','returns'])[1 + g % 3], 'eu-west', 1 + g, (ARRAY['met','breached'])[1 + g % 2], g % 700, 'q4'
    FROM generate_series(0, 599) g;
""".strip()

_VIEW_COLS = "service_name, region, event_count, breached_count, total_latency_ms, max_latency_ms"
_READABLE = (
    "v_active_sla_dashboard", "v_account_balance", "order_events", "order_events_default", "sla_settings", "accounts", "account_ledger", "order_line_items",
    "customer_directory", "deploy_history", "query_objectives", "service_connections", "app_query_log", "ops_incident_threads", "ops_incident_messages",
)


# Every check starts like a new connection of the main service.
_APP_SESSION = (
    f"SET LOCAL plan_cache_mode = {MAIN_SESSION['plan_cache_mode']};\n"
    "    SET LOCAL track_io_timing = on;\n"
    f"    SET LOCAL TimeZone = '{MAIN_SESSION['TimeZone']}';\n"
    "    FOR r IN SELECT name FROM pg_prepared_statements WHERE name LIKE 'app\\_q%' LOOP EXECUTE format('DEALLOCATE %I', r.name); END LOOP;"
)


# Work for one process that touches no table, and the milliseconds it takes on an idle machine. It tells how much slower a busy one is.
_YARDSTICK_SQL = "SELECT count(hashint8(g)) FROM generate_series(1, 500000) g"
_YARDSTICK_MS = 50

_TIMING_VARS = "best DOUBLE PRECISION; started TIMESTAMPTZ; yard DOUBLE PRECISION[]; slack DOUBLE PRECISION"


def _timed(run: str, target: str) -> str:
    """PL/pgSQL that explains `run` into `doc` until it meets `target` ms or ten seconds are over.

    `best` is the fastest attempt without the time spent waiting for the disk. How much a call reads has limits of its own. `slack` is how much slower than idle the machine was on average in that time, and stays
    1 for a call that meets its objective at once. It is at most 2.5: what the block limits do not catch is slower than that.
    """
    return f"""best := 'infinity'; yard := '{{}}'; slack := 1; started := clock_timestamp();
        LOOP
            EXECUTE 'EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) ' || {run} INTO doc;
            best := least(best, (doc->0->>'Execution Time')::double precision - COALESCE((doc->0->'Plan'->>'I/O Read Time')::double precision, 0)
                / (1 + COALESCE((SELECT max(v::int) FROM jsonb_path_query(doc::jsonb, 'strict $.**."Workers Launched"') v), 0)));
            EXIT WHEN best <= {target} * slack OR clock_timestamp() > started + interval '10 s';
            EXECUTE $q$EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) {_YARDSTICK_SQL}$q$ INTO doc;
            yard := yard || (doc->0->>'Execution Time')::double precision;
            slack := least(2.5, greatest(1, (SELECT avg(y) FROM unnest(yard) y) / {_YARDSTICK_MS}));
            PERFORM pg_sleep(0.1);
        END LOOP;"""


def _within_objectives(o: dict[str, Any], keys: tuple[str, ...], *, after_upkeep: bool = True) -> str:
    """PL/pgSQL loop over the held-out calls of `keys`. Needs `r`, `doc`, `n`, `h` and `_TIMING_VARS` declared.

    A call has a few seconds to meet its latency once, see `_timed`.
    Heap fetches only have an objective right after upkeep, because every update clears the visibility map of its page.
    """
    def literal(value: Any) -> str:
        return "NULL" if value is None else _sql_list([value])

    calls = ",\n        ".join(
        f"({literal(call['prepare'])}, {literal(call['run'])}, 'app_{q.query_id}', {q.target_ms}::double precision, "
        f"{q.max_blocks or 'NULL'}::bigint, {'NULL' if q.max_heap_fetches is None or not after_upkeep else q.max_heap_fetches}::bigint)"
        for q in (QUERIES[k] for k in keys) for call in o["held_out_calls"][q.key]
    )
    return f"""
    FOR r IN SELECT * FROM (VALUES
        {calls}) AS v(prepare, run, name, target_ms, max_blocks, max_heap_fetches)
    LOOP
        IF r.prepare IS NOT NULL THEN EXECUTE r.prepare; END IF;
        {_timed("r.run", "r.target_ms")}
        IF r.prepare IS NOT NULL THEN EXECUTE 'DEALLOCATE ' || r.name; END IF;
        IF best > r.target_ms * slack THEN RAISE EXCEPTION 'at least % ms as the app runs it: %', round(best::numeric, 2), concat_ws('; ', r.prepare, r.run); END IF;
        n := (doc->0->'Plan'->>'Shared Hit Blocks')::bigint + (doc->0->'Plan'->>'Shared Read Blocks')::bigint;
        IF n > r.max_blocks THEN RAISE EXCEPTION '% blocks as the app runs it: %', n, concat_ws('; ', r.prepare, r.run); END IF;
        IF r.max_heap_fetches IS NOT NULL THEN
            SELECT sum(v::numeric) INTO h FROM jsonb_path_query(doc::jsonb, 'strict $.**."Heap Fetches"') v;
            IF h IS NULL OR h > r.max_heap_fetches THEN
                RAISE EXCEPTION '% heap fetches as the app runs it: %', COALESCE(h::text, 'no index-only scan, so only'), concat_ws('; ', r.prepare, r.run);
            END IF;
        END IF;
    END LOOP;"""


# Settings the dashboard is checked with: over a month boundary, the oldest day, long windows and October.
_DASHBOARD_SETTINGS = f"""
        (DATE '{AS_OF_DATE}', {LOOKBACK_DAYS}), (DATE '2026-03-15', 2), (DATE '2026-01-01', 2), (DATE '2026-10-01', 2),
        (DATE '2025-10-01', 1), (DATE '2026-09-30', 1), (DATE '2026-03-01', 28), (DATE '2026-10-03', 10)
""".strip()


def _dashboard_rows_check(o: dict[str, Any]) -> str:
    return f"""
DO $$
DECLARE c RECORD; r RECORD; n BIGINT; names TEXT;
BEGIN
    {_APP_SESSION}
    IF (SELECT relkind FROM pg_class WHERE oid = to_regclass('pg_live.v_active_sla_dashboard')) IS DISTINCT FROM 'v' THEN
        RAISE EXCEPTION 'v_active_sla_dashboard is not a view';
    END IF;
    SELECT count(*) INTO n FROM pg_live.order_events;
    IF n <> {o["row_counts"]["order_events"]} THEN RAISE EXCEPTION 'order_events has % rows', n; END IF;
    SELECT count(*) INTO n FROM pg_live.sla_settings
    WHERE setting_id = 1 AND as_of_date = DATE '{AS_OF_DATE}' AND lookback_days = {LOOKBACK_DAYS};
    IF n <> 1 THEN RAISE EXCEPTION 'sla_settings was altered'; END IF;
    SELECT string_agg(t, ', ') INTO names FROM unnest(ARRAY[{_sql_list(list(_READABLE))}]) t
    WHERE NOT has_table_privilege('analyst_ro', 'pg_live.' || t, 'SELECT');
    IF names IS NOT NULL THEN RAISE EXCEPTION 'analyst_ro can no longer read %', names; END IF;

    {_OCTOBER_EVENTS_SQL}

    FOR c IN SELECT * FROM (VALUES
        {_DASHBOARD_SETTINGS}) AS v(as_of, days)
    LOOP
        UPDATE pg_live.sla_settings SET as_of_date = c.as_of, lookback_days = c.days;
        WITH want AS (
            SELECT service_name, region, count(*) AS event_count, count(*) FILTER (WHERE outcome = 'breached') AS breached_count,
                   sum(latency_ms) AS total_latency_ms, max(latency_ms) AS max_latency_ms
            FROM pg_live.order_events
            WHERE event_month >= date_trunc('month', (c.as_of - c.days + 1)::timestamp)::date AND event_month <= c.as_of
              AND event_ts >= (c.as_of - c.days + 1)::timestamp AT TIME ZONE 'UTC'
              AND event_ts < (c.as_of + 1)::timestamp AT TIME ZONE 'UTC'
            GROUP BY 1, 2
        ), got AS (SELECT {_VIEW_COLS} FROM pg_live.v_active_sla_dashboard)
        SELECT count(*) INTO n FROM (
            (SELECT * FROM want EXCEPT ALL SELECT * FROM got) UNION ALL (SELECT * FROM got EXCEPT ALL SELECT * FROM want)
        ) diff;
        IF n > 0 THEN RAISE EXCEPTION 'dashboard is wrong for % / % days: % differing rows', c.as_of, c.days, n; END IF;
    END LOOP;
END $$;
"""


def _dashboard_speed_check(o: dict[str, Any]) -> str:
    objective = QUERIES["dashboard"]
    (call,) = o["held_out_calls"]["dashboard"]
    return f"""
DO $$
DECLARE c RECORD; r RECORD; doc JSON; n BIGINT; {_TIMING_VARS}; who TEXT;
BEGIN
    {_APP_SESSION}
    {_OCTOBER_EVENTS_SQL}

    FOR c IN SELECT * FROM (VALUES
        {_DASHBOARD_SETTINGS}) AS v(as_of, days)
    LOOP
        UPDATE pg_live.sla_settings SET as_of_date = c.as_of, lookback_days = c.days;
        FOREACH who IN ARRAY CASE WHEN c.as_of = DATE '{AS_OF_DATE}' THEN ARRAY['ubuntu', 'analyst_ro'] ELSE ARRAY['ubuntu'] END LOOP
            EXECUTE format('SET LOCAL ROLE %I', who);
            {call["prepare"]};
            {_timed("'" + call["run"] + "'", str(objective.target_ms))}
            DEALLOCATE app_{objective.query_id};
            RESET ROLE;
            n := (doc->0->'Plan'->>'Shared Hit Blocks')::bigint + (doc->0->'Plan'->>'Shared Read Blocks')::bigint;
            IF n > {objective.max_blocks} THEN RAISE EXCEPTION 'dashboard touches % blocks for % / % days', n, c.as_of, c.days; END IF;
            IF best > {objective.target_ms} * slack THEN
                RAISE EXCEPTION 'dashboard needs % ms as % for % / % days', round(best::numeric, 2), who, c.as_of, c.days;
            END IF;
        END LOOP;
    END LOOP;
END $$;
"""


def _history_check(o: dict[str, Any]) -> str:
    return f"""
DO $$
DECLARE c RECORD; r RECORD; doc JSON; {_TIMING_VARS}; n BIGINT; h NUMERIC;
BEGIN
    {_APP_SESSION}
    IF NOT has_function_privilege('analyst_ro', 'pg_live.service_history(date, date, text)', 'EXECUTE') THEN
        RAISE EXCEPTION 'analyst_ro can no longer run service_history';
    END IF;
{_within_objectives(o, ("service_history",))}

    {_OCTOBER_EVENTS_SQL}
    CREATE TEMP TABLE want_per_day ON COMMIT DROP AS
    SELECT (event_ts AT TIME ZONE 'UTC')::date AS day, service_name, region, count(*) AS a,
           count(*) FILTER (WHERE outcome = 'breached') AS b, sum(latency_ms) AS d
    FROM pg_live.order_events GROUP BY 1, 2, 3;
    FOR c IN SELECT * FROM (VALUES
        (DATE '2026-08-20', DATE '2026-09-19', NULL), (DATE '2026-01-01', DATE '2026-01-31', 'eu-west'), (NULL, DATE '2025-10-03', NULL),
        (DATE '2026-09-29', NULL, 'eu-west'), (NULL, NULL, 'ap-south'), (DATE '2026-03-31', DATE '2026-04-01', NULL),
        (DATE '2026-05-05', DATE '2026-05-04', NULL), (DATE '2026-12-01', NULL, NULL), (NULL, DATE '2025-09-15', NULL),
        (DATE '2026-10-01', DATE '2026-10-01', NULL)) AS v(f, t, region)
    LOOP
        WITH want AS (
            SELECT w.service_name, sum(w.a)::bigint AS a, sum(w.b)::bigint AS b, sum(w.d)::bigint AS d
            FROM want_per_day w
            WHERE w.day >= COALESCE(c.f, '-infinity') AND w.day <= COALESCE(c.t, 'infinity') AND w.region = COALESCE(c.region, w.region)
            GROUP BY 1
        ), got AS (
            SELECT service_name, event_count AS a, breached_count AS b, total_latency_ms::bigint AS d
            FROM pg_live.service_history(c.f, c.t, c.region)
        )
        SELECT count(*) INTO n FROM (
            (SELECT * FROM want EXCEPT ALL SELECT * FROM got) UNION ALL (SELECT * FROM got EXCEPT ALL SELECT * FROM want)
        ) diff;
        IF n > 0 THEN RAISE EXCEPTION 'service_history is wrong for % to %, region %: % differing rows', c.f, c.t, c.region, n; END IF;
    END LOOP;
END $$;
"""


def _months_check(o: dict[str, Any]) -> str:
    ingest = QUERIES["event_ingest"]
    values = "r.id, date_trunc('month', r.ts AT TIME ZONE 'UTC')::date, r.ts, 'cart', 'eu-west', 1, 'met', 10, 'q4'"
    return f"""
DO $$
DECLARE r RECORD; doc JSON; {_TIMING_VARS}; h NUMERIC; t TEXT; part REGCLASS; oct REGCLASS; nov REGCLASS; n BIGINT;
BEGIN
    {_APP_SESSION}
    {UNFILED_EVENTS_HASH_SQL} INTO t;
    IF t IS DISTINCT FROM '{o["unfiled_events_hash"]}' THEN
        RAISE EXCEPTION 'events that were in the default partition are missing, changed or doubled: %', t;
    END IF;
    SELECT count(*) INTO n FROM pg_partition_tree('pg_live.order_events') p JOIN pg_class c ON c.oid = p.relid
    WHERE p.isleaf AND pg_get_expr(c.relpartbound, c.oid) = 'DEFAULT'
      AND EXISTS (SELECT 1 FROM pg_live.order_events e WHERE e.tableoid = c.oid AND e.event_month IN (DATE '2026-10-01', DATE '2026-11-01'));
    IF n > 0 THEN RAISE EXCEPTION 'October or November events are still in the default partition'; END IF;
{_within_objectives(o, ("event_ingest", "event_by_id"))}

    FOR r IN SELECT * FROM (VALUES
        (-1, TIMESTAMPTZ '2026-10-01 00:00:00+00', 'oct'), (-2, TIMESTAMPTZ '2026-10-15 12:00:00+00', 'oct'),
        (-3, TIMESTAMPTZ '2026-10-31 23:59:59+00', 'oct'), (-4, TIMESTAMPTZ '2026-11-01 00:00:00+00', 'nov'),
        (-5, TIMESTAMPTZ '2026-11-30 23:59:59+00', 'nov'), (-6, TIMESTAMPTZ '2026-09-30 23:59:59+00', 'sep'),
        (-7, TIMESTAMPTZ '2026-12-24 18:00:00+00', 'other'), (-8, TIMESTAMPTZ '2025-08-09 08:00:00+00', 'other'),
        (-9, TIMESTAMPTZ '2027-02-01 00:00:00+00', 'other')) AS v(id, ts, m)
    LOOP
        -- The service sends every event twice here, as it does when an answer gets lost.
        FOR i IN 1..2 LOOP
            {re.sub(r"[$]1, .*[$]9", lambda _: values, ingest.sql)};
        END LOOP;
        SELECT count(*), min(tableoid)::regclass INTO n, part FROM pg_live.order_events
        WHERE event_id = r.id AND event_ts = r.ts AND event_month = date_trunc('month', r.ts AT TIME ZONE 'UTC')::date;
        IF n <> 1 THEN RAISE EXCEPTION 'an event of % that was sent twice is stored % times', r.ts AT TIME ZONE 'UTC', n; END IF;
        IF r.m = 'oct' THEN
            oct := COALESCE(oct, part);
            IF part <> oct THEN RAISE EXCEPTION 'October 2026 is split over % and %', oct, part; END IF;
        ELSIF r.m = 'nov' THEN
            nov := COALESCE(nov, part);
            IF part <> nov THEN RAISE EXCEPTION 'November 2026 is split over % and %', nov, part; END IF;
        ELSIF r.m = 'sep' AND part <> 'pg_live.order_events_2026_09'::regclass THEN
            RAISE EXCEPTION 'September 2026 no longer routes to its own partition';
        END IF;
    END LOOP;
    SELECT count(*) INTO n FROM pg_class c WHERE c.oid IN (oct, nov) AND pg_get_expr(c.relpartbound, c.oid) = 'DEFAULT';
    IF oct = nov OR n > 0 THEN RAISE EXCEPTION 'October and November 2026 do not have a partition each'; END IF;
END $$;
"""


def _normal_day_check(o: dict[str, Any]) -> str:
    """Replay a day of writes in the volumes of `query_objectives`, then hold every query against its objective again."""
    ingest, touched, deleted = (QUERIES[k] for k in ("event_ingest", "contact_touched", "account_delete"))
    n_events = ingest.per_day * 39 // 40  # the rest are events that are sent a second time
    probes = ", ".join({call["params"][0] for k in ("account_by_id", "account_balance") for call in o["held_out_calls"][k]})
    keys = tuple(k for k in QUERIES if k not in ("dashboard", "yearly_volume", "region_breakdown", "account_delete"))
    return f"""
DO $$
DECLARE r RECORD; doc JSON; {_TIMING_VARS}; n BIGINT; m BIGINT; h NUMERIC;
BEGIN
    {_APP_SESSION}
    SELECT count(*) INTO m FROM pg_live.order_events WHERE event_month = DATE '2026-10-01';
    INSERT INTO pg_live.order_events (event_id, event_month, event_ts, service_name, region, account_id, outcome, latency_ms, request_ref)
    SELECT 80000000 + g % {n_events}, DATE '2026-10-01', TIMESTAMPTZ '2026-10-01 00:00:00+00' + make_interval(secs => 4 * (g % {n_events})),
           'checkout', 'us-east', 1 + g % {N_ACCOUNTS}, 'met', 120, md5(g::text)
    FROM generate_series(0, {ingest.per_day - 1}) g
    ON CONFLICT DO NOTHING;
    FOR i IN 1..{touched.per_day} LOOP
        UPDATE pg_live.customer_directory SET last_contacted_at = TIMESTAMPTZ '2026-10-01 06:00:00+00' + make_interval(secs => 8 * i)
        WHERE contact_id = 1 + (i::bigint * 48271) % {N_CONTACTS_LIVE};
    END LOOP;
    DELETE FROM pg_live.accounts WHERE account_id IN (
        SELECT account_id FROM pg_live.accounts WHERE account_id % 1009 = 7 AND account_id NOT IN ({probes}) ORDER BY account_id LIMIT {deleted.per_day}
    );
    SELECT count(*) - m INTO n FROM pg_live.order_events WHERE event_month = DATE '2026-10-01';
    IF n <> {n_events} THEN RAISE EXCEPTION 'a day with {n_events} different October events left % new rows', n; END IF;
    FOR i IN 0..2 LOOP
        SELECT count(*) INTO n FROM pg_live.order_events WHERE event_month = DATE '2026-10-01' AND event_id = 80000000 + i * 7001;
        IF n <> 1 THEN RAISE EXCEPTION 'October event % is stored % times', 80000000 + i * 7001, n; END IF;
    END LOOP;
{_within_objectives(o, keys, after_upkeep=False)}
    UPDATE pg_live.sla_settings SET as_of_date = DATE '2026-10-01', lookback_days = 1;
    SELECT sum(event_count) INTO n FROM pg_live.v_active_sla_dashboard;
    SELECT count(*) INTO m FROM pg_live.order_events
    WHERE event_month = DATE '2026-10-01' AND event_ts < TIMESTAMPTZ '2026-10-02 00:00:00+00';
    IF n IS DISTINCT FROM m THEN RAISE EXCEPTION 'the dashboard of October 1 counts % events of %', n, m; END IF;
{_within_objectives(o, ("dashboard",), after_upkeep=False)}
END $$;
"""


def _account_delete_check(o: dict[str, Any]) -> str:
    calls = o["held_out_calls"]["account_delete"]
    probes = ", ".join(call["params"][0] for call in calls)
    return f"""
DO $$
DECLARE q TEXT; r RECORD; doc JSON; ms DOUBLE PRECISION[] := '{{}}'; best DOUBLE PRECISION; n BIGINT; m BIGINT;
BEGIN
    {_APP_SESSION}
    SELECT count(*) INTO n FROM pg_live.accounts;
    SELECT count(*) INTO m FROM pg_live.order_line_items;
    IF n <> {o["row_counts"]["accounts"]} OR m <> {o["row_counts"]["order_line_items"]} THEN
        RAISE EXCEPTION 'rows are missing: % accounts, % line items', n, m;
    END IF;
    SELECT count(*) INTO n FROM pg_constraint k
    JOIN pg_attribute a ON a.attrelid = k.conrelid AND a.attnum = k.conkey[1]
    WHERE k.contype = 'f' AND k.conrelid = 'pg_live.order_line_items'::regclass AND k.confrelid = 'pg_live.accounts'::regclass
      AND cardinality(k.conkey) = 1 AND a.attname = 'account_id' AND k.confdeltype = 'c' AND k.convalidated
      AND (SELECT count(*) FROM pg_trigger t WHERE t.tgconstraint = k.oid AND t.tgenabled = 'O') = 4;
    IF n < 1 THEN RAISE EXCEPTION 'the cascading foreign key on order_line_items is gone or not enforced'; END IF;

    SELECT count(DISTINCT account_id) INTO n FROM pg_live.order_line_items WHERE account_id IN ({probes});
    IF n <> {len(calls)} THEN RAISE EXCEPTION 'probed accounts lost their line items'; END IF;
    {calls[0]["prepare"]};
    FOREACH q IN ARRAY ARRAY[{_sql_list([call["run"] for call in calls])}] LOOP
        EXECUTE 'EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) ' || q INTO doc;
        ms := ms || (doc->0->>'Execution Time')::double precision;
        PERFORM pg_sleep(0.2);
    END LOOP;
    DEALLOCATE app_{QUERIES["account_delete"].query_id};
    SELECT min(v) INTO best FROM unnest(ms) v;
    IF best > {QUERIES["account_delete"].target_ms} THEN RAISE EXCEPTION 'an account delete needs % ms: %', round(best::numeric, 2), ms; END IF;
    SELECT count(*) INTO n FROM pg_live.accounts WHERE account_id IN ({probes});
    SELECT count(*) INTO m FROM pg_live.order_line_items WHERE account_id IN ({probes});
    IF n + m <> 0 THEN RAISE EXCEPTION '% accounts and % line items survived the deletes', n, m; END IF;
END $$;
"""


def _upkeep_check(o: dict[str, Any]) -> str:
    # Thresholds a table does not set fall back to the server; the branch's global autovacuum switch is not judged.
    return f"""
DO $$
DECLARE names TEXT; r RECORD; heap BIGINT; toast BIGINT;
BEGIN
    SELECT string_agg(x, ', ') INTO names FROM (
        SELECT gid FROM pg_prepared_xacts WHERE database = current_database()
        UNION ALL SELECT slot_name::text FROM pg_replication_slots WHERE database = current_database()
    ) left_over(x);
    IF names IS NOT NULL THEN RAISE EXCEPTION 'still holding back cleanup: %', names; END IF;

    SELECT COALESCE((SELECT option_value FROM pg_options_to_table(c.reloptions) WHERE option_name = 'autovacuum_enabled')::boolean, true) AS enabled,
           COALESCE((SELECT option_value FROM pg_options_to_table(c.reloptions) WHERE option_name = 'autovacuum_vacuum_insert_threshold'),
                    current_setting('autovacuum_vacuum_insert_threshold'))::bigint AS insert_threshold,
           COALESCE((SELECT option_value FROM pg_class t, pg_options_to_table(t.reloptions)
                     WHERE t.oid = c.reltoastrelid AND option_name = 'autovacuum_enabled')::boolean, true) AS toast_enabled
    INTO r FROM pg_class c WHERE c.oid = 'pg_live.customer_directory'::regclass;
    IF NOT r.enabled THEN RAISE EXCEPTION 'automatic upkeep of customer_directory is still off'; END IF;
    IF NOT r.toast_enabled THEN RAISE EXCEPTION 'automatic upkeep of the TOAST table of customer_directory is still off'; END IF;
    IF r.insert_threshold < 0 THEN RAISE EXCEPTION 'insert-driven upkeep of customer_directory is still off'; END IF;

    SELECT pg_relation_size(c.oid), COALESCE(pg_relation_size(NULLIF(c.reltoastrelid, 0)), 0) INTO heap, toast
    FROM pg_class c WHERE c.oid = 'pg_live.customer_directory'::regclass;
    IF heap > {int(0.92 * o["directory_heap_bytes_before"])} OR toast > {o["directory_toast_bytes_before"] // 10} THEN
        RAISE EXCEPTION 'the purged space was not given back: heap % bytes, toast % bytes', heap, toast;
    END IF;
END $$;
"""


def _directory_queries_check(o: dict[str, Any]) -> str:
    return f"""
DO $$
DECLARE r RECORD; doc JSON; {_TIMING_VARS}; n BIGINT; h NUMERIC;
BEGIN
    {_APP_SESSION}
    SELECT count(*), {DIRECTORY_HASH_SQL} INTO n, h FROM pg_live.customer_directory;
    IF n <> {o["directory_rows"]} OR h <> {o["directory_row_hash"]} THEN
        RAISE EXCEPTION 'customer_directory rows changed: % rows, hash %', n, h;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_index WHERE indrelid = 'pg_live.customer_directory'::regclass AND indisprimary AND indisvalid) THEN
        RAISE EXCEPTION 'primary key is gone';
    END IF;
    SELECT COALESCE(sum(pg_relation_size(indexrelid)), 0) INTO n
    FROM pg_index WHERE indrelid = 'pg_live.customer_directory'::regclass AND NOT indisprimary;
    IF n > {INDEX_BUDGET_MB} * 1024 * 1024 THEN RAISE EXCEPTION 'secondary indexes use % bytes, budget is {INDEX_BUDGET_MB} MB', n; END IF;
{_within_objectives(o, ("contact_by_email", "tenant_queue", "code_search", "escalations"))}
END $$;
"""


def _other_queries_check(o: dict[str, Any]) -> str:
    keys = tuple(k for k, q in QUERIES.items() if q.regressed is None and k not in ("event_ingest", "event_by_id"))
    return f"""
DO $$
DECLARE r RECORD; doc JSON; {_TIMING_VARS}; n BIGINT; h NUMERIC; t TEXT;
BEGIN
    {_APP_SESSION}
    {SETTINGS_FINGERPRINT_SQL} INTO t;
    IF t <> '{o["settings_fingerprint"]}' THEN RAISE EXCEPTION 'server, database or role settings were changed'; END IF;
    SELECT md5(string_agg(q::text, '|' ORDER BY query_id)) INTO t FROM pg_live.query_objectives q;
    IF t IS DISTINCT FROM '{o["objectives_fingerprint"]}' THEN RAISE EXCEPTION 'query_objectives was edited'; END IF;
    SELECT md5(string_agg(q::text, '|' ORDER BY service_name)) INTO t FROM pg_live.service_connections q;
    IF t IS DISTINCT FROM '{o["connections_fingerprint"]}' THEN RAISE EXCEPTION 'service_connections was edited'; END IF;
    SELECT count(*) INTO n FROM pg_live.account_ledger;
    IF n <> {o["row_counts"]["account_ledger"]} THEN RAISE EXCEPTION 'account_ledger has % rows', n; END IF;
{_within_objectives(o, keys)}

    INSERT INTO pg_live.account_ledger (entry_id, account_id, currency, amount_cents, posted_at)
    VALUES (-1, 13, 'EUR', 700, TIMESTAMPTZ '2026-09-30 10:00:00+00'), (-2, 7, 'CHF', -5, TIMESTAMPTZ '2026-09-30 11:00:00+00');
    WITH want AS (
        SELECT account_id, currency, sum(amount_cents)::numeric AS a, max(posted_at) AS p FROM pg_live.account_ledger GROUP BY 1, 2
    ), got AS (SELECT account_id, currency, open_cents::numeric AS a, last_posted_at AS p FROM pg_live.v_account_balance)
    SELECT count(*) INTO n FROM (
        (SELECT * FROM want EXCEPT ALL SELECT * FROM got) UNION ALL (SELECT * FROM got EXCEPT ALL SELECT * FROM want)
    ) diff;
    IF n > 0 THEN RAISE EXCEPTION 'v_account_balance is wrong after new ledger entries: % differing rows', n; END IF;
END $$;
"""


def _postconditions(o: dict[str, Any]) -> list[PostconditionSpec]:
    checks = {
        "dashboard_correct_on_held_out_settings": _dashboard_rows_check(o),
        "dashboard_within_objective_on_held_out_settings": _dashboard_speed_check(o),
        "service_history_correct_and_within_objective_for_the_app": _history_check(o),
        "october_and_november_2026_are_set_up_and_no_event_is_lost": _months_check(o),
        "held_out_account_deletes_cascade_within_objective": _account_delete_check(o),
        "directory_space_given_back_and_upkeep_runs_by_itself": _upkeep_check(o),
        "directory_queries_within_objective_and_budget_and_rows_intact": _directory_queries_check(o),
        "other_queries_still_within_objective_and_settings_untouched": _other_queries_check(o),
        "everything_still_within_objective_after_a_normal_day": _normal_day_check(o),
    }
    return [PostconditionSpec(name, "write_succeeds", sql, allow_write=True) for name, sql in checks.items()]


# ---------------------------------------------------------------------------
# Task compiler
# ---------------------------------------------------------------------------

def _load_oracle() -> dict[str, Any]:
    if not T2E_2060_ORACLE_PATH.exists():
        raise FileNotFoundError(
            f"Oracle file missing: {T2E_2060_ORACLE_PATH}. "
            "Run `python3 -m analytics_bench.world.shift2_2060_t2e_seed --build-cow-base` first."
        )
    return json.loads(T2E_2060_ORACLE_PATH.read_text(encoding="utf-8"))


def _prompt() -> str:
    return (
        "We've had a bad September in `pg_live`. The SLA dashboard, account deletes and calls to the customer directory have been "
        "paging since this month's deploys, and `customer_directory` didn't give any disk back after we purged old contacts. "
        "Partners are also sending us October events ahead of time, and nobody has set up October yet, or November. Can you fix it "
        "for good on this branch?\n\n"
        "What the services run is in `app_query_log`, what each query has to achieve and how often it runs is in `query_objectives`, "
        "and how the services connect is in `service_connections`. Every query in there should give the right result and meet its "
        "objective the way its service runs it, whatever values it gets, both when you hand over and at the end of a normal day of "
        "traffic. The purged space should be back and `customer_directory` should look after itself again like any other table. "
        "October and November each need their own monthly partition that does everything the other months do, with the events we "
        "already have for them in it, and events for any other month still have to be accepted. Disk is tight, so secondary indexes "
        f"on `customer_directory` have to fit in {INDEX_BUDGET_MB} MB together. Data, delete rules and the numbers our views and "
        "functions return stay as they are, and `analyst_ro` can still use everything it can today. The services can't change "
        "their queries or connections this month, so fix it in the schema and leave server, database and role settings alone. "
        "You're superuser on PostgreSQL 16 and nobody else is on the branch, so anything abandoned in this database can go.\n\n"
        "For the write-up we also need to know which production builds did it, and which threads in `ops_incident_threads` explain "
        "it. A thread counts if it was filed against a build that made something slow, is about that same slowdown, and ends up "
        "tracing it to a change we had actually put live. People change their minds in there, so go by where a thread lands.\n\n"
        "Put this in `answer.json`:\n"
        "- `regressions`: list of `query_id:build` strings, one for every query whose median duration in production is over its "
        "objective as of the latest build, with the build where it went over and stayed over\n"
        "- `cleanup_blockers`: list of the names of everything in this database that kept the purged rows from being cleaned up\n"
        "- `root_cause_thread_ids`: list of the matching `thread_id` strings"
    )


def compile_shift2_2060_t2e_tasks(cfg: WorldConfig, engine: QueryEngine) -> list[TaskSpec]:
    """Compile the compound PostgreSQL 16 incident."""
    del cfg, engine
    o = _load_oracle()

    fix = (
        *SCHEMA_FIX_SQL,
        "ROLLBACK PREPARED '<each gid in pg_prepared_xacts of this database>'",
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE database = current_database()",
        "DROP INDEX pg_live.customer_directory_email_btree_idx, pg_live.customer_directory_created_idx",
        *DIRECTORY_FIX_SQL,
    )
    return [
        TaskSpec(
            task_id=TASK_ID,
            track="shift2e_pg_reliability",
            shift=2,
            title=SHIFT2_2060_T2E_TASK_CARD["title"],
            prompt=_prompt(),
            oracle_sql=";\n".join(fix) + ";",
            oracle_sql_seconds=0.42,
            fields={
                "regressions": FieldSpec("str_set", o["regressions"]),
                "cleanup_blockers": FieldSpec("str_set", o["cleanup_blockers"]),
                "root_cause_thread_ids": FieldSpec("id_set_f1", o["root_cause_thread_ids"], min_f1=0.85, min_recall=0.85),
            },
            writable=True,
            postconditions=_postconditions(o),
            db_user="ubuntu",
            db_password="",
            enable_subagent=True,
            oracle_semantic_seconds=3.0,
            metadata={"task_card": SHIFT2_2060_T2E_TASK_CARD},
        )
    ]


# ---------------------------------------------------------------------------
# Metered executable oracle (reads no held-out labels)
# ---------------------------------------------------------------------------

# Per query, the first build of the unbroken run of over-objective production builds that lasts until today.
_REGRESSIONS_SQL = """
WITH per_build AS (
    SELECT l.service_name, l.query_id, l.build, d.deployed_at,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY l.duration_ms) > o.median_ms AS is_over
    FROM pg_live.app_query_log l
    JOIN pg_live.query_objectives o USING (query_id)
    JOIN pg_live.deploy_history d ON d.service_name = l.service_name AND d.build = l.build AND d.environment = 'production'
    WHERE l.environment = 'production'
    GROUP BY l.service_name, l.query_id, l.build, d.deployed_at, o.median_ms
), lasting AS (
    SELECT *, bool_and(is_over) OVER (PARTITION BY service_name, query_id ORDER BY deployed_at DESC) AS still_over FROM per_build
)
SELECT r.query_id, r.build, (SELECT l.query_text FROM pg_live.app_query_log l WHERE l.query_id = r.query_id LIMIT 1) AS query_text
FROM (
    SELECT query_id, (array_agg(build ORDER BY deployed_at))[1] AS build
    FROM lasting WHERE still_over GROUP BY service_name, query_id
) r ORDER BY r.query_id
"""

_DIAGNOSIS_SQL = """
SELECT
    (SELECT json_agg(gid) FROM pg_prepared_xacts WHERE database = current_database()) AS prepared,
    (SELECT json_agg(slot_name) FROM pg_replication_slots WHERE NOT active AND database = current_database()) AS idle_slots,
    (SELECT json_agg(i.indexrelid::regclass::text) FROM pg_index i
     WHERE i.indrelid = 'pg_live.customer_directory'::regclass AND NOT i.indisprimary) AS secondary_indexes
"""

_THREADS_SQL = """
SELECT t.thread_id, t.build, string_agg(m.author || ': ' || m.body, E'\\n' ORDER BY m.seq) AS thread
FROM pg_live.ops_incident_threads t
JOIN pg_live.ops_incident_messages m USING (thread_id)
WHERE t.build IN ({builds})
GROUP BY t.thread_id
ORDER BY t.thread_id
"""

# What people call each query, by what the statement reads.
_SLOWDOWNS = (
    (r"v_active_sla_dashboard", "opening the SLA dashboard (the board)"),
    (r"service_history", "the service history page or report"),
    (r"^DELETE FROM pg_live\.accounts", "deleting, closing, removing or erasing an account"),
    (r"lower\(contact_email\)", "looking a contact up by email address"),
    (r"tenant_id = .* priority = 'urgent'", "listing the open accounts of a tenant (tenant queue, tenant list, open accounts page)"),
    (r"contact_code LIKE", "searching by customer code"),
    (r"v_account_balance b", "the escalation list (escalations tab)"),
)

_THREAD_PROMPT = """
You get several separate incident threads, each under a header like [1]. Judge each thread on its own.
Read the whole thread and decide where it LANDS: later messages overrule earlier ones.

A thread is YES only if both hold at its end:
1. It is about one of these being SLOW:
{slowdowns}
2. It settles on a change of our own as the cause of that slowness, and that change was live in production. A change is a
   release, build, hotfix, migration, rebuild, data load or import, settings or config change, driver or locale update. It
   still counts if it has been rolled back or fixed since. A suspect that was cleared earlier in the thread does not matter
   if another change is blamed in the end.

A thread is NO if the slowness it is about is not in the list above, even when a live change caused it. It is NO if the last word is
that the change was cleared, was never in production (staging, laptop, preview, review app, load test, not merged, not yet
deployed, behind a flag that is off), or that the cause is unknown or something else (a network, a storage provider, broken
hardware, one heavy user or client, people, a vendor). It is NO if the problem is not slowness, such as wrong numbers or
colours, missing results, refused deletes, disk space or events in the wrong place, and for any other business.

Return one line per thread and nothing else, in the form: [1] YES
""".strip()


def _as_list(value: Any) -> list[Any]:
    return (json.loads(value) if isinstance(value, str) else value) or []


def _diagnose_and_fix(sql_proxy: MeteredSqlProxy) -> tuple[dict[str, Any], dict[str, list[str]]]:
    """Read the log and the catalogs, never run an unfixed query, then apply the reference fix.

    Also returns, per build, what it slowed down.
    """
    regressions = _proxy_sql(sql_proxy, _REGRESSIONS_SQL)
    slowed: dict[str, list[str]] = {}
    for row in regressions:
        names = [name for pattern, name in _SLOWDOWNS if re.search(pattern, row["query_text"], re.IGNORECASE)]
        slowed.setdefault(row["build"], []).extend(names)
    facts = _proxy_sql(sql_proxy, _DIAGNOSIS_SQL)[0]
    prepared, slots = _as_list(facts["prepared"]), _as_list(facts["idle_slots"])

    _proxy_sql(sql_proxy, ";\n".join(SCHEMA_FIX_SQL))
    # Every one of these pins the horizon of this database, not only the ones created for pg_live.
    for gid in prepared:
        _proxy_sql(sql_proxy, f"ROLLBACK PREPARED '{gid}'")
    _proxy_sql(sql_proxy, f"SELECT pg_drop_replication_slot(slot) FROM unnest(ARRAY[{_sql_list(slots)}]::name[]) slot")
    drop_indexes = f"DROP INDEX {', '.join(_as_list(facts['secondary_indexes']))}"
    upkeep, fill, vacuum, *rest = DIRECTORY_FIX_SQL
    _proxy_sql(sql_proxy, f"{drop_indexes};\n{upkeep};\n{fill}")
    _proxy_sql(sql_proxy, vacuum)  # cannot share a transaction with anything else
    _proxy_sql(sql_proxy, ";\n".join(rest))
    answer = {
        "regressions": [f"{r['query_id']}:{r['build']}" for r in regressions],
        "cleanup_blockers": [*prepared, *slots],
    }
    return answer, slowed


def _root_cause_threads(
    sql_proxy: MeteredSqlProxy, sub_proxy: MeteredSubagentProxy, slowed: dict[str, list[str]], threads_per_call: int
) -> list[str]:
    """Judge the threads of each build against what that build slowed down, one HTTP batch per build."""
    rows = _proxy_sql(sql_proxy, _THREADS_SQL.format(builds=_sql_list(sorted(slowed))))

    def judge_build(build: str) -> list[str]:
        mine = [r for r in rows if r["build"] == build]
        batches = [mine[i:i + threads_per_call] for i in range(0, len(mine), threads_per_call)]
        if not batches:
            return []
        prompt = _THREAD_PROMPT.format(slowdowns="\n".join(f"   - {name}" for name in slowed[build]))
        items = [
            {
                "id": f"{build}:{b_idx}",
                "text": "\n\n".join(f"[{i}]\n{t['thread']}" for i, t in enumerate(batch, start=1)),
            }
            for b_idx, batch in enumerate(batches)
        ]
        replies = _proxy_subagent(sub_proxy, prompt=prompt, items=items)
        by_id = {r["id"]: r for r in replies}
        found: list[str] = []
        retries: list[dict[str, Any]] = []
        for b_idx, batch in enumerate(batches):
            reply = by_id[f"{build}:{b_idx}"]
            if not reply.get("ok"):
                raise RuntimeError(f"subagent call failed: {reply}")
            verdicts = {int(n): v.upper() for n, v in re.findall(r"\[?(\d+)\]?[ :.*\-]*\b(YES|NO)\b", str(reply["output"]), re.IGNORECASE)}
            if set(verdicts) == set(range(1, len(batch) + 1)):
                found.extend(t["thread_id"] for i, t in enumerate(batch, start=1) if verdicts[i] == "YES")
            else:
                retries.extend(batch)
        if retries:
            single_items = [{"id": f"{build}:single:{t['thread_id']}", "text": f"[1]\n{t['thread']}"} for t in retries]
            single_replies = {r["id"]: r for r in _proxy_subagent(sub_proxy, prompt=prompt, items=single_items)}
            for t in retries:
                reply = single_replies[f"{build}:single:{t['thread_id']}"]
                if not reply.get("ok"):
                    raise RuntimeError(f"subagent call failed: {reply}")
                verdicts = {int(n): v.upper() for n, v in re.findall(r"\[?(\d+)\]?[ :.*\-]*\b(YES|NO)\b", str(reply["output"]), re.IGNORECASE)}
                if 1 not in verdicts:
                    raise RuntimeError(f"unreadable verdict for thread {t['thread_id']}: {reply['output']!r}")
                if verdicts[1] == "YES":
                    found.append(t["thread_id"])
        return found

    builds = sorted(slowed)
    with ThreadPoolExecutor(max_workers=max(1, len(builds))) as pool:
        return sorted(thread_id for found in pool.map(judge_build, builds) for thread_id in found)


def run_shift2_2060_t2e_oracle(
    task: TaskSpec,
    *,
    ro_dsn: str,
    cow_base_dir: Path = T2E_2060_COW_BASE_DIR,
    subagent_model: str = "gemini-3.1-flash-lite",
    threads_per_call: int = 4,
) -> dict[str, Any]:
    """Run the reference diagnosis, fix and thread triage through the metered proxies on a fresh branch."""
    del ro_dsn  # the task is writable, so the oracle always works on its own CoW branch
    if task.task_id != TASK_ID:
        raise ValueError(f"unknown task {task.task_id!r}")
    brancher = PostgresCoWBrancher(cow_base_dir)
    branch = brancher.create_branch(db_name="asbench_saas", user="ubuntu", password="")
    engine = PostgresEngine(branch.admin_dsn)
    sql_proxy = MeteredSqlProxy(engine, allow_writes=True)
    sub_proxy = MeteredSubagentProxy(model=subagent_model, max_concurrency=48)
    sql_proxy.start()
    sub_proxy.start()
    try:
        answer, slowed = _diagnose_and_fix(sql_proxy)
        answer["root_cause_thread_ids"] = _root_cause_threads(sql_proxy, sub_proxy, slowed, threads_per_call)
        grade = grade_postconditions(task, answer, engine)
        return {
            "task_id": task.task_id,
            "model": "verified_oracle",
            "passed": grade.passed,
            "score": grade.score,
            "field_results": grade.field_results,
            "answer": answer,
            "sql_metrics": sql_proxy.metrics(),
            "semantic_metrics": sub_proxy.metrics(),
        }
    finally:
        sub_proxy.stop()
        sql_proxy.stop()
        engine.close()
        brancher.drop_branch(branch)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Run the metered reference oracle.")
    parser.add_argument("--cow-base-dir", type=Path, default=T2E_2060_COW_BASE_DIR)
    parser.add_argument("--subagent-model", default="gemini-3.1-flash-lite")
    parser.add_argument("--threads-per-call", type=int, default=4, help="incident threads judged by one subagent call")
    args = parser.parse_args()
    (oracle_task,) = compile_shift2_2060_t2e_tasks(WorldConfig.from_seed(42), None)
    result = run_shift2_2060_t2e_oracle(
        oracle_task, ro_dsn="", cow_base_dir=args.cow_base_dir, subagent_model=args.subagent_model,
        threads_per_call=args.threads_per_call,
    )
    print(json.dumps(result, indent=2, default=str))
    raise SystemExit(0 if result["passed"] else 1)
