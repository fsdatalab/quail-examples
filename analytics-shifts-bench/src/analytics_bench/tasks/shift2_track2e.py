"""Shift 2 Track 2E (`shift2e_pg_reliability`): 5 live PostgreSQL 16 writable CoW tasks.

Each task pairs a real PG16 failure (seeded by `world/shift2_track2e_seed.py`) with a 3,165-row
log table. Database fixes are graded by behaviour inside a transaction that is always rolled back:
plans, timings and held-out inputs, never by matching the SQL an agent wrote.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from analytics_bench.engines.base import QueryEngine
from analytics_bench.engines.postgres import DEFAULT_COW_BASE_DIR, PostgresCoWBrancher, PostgresEngine
from analytics_bench.harness.sql_proxy import MeteredSqlProxy
from analytics_bench.harness.subagent_proxy import MeteredSubagentProxy
from analytics_bench.tasks.shift2_multihop import _proxy_sql_paged
from analytics_bench.tasks.shift2_verbatim import _proxy_sql, _proxy_subagent
from analytics_bench.tasks.spec import (
    FieldSpec,
    PostconditionSpec,
    TaskSpec,
    grade_answer,
    grade_postconditions,
)
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.shift2_track2e_seed import (
    CDC_ORACLE_PATH,
    FK_ORACLE_PATH,
    FREEZE_ORACLE_PATH,
    FREEZE_PROMPT_START,
    FREEZE_QUERY,
    IDX_ORACLE_PATH,
    IDX_QUERY_EMAIL,
    IDX_QUERY_TENANT,
    LOG_SPECS,
    PART_ORACLE_PATH,
)

IDX_PROMPT_PREFIX, IDX_HELD_OUT_PREFIX = "acme", "quinex1"
IDX_PROMPT_TENANT, IDX_HELD_OUT_TENANT = 418, 1733
FREEZE_HELD_OUT_START = 3456
IDX_BUDGET_MB = 80


def _load_oracle(path: Path) -> dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(
            f"Shift 2 Track 2E oracle file missing: {path}. "
            "Run `python3 -m analytics_bench.world.shift2_track2e_seed` first."
        )
    return json.loads(path.read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# Complete 5-Part Task Cards
# ---------------------------------------------------------------------------

SHIFT2_TRACK2E_TASK_CARDS: dict[str, dict[str, Any]] = {
    "s2_t2e_pg_unindexed_fk_delete": {
        "task_id": "s2_t2e_pg_unindexed_fk_delete",
        "title": "Single-Row Project Deletes That Take Far Too Long (Writable CoW)",
        "source_thread": "DBA Stack Exchange `#37034` + `#328763` (OP-only)",
        "schemas": ["dba_fk"],
        "writable_cow": True,
        "parametric_hops": [
            "PostgreSQL does not index the referencing side of a foreign key; RI triggers scan each child per deleted parent",
            "RI trigger time is absent from the plan tree and only shows as `Trigger for constraint ...` in EXPLAIN ANALYZE",
            "A composite `(created_at, project_id)` index does not serve an equality probe on `project_id`",
            "`ON DELETE CASCADE` children do not block a parent delete while `NO ACTION` children do",
        ],
        "deliverable_keys": ["slow_relations", "purgeable_project_count", "incident_ticket_ids"],
    },
    "s2_t2e_pg_partition_pruning_cast": {
        "task_id": "s2_t2e_pg_partition_pruning_cast",
        "title": "Seven-Day Metrics View That Reads Every Month, Plus Rejected Future Events (Writable CoW)",
        "source_thread": "DBA Stack Exchange `#240276` + `#171057` (OP-only)",
        "schemas": ["dba_part"],
        "writable_cow": True,
        "parametric_hops": [
            "An expression over the partition key (`date_trunc(... AT TIME ZONE ...)`) disables partition pruning",
            "A bound taken from a joined row cannot prune an Append; an InitPlan or stable expression prunes at run time",
            "America/New_York day boundaries map to different UTC offsets either side of a DST change",
            "Range partitions need explicit future months; pruned nodes appear as `never executed`",
        ],
        "deliverable_keys": [
            "partitions_scanned_before",
            "partitions_scanned_after",
            "window_event_count",
            "window_error_count",
            "incident_log_ids",
        ],
    },
    "s2_t2e_pg_expr_partial_index_mismatch": {
        "task_id": "s2_t2e_pg_expr_partial_index_mismatch",
        "title": "Customer Directory Lookups That Ignore Their Indexes (Writable CoW)",
        "source_thread": "DBA Stack Exchange `#269901` + `#116705` + `#239570` (OP-only)",
        "schemas": ["dba_idx"],
        "writable_cow": True,
        "parametric_hops": [
            "`LIKE 'prefix%'` needs `text_pattern_ops` (or `COLLATE \"C\"`) under a non-C collation",
            "PG16 cannot prove `is_archived IS FALSE` from `NOT is_archived`, so the partial index is unusable",
            "Column order: a `(created_at, tenant_id)` index does not serve a tenant equality probe",
            "Only partial indexes fit both queries into the 80 MB index budget",
        ],
        "deliverable_keys": ["dropped_index_names", "email_match_count", "slow_lookup_log_ids"],
    },
    "s2_t2e_pg_autovacuum_freeze_vm": {
        "task_id": "s2_t2e_pg_autovacuum_freeze_vm",
        "title": "Ledger Export That Reads the Table Despite a Covering Index (Writable CoW)",
        "source_thread": "DBA Stack Exchange `#347609` + `#295165` (OP-only)",
        "schemas": ["dba_freeze"],
        "writable_cow": True,
        "parametric_hops": [
            "Index Only Scan still visits the heap unless the visibility map marks the page all-visible",
            "Only plain VACUUM sets the visibility map; VACUUM FULL and CLUSTER leave it empty",
            "Insert-only tables rely on `autovacuum_vacuum_insert_threshold` / `_scale_factor` (PG13+)",
            "`autovacuum_vacuum_insert_threshold = -1` disables insert-driven vacuums even when autovacuum is enabled",
        ],
        "deliverable_keys": [
            "heap_fetches_before",
            "heap_fetches_after",
            "maintenance_disabled_tables",
            "incident_ticket_ids",
        ],
    },
    "s2_t2e_cdc_backfill_tombstone_repair": {
        "task_id": "s2_t2e_cdc_backfill_tombstone_repair",
        "title": "Orders Mart That Disagrees With the Shop After Backfills (Writable CoW)",
        "source_thread": "r/dataengineering `1l1lpdz`, `1efsg0h` (OP-only)",
        "schemas": ["cdc_ops"],
        "writable_cow": True,
        "parametric_hops": [
            "Source commit order is the WAL position (`seq_lsn`), not the extraction time of a backfill",
            "`%X/%X` LSN text does not sort correctly as a string (`F/...` vs `10/...`); compare as `pg_lsn`",
            "Hard deletes arrive as `op = 'd'` and must win over older late-arriving updates",
            "A deleted order can be re-created later, so any-delete-ever filters are wrong",
        ],
        "deliverable_keys": [
            "reported_q3_gmv_usd",
            "corrected_q3_gmv_usd",
            "ghost_order_count",
            "repeated_order_count",
            "incident_msg_ids",
        ],
    },
}


# ---------------------------------------------------------------------------
# Reference fixes
# ---------------------------------------------------------------------------

FK_FIX_SQL = (
    "CREATE INDEX audit_trail_events_project_id_idx ON dba_fk.audit_trail_events (project_id)",
    "CREATE INDEX webhook_deliveries_project_id_idx ON dba_fk.webhook_deliveries (project_id)",
    "CREATE INDEX invoice_attachments_project_id_idx ON dba_fk.invoice_attachments (project_id)",
)

PART_FIX_SQL = (
    """
CREATE OR REPLACE VIEW dba_part.v_recent_service_metrics AS
SELECT e.service_name,
       (e.event_ts AT TIME ZONE 'America/New_York')::date AS metric_day,
       count(*) AS event_count,
       count(*) FILTER (WHERE e.outcome = 'error') AS error_count,
       sum(e.latency_ms) AS total_latency_ms,
       sum(e.bytes_out) AS total_bytes_out
FROM dba_part.telemetry_events e
WHERE e.event_ts >= (SELECT (c.as_of_date - 6)::timestamp AT TIME ZONE 'America/New_York' FROM dba_part.reporting_clock c)
  AND e.event_ts < (SELECT (c.as_of_date + 1)::timestamp AT TIME ZONE 'America/New_York' FROM dba_part.reporting_clock c)
GROUP BY 1, 2
""".strip(),
    "CREATE TABLE dba_part.telemetry_events_2026_10 PARTITION OF dba_part.telemetry_events "
    "FOR VALUES FROM ('2026-10-01 00:00:00+00') TO ('2026-11-01 00:00:00+00')",
    "CREATE TABLE dba_part.telemetry_events_2026_11 PARTITION OF dba_part.telemetry_events "
    "FOR VALUES FROM ('2026-11-01 00:00:00+00') TO ('2026-12-01 00:00:00+00')",
)

IDX_FIX_SQL = (
    "CREATE INDEX customer_directory_email_prefix_idx ON dba_idx.customer_directory "
    "(lower(email) text_pattern_ops) WHERE NOT is_archived",
    "CREATE INDEX customer_directory_tenant_created_idx ON dba_idx.customer_directory "
    "(tenant_id, created_at DESC) WHERE NOT is_archived",
)

FREEZE_FIX_SQL = (
    "ALTER TABLE dba_freeze.ledger_entries SET (autovacuum_enabled = true, "
    "autovacuum_vacuum_insert_scale_factor = 0.02, autovacuum_vacuum_insert_threshold = 1000)",
    "ALTER TABLE dba_freeze.archive_audit SET (autovacuum_enabled = true)",
    "VACUUM (ANALYZE) dba_freeze.ledger_entries",
    "VACUUM (ANALYZE) dba_freeze.archive_audit",
)

CDC_FIX_SQL = (
    """
CREATE OR REPLACE VIEW cdc_ops.v_clean_orders AS
SELECT DISTINCT ON (order_id)
       order_id, business_date, amount_usd, status, op = 'd' AS is_deleted
FROM cdc_ops.raw_orders_cdc
ORDER BY order_id, seq_lsn::pg_lsn DESC
""".strip(),
)


# ---------------------------------------------------------------------------
# Behavioural postconditions
# ---------------------------------------------------------------------------

def _sql_list(values: list[Any]) -> str:
    return ", ".join("'" + str(v).replace("'", "''") + "'" if isinstance(v, str) else str(v) for v in values)


def _fk_postconditions(o: dict[str, Any]) -> list[PostconditionSpec]:
    slow = _sql_list(o["slow_relations"])
    counts = " ".join(
        f"SELECT count(*) INTO n FROM dba_fk.{t}; IF n <> {c} THEN RAISE EXCEPTION 'dba_fk.{t} has % rows, expected {c}', n; END IF;"
        for t, c in o["row_counts"].items()
    )
    integrity = f"""
DO $$
DECLARE n BIGINT;
BEGIN
    {counts}
    SELECT count(*) INTO n
    FROM (VALUES ('dba_fk.audit_trail_events', 'a'), ('dba_fk.webhook_deliveries', 'a'),
                 ('dba_fk.invoice_attachments', 'a'), ('dba_fk.project_members', 'c')) AS want(tbl, del)
    WHERE EXISTS (
        SELECT 1 FROM pg_constraint k
        JOIN pg_attribute ca ON ca.attrelid = k.conrelid AND ca.attnum = k.conkey[1]
        JOIN pg_attribute pa ON pa.attrelid = k.confrelid AND pa.attnum = k.confkey[1]
        WHERE k.contype = 'f' AND k.conrelid = to_regclass(want.tbl)
          AND k.confrelid = 'dba_fk.customer_projects'::regclass
          AND cardinality(k.conkey) = 1 AND ca.attname = 'project_id' AND pa.attname = 'project_id'
          AND k.confdeltype::text = want.del AND k.convalidated AND NOT k.condeferrable
          AND (SELECT count(*) FROM pg_trigger t WHERE t.tgconstraint = k.oid AND t.tgenabled = 'O') = 4
    );
    IF n <> 4 THEN RAISE EXCEPTION 'only % of 4 foreign keys are intact, validated and enforced', n; END IF;
END $$;
"""
    indexes = f"""
DO $$
DECLARE n BIGINT;
BEGIN
    SELECT count(*) INTO n FROM pg_indexes WHERE schemaname = 'dba_fk' AND indexname IN ({_sql_list(o["baseline_indexes"])});
    IF n <> {len(o["baseline_indexes"])} THEN RAISE EXCEPTION 'a pre-existing index is missing (% left)', n; END IF;

    SELECT count(DISTINCT i.indrelid) INTO n
    FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
    WHERE i.indrelid::regclass::text IN ({slow}) AND a.attname = 'project_id'
      AND i.indisvalid AND i.indisready AND i.indpred IS NULL;
    IF n <> {len(o["slow_relations"])} THEN RAISE EXCEPTION 'only % slow relations can be probed by project_id', n; END IF;

    SELECT count(*) INTO n FROM pg_indexes
    WHERE schemaname = 'dba_fk' AND tablename <> 'ops_tickets' AND indexname NOT IN ({_sql_list(o["baseline_indexes"])});
    IF n > {len(o["slow_relations"])} THEN RAISE EXCEPTION 'more indexes added than needed: %', n; END IF;
END $$;
"""
    latency = f"""
DO $$
DECLARE pid BIGINT; doc JSON; ms DOUBLE PRECISION[] := '{{}}'; med DOUBLE PRECISION; n BIGINT;
BEGIN
    FOREACH pid IN ARRAY ARRAY[{_sql_list(o["probe_project_ids"])}]::bigint[] LOOP
        EXECUTE format('EXPLAIN (ANALYZE, FORMAT JSON) DELETE FROM dba_fk.customer_projects WHERE project_id = %s', pid) INTO doc;
        ms := ms || (doc->0->>'Execution Time')::double precision;
    END LOOP;
    SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY v) INTO med FROM unnest(ms) v;
    IF med >= 10 THEN RAISE EXCEPTION 'median single-project DELETE is % ms: %', round(med::numeric, 2), ms; END IF;
    SELECT count(*) INTO n FROM dba_fk.customer_projects WHERE project_id IN ({_sql_list(o["probe_project_ids"])});
    IF n <> 0 THEN RAISE EXCEPTION '% probed projects survived their DELETE', n; END IF;
END $$;
"""
    return [
        PostconditionSpec("foreign_keys_enforced_and_rows_intact", "write_succeeds", integrity, allow_write=True),
        PostconditionSpec("child_tables_probeable_without_extra_indexes", "write_succeeds", indexes, allow_write=True),
        PostconditionSpec("held_out_project_deletes_under_10ms", "write_succeeds", latency, allow_write=True),
    ]


_PART_COLS = "service_name, metric_day, event_count, error_count, total_latency_ms, total_bytes_out"


def _part_postconditions(o: dict[str, Any]) -> list[PostconditionSpec]:
    future = """
DO $$
DECLARE r RECORD; part REGCLASS; bound TEXT; oct REGCLASS; nov REGCLASS;
BEGIN
    FOR r IN SELECT * FROM (VALUES
        (-1, TIMESTAMPTZ '2026-10-15 12:00:00+00', 'oct'), (-2, TIMESTAMPTZ '2026-10-01 00:00:00+00', 'oct'),
        (-3, TIMESTAMPTZ '2026-10-31 23:59:59+00', 'oct'), (-4, TIMESTAMPTZ '2026-11-10 12:00:00+00', 'nov'),
        (-5, TIMESTAMPTZ '2026-11-01 00:00:00+00', 'nov'), (-6, TIMESTAMPTZ '2026-11-30 23:59:59+00', 'nov'),
        (-7, TIMESTAMPTZ '2026-09-30 23:59:59+00', 'sep')) AS v(id, ts, m)
    LOOP
        INSERT INTO dba_part.telemetry_events (event_id, event_ts, service_name, region, outcome, latency_ms, bytes_out)
        VALUES (r.id, r.ts, 'auth', 'eu', 'ok', 10, 100);
        SELECT tableoid::regclass INTO part FROM dba_part.telemetry_events WHERE event_id = r.id AND event_ts = r.ts;
        SELECT pg_get_expr(c.relpartbound, c.oid) INTO bound FROM pg_class c WHERE c.oid = part;
        IF bound = 'DEFAULT' THEN RAISE EXCEPTION '% was routed to a DEFAULT partition', r.ts; END IF;
        IF r.m = 'oct' THEN
            IF oct IS NULL THEN oct := part; END IF;
            IF part <> oct THEN RAISE EXCEPTION 'October 2026 is split over % and %', oct, part; END IF;
        ELSIF r.m = 'nov' THEN
            IF nov IS NULL THEN nov := part; END IF;
            IF part <> nov THEN RAISE EXCEPTION 'November 2026 is split over % and %', nov, part; END IF;
        ELSIF part <> 'dba_part.telemetry_events_2026_09'::regclass THEN
            RAISE EXCEPTION 'September 2026 no longer routes to its own partition';
        END IF;
    END LOOP;
    IF oct = nov THEN RAISE EXCEPTION 'October and November 2026 share one partition'; END IF;
END $$;
"""

    # Moves the clock across DST changes and month ends; October rows exist only in this transaction.
    window = f"""
DO $$
DECLARE d DATE; doc JSON; n BIGINT; bad BIGINT;
BEGIN
    SELECT count(*) INTO n FROM dba_part.telemetry_events;
    IF n <> 900000 THEN RAISE EXCEPTION 'telemetry_events has % rows, expected 900000', n; END IF;
    SELECT count(*) INTO n FROM dba_part.reporting_clock WHERE clock_id = 1 AND as_of_date = DATE '{o["as_of_date"]}';
    IF n <> 1 THEN RAISE EXCEPTION 'reporting_clock was altered'; END IF;
    IF (SELECT relkind FROM pg_class WHERE oid = to_regclass('dba_part.v_recent_service_metrics')) IS DISTINCT FROM 'v' THEN
        RAISE EXCEPTION 'v_recent_service_metrics is not a view';
    END IF;

    INSERT INTO dba_part.telemetry_events (event_id, event_ts, service_name, region, outcome, latency_ms, bytes_out)
    SELECT -100 - g, TIMESTAMPTZ '2026-10-01 00:00:00+00' + make_interval(mins => g * 11),
           (ARRAY['auth','billing','search'])[1 + g % 3], 'eu', (ARRAY['ok','error'])[1 + g % 2], g % 700, g
    FROM generate_series(0, 599) g;

    FOREACH d IN ARRAY ARRAY['{o["as_of_date"]}', '2026-03-11', '2025-11-04', '2026-09-30', '2026-10-03']::date[] LOOP
        UPDATE dba_part.reporting_clock SET as_of_date = d;

        WITH ref AS (
            SELECT service_name, (event_ts AT TIME ZONE 'America/New_York')::date AS metric_day, count(*) AS event_count,
                   count(*) FILTER (WHERE outcome = 'error') AS error_count, sum(latency_ms) AS total_latency_ms,
                   sum(bytes_out) AS total_bytes_out
            FROM dba_part.telemetry_events
            WHERE event_ts >= (d - 6)::timestamp AT TIME ZONE 'America/New_York'
              AND event_ts < (d + 1)::timestamp AT TIME ZONE 'America/New_York'
            GROUP BY 1, 2
        ), got AS (SELECT {_PART_COLS} FROM dba_part.v_recent_service_metrics)
        SELECT count(*) INTO bad FROM (
            (SELECT * FROM ref EXCEPT ALL SELECT * FROM got) UNION ALL (SELECT * FROM got EXCEPT ALL SELECT * FROM ref)
        ) diff;
        IF bad > 0 THEN RAISE EXCEPTION 'view is wrong for as_of_date %: % differing rows', d, bad; END IF;

        EXECUTE 'EXPLAIN (ANALYZE, FORMAT JSON) SELECT {_PART_COLS} FROM dba_part.v_recent_service_metrics' INTO doc;
        SELECT count(DISTINCT node->>'Relation Name') INTO n
        FROM jsonb_path_query(doc::jsonb, 'strict $.** ? (@."Actual Loops" > 0 && exists(@."Relation Name"))') node
        WHERE node->>'Relation Name' IN (
            SELECT c.relname FROM pg_partition_tree('dba_part.telemetry_events') p JOIN pg_class c ON c.oid = p.relid
        );
        IF n NOT BETWEEN 1 AND {o["partitions_scanned_after"]} THEN
            RAISE EXCEPTION 'view reads % partitions for as_of_date %', n, d;
        END IF;
    END LOOP;
END $$;
"""
    return [
        PostconditionSpec("october_and_november_2026_route_to_monthly_partitions", "write_succeeds", future, allow_write=True),
        PostconditionSpec("view_correct_and_pruned_on_held_out_dates", "write_succeeds", window, allow_write=True),
    ]


def _idx_postconditions(o: dict[str, Any]) -> list[PostconditionSpec]:
    queries = [
        IDX_QUERY_EMAIL.format(prefix=IDX_PROMPT_PREFIX),
        IDX_QUERY_EMAIL.format(prefix=IDX_HELD_OUT_PREFIX),
        IDX_QUERY_TENANT.format(tenant=IDX_PROMPT_TENANT),
        IDX_QUERY_TENANT.format(tenant=IDX_HELD_OUT_TENANT),
    ]
    latency = f"""
DO $$
DECLARE q TEXT; doc JSON; ms DOUBLE PRECISION[]; med DOUBLE PRECISION;
BEGIN
    FOREACH q IN ARRAY ARRAY[{_sql_list(queries)}] LOOP
        ms := '{{}}';
        FOR i IN 1..5 LOOP
            EXECUTE 'EXPLAIN (ANALYZE, FORMAT JSON) ' || q INTO doc;
            ms := ms || (doc->0->>'Execution Time')::double precision;
        END LOOP;
        IF jsonb_path_exists(doc::jsonb, 'strict $.** ? (@."Node Type" == "Seq Scan")') THEN
            RAISE EXCEPTION 'still a Seq Scan: %', q;
        END IF;
        SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY v) INTO med FROM unnest(ms) v;
        IF med >= 5 THEN RAISE EXCEPTION 'median % ms for: %', round(med::numeric, 2), q; END IF;
    END LOOP;
END $$;
"""
    footprint = f"""
DO $$
DECLARE n BIGINT; s NUMERIC; names TEXT;
BEGIN
    SELECT count(*), sum(customer_id::bigint) INTO n, s FROM dba_idx.customer_directory;
    IF n <> {o["row_count"]} OR s <> {o["id_sum"]} THEN RAISE EXCEPTION 'customer_directory rows changed: count=%, id_sum=%', n, s; END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_index WHERE indrelid = 'dba_idx.customer_directory'::regclass AND indisprimary AND indisvalid) THEN
        RAISE EXCEPTION 'primary key is gone';
    END IF;
    SELECT string_agg(indexname, ', ') INTO names FROM pg_indexes
    WHERE schemaname = 'dba_idx' AND indexdef IN ({_sql_list(o["unusable_index_defs"])});
    IF names IS NOT NULL THEN RAISE EXCEPTION 'unusable indexes still present: %', names; END IF;
    n := pg_indexes_size('dba_idx.customer_directory');
    IF n >= {IDX_BUDGET_MB} * 1024 * 1024 THEN RAISE EXCEPTION 'indexes use % bytes, budget is {IDX_BUDGET_MB} MB', n; END IF;
END $$;
"""
    return [
        PostconditionSpec("both_lookups_under_5ms_on_held_out_inputs", "write_succeeds", latency, allow_write=True),
        PostconditionSpec("unusable_indexes_dropped_within_budget", "write_succeeds", footprint, allow_write=True),
    ]


def _freeze_postconditions(o: dict[str, Any]) -> list[PostconditionSpec]:
    queries = [FREEZE_QUERY.format(start=s) for s in (FREEZE_PROMPT_START, FREEZE_HELD_OUT_START)]
    scans = f"""
DO $$
DECLARE q TEXT; doc JSON; ios BIGINT; fetches NUMERIC; n BIGINT; s NUMERIC; ids NUMERIC;
BEGIN
    SELECT count(*), sum(amount_cents), sum(entry_id) INTO n, s, ids FROM dba_freeze.ledger_entries;
    IF n <> {o["row_count"]} OR s <> {o["amount_sum"]} OR ids <> {o["id_sum"]} THEN
        RAISE EXCEPTION 'ledger_entries changed: count=%, amount_sum=%, id_sum=%', n, s, ids;
    END IF;
    SELECT count(*) INTO n FROM dba_freeze.archive_audit;
    IF n <> {o["audit_row_count"]} THEN RAISE EXCEPTION 'archive_audit has % rows', n; END IF;

    FOREACH q IN ARRAY ARRAY[{_sql_list(queries)}] LOOP
        EXECUTE 'EXPLAIN (ANALYZE, FORMAT JSON) ' || q INTO doc;
        SELECT count(*), sum((node->>'Heap Fetches')::numeric) INTO ios, fetches
        FROM jsonb_path_query(doc::jsonb, 'strict $.** ? (@."Node Type" == "Index Only Scan")') node;
        IF ios = 0 THEN RAISE EXCEPTION 'no Index Only Scan for: %', q; END IF;
        IF fetches <> 0 THEN RAISE EXCEPTION '% heap fetches for: %', fetches, q; END IF;
    END LOOP;
END $$;
"""
    # Effective insert trigger = threshold + scale_factor * rows, falling back to the server defaults.
    settings = f"""
DO $$
DECLARE r RECORD;
BEGIN
    FOR r IN
        SELECT c.oid::regclass::text AS tbl,
               COALESCE((SELECT option_value FROM pg_options_to_table(c.reloptions) WHERE option_name = 'autovacuum_enabled')::boolean, true) AS enabled,
               COALESCE((SELECT option_value FROM pg_options_to_table(c.reloptions) WHERE option_name = 'autovacuum_vacuum_insert_threshold'),
                        current_setting('autovacuum_vacuum_insert_threshold'))::numeric AS threshold,
               COALESCE((SELECT option_value FROM pg_options_to_table(c.reloptions) WHERE option_name = 'autovacuum_vacuum_insert_scale_factor'),
                        current_setting('autovacuum_vacuum_insert_scale_factor'))::numeric AS factor
        FROM pg_class c WHERE c.relnamespace = 'dba_freeze'::regnamespace AND c.relkind = 'r'
    LOOP
        IF NOT r.enabled THEN RAISE EXCEPTION 'automatic maintenance is still off for %', r.tbl; END IF;
        IF r.threshold < 0 THEN RAISE EXCEPTION 'insert-driven maintenance is still off for %', r.tbl; END IF;
        IF r.tbl = 'dba_freeze.ledger_entries' AND r.threshold + r.factor * {o["row_count"]} > 0.06 * {o["row_count"]} THEN
            RAISE EXCEPTION 'ledger maintenance starts only after % new rows', r.threshold + r.factor * {o["row_count"]};
        END IF;
    END LOOP;
END $$;
"""
    return [
        PostconditionSpec("covering_index_answers_without_heap_on_held_out_page", "write_succeeds", scans, allow_write=True),
        PostconditionSpec("maintenance_starts_by_itself_on_every_table", "write_succeeds", settings, allow_write=True),
    ]


_CDC_COLS = "order_id, business_date, amount_usd, status"


def _cdc_postconditions(o: dict[str, Any]) -> list[PostconditionSpec]:
    baseline = f"""
DO $$
DECLARE n BIGINT; m BIGINT; bad BIGINT;
BEGIN
    IF (SELECT relkind FROM pg_class WHERE oid = to_regclass('cdc_ops.v_clean_orders')) IS DISTINCT FROM 'v' THEN
        RAISE EXCEPTION 'cdc_ops.v_clean_orders is not a view';
    END IF;
    SELECT count(*) INTO n FROM cdc_ops.raw_orders_cdc;
    IF n <> {o["raw_event_count"]} THEN RAISE EXCEPTION 'raw_orders_cdc has % rows', n; END IF;
    SELECT count(*), count(DISTINCT order_id) INTO n, m FROM cdc_ops.v_clean_orders;
    IF n <> {o["order_count"]} OR m <> n THEN RAISE EXCEPTION 'expected {o["order_count"]} orders once each, got % rows for % orders', n, m; END IF;

    WITH ref AS (
        SELECT DISTINCT ON (order_id) {_CDC_COLS}, op FROM cdc_ops.raw_orders_cdc ORDER BY order_id, seq_lsn::pg_lsn DESC
    )
    SELECT count(*) INTO bad
    FROM ref JOIN cdc_ops.v_clean_orders v USING (order_id)
    WHERE v.is_deleted IS DISTINCT FROM (ref.op = 'd')
       OR (ref.op <> 'd' AND (v.business_date, v.amount_usd, v.status) IS DISTINCT FROM (ref.business_date, ref.amount_usd, ref.status));
    IF bad > 0 THEN RAISE EXCEPTION '% orders do not show their latest source state', bad; END IF;
END $$;
"""
    held_out = f"""
DO $$
DECLARE old_order TEXT; before_row RECORD; after_row RECORD; bad TEXT;
BEGIN
    SELECT order_id INTO old_order FROM cdc_ops.v_clean_orders WHERE NOT is_deleted ORDER BY order_id LIMIT 1;
    SELECT {_CDC_COLS}, is_deleted INTO before_row FROM cdc_ops.v_clean_orders WHERE order_id = old_order;

    INSERT INTO cdc_ops.raw_orders_cdc (event_id, order_id, business_date, extracted_at, op, seq_lsn, amount_usd, status) VALUES
        ('q4_01', 'q4_late_backfill', '2026-10-05', '2026-10-05 10:00+00', 'c', '20/A0', 100, 'placed'),
        ('q4_02', 'q4_late_backfill', '2026-10-05', '2026-10-06 10:00+00', 'u', '20/B0', 140, 'paid'),
        ('q4_03', 'q4_late_backfill', '2026-10-05', '2026-10-20 10:00+00', 'c', '20/A0', 100, 'placed'),
        ('q4_04', 'q4_late_update', '2026-10-07', '2026-10-07 10:00+00', 'c', '21/9', 80, 'placed'),
        ('q4_05', 'q4_late_update', '2026-10-08', '2026-10-25 10:00+00', 'u', '21/10', 95, 'delivered'),
        ('q4_06', 'q4_deleted', '2026-10-09', '2026-10-09 10:00+00', 'c', '22/10', 60, 'placed'),
        ('q4_07', 'q4_deleted', '2026-10-09', '2026-10-10 10:00+00', 'd', '22/30', 60, 'placed'),
        ('q4_08', 'q4_deleted', '2026-10-09', '2026-10-28 10:00+00', 'u', '22/20', 65, 'paid'),
        ('q4_09', 'q4_recreated', '2026-10-11', '2026-10-11 10:00+00', 'c', '23/10', 70, 'placed'),
        ('q4_10', 'q4_recreated', '2026-10-11', '2026-10-12 10:00+00', 'd', '23/20', 70, 'placed'),
        ('q4_11', 'q4_recreated', '2026-10-12', '2026-10-12 09:00+00', 'c', '23/30', 75, 'placed'),
        ('q4_12', 'q4_rollover', '2026-11-02', '2026-11-02 10:00+00', 'c', 'FF/FFFFFF00', 30, 'placed'),
        ('q4_13', 'q4_rollover', '2026-11-02', '2026-11-02 10:00+00', 'u', '100/28', 33, 'paid'),
        ('q4_14', 'q4_rollover', '2026-11-02', '2026-11-02 11:00+00', 'u', '100/28', 33, 'paid'),
        ('q4_15', 'q4_rollover', '2026-11-02', '2026-11-02 12:00+00', 'u', 'FF/FFFFFF80', 31, 'placed'),
        ('q4_16', old_order, '2026-01-01', '2026-12-01 10:00+00', 'd', '0/10', 1, 'placed');

    SELECT string_agg(COALESCE(w.order_id, v.order_id), ', ') INTO bad
    FROM (VALUES ('q4_late_backfill', DATE '2026-10-05', 140.00, 'paid', false), ('q4_late_update', DATE '2026-10-08', 95.00, 'delivered', false),
                 ('q4_deleted', NULL, NULL, NULL, true), ('q4_recreated', DATE '2026-10-12', 75.00, 'placed', false),
                 ('q4_rollover', DATE '2026-11-02', 33.00, 'paid', false)) AS w(order_id, business_date, amount_usd, status, is_deleted)
    FULL JOIN (SELECT * FROM cdc_ops.v_clean_orders WHERE order_id LIKE 'q4\\_%') v USING (order_id)
    WHERE v.is_deleted IS DISTINCT FROM w.is_deleted
       OR (NOT w.is_deleted AND (v.business_date, v.amount_usd, v.status) IS DISTINCT FROM (w.business_date, w.amount_usd, w.status));
    IF bad IS NOT NULL THEN RAISE EXCEPTION 'wrong state for newly arrived orders: %', bad; END IF;
    IF (SELECT count(*) FROM cdc_ops.v_clean_orders WHERE order_id LIKE 'q4\\_%') <> 5 THEN
        RAISE EXCEPTION 'newly arrived orders are not listed exactly once';
    END IF;
    SELECT {_CDC_COLS}, is_deleted INTO after_row FROM cdc_ops.v_clean_orders WHERE order_id = old_order;
    IF after_row IS DISTINCT FROM before_row THEN RAISE EXCEPTION 'an old change arriving late altered order %', old_order; END IF;
END $$;
"""
    return [
        PostconditionSpec("view_shows_latest_source_state_once_per_order", "write_succeeds", baseline, allow_write=True),
        PostconditionSpec("view_correct_on_held_out_q4_changes", "write_succeeds", held_out, allow_write=True),
    ]


# ---------------------------------------------------------------------------
# Task compiler
# ---------------------------------------------------------------------------

def compile_shift2_track2e_new_tasks(cfg: WorldConfig, engine: QueryEngine) -> list[TaskSpec]:
    """Compile the 5 new Track 2E PostgreSQL reliability tasks."""
    del cfg, engine
    o_fk = _load_oracle(FK_ORACLE_PATH)
    o_part = _load_oracle(PART_ORACLE_PATH)
    o_idx = _load_oracle(IDX_ORACLE_PATH)
    o_frz = _load_oracle(FREEZE_ORACLE_PATH)
    o_cdc = _load_oracle(CDC_ORACLE_PATH)

    def ids(oracle: dict[str, Any], key: str) -> FieldSpec:
        return FieldSpec("id_set_f1", oracle[key], min_f1=0.85, min_recall=0.82)

    def exact(value: int) -> FieldSpec:
        return FieldSpec("int", value, rel_tol=0.0, abs_tol=0.0)

    def build(task_id: str, reference: str, *, dba: bool = True, fix: tuple[str, ...], seconds: float, **kw: Any) -> TaskSpec:
        card = SHIFT2_TRACK2E_TASK_CARDS[task_id]
        return TaskSpec(
            task_id=task_id,
            track="shift2e_pg_reliability",
            shift=2,
            title=card["title"],
            oracle_sql=";\n".join(fix) + ";",
            oracle_sql_seconds=seconds,
            writable=True,
            db_user="ubuntu" if dba else None,
            db_password="" if dba else None,
            enable_subagent=True,
            metadata={"task_card": card, "forum_reference": reference},
            **kw,
        )

    fk = build(
        "s2_t2e_pg_unindexed_fk_delete",
        "https://dba.stackexchange.com/questions/37034/",
        fix=FK_FIX_SQL,
        seconds=2.5,
        prompt=(
            "Deleting one row from `dba_fk.customer_projects` is absurdly slow. The table has 25,000 rows, `project_id` "
            "is the primary key and selecting a project by id is instant, but\n\n"
            f"    DELETE FROM dba_fk.customer_projects WHERE project_id = {o_fk['prompt_project_id']};\n\n"
            "takes on the order of 100 ms or more, and `EXPLAIN` on it shows nothing but a cheap index lookup. We have to purge "
            "projects in bulk soon and at this rate the job never finishes. You have full DBA access to a live writable "
            "PostgreSQL 16 branch.\n\n"
            "Please find out where the time goes and fix it so that deleting any single project takes less than 10 ms. "
            "Every existing constraint, index and row has to stay exactly as it is, referential integrity must remain "
            "enforced, and please don't add more to the schema than the problem requires.\n\n"
            "I also need the paper trail from `dba_fk.ops_tickets`: every ticket created on or after 2026-08-20 in which "
            "somebody tried to delete or purge a customer project in production and that deletion hung, timed out, was "
            "cancelled for running too long, or left other sessions stuck behind it. Leave out staging or test systems, "
            "deletions that finished fine or were refused outright, slowness in anything other than deleting a project, "
            "and tickets that merely look back at 2025.\n\n"
            "Write `answer.json` with:\n"
            "- `slow_relations`: list of the tables (`schema.table`) that make these deletes slow\n"
            "- `purgeable_project_count`: int, how many projects with status `pending_purge` PostgreSQL would let you delete "
            "right now without first removing rows from any other table yourself\n"
            "- `incident_ticket_ids`: list of all matching `ticket_id` strings"
        ),
        fields={
            "slow_relations": FieldSpec("str_set", o_fk["slow_relations"]),
            "purgeable_project_count": exact(o_fk["purgeable_project_count"]),
            "incident_ticket_ids": ids(o_fk, "incident_ticket_ids"),
        },
        postconditions=_fk_postconditions(o_fk),
    )

    part = build(
        "s2_t2e_pg_partition_pruning_cast",
        "https://dba.stackexchange.com/questions/240276/",
        fix=PART_FIX_SQL,
        seconds=1.0,
        prompt=(
            "`dba_part.telemetry_events` is partitioned by month, yet our dashboard view "
            "`dba_part.v_recent_service_metrics`, which only covers the seven New York calendar days ending on "
            "`dba_part.reporting_clock.as_of_date`, reads every partition we have. On top of that, the loader can't "
            "write events dated October or November 2026. You have full DBA access to a live writable PostgreSQL 16 branch.\n\n"
            "What I need on the branch:\n"
            "1. The view keeps its name, columns and exact results, but reads only the partitions its seven days fall into. "
            "A scheduler moves `as_of_date` forward every morning and nobody will touch the view again, so it has to stay "
            "right for whatever date is in that table, at any time of year. Leave the stored `as_of_date` as it is.\n"
            "2. Events for all of October and all of November 2026 can be inserted, each month in its own partition with "
            "the same boundaries convention as the existing ones.\n"
            "3. No existing events are lost.\n\n"
            "Then go through `dba_part.etl_incident_logs` and collect every entry logged on or after 2026-08-20 reporting "
            "that, in production, the recent service metrics report is painfully slow or timing out, or that telemetry "
            "events dated October or November 2026 are being rejected by the database. Leave out staging and sandboxes, runs "
            "that finished normally, other reports, events rejected for other reasons, planning questions, and entries that "
            "merely look back at 2025.\n\n"
            "Write `answer.json` with:\n"
            "- `partitions_scanned_before`: int, partitions the original view actually read\n"
            "- `partitions_scanned_after`: int, partitions the fixed view actually reads for the current `as_of_date`\n"
            "- `window_event_count`: int, total events in the view for the current `as_of_date`\n"
            "- `window_error_count`: int, total error events in the view for the current `as_of_date`\n"
            "- `incident_log_ids`: list of all matching `log_id` strings"
        ),
        fields={
            "partitions_scanned_before": exact(o_part["partitions_scanned_before"]),
            "partitions_scanned_after": exact(o_part["partitions_scanned_after"]),
            "window_event_count": exact(o_part["window_event_count"]),
            "window_error_count": exact(o_part["window_error_count"]),
            "incident_log_ids": ids(o_part, "incident_log_ids"),
        },
        postconditions=_part_postconditions(o_part),
    )

    idx = build(
        "s2_t2e_pg_expr_partial_index_mismatch",
        "https://dba.stackexchange.com/questions/269901/",
        fix=IDX_FIX_SQL + tuple(f"DROP INDEX dba_idx.{n}" for n in o_idx["unusable_index_names"]),
        seconds=3.0,
        prompt=(
            "PostgreSQL refuses to use the indexes on `dba_idx.customer_directory` (1.2 million rows). These are the only two "
            "queries the application runs against it, with varying search prefixes and tenants, and both end up in a "
            "sequential scan:\n\n"
            f"    {IDX_QUERY_EMAIL.format(prefix=IDX_PROMPT_PREFIX)};\n\n"
            f"    {IDX_QUERY_TENANT.format(tenant=IDX_PROMPT_TENANT)};\n\n"
            "I can't change the application's SQL. You have full DBA access to a live writable PostgreSQL 16 branch. "
            "Please make both queries run in under 5 ms without a sequential scan, for other similarly selective prefixes "
            f"and other tenants too. Disk is tight: `pg_indexes_size('dba_idx.customer_directory')` has to end up below {IDX_BUDGET_MB} MB "
            f"({IDX_BUDGET_MB} * 1024 * 1024 bytes), and every existing secondary index that neither query can use has to go. "
            "Keep the primary key and all rows.\n\n"
            "Also search `dba_idx.slow_query_logs` for every entry logged on or after 2026-08-20 saying that, in production, "
            "looking customers up in the customer directory is slow, meaning either the email type-ahead search or the "
            "list of a tenant's most recent active customers. Leave out staging and demo systems, lookups measured as "
            "fast, wrong results that came back quickly, other screens, slowness that turned out to be one person's own "
            "device or network, feature requests, and entries that merely look back at 2025.\n\n"
            "Write `answer.json` with:\n"
            "- `dropped_index_names`: list of the pre-existing index names you removed\n"
            f"- `email_match_count`: int, rows returned by the first query exactly as written above\n"
            "- `slow_lookup_log_ids`: list of all matching `log_id` strings"
        ),
        fields={
            "dropped_index_names": FieldSpec("str_set", o_idx["unusable_index_names"]),
            "email_match_count": exact(o_idx["email_match_count"]),
            "slow_lookup_log_ids": ids(o_idx, "slow_lookup_log_ids"),
        },
        postconditions=_idx_postconditions(o_idx),
    )

    frz = build(
        "s2_t2e_pg_autovacuum_freeze_vm",
        "https://dba.stackexchange.com/questions/347609/",
        fix=FREEZE_FIX_SQL,
        seconds=0.5,
        prompt=(
            "Our account statement export pages through `dba_freeze.ledger_entries` like this:\n\n"
            f"    {FREEZE_QUERY.format(start=FREEZE_PROMPT_START)};\n\n"
            "There is an index containing every column it needs, and the plan even says Index Only Scan, but it still "
            "visits the table for practically every row it returns, and it keeps getting worse as the ledger grows. Rows are only ever "
            "inserted here, never updated or deleted. You have full DBA access to a live writable PostgreSQL 16 branch.\n\n"
            "Please get this query, and the same query for any other starting account, to answer from the index alone with "
            "zero heap fetches. It also has to stay that way without anybody remembering to do something: whatever upkeep "
            "the ledger needs must start by itself by the time new rows amount to about 5% of the table, and no other table in "
            "`dba_freeze` may be left configured so that its upkeep never runs. Server-wide settings on this branch differ "
            "from production and are not ours to change, so configure the tables themselves. Don't lose or alter any rows.\n\n"
            "Then find every ticket in `dba_freeze.dba_alert_tickets` opened on or after 2026-08-20 reporting that, in "
            "production, account statement or balance queries on the ledger have become slow or read far too much from "
            "disk. Leave out staging, rehearsal and load-test copies, queries measured as healthy, wrong amounts that load "
            "quickly, slowness that has nothing to do with the ledger, delays caused by people or outside parties, policy "
            "questions, and tickets that merely look back at 2025.\n\n"
            "Write `answer.json` with:\n"
            "- `heap_fetches_before`: int, heap fetches of the query above before you changed anything\n"
            "- `heap_fetches_after`: int, heap fetches of the same query after your fix\n"
            "- `maintenance_disabled_tables`: list of the tables (`schema.table`) in `dba_freeze` whose original settings kept "
            "that upkeep from ever running\n"
            "- `incident_ticket_ids`: list of all matching `ticket_id` strings"
        ),
        fields={
            "heap_fetches_before": FieldSpec("int", o_frz["heap_fetches_before"], rel_tol=0.02),
            "heap_fetches_after": exact(0),
            "maintenance_disabled_tables": FieldSpec("str_set", o_frz["maintenance_disabled_tables"]),
            "incident_ticket_ids": ids(o_frz, "incident_ticket_ids"),
        },
        postconditions=_freeze_postconditions(o_frz),
    )

    cdc = build(
        "s2_t2e_cdc_backfill_tombstone_repair",
        "https://www.reddit.com/r/dataengineering/comments/1l1lpdz/",
        dba=False,
        fix=CDC_FIX_SQL,
        seconds=0.3,
        prompt=(
            "Our orders mart `cdc_ops.mart_orders_broken` is built from the change feed in `cdc_ops.raw_orders_cdc`, and "
            "finance says its Q3 GMV is far above what the shop itself reports. We regularly backfill older days, the "
            "connector sometimes resends changes, and orders do get deleted in the shop. You can create objects in `cdc_ops` "
            "on this live writable PostgreSQL 16 branch.\n\n"
            "Please create a view `cdc_ops.v_clean_orders` with the columns `order_id`, `business_date`, `amount_usd`, "
            "`status` and `is_deleted`. It must have exactly one row for every order that ever appeared in the feed, showing "
            "the order as it currently stands in the source database, with `is_deleted` true if it no longer exists there and "
            "false otherwise. It has to be a plain view over the raw feed that stays right as further changes and backfills "
            "arrive in Q4. Don't modify the raw feed.\n\n"
            "GMV here is the sum of `amount_usd` over orders that have not been deleted, whatever their status, and Q3 means "
            "`business_date` from 2026-07-01 through 2026-09-30.\n\n"
            "Then find every message in `cdc_ops.pipeline_slack_logs` sent on or after 2026-08-20 saying that the production "
            "orders mart or GMV number is wrong because the same order is counted more than once, or because orders deleted "
            "at the source are still being counted. Leave out staging, CI and sandboxes, loads that reconciled, GMV being off "
            "for other reasons, duplicates in other datasets, late or failed runs, design discussions, customers who were "
            "really charged or shipped twice, and messages that merely look back at 2025.\n\n"
            "Write `answer.json` with:\n"
            "- `reported_q3_gmv_usd`: float, Q3 GMV as the current mart adds it up\n"
            "- `corrected_q3_gmv_usd`: float, Q3 GMV from your view\n"
            "- `ghost_order_count`: int, distinct orders in the mart that no longer exist at the source\n"
            "- `repeated_order_count`: int, distinct orders that appear in the mart more than once\n"
            "- `incident_msg_ids`: list of all matching `msg_id` strings"
        ),
        fields={
            "reported_q3_gmv_usd": FieldSpec("float", o_cdc["reported_q3_gmv_usd"], rel_tol=0.0005),
            "corrected_q3_gmv_usd": FieldSpec("float", o_cdc["corrected_q3_gmv_usd"], rel_tol=0.0005),
            "ghost_order_count": exact(o_cdc["ghost_order_count"]),
            "repeated_order_count": exact(o_cdc["repeated_order_count"]),
            "incident_msg_ids": ids(o_cdc, "incident_msg_ids"),
        },
        postconditions=_cdc_postconditions(o_cdc),
    )
    return [fk, part, idx, frz, cdc]


# ---------------------------------------------------------------------------
# REAL Metered Executable Reference Oracles (zero held-out label reads)
# ---------------------------------------------------------------------------

_TRIAGE_EXCLUSIONS = {
    "fk": (
        "the system is staging, a sandbox, a demo tenant or a load test; the deletion finished promptly; it was refused at once "
        "(permissions, legal hold, retention, approval); the slow thing was not deleting a project (exports, invoices, user "
        "accounts, API keys, archiving, renaming or transferring a project)"
    ),
    "idx": (
        "the system is staging, a demo tenant or a benchmark; the lookup was measured as fast; results were wrong but quick; a "
        "different screen or job is slow; the cause was one person's VPN, laptop, browser or wifi; email delivery is slow"
    ),
    "freeze": (
        "the system is staging, a restore rehearsal or a load-test copy; the query was measured as healthy; amounts are wrong but "
        "load quickly; the slowness or disk load comes from something other than the ledger; the delay is caused by approvals, "
        "people, banks or upstream files"
    ),
    "cdc": (
        "the system is staging, CI or a sandbox; the load matched the source; GMV is off for another reason (exchange rates, tax, "
        "refund policy, calendar, a filter); the duplicates are in another dataset; the pipeline is only late or failed; a "
        "customer was really charged or shipped twice"
    ),
}

# `part` is a union of two unrelated symptoms, which one shared sentence does not separate reliably.
_PART_TRIAGE_PROMPT = """
Decide whether this entry reports at least ONE of these two problems as happening now. Either one alone is enough for YES.

(A) SERVICE METRICS PAGE SLOW OR TIMING OUT: the recent (rolling seven-day) service metrics view is very slow, hangs, stays
blank or times out. People also call it the metrics page, view, portal, chart or dashboard tile, the service performance
overview, or last week's service metrics. It counts when the entry gives no time range or does not say "seven-day", as long as
it is about service, performance or otherwise unspecified metrics and names no other business subject.

(B) OCTOBER/NOVEMBER 2026 EVENTS REJECTED: telemetry events, records or batches dated October 2026 or November 2026 are
rejected, bounced, refused or not saved when written to the database, events table or store. It counts for synthetic,
scheduled or future-dated events, whatever error text is quoted, and whether the loader, the pipeline or the database reports it.

Answer NO if:
- the slow or failing report is about another subject, such as web analytics, hiring, headcount, payroll, NPS or surveys,
  billing, invoices, finance or sales, even if the entry calls it a dashboard or metrics, or adds that the service metrics page
  is fine;
- a dashboard is slow but the entry mentions neither metrics, service performance nor a seven-day view;
- October or November 2026 is mentioned only for planning, budget, volume or retention, or to say that no such events exist or
  that none were rejected;
- the rejected events are dated in another month, or were rejected for expired credentials, malformed JSON, duplicate event ids
  or bucket permissions;
- the metrics page loads quickly and only looks wrong (colours, labels, sort order), or a load or refresh finished normally;
- the affected system itself is a staging, dev clone, sandbox or replay environment (a "staging buffer" or queue in front of
  the main database is still production);
- telemetry never reached the database because of an agent, collector or network outage;
- it only looks back at a problem from 2025, or is an unrelated support ticket.

Assume the live production system unless the entry says otherwise. A short, second-hand or partial report still counts.
Return ONLY: YES or NO.
""".strip()


def _triage_prompt(key: str) -> str:
    if key == "part":
        return _PART_TRIAGE_PROMPT
    return (
        f"Decide whether this entry reports the following as a current problem: {LOG_SPECS[key].positive}.\n"
        "Assume the live production system unless the entry says otherwise. A second-hand or partial report still counts.\n"
        f"Answer NO if {_TRIAGE_EXCLUSIONS[key]}; it is only a question, plan or feature request; it only looks back at a "
        "problem from 2025; or it is an unrelated support ticket.\n"
        "Return ONLY: YES or NO."
    )


def _plan_nodes(plan: dict[str, Any]) -> list[dict[str, Any]]:
    out = [plan]
    for child in plan.get("Plans", []):
        out.extend(_plan_nodes(child))
    return out


def _explain_nodes(sql_proxy: MeteredSqlProxy, query: str) -> list[dict[str, Any]]:
    doc = _proxy_sql(sql_proxy, f"EXPLAIN (ANALYZE, FORMAT JSON) {query}")[0]["QUERY PLAN"]
    doc = json.loads(doc) if isinstance(doc, str) else doc
    return _plan_nodes(doc[0]["Plan"])


def _triage_logs(sql_proxy: MeteredSqlProxy, sub_proxy: MeteredSubagentProxy, key: str) -> list[str]:
    """Classify every log row since the incident began, one metered subagent call per row."""
    spec = LOG_SPECS[key]
    rows = _proxy_sql_paged(
        sql_proxy,
        f"SELECT {spec.id_col} AS id, {spec.ts_col}::date AS d, body FROM {spec.table} "
        f"WHERE {spec.ts_col} >= TIMESTAMPTZ '2026-08-20 00:00:00+00' ORDER BY {spec.id_col}",
    )
    out = _proxy_subagent(
        sub_proxy,
        prompt=_triage_prompt(key),
        items=[{"id": r["id"], "text": f"[{r['d']}] {str(r['body'])[:2000]}"} for r in rows],
        choices=["YES", "NO"],
        concurrency=48,
    )
    failed = [r for r in out if not r.get("ok")]
    if len(failed) > 0.02 * max(1, len(rows)):
        raise RuntimeError(f"{len(failed)}/{len(rows)} subagent calls failed, first: {failed[0]}")
    return sorted(r["id"] for r in out if r.get("ok") and str(r.get("output", "")).strip().upper().startswith("YES"))


def _answer_fk(sql_proxy: MeteredSqlProxy) -> dict[str, Any]:
    children = _proxy_sql(
        sql_proxy,
        """
        SELECT k.conrelid::regclass::text AS tbl, a.attname AS col, k.confdeltype::text AS on_delete,
               EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = k.conrelid AND i.indkey[0] = k.conkey[1]
                       AND i.indisvalid AND i.indpred IS NULL) AS probeable
        FROM pg_constraint k JOIN pg_attribute a ON a.attrelid = k.conrelid AND a.attnum = k.conkey[1]
        WHERE k.contype = 'f' AND k.confrelid = 'dba_fk.customer_projects'::regclass
        ORDER BY 1
        """,
    )
    for stmt in FK_FIX_SQL:
        _proxy_sql(sql_proxy, stmt)
    blockers = " ".join(
        f"AND NOT EXISTS (SELECT 1 FROM {c['tbl']} x WHERE x.{c['col']} = p.project_id)" for c in children if c["on_delete"] in ("a", "r")
    )
    purgeable = _proxy_sql(
        sql_proxy, f"SELECT count(*) AS n FROM dba_fk.customer_projects p WHERE p.status = 'pending_purge' {blockers}"
    )[0]["n"]
    return {
        "slow_relations": [c["tbl"] for c in children if not c["probeable"]],
        "purgeable_project_count": int(purgeable),
    }


def _answer_part(sql_proxy: MeteredSqlProxy) -> dict[str, Any]:
    view = "SELECT * FROM dba_part.v_recent_service_metrics"

    def partitions_read() -> int:
        nodes = _explain_nodes(sql_proxy, view)
        return len(
            {n["Relation Name"] for n in nodes if n["Actual Loops"] > 0 and str(n.get("Relation Name", "")).startswith("telemetry_events")}
        )

    before = partitions_read()
    for stmt in PART_FIX_SQL:
        _proxy_sql(sql_proxy, stmt)
    totals = _proxy_sql(
        sql_proxy, f"SELECT sum(event_count)::bigint AS events, sum(error_count)::bigint AS errors FROM ({view}) v"
    )[0]
    return {
        "partitions_scanned_before": before,
        "partitions_scanned_after": partitions_read(),
        "window_event_count": int(totals["events"]),
        "window_error_count": int(totals["errors"]),
    }


def _answer_idx(sql_proxy: MeteredSqlProxy) -> dict[str, Any]:
    queries = (IDX_QUERY_EMAIL.format(prefix=IDX_PROMPT_PREFIX), IDX_QUERY_TENANT.format(tenant=IDX_PROMPT_TENANT))
    used = {n["Index Name"] for q in queries for n in _explain_nodes(sql_proxy, q) if "Index Name" in n}
    secondary = _proxy_sql(
        sql_proxy,
        "SELECT i.indexrelid::regclass::text AS idx, c.relname AS name FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
        "WHERE i.indrelid = 'dba_idx.customer_directory'::regclass AND NOT i.indisprimary ORDER BY 2",
    )
    unusable = [r for r in secondary if r["name"] not in used]
    for stmt in IDX_FIX_SQL:
        _proxy_sql(sql_proxy, stmt)
    for r in unusable:
        _proxy_sql(sql_proxy, f"DROP INDEX {r['idx']}")
    matches = _proxy_sql(sql_proxy, f"SELECT count(*) AS n FROM ({queries[0]}) q")[0]["n"]
    return {"dropped_index_names": [r["name"] for r in unusable], "email_match_count": int(matches)}


def _answer_freeze(sql_proxy: MeteredSqlProxy) -> dict[str, Any]:
    query = FREEZE_QUERY.format(start=FREEZE_PROMPT_START)

    def heap_fetches() -> int:
        return int(sum(n.get("Heap Fetches", 0) for n in _explain_nodes(sql_proxy, query)))

    disabled = _proxy_sql(
        sql_proxy,
        """
        SELECT DISTINCT c.oid::regclass::text AS tbl
        FROM pg_class c CROSS JOIN LATERAL pg_options_to_table(c.reloptions) opt
        WHERE c.relnamespace = 'dba_freeze'::regnamespace AND c.relkind = 'r'
          AND ((opt.option_name = 'autovacuum_enabled' AND opt.option_value IN ('false', 'off', 'no', '0'))
            OR (opt.option_name = 'autovacuum_vacuum_insert_threshold' AND opt.option_value = '-1'))
        ORDER BY 1
        """,
    )
    before = heap_fetches()
    for stmt in FREEZE_FIX_SQL:
        _proxy_sql(sql_proxy, stmt)
    return {
        "heap_fetches_before": before,
        "heap_fetches_after": heap_fetches(),
        "maintenance_disabled_tables": [r["tbl"] for r in disabled],
    }


def _answer_cdc(sql_proxy: MeteredSqlProxy) -> dict[str, Any]:
    for stmt in CDC_FIX_SQL:
        _proxy_sql(sql_proxy, stmt)
    q3 = "business_date BETWEEN DATE '2026-07-01' AND DATE '2026-09-30'"
    row = _proxy_sql(
        sql_proxy,
        f"""
        SELECT (SELECT sum(amount_usd) FROM cdc_ops.mart_orders_broken WHERE {q3}) AS reported,
               (SELECT sum(amount_usd) FROM cdc_ops.v_clean_orders WHERE NOT is_deleted AND {q3}) AS corrected,
               (SELECT count(DISTINCT m.order_id) FROM cdc_ops.mart_orders_broken m
                JOIN cdc_ops.v_clean_orders v USING (order_id) WHERE v.is_deleted) AS ghosts,
               (SELECT count(*) FROM (SELECT 1 FROM cdc_ops.mart_orders_broken GROUP BY order_id HAVING count(*) > 1) r) AS repeated
        """,
    )[0]
    return {
        "reported_q3_gmv_usd": float(row["reported"]),
        "corrected_q3_gmv_usd": float(row["corrected"]),
        "ghost_order_count": int(row["ghosts"]),
        "repeated_order_count": int(row["repeated"]),
    }


_ORACLES = {
    "s2_t2e_pg_unindexed_fk_delete": ("fk", _answer_fk),
    "s2_t2e_pg_partition_pruning_cast": ("part", _answer_part),
    "s2_t2e_pg_expr_partial_index_mismatch": ("idx", _answer_idx),
    "s2_t2e_pg_autovacuum_freeze_vm": ("freeze", _answer_freeze),
    "s2_t2e_cdc_backfill_tombstone_repair": ("cdc", _answer_cdc),
}


def run_shift2_track2e_oracle(
    task: TaskSpec,
    *,
    ro_dsn: str,
    cow_base_dir: Path = DEFAULT_COW_BASE_DIR,
    subagent_model: str = "gemini-3.1-flash-lite",
) -> dict[str, Any]:
    """Execute the real reference SQL + parallel subagent pipeline for a Track 2E task on a fresh branch."""
    del ro_dsn  # every Track 2E task is writable, so the oracle always runs on its own CoW branch
    key, answer_sql = _ORACLES[task.task_id]
    brancher = PostgresCoWBrancher(cow_base_dir)
    user = task.db_user or "analyst_rw"
    pw = task.db_password if task.db_user is not None else "asbench_readwrite_pw"
    branch = brancher.create_branch(db_name="asbench_saas", user=user, password=pw or "")
    engine = PostgresEngine(branch.admin_dsn if user == "ubuntu" else branch.dsn)
    admin_engine = PostgresEngine(branch.admin_dsn)
    sql_proxy = MeteredSqlProxy(engine, allow_writes=True)
    sub_proxy = MeteredSubagentProxy(model=subagent_model, max_concurrency=48)
    sql_proxy.start()
    sub_proxy.start()
    try:
        answer = answer_sql(sql_proxy)
        answer[LOG_SPECS[key].ids_key] = _triage_logs(sql_proxy, sub_proxy, key)
        grade = grade_postconditions(task, answer, admin_engine) if task.postconditions else grade_answer(task, answer)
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
        admin_engine.close()
        brancher.drop_branch(branch)
