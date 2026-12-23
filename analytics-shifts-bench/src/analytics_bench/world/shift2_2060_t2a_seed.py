"""Seeder for schema `ent_t2a`: agent runtime telemetry behind the four 2060 Track 2A tasks.

`agent_runtime_telemetry` holds about 13M spans in six monthly partitions. Most are generated background
traffic. The rest belong to the real sessions in `arena.audit_sessions` and `arena.prod_sessions`:
one `tool_exec` span per tool message, one `generation` span per assistant message and one
`context_build` span per assistant turn. Exit codes, retries, payload sizes and (where logged)
durations of those spans are read from the untruncated traces. Service tier, region, month and price
are assigned here.

Labels and telemetry:
  - No span attribute depends on what a label says. The month of an audit session depends on whether its
    labels are complete: a session runs in the August-September window only if every agent turn the user
    replied to has a published steerability label. The others run in July, so no turn in the window has an
    unknown answer.
  - One conversation was published twice, under two session ids. The copy among the complaint-free controls
    also runs in July.
  - `arena.audit_sessions` has no model column on purpose, so prices do not vary by model.
  - Ground truth is written only to `T2A_2060_ORACLE_PATH` (mode 0600). `--truth-only` recomputes it from the
    live schema without changing the database.

The partitions are filled over parallel connections into a staging schema, which replaces the live schema in
one short transaction at the end. Readers see the old data or the new data, never a partial build.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import sys
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import psycopg

from .arena_loader import _ensure_arena_parquets, _pseudonymize_label, load_arena_oracle
from .config import WorldConfig
from .shift2_verbatim_seed import SHIFT2_CACHE_DIR, _copy_rows, _write_private_json

SCHEMA = "ent_t2a"
T2A_2060_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2a_2060_oracle_v1.json"

FIRST_MONTH = dt.date(2026, 4, 1)
N_MONTHS = 6
BACKGROUND_SPANS = 13_000_000
BUILD_CONNECTIONS = 4
SPANS_PER_BACKGROUND_SESSION = 64
MAX_BACKGROUND_SPANS_PER_SESSION = 128  # id slots reserved per generated session
WINDOW_MONTHS = (dt.date(2026, 8, 1), dt.date(2026, 9, 1))
OUTSIDE_MONTH = dt.date(2026, 7, 1)

REGIONS = ("us-east", "us-west", "eu-west", "eu-central", "ap-south", "ap-northeast")
ROLLUP_REGIONS = ("us-east", "us-west", "eu-west", "ap-south")

COHORT_TIER = "enterprise"
MIN_COHORT_GROUP = 10
MIN_INTENT_TURNS = 50
# The approval task reads the other tiers, so it shares no session with the enterprise cohort.
APPROVAL_TIERS = ("business", "starter")
# Published steerability labels under which the user's reply corrected the agent; the other label is `not_needed`.
CORRECTED_LABELS = ("success", "failure", "ambiguous")
# Enterprise workspaces are pinned to a short model list, which leaves enough sessions per model to rank them.
ENTERPRISE_MODELS = (
    "GPT-6.1 Terra (Max)",
    "NVIDIA-Nemotron-3.5-Super-VL-120B-A12B (NVFP4)",
    "MiMo-V2.6-Pro",
    "Grok 4.7 (xHigh)",
    "GLM-5.3 (Max)",
    "DeepSeek-V4-Pro (max)",
    "Gemma 4 31B",
    "MiniMax-M2.7",
    "Mistral Large 4",
    "Qwen3.7-Max",
    "GPT-6 Luna (Max)",
    "MiniMax-M3",
)
# Chosen so that the best model and worst intent of the cohort lead by more than labelling noise.
ASSIGNMENT_SALT = 2


def _unit(session_id: str, purpose: str) -> float:
    digest = hashlib.md5(f"{purpose}{ASSIGNMENT_SALT}:{session_id}".encode()).hexdigest()
    return int(digest[:8], 16) / 2**32


def _months() -> list[dt.date]:
    months = [FIRST_MONTH]
    while len(months) < N_MONTHS:
        months.append(_next_month(months[-1]))
    return months


def _next_month(m: dt.date) -> dt.date:
    return dt.date(m.year + m.month // 12, m.month % 12 + 1, 1)


def _duplicated_controls(cur: psycopg.Cursor[Any], arena_oracle: dict[str, Any]) -> set[str]:
    """Return control sessions whose complete transcript is identical to that of an annotated session."""
    cur.execute(
        """
        SELECT session_id, md5(string_agg(md5(concat_ws('|', role, tool_name, md5(COALESCE(content, '')),
                                                        md5(COALESCE(tool_calls_json, '')))), '' ORDER BY msg_index))
        FROM arena.audit_messages GROUP BY session_id
        """
    )
    digests = dict(cur.fetchall())
    controls = set(arena_oracle["audit_clean_control_ids"])
    annotated = {digest for sid, digest in digests.items() if sid not in controls}
    return {sid for sid in controls if digests.get(sid) in annotated}


def _answered_turns(cur: psycopg.Cursor[Any], seed: int, kind: str = "audit") -> dict[str, dict[int, str | None]]:
    """Return {session: {turn_index: steerability label or None}} for every agent turn the user replied to."""
    labels: dict[tuple[str, str], str] = {}
    for source in ("al_outcomes", "s10k_outcomes") if kind == "audit" else ("s10k_outcomes",):
        labels.update({(r["session_id"], r["node_id"]): r["label"] for r in _labels(source, "steerability", seed)})
    cur.execute(
        f"""
        SELECT session_id, turn_index, node_id FROM (
            SELECT session_id, turn_index, node_id, role,
                   LEAD(role) OVER (PARTITION BY session_id ORDER BY turn_index) AS next_role
            FROM arena.{kind}_turns WHERE role IN ('user', 'assistant')
        ) t WHERE role = 'assistant' AND next_role = 'user'
        """
    )
    turns: dict[str, dict[int, str | None]] = defaultdict(dict)
    for sid, turn_index, node_id in cur.fetchall():
        turns[sid][turn_index] = labels.get((sid, node_id))
    return dict(turns)


def _assign_sessions(audit_ids: list[str], prod_models: dict[str, str], audit_in_window: set[str]) -> list[tuple[Any, ...]]:
    """Return (session_id, tier, region, event_month, started_at) for every real session."""
    rows = []
    for sid in audit_ids + sorted(prod_models):
        if sid in prod_models:
            enterprise = _unit(sid, "tier") < (0.95 if prod_models[sid] in ENTERPRISE_MODELS else 0.12)
            in_window = _unit(sid, "mon") < 0.86
        else:
            enterprise = _unit(sid, "tier") < 0.45
            in_window = sid in audit_in_window
        other_tier = "business" if _unit(sid, "alt") < 0.6 else "starter"
        month = WINDOW_MONTHS[int(_unit(sid, "which") * 2)] if in_window else OUTSIDE_MONTH
        # Start by day 26 so that no session crosses into the next partition.
        started = dt.datetime.combine(month, dt.time(), dt.timezone.utc) + dt.timedelta(
            seconds=int(_unit(sid, "start") * 25 * 86_400)
        )
        region = REGIONS[int(_unit(sid, "region") * len(REGIONS))]
        rows.append((sid, COHORT_TIER if enterprise else other_tier, region, month, started))
    return rows


_COLUMNS = (
    "span_id, event_month, event_ts, session_id, turn_index, service_tier, workspace_region, span_kind, "
    "tool_name, duration_ms, exit_code, retry_count, payload_bytes, cost_micros"
)

# An odd multiplier is a bijection modulo 2^40, so ids stay unique without following insertion order.
_SPAN_ID = "(({n})::bigint * 7046029 + 90210) % 1099511627776"


def _create_tables(cur: psycopg.Cursor[Any], schema: str) -> None:
    cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    cur.execute(f"CREATE SCHEMA {schema}")
    cur.execute(
        f"""
        CREATE TABLE {schema}.runtime_rollups (
            bucket_hour TIMESTAMPTZ, service_tier TEXT, workspace_region TEXT, span_count INT,
            failed_span_count INT, avg_duration_ms INT, cost_micros BIGINT
        )
        """
    )
    cur.execute(
        f"""
        CREATE TABLE {schema}.agent_runtime_telemetry (
            span_id          BIGINT NOT NULL,
            event_month      DATE NOT NULL,
            event_ts         TIMESTAMPTZ NOT NULL,
            session_id       TEXT NOT NULL,
            turn_index       INT NOT NULL,
            service_tier     TEXT NOT NULL,
            workspace_region TEXT NOT NULL,
            span_kind        TEXT NOT NULL,
            tool_name        TEXT,
            duration_ms      INT NOT NULL,
            exit_code        INT,
            retry_count      INT NOT NULL,
            payload_bytes    INT NOT NULL,
            cost_micros      INT NOT NULL
        ) PARTITION BY RANGE (event_month)
        """
    )
    for m in _months():
        cur.execute(
            f"CREATE TABLE {schema}.agent_runtime_telemetry_{m:%Y_%m} PARTITION OF {schema}.agent_runtime_telemetry "
            f"FOR VALUES FROM ('{m}') TO ('{_next_month(m)}')"
        )
    for column, text in (
        ("event_month", "First day of the UTC month of event_ts"),
        ("turn_index", "Turn within the session, same numbering as the turn tables"),
        ("span_kind", "context_build, generation or tool_exec"),
        ("exit_code", "tool_exec spans only; 0 means the call succeeded"),
        ("retry_count", "How many attempts with the same tool had just failed in this turn before this call"),
        ("cost_micros", "Cost of the span in millionths of a US dollar"),
    ):
        cur.execute(f"COMMENT ON COLUMN {schema}.agent_runtime_telemetry.{column} IS '{text}'")


def _background_plan(total_spans: int) -> list[tuple[dt.date, int, int]]:
    """Return (month, generated sessions, first session slot) per partition. Traffic doubles over the period."""
    weights = [1.0 + i / (N_MONTHS - 1) for i in range(N_MONTHS)]
    plan = []
    first_slot = 0
    for month, weight in zip(_months(), weights):
        n_sessions = round(total_spans * weight / sum(weights) / SPANS_PER_BACKGROUND_SESSION)
        plan.append((month, n_sessions, first_slot))
        first_slot += n_sessions
    return plan


def _load_background(cur: psycopg.Cursor[Any], schema: str, m: dt.date, n_sessions: int, first_slot: int) -> int:
    """Generate one month of background spans. Seeded per month, so the order of the parallel loads does not matter."""
    cur.execute(f"SELECT setseed({m.month / 100})")
    cur.execute(
        f"""
        INSERT INTO {schema}.agent_runtime_telemetry_{m:%Y_%m} ({_COLUMNS})
        WITH sessions AS MATERIALIZED (
            SELECT s AS session_no, 'ar_' || substr(md5('{m}:' || s), 1, 16) AS session_id,
                   CASE WHEN random() < 0.24 THEN 'enterprise' WHEN random() < 0.6 THEN 'business' ELSE 'starter' END AS tier,
                   (ARRAY['us-east','us-west','eu-west','eu-central','ap-south','ap-northeast'])[1 + floor(random() * 6)::int] AS region,
                   TIMESTAMPTZ '{m} 00:00:00+00' + random() * INTERVAL '25 days' AS started_at,
                   10 + floor(random() * {2 * SPANS_PER_BACKGROUND_SESSION - 19})::int AS n_spans,
                   5 + floor(random() * 14)::int AS per_turn,
                   (4 + random() * 40) * INTERVAL '1 second' AS pace
            FROM generate_series(1, {n_sessions}) s
        ), spans AS (
            SELECT x.*, i, (i - 1) % per_turn AS pos, random() AS r1, random() AS r2, random() AS r3
            FROM sessions x, generate_series(1, x.n_spans) i
        )
        SELECT {_SPAN_ID.format(n=f"({first_slot} + session_no) * {MAX_BACKGROUND_SPANS_PER_SESSION} + i")},
               DATE '{m}', started_at + i * pace, session_id, 1 + 2 * ((i - 1) / per_turn), tier, region,
               CASE WHEN pos = 0 THEN 'context_build' WHEN pos % 2 = 1 THEN 'generation' ELSE 'tool_exec' END,
               CASE WHEN pos > 0 AND pos % 2 = 0 THEN
                    CASE WHEN r1 < 0.43 THEN 'bash' WHEN r1 < 0.59 THEN 'edit_file' WHEN r1 < 0.71 THEN 'write_file'
                         WHEN r1 < 0.81 THEN 'web_search' WHEN r1 < 0.88 THEN 'read_file' WHEN r1 < 0.94 THEN 'fetch_page'
                         ELSE 'present_file' END END,
               (40 + 2600 * r2 * r2 * r3)::int,
               CASE WHEN pos > 0 AND pos % 2 = 0 THEN CASE WHEN r3 < 0.055 THEN 1 ELSE 0 END END,
               CASE WHEN pos > 0 AND pos % 2 = 0 AND r2 < 0.05 THEN CASE WHEN r2 < 0.012 THEN 2 ELSE 1 END ELSE 0 END,
               (120 + 14000 * r1 * r2 * r3)::int,
               CASE WHEN pos = 0 THEN 60 + (900 * r2)::int WHEN pos % 2 = 1 THEN 900 + (5200 * r3)::int ELSE 15 + (30 * r3)::int END
        FROM spans
        """
    )
    return cur.rowcount


def _real_months(assignments: list[tuple[Any, ...]]) -> list[dt.date]:
    return sorted({event_month for _, _, _, event_month, _ in assignments})


def _load_real_sessions(
    cur: psycopg.Cursor[Any], schema: str, assignments: list[tuple[Any, ...]], id_offset: int
) -> int:
    cur.execute(
        "CREATE TEMP TABLE _t2a_assigned (session_id TEXT PRIMARY KEY, tier TEXT, region TEXT, event_month DATE, "
        "started_at TIMESTAMPTZ)"
    )
    _copy_rows(cur, "_t2a_assigned", ["session_id", "tier", "region", "event_month", "started_at"], assignments)
    cur.execute("ANALYZE _t2a_assigned")
    messages = " UNION ALL ".join(
        f"""
        SELECT m.session_id, m.msg_index, t.turn_index, m.role, m.tool_name,
               octet_length(COALESCE(m.content, '')) + octet_length(COALESCE(m.tool_calls_json, '')) AS bytes,
               CASE WHEN m.role <> 'tool' THEN NULL
                    ELSE COALESCE(
                        NULLIF(substring(m.content FROM '"exit_code": (-?[0-9]{{1,6}})[,}}]'), '')::int,
                        CASE WHEN COALESCE(substring(m.content FROM '"status": "([a-z_]+)"'), 'success')
                                  IN ('success', 'completed', 'running', 'stopped', 'exited', 'already_exited')
                             THEN 0 ELSE 1 END)
               END AS exit_code,
               CASE WHEN m.role = 'tool' THEN substring(m.content FROM '"duration_ms": ([0-9]{{1,8}})[,}}]')::int END AS logged_ms
        FROM arena.{kind}_messages m
        JOIN arena.{kind}_turns t ON t.session_id = m.session_id AND t.node_id = m.node_id
        """
        for kind in ("audit", "prod")
    )
    cur.execute(
        f"""
        CREATE TEMP TABLE _t2a_spans ({_COLUMNS}) AS
        WITH messages AS MATERIALIZED ({messages}
        ), runs AS (
            SELECT *,
                   SUM(bytes) OVER (PARTITION BY session_id ORDER BY msg_index) AS context_bytes,
                   COUNT(*) FILTER (WHERE exit_code = 0) OVER (
                       PARTITION BY session_id, turn_index, tool_name ORDER BY msg_index
                       ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS successes_before
            FROM messages
        ), spans AS (
            SELECT session_id, msg_index, 1 AS seq, turn_index,
                   CASE role WHEN 'tool' THEN 'tool_exec' ELSE 'generation' END AS span_kind,
                   CASE role WHEN 'tool' THEN COALESCE(tool_name, 'unknown') END AS tool_name,
                   COALESCE(logged_ms, 60 + (hashtext(session_id || msg_index) & 1023)
                            + CASE role WHEN 'assistant' THEN LEAST(bytes / 3, 90000) ELSE LEAST(bytes / 40, 9000) END)::int AS duration_ms,
                   exit_code,
                   CASE role WHEN 'tool' THEN ROW_NUMBER() OVER (
                       PARTITION BY session_id, turn_index, role, tool_name, successes_before ORDER BY msg_index) - 1
                   ELSE 0 END::int AS retry_count,
                   bytes AS payload_bytes,
                   CASE role WHEN 'tool' THEN 15 + bytes / 2000
                        ELSE 400 + context_bytes / 400 + bytes / 4 END::int AS cost_micros
            FROM runs WHERE role IN ('tool', 'assistant')
            UNION ALL
            SELECT session_id, MIN(msg_index), 0, turn_index, 'context_build', NULL,
                   (40 + (hashtext(session_id || turn_index) & 255))::int, NULL, 0,
                   LEAST(MAX(context_bytes), 2000000)::int, (60 + LEAST(MAX(context_bytes), 2000000) / 2000)::int
            FROM runs WHERE role = 'assistant' GROUP BY session_id, turn_index
        )
        SELECT {_SPAN_ID.format(n=f"{id_offset} + ROW_NUMBER() OVER (ORDER BY s.session_id, s.msg_index, s.seq)")},
               a.event_month,
               a.started_at + ROW_NUMBER() OVER (PARTITION BY s.session_id ORDER BY s.msg_index, s.seq) * INTERVAL '11 seconds'
                   + (s.duration_ms % 7000) * INTERVAL '1 millisecond',
               s.session_id, s.turn_index, a.tier, a.region, s.span_kind, s.tool_name, s.duration_ms,
               s.exit_code, s.retry_count, s.payload_bytes, s.cost_micros
        FROM spans s JOIN _t2a_assigned a ON a.session_id = s.session_id
        ORDER BY a.event_month, a.started_at, s.session_id, s.msg_index, s.seq
        """
    )
    # COPY FREEZE marks the rows visible at once, so index-only scans of these sessions skip the heap. VACUUM cannot
    # be relied on for that: any old transaction in the database, such as an abandoned prepared one, blocks it.
    # FREEZE needs a table emptied in the same transaction, so this runs before the background load of a month.
    total = 0
    for m in _real_months(assignments):
        with cur.connection.transaction():
            with cur.copy(f"COPY (SELECT * FROM _t2a_spans WHERE event_month = '{m}') TO STDOUT") as rows:
                data = b"".join(bytes(chunk) for chunk in rows)
            table = f"{schema}.agent_runtime_telemetry_{m:%Y_%m}"
            cur.execute(f"TRUNCATE {table}")
            with cur.copy(f"COPY {table} ({_COLUMNS}) FROM STDIN (FREEZE)") as copy:
                copy.write(data)
            total += cur.rowcount
    return total


def _finish_partition(cur: psycopg.Cursor[Any], schema: str, m: dt.date) -> None:
    """Index one filled partition and add its hours to the rollups."""
    table = f"agent_runtime_telemetry_{m:%Y_%m}"
    # Covers per-turn cost, failures and tier, so scoped reads of a session never touch the heap.
    cur.execute(
        f"CREATE INDEX {table}_session_idx ON {schema}.{table} (event_month, session_id, turn_index) "
        "INCLUDE (cost_micros, exit_code, service_tier)"
    )
    cur.execute(
        f"CREATE INDEX {table}_retry_idx ON {schema}.{table} (event_month, service_tier, session_id) WHERE retry_count > 0"
    )
    cur.execute(
        f"""
        INSERT INTO {schema}.runtime_rollups
        SELECT date_trunc('hour', event_ts, 'UTC'), service_tier, workspace_region,
               COUNT(*)::int, COUNT(*) FILTER (WHERE exit_code <> 0)::int, ROUND(AVG(duration_ms))::int, SUM(cost_micros)::bigint
        FROM {schema}.{table}
        WHERE workspace_region = ANY(%s)
        GROUP BY 1, 2, 3
        """,
        (list(ROLLUP_REGIONS),),
    )
    cur.execute(f"ANALYZE {schema}.{table}")


def _attach_indexes(cur: psycopg.Cursor[Any], schema: str) -> None:
    """Declare the partitioned indexes. Postgres adopts the matching partition indexes instead of building new ones."""
    table = f"{schema}.agent_runtime_telemetry"
    cur.execute(
        f"CREATE INDEX agent_runtime_telemetry_session_idx ON {table} (event_month, session_id, turn_index) "
        "INCLUDE (cost_micros, exit_code, service_tier)"
    )
    cur.execute(
        f"CREATE INDEX agent_runtime_telemetry_retry_idx ON {table} (event_month, service_tier, session_id) WHERE retry_count > 0"
    )
    cur.execute(f"CREATE INDEX runtime_rollups_bucket_idx ON {schema}.runtime_rollups (bucket_hour)")
    cur.execute(f"ANALYZE {schema}.runtime_rollups")


def _grant_read(cur: psycopg.Cursor[Any], schema: str) -> None:
    cur.execute("SELECT rolname FROM pg_roles WHERE rolname IN ('analyst_ro', 'analyst_rw')")
    for (role,) in cur.fetchall():
        cur.execute(f"GRANT USAGE ON SCHEMA {schema} TO {role}")
        cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO {role}")


def _labels(source: str, signal: str, seed: int) -> list[dict[str, Any]]:
    import pyarrow.parquet as pq

    table = pq.read_table(_ensure_arena_parquets()[source], filters=[("signal", "=", signal)])
    return [_pseudonymize_label(r, seed) for r in table.to_pylist()]


def _steerability_events(seed: int, session_ids: set[str]) -> dict[str, dict[str, int]]:
    """Return judged corrections per session. `arena_oracle_v1.json` stores them per model only."""
    events: dict[str, dict[str, int]] = defaultdict(lambda: {"success": 0, "failure": 0})
    for r in _labels("s10k_outcomes", "steerability", seed):
        if r["session_id"] in session_ids and r["label"] in ("success", "failure"):
            events[r["session_id"]][r["label"]] += 1
    return dict(events)


def _approval_turns(cur: psycopg.Cursor[Any], schema: str, seed: int) -> dict[str, dict[str, Any]]:
    """Return every answered production turn of the approval task: intent, cost, check-in answer and label.

    About 5% of these turns have no published label. They get `corrected: None`, which means unknown, not `False`.
    """
    labels = _answered_turns(cur, seed, "prod")
    cur.execute(
        f"""
        SELECT t.session_id, t.turn_index, s.primary_intent, u.feedback_value, SUM(t.cost_micros)
        FROM {schema}.agent_runtime_telemetry t
        JOIN arena.prod_sessions s ON s.session_id = t.session_id
        JOIN arena.prod_turns u ON u.session_id = t.session_id AND u.turn_index = t.turn_index
        WHERE t.event_month = ANY(%s::date[]) AND t.service_tier = ANY(%s)
        GROUP BY 1, 2, 3, 4 ORDER BY 1, 2
        """,
        ([m.isoformat() for m in WINDOW_MONTHS], list(APPROVAL_TIERS)),
    )
    turns = {}
    for sid, turn, intent, feedback, cost in cur.fetchall():
        if turn in labels.get(sid, {}):
            label = labels[sid][turn]
            turns[f"{sid}:{turn}"] = {
                "intent": intent,
                "cost_micros": int(cost),
                "feedback": feedback,
                "corrected": None if label is None else label in CORRECTED_LABELS,
            }
    return turns


def _production_sessions(cur: psycopg.Cursor[Any], schema: str, seed: int) -> dict[str, dict[str, Any]]:
    """Return every production session: failed tool calls, whether a turn was disapproved, and whether it is praise."""
    praised = {r["session_id"] for r in _labels("s10k_outcomes", "praise_complaint", seed) if r["label"] == "success"}
    cur.execute(
        f"""
        SELECT s.session_id,
               (SELECT COUNT(*) FROM {schema}.agent_runtime_telemetry t
                WHERE t.session_id = s.session_id AND t.event_month = ANY(%s::date[]) AND t.exit_code <> 0),
               EXISTS (SELECT 1 FROM arena.prod_turns u WHERE u.session_id = s.session_id AND u.feedback_value = 'disapprove')
        FROM arena.prod_sessions s ORDER BY 1
        """,
        ([m.isoformat() for m in (OUTSIDE_MONTH, *WINDOW_MONTHS)],),
    )
    return {
        sid: {"failed_calls": failed, "disapproved": disapproved, "praised": sid in praised}
        for sid, failed, disapproved in cur.fetchall()
    }


def _build_oracle(
    cur: psycopg.Cursor[Any],
    schema: str,
    arena_oracle: dict[str, Any],
    prod_models: dict[str, str],
    answered: dict[str, dict[int, str | None]],
    seed: int,
) -> dict[str, Any]:
    window = [m.isoformat() for m in WINDOW_MONTHS]
    steer = _steerability_events(seed, set(prod_models))
    by_model: dict[str, dict[str, int]] = defaultdict(lambda: {"success": 0, "failure": 0})
    for sid, counts in steer.items():
        for label, n in counts.items():
            by_model[prod_models[sid]][label] += n
    expected = {m: d for m, d in arena_oracle["prod_steerability_by_model"].items() if sum(d.values())}
    if {m: d for m, d in by_model.items() if sum(d.values())} != expected:
        raise RuntimeError("Per-session steerability events do not add up to arena_oracle_v1.json")

    cur.execute(
        f"""
        SELECT t.session_id, t.turn_index, s.primary_intent, SUM(t.cost_micros), MIN(t.service_tier),
               COUNT(*) FILTER (WHERE t.exit_code <> 0)
        FROM {schema}.agent_runtime_telemetry t JOIN arena.audit_sessions s ON s.session_id = t.session_id
        WHERE t.event_month = ANY(%s::date[])
        GROUP BY 1, 2, 3 ORDER BY 1, 2
        """,
        (window,),
    )
    answered_turns = {}
    audited: dict[str, dict[str, Any]] = {}
    for sid, turn, intent, cost, tier, failed_calls in cur.fetchall():
        session = audited.setdefault(sid, {"tier": tier, "cost_micros": 0, "failed_calls": 0})
        session["cost_micros"] += int(cost)
        session["failed_calls"] += failed_calls
        if turn in answered[sid]:
            answered_turns[f"{sid}:{turn}"] = {
                "intent": intent,
                "cost_micros": int(cost),
                "corrected": answered[sid][turn] in CORRECTED_LABELS,
            }

    cur.execute(
        f"""
        SELECT s.session_id, s.primary_intent, MIN(t.service_tier), SUM(t.cost_micros), COUNT(*) FILTER (WHERE t.retry_count > 0)
        FROM {schema}.agent_runtime_telemetry t JOIN arena.prod_sessions s ON s.session_id = t.session_id
        WHERE t.event_month = ANY(%s::date[])
        GROUP BY 1, 2 ORDER BY 1
        """,
        (window,),
    )
    cohort = {
        sid: {
            "intent": intent,
            "cost_micros": int(cost),
            "model": prod_models[sid],
            **steer.get(sid, {"success": 0, "failure": 0}),
        }
        for sid, intent, tier, cost, retried in cur.fetchall()
        if tier == COHORT_TIER and retried > 0
    }
    return {
        "version": "t2a_2060_oracle_v1",
        "window_months": window,
        "answered_turns": answered_turns,
        "audited_sessions": audited,
        "cohort_sessions": cohort,
        "cohort_complaint_session_ids": sorted(set(arena_oracle["prod_complaint_sessions"]) & set(cohort)),
        "approval_turns": _approval_turns(cur, schema, seed),
        "production_sessions": _production_sessions(cur, schema, seed),
    }


def _build(conn: psycopg.Connection[Any], cfg: WorldConfig, schema: str) -> dict[str, Any]:
    """Build `schema` in a staging schema, swap it in, and return the ground truth payload.

    `conn` must be idle: the build opens further connections to the same database, and they can only see
    committed data.
    """
    if conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
        raise RuntimeError("The connection is inside a transaction; commit it before seeding ent_t2a")
    arena_oracle = load_arena_oracle()
    scale = min(1.0, cfg.events_per_month / WorldConfig.events_per_month)
    staging = f"{schema}_build"
    timings: dict[str, float] = {}
    started = time.monotonic()

    def connect() -> psycopg.Connection[Any]:
        worker = psycopg.connect(conn.info.dsn, password=conn.info.password or None, autocommit=True)
        worker.execute(
            "SET synchronous_commit = off; SET maintenance_work_mem = '512MB'; SET work_mem = '256MB'; SET jit = off; "
            "SET max_parallel_workers_per_gather = 0; SET max_parallel_maintenance_workers = 0; "
            "SET default_statistics_target = 50"
        )
        return worker

    def run(fn: Any, *args: Any) -> Any:
        with connect() as worker, worker.cursor() as cur:
            return fn(cur, *args)

    def lap(name: str) -> None:
        timings[name] = round(time.monotonic() - started - sum(timings.values()), 2)

    try:
        with connect() as main, main.cursor() as cur:
            cur.execute("SELECT session_id FROM arena.audit_sessions ORDER BY 1")
            audit_ids = [r[0] for r in cur.fetchall()]
            cur.execute("SELECT session_id, model FROM arena.prod_sessions")
            prod_models = dict(cur.fetchall())
            duplicated = _duplicated_controls(cur, arena_oracle)
            answered = _answered_turns(cur, cfg.seed)
            labelled = {sid for sid, turns in answered.items() if None not in turns.values()}
            assignments = _assign_sessions(audit_ids, prod_models, labelled - duplicated)
            _create_tables(cur, staging)
            lap("read_arena")

            plan = _background_plan(int(BACKGROUND_SPANS * scale))
            next_slot = plan[-1][2] + plan[-1][1] + 2
            with ThreadPoolExecutor(max_workers=BUILD_CONNECTIONS) as pool:
                # Submitted first, so it has a connection before any partition job waits for it.
                real_job = pool.submit(run, _load_real_sessions, staging, assignments, next_slot * MAX_BACKGROUND_SPANS_PER_SESSION)

                real_months = _real_months(assignments)

                def fill(part: tuple[dt.date, int, int]) -> int:
                    if part[0] in real_months:
                        real_job.result()  # The real spans must go in first.
                    rows = run(_load_background, staging, *part)
                    run(_finish_partition, staging, part[0])
                    return rows

                background = sum(pool.map(fill, sorted(plan, key=lambda p: (p[0] in real_months, -p[1]))))
                real = real_job.result()
                lap("partitions")
            _attach_indexes(cur, staging)
            _grant_read(cur, staging)
            oracle = _build_oracle(cur, staging, arena_oracle, prod_models, answered, cfg.seed)
            lap("ground_truth")
            with main.transaction():
                cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
                cur.execute(f"ALTER SCHEMA {staging} RENAME TO {schema}")
            lap("swap")
    except BaseException:
        with connect() as cleanup:
            cleanup.execute(f"DROP SCHEMA IF EXISTS {staging} CASCADE")
        raise
    oracle["row_counts"] = {"background_spans": background, "session_spans": real}
    oracle["seed_seconds"] = timings
    return oracle


def seed_shift2_2060_t2a(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Drop and rebuild `ent_t2a`, then write the held-out ground truth. Reads `arena.*`, changes nothing else."""
    oracle = _build(conn, cfg, SCHEMA)
    _write_private_json(T2A_2060_ORACLE_PATH, oracle)
    return {
        "schema": SCHEMA,
        **oracle["row_counts"],
        "audit_sessions_in_window": len({key.split(":")[0] for key in oracle["answered_turns"]}),
        "answered_turns": len(oracle["answered_turns"]),
        "corrected_turns": sum(turn["corrected"] for turn in oracle["answered_turns"].values()),
        "cohort_sessions": len(oracle["cohort_sessions"]),
        "cohort_complaint_sessions": len(oracle["cohort_complaint_session_ids"]),
        "seed_seconds": oracle["seed_seconds"],
        "oracle_path": str(T2A_2060_ORACLE_PATH),
    }


def refresh_ground_truth(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, int]:
    """Recompute the held-out ground truth from the live schema in a read-only transaction."""
    previous = json.loads(T2A_2060_ORACLE_PATH.read_text(encoding="utf-8"))
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SET TRANSACTION READ ONLY")
        cur.execute("SELECT session_id, model FROM arena.prod_sessions")
        prod_models = dict(cur.fetchall())
        oracle = _build_oracle(cur, SCHEMA, load_arena_oracle(), prod_models, _answered_turns(cur, cfg.seed), cfg.seed)
    oracle.update({key: previous[key] for key in ("row_counts", "seed_seconds")})
    _write_private_json(T2A_2060_ORACLE_PATH, oracle)
    return {key: len(value) for key, value in oracle.items() if isinstance(value, dict)}


if __name__ == "__main__":
    with psycopg.connect("dbname=asbench_saas user=ubuntu", autocommit=True) as _conn:
        _run = refresh_ground_truth if "--truth-only" in sys.argv[1:] else seed_shift2_2060_t2a
        print(_run(_conn, WorldConfig.from_seed(42)), flush=True)
