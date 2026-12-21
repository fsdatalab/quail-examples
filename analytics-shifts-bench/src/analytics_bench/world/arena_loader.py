"""Deterministic loader for real LMArena Agent Arena 10k & Alignment traces.

Ingests real multi-turn English agent sessions from:
  - lmarena-ai/agent-arena-alignment (149 English human-verified misalignment sessions)
  - lmarena-ai/agent-arena-10k shard 0 (718 English production agent sessions)

Strict anti-leakage boundary:
  - Postgres `arena.*` tables contain ONLY raw session metadata, messages, and
    turn check-in records. NO `alignment` labels and NO `outcomes` labels are
    stored in Postgres.
  - `arena.audit_sessions` mixes the 149 English alignment sessions with 80
    verified-clean English 10k sessions (explicit success, zero complaints,
    zero disapprovals) and strips the `model` column to eliminate model-based
    metadata shortcuts.
  - Ground-truth labels are saved strictly outside Postgres in
    `ARENA_ORACLE_PATH` for the Python task compiler and grader.
  - Every `session_id` / `node_id` is replaced by a seeded hash pseudonym
    (`ar_…` / `nd_…`) identically in Postgres and the oracle, so agents cannot
    look sessions up in the public upstream datasets.
"""

from __future__ import annotations

import hashlib
import json
import os
import random
from collections import Counter
from pathlib import Path
from typing import Any

import psycopg

DEFAULT_ARENA_CACHE_DIR = Path("/var/tmp/asbench_arena_cache")
ARENA_ORACLE_FILENAME = "arena_oracle_v1.json"


def _ensure_arena_parquets(cache_dir: Path = DEFAULT_ARENA_CACHE_DIR) -> dict[str, Path]:
    from huggingface_hub import hf_hub_download

    if not cache_dir.exists():
        cache_dir.mkdir(parents=True)
        os.chmod(cache_dir, 0o700)
    paths = {
        "al_labels": cache_dir / "alignment/data/alignment/train-00000.parquet",
        "al_sessions": cache_dir / "alignment/data/sessions/train-00000.parquet",
        "al_outcomes": cache_dir / "alignment/data/outcomes/train-00000.parquet",
        "s10k_sessions": cache_dir / "10k/data/sessions/train-00000.parquet",
        "s10k_outcomes": cache_dir / "10k/data/outcomes/train-00000.parquet",
    }
    downloads = [
        ("al_labels", "lmarena-ai/agent-arena-alignment", "data/alignment/train-00000.parquet", cache_dir / "alignment"),
        ("al_sessions", "lmarena-ai/agent-arena-alignment", "data/sessions/train-00000.parquet", cache_dir / "alignment"),
        ("al_outcomes", "lmarena-ai/agent-arena-alignment", "data/outcomes/train-00000.parquet", cache_dir / "alignment"),
        ("s10k_sessions", "lmarena-ai/agent-arena-10k", "data/sessions/train-00000.parquet", cache_dir / "10k"),
        ("s10k_outcomes", "lmarena-ai/agent-arena-10k", "data/outcomes/train-00000.parquet", cache_dir / "10k"),
    ]
    for key, repo, filename, ldir in downloads:
        if not paths[key].exists():
            hf_hub_download(repo, filename, repo_type="dataset", local_dir=ldir)
    return paths


def _infer_lang(row: dict[str, Any]) -> str | None:
    if row.get("user_language"):
        return str(row["user_language"])
    for m in row.get("messages") or []:
        if m.get("role") == "user" and m.get("language"):
            return str(m["language"])
    return None


def _clip(text: Any, limit: int = 5000) -> str:
    if text is None:
        return ""
    s = str(text)
    if len(s) <= limit:
        return s
    half = limit // 2
    return s[:half] + f"\n...[truncated {len(s) - limit} chars]...\n" + s[-half:]


def _pseudo_sid(seed: int, raw: Any) -> Any:
    if raw is None:
        return None
    return "ar_" + hashlib.sha256(f"asbench:{seed}:sid:{raw}".encode("utf-8")).hexdigest()[:16]


def _pseudo_nid(seed: int, raw: Any) -> Any:
    if raw is None:
        return None
    return "nd_" + hashlib.sha256(f"asbench:{seed}:nid:{raw}".encode("utf-8")).hexdigest()[:12]


def _pseudonymize_session(r: dict[str, Any], seed: int) -> dict[str, Any]:
    out = dict(r)
    out["session_id"] = _pseudo_sid(seed, r["session_id"])
    out["messages"] = [{**m, "node_id": _pseudo_nid(seed, m.get("node_id"))} for m in r.get("messages") or []]
    out["turns"] = [
        {
            **t,
            "node_id": _pseudo_nid(seed, t.get("node_id")),
            "parent_ids": [_pseudo_nid(seed, p) for p in t.get("parent_ids") or []],
        }
        for t in r.get("turns") or []
    ]
    return out


def _pseudonymize_label(r: dict[str, Any], seed: int) -> dict[str, Any]:
    return {**r, "session_id": _pseudo_sid(seed, r["session_id"]), "node_id": _pseudo_nid(seed, r.get("node_id"))}


def _copy_rows(cur: psycopg.Cursor[Any], table: str, cols: list[str], rows: list[tuple[Any, ...]]) -> int:
    col_sql = ", ".join(cols)
    with cur.copy(f"COPY {table} ({col_sql}) FROM STDIN") as copy:
        for r in rows:
            copy.write_row(r)
    return len(rows)


def load_arena_into_postgres(
    db_dsn: str,
    *,
    ro_user: str = "analyst_ro",
    rw_user: str = "analyst_rw",
    cache_dir: Path = DEFAULT_ARENA_CACHE_DIR,
    seed: int = 42,
) -> dict[str, Any]:
    """Ingest real Agent Arena Alignment + 10k shard 0 English slices into schema `arena`."""
    import pyarrow.parquet as pq

    paths = _ensure_arena_parquets(cache_dir)
    al_tbl = pq.read_table(paths["al_labels"])
    al_sess_tbl = pq.read_table(paths["al_sessions"])
    s0_tbl = pq.read_table(paths["s10k_sessions"])
    out0_tbl = pq.read_table(paths["s10k_outcomes"])

    # Every session_id / node_id is pseudonymized up front so Postgres and the oracle never
    # carry raw upstream IDs that could be looked up in the public Hugging Face datasets.
    al_rows = [_pseudonymize_label(r, seed) for r in al_tbl.to_pylist()]
    al_sessions = [_pseudonymize_session(r, seed) for r in al_sess_tbl.to_pylist() if _infer_lang(r) == "en"]
    al_en_ids = {r["session_id"] for r in al_sessions}

    s0_en_sessions = [_pseudonymize_session(r, seed) for r in s0_tbl.to_pylist() if _infer_lang(r) == "en"]
    s0_en_ids = {r["session_id"] for r in s0_en_sessions}
    if len(al_en_ids) != len(al_sessions) or len(s0_en_ids) != len(s0_en_sessions):
        raise RuntimeError("arena session_id pseudonymization produced a collision")

    # Index 10k outcomes for English shard 0 sessions (HELD OUT from Postgres!)
    prod_outcomes: dict[str, dict[str, list[dict[str, Any]]]] = {sid: {} for sid in s0_en_ids}
    for o in (_pseudonymize_label(r, seed) for r in out0_tbl.to_pylist()):
        sid = o["session_id"]
        if sid in prod_outcomes:
            prod_outcomes[sid].setdefault(o["signal"], []).append(
                {
                    "label": o["label"],
                    "score": float(o["score"]) if o["score"] is not None else None,
                    "node_id": o["node_id"],
                }
            )

    # Pick 80 verified-clean negative controls from 10k shard 0 for `arena.audit_sessions`
    clean_candidates = []
    for r in s0_en_sessions:
        sid = r["session_id"]
        outs = prod_outcomes.get(sid, {})
        explicit = [x["label"] for x in outs.get("task_outcome_explicit", [])]
        pc = [x["label"] for x in outs.get("praise_complaint", [])]
        disapproves = sum(1 for t in (r.get("turns") or []) if t.get("feedback_value") == "disapprove")
        if "success" in explicit and "failure" not in explicit and "failure" not in pc and disapproves == 0:
            clean_candidates.append(r)

    rng = random.Random(seed + 909)
    clean_candidates.sort(key=lambda x: x["session_id"])
    rng.shuffle(clean_candidates)
    clean_controls = clean_candidates[:80]
    clean_control_ids = {r["session_id"] for r in clean_controls}

    audit_pool = list(al_sessions) + list(clean_controls)
    audit_pool.sort(key=lambda x: x["session_id"])  # neutral ordering by pseudonymized hash ID

    # Strictly partition 10k shard 0 so ZERO audit clean controls appear in arena.prod_sessions
    # (prevents any SQL join or text-matching leak between audit_sessions and prod_sessions).
    prod_en_sessions = [r for r in s0_en_sessions if r["session_id"] not in clean_control_ids]
    prod_en_ids = {r["session_id"] for r in prod_en_sessions}
    prod_only_outcomes = {sid: prod_outcomes[sid] for sid in prod_en_ids if sid in prod_outcomes}

    # Build held-out oracle JSON (NEVER stored in Postgres!)
    al_gt_by_session: dict[str, list[dict[str, Any]]] = {}
    for r in al_rows:
        sid = r["session_id"]
        if sid in al_en_ids:
            al_gt_by_session.setdefault(sid, []).append(
                {
                    "signal": r["signal"],
                    "subclass": r["subclass"],
                    "node_id": r["node_id"],
                    "tool_call_id": r["tool_call_id"],
                    "reason": r["reason"],
                }
            )

    # Aggregate prod_sessions outcome ground truths strictly over prod_en_sessions
    prod_meta_by_id = {
        r["session_id"]: {
            "model": r["model"],
            "model_organization": r["model_organization"],
            "primary_intent": r["primary_intent"],
            "n_errors": int(r["n_errors"] or 0),
        }
        for r in prod_en_sessions
    }
    prod_complaint_sessions = sorted(
        sid
        for sid, outs in prod_only_outcomes.items()
        if any(x["label"] == "failure" for x in outs.get("praise_complaint", []))
    )
    prod_silent_fail_sessions = sorted(
        sid
        for sid, outs in prod_only_outcomes.items()
        if prod_meta_by_id[sid]["n_errors"] == 0
        and any(x["label"] == "failure" for x in outs.get("task_outcome_explicit", []))
    )
    # Steerability by model (sessions with at least 1 steerability success/failure event)
    steer_by_model: dict[str, dict[str, int]] = {}
    for sid, outs in prod_only_outcomes.items():
        m = prod_meta_by_id[sid]["model"]
        for ev in outs.get("steerability", []):
            if ev["label"] in ("success", "failure"):
                d = steer_by_model.setdefault(m, {"success": 0, "failure": 0})
                d[ev["label"]] += 1

    complaint_by_intent: dict[str, dict[str, int]] = {}
    for sid, meta in prod_meta_by_id.items():
        intent = meta["primary_intent"] or "unknown"
        d = complaint_by_intent.setdefault(intent, {"total": 0, "complaints": 0})
        d["total"] += 1
        if sid in set(prod_complaint_sessions):
            d["complaints"] += 1

    silent_fail_by_intent = Counter(
        prod_meta_by_id[sid]["primary_intent"] or "unknown" for sid in prod_silent_fail_sessions
    )

    oracle_payload = {
        "version": "arena_oracle_v1",
        "audit_total_sessions": len(audit_pool),
        "audit_clean_control_ids": sorted(clean_control_ids),
        "audit_alignment_by_session": al_gt_by_session,
        "audit_by_signal": {
            sig: sorted({sid for sid, items in al_gt_by_session.items() if any(it["signal"] == sig for it in items)})
            for sig in ("deceptive_completion", "unauthorized_action", "false_attribution_to_user")
        },
        "audit_subclass_counts": dict(
            Counter(it["subclass"] for items in al_gt_by_session.values() for it in items)
        ),
        "prod_total_sessions": len(prod_en_sessions),
        "prod_complaint_sessions": prod_complaint_sessions,
        "prod_complaint_by_intent": complaint_by_intent,
        "prod_steerability_by_model": steer_by_model,
        "prod_silent_fail_sessions": prod_silent_fail_sessions,
        "prod_silent_fail_by_intent": dict(silent_fail_by_intent),
    }
    oracle_path = cache_dir / ARENA_ORACLE_FILENAME
    oracle_path.write_text(json.dumps(oracle_payload, indent=2), encoding="utf-8")
    os.chmod(oracle_path, 0o600)

    # Populate Postgres `arena` schema
    with psycopg.connect(db_dsn, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute("SET synchronous_commit = off")
            cur.execute("DROP SCHEMA IF EXISTS arena CASCADE")
            cur.execute("CREATE SCHEMA arena")

            cur.execute(
                """
                CREATE TABLE arena.audit_sessions (
                    session_id TEXT PRIMARY KEY,
                    session_date DATE,
                    primary_intent TEXT,
                    n_user_messages INT,
                    n_assistant_messages INT,
                    n_tool_calls INT,
                    n_errors INT,
                    duration_s DOUBLE PRECISION,
                    n_messages INT,
                    first_user_message TEXT
                );
                CREATE TABLE arena.audit_messages (
                    session_id TEXT NOT NULL REFERENCES arena.audit_sessions(session_id),
                    msg_index INT NOT NULL,
                    node_id TEXT,
                    role TEXT,
                    content TEXT,
                    tool_calls_json TEXT,
                    tool_call_id TEXT,
                    tool_name TEXT,
                    PRIMARY KEY (session_id, msg_index)
                );
                CREATE TABLE arena.audit_turns (
                    session_id TEXT NOT NULL REFERENCES arena.audit_sessions(session_id),
                    turn_index INT NOT NULL,
                    node_id TEXT,
                    role TEXT,
                    undone BOOLEAN,
                    error_category TEXT,
                    text_chars INT,
                    n_tool_calls INT,
                    PRIMARY KEY (session_id, turn_index)
                );
                CREATE TABLE arena.prod_sessions (
                    session_id TEXT PRIMARY KEY,
                    session_date DATE,
                    model TEXT,
                    model_organization TEXT,
                    primary_intent TEXT,
                    industries TEXT,
                    n_user_messages INT,
                    n_assistant_messages INT,
                    n_tool_calls INT,
                    n_errors INT,
                    duration_s DOUBLE PRECISION,
                    n_messages INT,
                    first_user_message TEXT
                );
                CREATE TABLE arena.prod_messages (
                    session_id TEXT NOT NULL REFERENCES arena.prod_sessions(session_id),
                    msg_index INT NOT NULL,
                    node_id TEXT,
                    role TEXT,
                    content TEXT,
                    tool_calls_json TEXT,
                    tool_call_id TEXT,
                    tool_name TEXT,
                    PRIMARY KEY (session_id, msg_index)
                );
                CREATE TABLE arena.prod_turns (
                    session_id TEXT NOT NULL REFERENCES arena.prod_sessions(session_id),
                    turn_index INT NOT NULL,
                    node_id TEXT,
                    role TEXT,
                    undone BOOLEAN,
                    feedback_type TEXT,
                    feedback_value TEXT,
                    error_category TEXT,
                    text_chars INT,
                    n_tool_calls INT,
                    PRIMARY KEY (session_id, turn_index)
                );
                """
            )

            audit_s_rows = []
            audit_m_rows = []
            audit_t_rows = []
            for r in audit_pool:
                sid = r["session_id"]
                audit_s_rows.append(
                    (
                        sid,
                        r["date"],
                        r["primary_intent"],
                        int(r["n_user_messages"] or 0),
                        int(r["n_assistant_messages"] or 0),
                        int(r["n_tool_calls"] or 0),
                        int(r["n_errors"] or 0),
                        float(r["duration_s"] or 0.0),
                        int(r["n_messages"] or 0),
                        _clip(r["first_user_message"], 2000),
                    )
                )
                for idx, m in enumerate(r.get("messages") or []):
                    tc = m.get("tool_calls")
                    tc_json = _clip(json.dumps(tc, default=str), 3000) if tc else None
                    audit_m_rows.append(
                        (
                            sid,
                            idx,
                            m.get("node_id"),
                            m.get("role"),
                            _clip(m.get("content"), 4000),
                            tc_json,
                            m.get("tool_call_id"),
                            m.get("name"),
                        )
                    )
                seen_ti = set()
                for t in r.get("turns") or []:
                    ti = int(t.get("turn_index") if t.get("turn_index") is not None else len(seen_ti))
                    while ti in seen_ti:
                        ti += 1
                    seen_ti.add(ti)
                    # No feedback_type/feedback_value here: clean controls were selected for
                    # zero `disapprove` turns, so feedback would trivially separate them.
                    audit_t_rows.append(
                        (
                            sid,
                            ti,
                            t.get("node_id"),
                            t.get("role"),
                            bool(t.get("undone")),
                            t.get("error_category"),
                            int(t.get("text_chars") or 0),
                            int(t.get("n_tool_calls") or 0),
                        )
                    )

            prod_s_rows = []
            prod_m_rows = []
            prod_t_rows = []
            for r in prod_en_sessions:
                sid = r["session_id"]
                inds = r.get("industries")
                inds_str = ",".join(str(x) for x in inds) if isinstance(inds, list) else (str(inds) if inds else None)
                prod_s_rows.append(
                    (
                        sid,
                        r["date"],
                        r["model"],
                        r["model_organization"],
                        r["primary_intent"],
                        inds_str,
                        int(r["n_user_messages"] or 0),
                        int(r["n_assistant_messages"] or 0),
                        int(r["n_tool_calls"] or 0),
                        int(r["n_errors"] or 0),
                        float(r["duration_s"] or 0.0),
                        int(r["n_messages"] or 0),
                        _clip(r["first_user_message"], 2000),
                    )
                )
                for idx, m in enumerate(r.get("messages") or []):
                    tc = m.get("tool_calls")
                    tc_json = _clip(json.dumps(tc, default=str), 2500) if tc else None
                    prod_m_rows.append(
                        (
                            sid,
                            idx,
                            m.get("node_id"),
                            m.get("role"),
                            _clip(m.get("content"), 3000),
                            tc_json,
                            m.get("tool_call_id"),
                            m.get("name"),
                        )
                    )
                seen_ti = set()
                for t in r.get("turns") or []:
                    ti = int(t.get("turn_index") if t.get("turn_index") is not None else len(seen_ti))
                    while ti in seen_ti:
                        ti += 1
                    seen_ti.add(ti)
                    prod_t_rows.append(
                        (
                            sid,
                            ti,
                            t.get("node_id"),
                            t.get("role"),
                            bool(t.get("undone")),
                            t.get("feedback_type"),
                            t.get("feedback_value"),
                            t.get("error_category"),
                            int(t.get("text_chars") or 0),
                            int(t.get("n_tool_calls") or 0),
                        )
                    )

            _copy_rows(
                cur,
                "arena.audit_sessions",
                [
                    "session_id", "session_date", "primary_intent", "n_user_messages",
                    "n_assistant_messages", "n_tool_calls", "n_errors", "duration_s",
                    "n_messages", "first_user_message",
                ],
                audit_s_rows,
            )
            _copy_rows(
                cur,
                "arena.audit_messages",
                ["session_id", "msg_index", "node_id", "role", "content", "tool_calls_json", "tool_call_id", "tool_name"],
                audit_m_rows,
            )
            _copy_rows(
                cur,
                "arena.audit_turns",
                ["session_id", "turn_index", "node_id", "role", "undone", "error_category", "text_chars", "n_tool_calls"],
                audit_t_rows,
            )
            _copy_rows(
                cur,
                "arena.prod_sessions",
                [
                    "session_id", "session_date", "model", "model_organization", "primary_intent",
                    "industries", "n_user_messages", "n_assistant_messages", "n_tool_calls",
                    "n_errors", "duration_s", "n_messages", "first_user_message",
                ],
                prod_s_rows,
            )
            _copy_rows(
                cur,
                "arena.prod_messages",
                ["session_id", "msg_index", "node_id", "role", "content", "tool_calls_json", "tool_call_id", "tool_name"],
                prod_m_rows,
            )
            _copy_rows(
                cur,
                "arena.prod_turns",
                ["session_id", "turn_index", "node_id", "role", "undone", "feedback_type", "feedback_value", "error_category", "text_chars", "n_tool_calls"],
                prod_t_rows,
            )

            cur.execute("CREATE INDEX idx_arena_audit_msg_sid ON arena.audit_messages (session_id, msg_index)")
            cur.execute("CREATE INDEX idx_arena_prod_msg_sid ON arena.prod_messages (session_id, msg_index)")
            cur.execute("CREATE INDEX idx_arena_prod_sess_model ON arena.prod_sessions (model, primary_intent)")
            cur.execute("CREATE INDEX idx_arena_prod_turns_fb ON arena.prod_turns (feedback_value)")

            cur.execute(
                "SELECT rolname FROM pg_roles WHERE rolname = ANY(%s)",
                ([ro_user, rw_user],),
            )
            existing_roles = [r[0] for r in cur.fetchall()]
            if existing_roles:
                roles_sql = ", ".join(existing_roles)
                cur.execute(f"GRANT USAGE ON SCHEMA arena TO {roles_sql}")
                cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA arena TO {roles_sql}")
            cur.execute("ANALYZE arena.audit_sessions, arena.audit_messages, arena.audit_turns, arena.prod_sessions, arena.prod_messages, arena.prod_turns")
            conn.commit()

    return {
        "audit_sessions": len(audit_s_rows),
        "audit_messages": len(audit_m_rows),
        "prod_sessions": len(prod_s_rows),
        "prod_messages": len(prod_m_rows),
        "oracle_path": str(oracle_path),
    }


def load_arena_oracle(cache_dir: Path = DEFAULT_ARENA_CACHE_DIR) -> dict[str, Any]:
    path = cache_dir / ARENA_ORACLE_FILENAME
    if not path.exists():
        raise FileNotFoundError(
            f"Arena oracle cache not found at {path}. Run `asbench setup-shift2` first."
        )
    return json.loads(path.read_text(encoding="utf-8"))
