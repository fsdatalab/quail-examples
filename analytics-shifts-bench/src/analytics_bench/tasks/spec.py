"""Task specifications and deterministic JSON answer grading."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
import itertools
import re
from dataclasses import dataclass, field
from typing import Any


@dataclass
class FieldSpec:
    """Deterministic grading rule for one key in answer.json."""

    kind: str  # "int", "float", "str", "str_set", "bool", "date", "id_set_f1", "label_map_acc", "id_cluster_set_f1"
    expected: Any
    rel_tol: float = 0.01  # 1% relative tolerance for float/derived metrics
    abs_tol: float = 0.15  # absolute tolerance fallback (e.g. for small pp deltas)
    aliases: list[str] = field(default_factory=list)
    abs_match: bool = False  # if True, compare abs(actual) vs abs(expected) (e.g. contraction/churn sign)
    # Optional thresholds for set-retrieval ("id_set_f1"), cluster discovery ("id_cluster_set_f1",
    # per-cluster min_f1) and classification ("label_map_acc") fields
    min_f1: float = 0.85
    min_recall: float = 0.85
    min_precision: float = 0.0
    min_accuracy: float = 0.85


@dataclass
class PostconditionSpec:
    """Deterministic SQL postcondition assertion run against the mutated DB state."""

    name: str
    kind: str  # "scalar_eq", "zero_rows", "rows_eq", "latency_ms_lt", "plan_no_seq_scan", "sql_error_contains", "write_succeeds"
    sql: str
    expected: Any = None
    abs_tol: float | None = None
    rel_tol: float | None = None
    # Optional scalar check paired with latency_ms_lt so agents cannot cheat by dropping rows
    expected_scalar: Any = None
    # Optional adversarial governance probe execution context (runs via SET LOCAL ROLE + ROLLBACK)
    as_role: str | None = None
    session_settings: dict[str, str] = field(default_factory=dict)
    allow_write: bool = False


@dataclass
class TaskSpec:
    task_id: str
    track: str  # Shift 1: shift1a_index..shift1e_governance; Shift 2: shift2a_trace_auditing..shift2e_pg_reliability
    shift: int
    title: str
    prompt: str
    oracle_sql: str
    oracle_sql_seconds: float
    fields: dict[str, FieldSpec]
    metadata: dict[str, Any] = field(default_factory=dict)
    writable: bool = False
    postconditions: list[PostconditionSpec] = field(default_factory=list)
    # Optional per-task Postgres connection override (e.g., "ubuntu" for DBA/governance DDL tasks,
    # or a restricted NOBYPASSRLS role such as "role_emea_obo" for OBO read tasks).
    db_user: str | None = None
    db_password: str | None = None
    # Whether to mount the metered `subagent` batch-LLM CLI in BashWorkspace
    enable_subagent: bool = False
    oracle_semantic_seconds: float = 0.0
    # Optional per-task XFS CoW base PGDATA directory for isolated writable schemas
    cow_base_dir: str | None = None

    def expected_dict(self) -> dict[str, Any]:
        return {k: v.expected for k, v in self.fields.items()}


@dataclass
class GradeResult:
    passed: bool
    score: float  # fraction of fields matched
    field_results: dict[str, dict[str, Any]]
    error: str | None = None


def _norm_str(val: Any) -> str:
    s = str(val).strip().lower()
    s = re.sub(r"[^a-z0-9]+", " ", s).strip()
    return s


def _to_float(val: Any) -> float | None:
    if isinstance(val, bool):
        return None
    if isinstance(val, (int, float, Decimal)):
        return float(val)
    if isinstance(val, str):
        cleaned = val.strip().replace(",", "").replace("$", "").replace("%", "")
        try:
            return float(cleaned)
        except ValueError:
            return None
    return None


def _to_bool(val: Any) -> bool | None:
    if isinstance(val, bool):
        return val
    if isinstance(val, str):
        s = val.strip().lower()
        if s in ("true", "yes", "1"):
            return True
        if s in ("false", "no", "0"):
            return False
    return None


_CLUSTER_MEMBER_KEYS = ("override_ids", "ids", "members", "member_ids", "items", "item_ids")


def _norm_id(val: Any) -> str | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, float) and val.is_integer():
        val = int(val)
    s = str(val).strip().lower()
    return s or None


def _cluster_members(item: Any) -> set[str] | None:
    """Extract one predicted cluster's member IDs from a dict or a list of IDs."""
    raw: Any = None
    if isinstance(item, dict):
        lowered = {str(k).strip().lower(): v for k, v in item.items()}
        for key in _CLUSTER_MEMBER_KEYS:
            if isinstance(lowered.get(key), (list, tuple, set)):
                raw = lowered[key]
                break
        if raw is None:
            list_vals = [v for v in item.values() if isinstance(v, (list, tuple, set))]
            if len(list_vals) != 1:
                return None
            raw = list_vals[0]
    elif isinstance(item, (list, tuple, set)):
        raw = item
    else:
        return None
    return {n for n in (_norm_id(x) for x in raw) if n is not None}


def _extract_clusters(actual: Any) -> list[set[str]] | None:
    if isinstance(actual, dict):
        items: list[Any] = [v for v in actual.values()]
    elif isinstance(actual, (list, tuple)):
        items = list(actual)
    else:
        return None
    clusters: list[set[str]] = []
    for it in items:
        mem = _cluster_members(it)
        if mem is None:
            return None
        if mem:
            clusters.append(mem)
    return clusters


def _set_f1(pred: set[str], gold: set[str]) -> float:
    tp = len(pred & gold)
    if tp == 0:
        return 0.0
    prec = tp / len(pred)
    rec = tp / len(gold)
    return 2.0 * prec * rec / (prec + rec)


def _grade_cluster_set(spec: FieldSpec, actual: Any) -> tuple[bool, str]:
    gold = [{n for n in (_norm_id(x) for x in c) if n is not None} for c in spec.expected]
    pred = _extract_clusters(actual)
    if pred is None:
        return False, f"expected list of clusters (dicts with id lists, or lists of IDs), got {type(actual).__name__}"
    k, m = len(gold), len(pred)
    if m > k + 2:
        return False, f"too many predicted clusters ({m} > {k}+2)"
    f1 = [[_set_f1(p, g) for p in pred] for g in gold]
    # Optimal 1-to-1 assignment by brute force (k <= 6); index >= m means "unmatched".
    best_mean, best_assign = -1.0, None
    for perm in itertools.permutations(range(max(m, k)), k):
        scores = [f1[gi][pi] if pi < m else 0.0 for gi, pi in enumerate(perm)]
        mean = sum(scores) / max(1, k)
        if mean > best_mean:
            best_mean, best_assign = mean, scores
    per_cluster = best_assign or [0.0] * k
    ok = k > 0 and all(s >= spec.min_f1 for s in per_cluster)
    detail = ", ".join(f"{s:.3f}" for s in per_cluster)
    return ok, f"pred_clusters={m} gold_clusters={k} mean_f1={max(0.0, best_mean):.3f} per_cluster_f1=[{detail}] (min_f1={spec.min_f1:.2f})"


def _grade_field(spec: FieldSpec, actual: Any) -> tuple[bool, str]:
    if actual is None:
        return False, "missing"

    if spec.kind == "int":
        num = _to_float(actual)
        if num is None:
            return False, f"expected int, got {actual!r}"
        exp = float(spec.expected)
        tol = max(spec.abs_tol, abs(exp) * spec.rel_tol)
        ok = abs(num - exp) <= tol
        return ok, f"got={num}, expected={spec.expected} (tol={tol:.2f})"

    if spec.kind == "float":
        num = _to_float(actual)
        if num is None:
            return False, f"expected float, got {actual!r}"
        exp = float(spec.expected)
        if spec.abs_match:
            num, exp = abs(num), abs(exp)
        tol = max(spec.abs_tol, abs(exp) * spec.rel_tol)
        ok = abs(num - exp) <= tol
        return ok, f"got={num:.4f}, expected={exp:.4f} (tol={tol:.4f})"

    if spec.kind == "bool":
        b = _to_bool(actual)
        if b is None:
            return False, f"expected bool, got {actual!r}"
        ok = b == bool(spec.expected)
        return ok, f"got={b}, expected={spec.expected}"

    if spec.kind == "date":
        try:
            got_d = dt.date.fromisoformat(str(actual).strip()[:10])
            exp_d = dt.date.fromisoformat(str(spec.expected).strip()[:10])
            diff_days = abs((got_d - exp_d).days)
            max_days = int(spec.abs_tol)
            ok = diff_days <= max_days
            return ok, f"got={got_d}, expected={exp_d} (diff={diff_days}d, max={max_days}d)"
        except Exception:  # noqa: BLE001
            return False, f"invalid date {actual!r}, expected {spec.expected}"

    if spec.kind == "str":
        # Strict normalized equality only: substring matching would let shotgun answers that
        # list several options (or truncated prefixes like "back") pass.
        got_n = _norm_str(actual)
        candidates = {_norm_str(spec.expected), *(_norm_str(a) for a in spec.aliases)}
        candidates.discard("")
        ok = bool(got_n) and got_n in candidates
        return ok, f"got={actual!r}, expected={spec.expected!r}"

    if spec.kind == "str_set":
        exp_set = {_norm_str(x) for x in spec.expected}
        if isinstance(actual, dict):
            got_items = [_norm_str(v) for v in actual.values()]
            ok = set(got_items) == exp_set
        elif isinstance(actual, (list, tuple, set)):
            got_items = [_norm_str(v) for v in actual]
            ok = set(got_items) == exp_set
        else:
            got_n = f" {_norm_str(actual)} "
            ok = all(f" {e} " in got_n for e in exp_set)
        return ok, f"got={actual!r}, expected_set={sorted(exp_set)!r}"

    if spec.kind == "id_set_f1":
        exp_set = {str(x).strip().lower() for x in spec.expected}
        if isinstance(actual, (list, tuple, set)):
            got_set = {str(x).strip().lower() for x in actual if x is not None and str(x).strip()}
        elif isinstance(actual, dict):
            got_set = {str(k).strip().lower() for k, v in actual.items() if v}
        else:
            return False, f"expected list/set of IDs, got {type(actual).__name__}"
        tp = len(exp_set & got_set)
        prec = tp / len(got_set) if got_set else (1.0 if not exp_set else 0.0)
        rec = tp / len(exp_set) if exp_set else (1.0 if not got_set else 0.0)
        f1 = (2.0 * prec * rec / (prec + rec)) if (prec + rec) > 0 else 0.0
        ok = (
            rec >= spec.min_recall
            and f1 >= spec.min_f1
            and prec >= spec.min_precision
        )
        return (
            ok,
            f"tp={tp}/{len(exp_set)} pred={len(got_set)} prec={prec:.3f} rec={rec:.3f} f1={f1:.3f} "
            f"(min_rec={spec.min_recall:.2f}, min_f1={spec.min_f1:.2f})",
        )

    if spec.kind == "label_map_acc":
        if not isinstance(actual, dict):
            return False, f"expected dict of id->label, got {type(actual).__name__}"
        exp_map = {str(k).strip().lower(): _norm_str(v) for k, v in spec.expected.items()}
        got_map = {str(k).strip().lower(): _norm_str(v) for k, v in actual.items()}
        alias_norm = {}
        if isinstance(spec.aliases, dict):
            alias_norm = {_norm_str(k): _norm_str(v) for k, v in spec.aliases.items()}
        correct = 0
        for eid, elab in exp_map.items():
            glab = got_map.get(eid)
            if glab is not None:
                glab = alias_norm.get(glab, glab)
                if glab == elab:
                    correct += 1
        total = max(1, len(exp_map))
        acc = correct / total
        ok = acc >= spec.min_accuracy
        return ok, f"correct={correct}/{len(exp_map)} acc={acc:.3f} (min_acc={spec.min_accuracy:.2f})"

    if spec.kind == "id_cluster_set_f1":
        return _grade_cluster_set(spec, actual)

    return False, f"unsupported field kind {spec.kind!r}"


def grade_answer(task: TaskSpec, answer: dict[str, Any] | None) -> GradeResult:
    if answer is None:
        return GradeResult(
            passed=False,
            score=0.0,
            field_results={k: {"ok": False, "detail": "no answer.json"} for k in task.fields},
            error="missing answer",
        )

    field_results: dict[str, dict[str, Any]] = {}
    matched = 0
    for key, fspec in task.fields.items():
        actual = answer.get(key)
        # Allow case-insensitive key lookup fallback
        if actual is None:
            for ak, av in answer.items():
                if ak.lower() == key.lower():
                    actual = av
                    break
        ok, detail = _grade_field(fspec, actual)
        if ok:
            matched += 1
        field_results[key] = {"ok": ok, "detail": detail, "actual": actual, "expected": fspec.expected}

    total = max(1, len(task.fields))
    score = matched / total
    return GradeResult(
        passed=(matched == len(task.fields)),
        score=round(score, 4),
        field_results=field_results,
    )


def _norm_cell(val: Any) -> Any:
    if isinstance(val, (dt.date, dt.datetime)):
        return val.isoformat()
    if hasattr(val, "__float__") and not isinstance(val, (bool, int)):
        return round(float(val), 4)
    return val


def _exec_postcondition_query(
    engine: Any,
    pc: PostconditionSpec,
    sql: str,
    *,
    timeout_s: float = 30.0,
    max_rows: int = 2000,
    read_only: bool = True,
) -> Any:
    if pc.as_role is not None or pc.session_settings or not read_only:
        return engine.execute_as_role(
            sql,
            role=pc.as_role,
            session_settings=pc.session_settings,
            read_only=read_only,
            timeout_s=timeout_s,
            max_rows=max_rows,
        )
    return engine.execute_readonly(sql, timeout_s=timeout_s, max_rows=max_rows)


def grade_postconditions(task: TaskSpec, answer: dict[str, Any] | None, engine: Any) -> GradeResult:
    """Grade a writable/OLTP task against SQL postconditions + optional answer.json fields."""
    results: dict[str, dict[str, Any]] = {}
    total_checks = 0
    passed_checks = 0

    # 1. SQL postconditions on mutated DB
    for pc in task.postconditions:
        total_checks += 1
        key = f"db:{pc.name}"
        if pc.kind == "zero_rows":
            res = _exec_postcondition_query(engine, pc, pc.sql, timeout_s=30.0, max_rows=20)
            if res.error is not None:
                results[key] = {"ok": False, "detail": f"sql_error: {res.error}"}
            else:
                ok = res.row_count == 0
                if ok:
                    passed_checks += 1
                results[key] = {"ok": ok, "detail": f"violations={res.row_count}"}
        elif pc.kind == "scalar_eq":
            res = _exec_postcondition_query(
                engine, pc, pc.sql, timeout_s=30.0, max_rows=5, read_only=not pc.allow_write
            )
            if res.error is not None or not res.rows:
                results[key] = {"ok": False, "detail": f"sql_error_or_empty: {res.error}"}
            else:
                got = res.rows[0][0]
                exp = pc.expected
                if got is None:
                    ok = exp is None
                elif isinstance(exp, bool):
                    ok = bool(got) == exp
                elif isinstance(exp, int) and not isinstance(got, bool):
                    got_f = _to_float(got)
                    if got_f is None:
                        ok = False
                    else:
                        exp_f = float(exp)
                        a_tol = 0.0 if pc.abs_tol is None else pc.abs_tol
                        r_tol = 0.0 if pc.rel_tol is None else pc.rel_tol
                        tol = max(a_tol, abs(exp_f) * r_tol)
                        ok = abs(got_f - exp_f) <= tol
                elif isinstance(exp, float) and not isinstance(got, bool):
                    got_f = _to_float(got)
                    if got_f is None:
                        ok = False
                    else:
                        exp_f = float(exp)
                        a_tol = 0.01 if pc.abs_tol is None else pc.abs_tol
                        r_tol = 0.001 if pc.rel_tol is None else pc.rel_tol
                        tol = max(a_tol, abs(exp_f) * r_tol)
                        ok = abs(got_f - exp_f) <= tol
                else:
                    ok = str(_norm_cell(got)) == str(_norm_cell(exp))
                if ok:
                    passed_checks += 1
                results[key] = {"ok": ok, "detail": f"got={got!r}, expected={exp!r}"}
        elif pc.kind == "rows_eq":
            res = _exec_postcondition_query(engine, pc, pc.sql, timeout_s=30.0, max_rows=5000)
            if res.error is not None:
                results[key] = {"ok": False, "detail": f"sql_error: {res.error}"}
            else:
                got_rows = [tuple(_norm_cell(c) for c in r) for r in res.rows]
                exp_rows = [tuple(_norm_cell(c) for c in r) for r in pc.expected]
                ok = got_rows == exp_rows
                if ok:
                    passed_checks += 1
                results[key] = {
                    "ok": ok,
                    "detail": f"got_rows={len(got_rows)}, expected_rows={len(exp_rows)}"
                    + ("" if ok else f", sample_got={got_rows[:3]!r}, sample_exp={exp_rows[:3]!r}"),
                }
        elif pc.kind == "latency_ms_lt":
            # Measure server-side Postgres Execution Time via EXPLAIN (ANALYZE, FORMAT JSON) over 3 runs
            # (eliminating per-call TCP connect jitter), AND verify exact scalar output!
            durs_ms: list[float] = []
            err = None
            for _ in range(3):
                ex = _exec_postcondition_query(
                    engine, pc, f"EXPLAIN (ANALYZE, FORMAT JSON) {pc.sql}", timeout_s=30.0, max_rows=5
                )
                if ex.error is not None or not ex.rows:
                    err = ex.error or "empty explain"
                    break
                plan_doc = ex.rows[0][0]
                if isinstance(plan_doc, str):
                    import json as _json
                    plan_doc = _json.loads(plan_doc)
                exec_ms = float(plan_doc[0].get("Execution Time", 99999.0))
                durs_ms.append(exec_ms)
            val_res = _exec_postcondition_query(engine, pc, pc.sql, timeout_s=30.0, max_rows=5)
            last_scalar = val_res.rows[0][0] if (val_res.error is None and val_res.rows) else None
            if err is not None or val_res.error is not None:
                results[key] = {"ok": False, "detail": f"sql_error: {err or val_res.error}"}
            else:
                durs_ms.sort()
                med_ms = durs_ms[len(durs_ms) // 2]
                sla_ok = med_ms < float(pc.expected)
                val_ok = True
                if pc.expected_scalar is not None:
                    if last_scalar is None:
                        val_ok = False
                    else:
                        exp_f = float(pc.expected_scalar)
                        got_f = float(last_scalar)
                        is_int = isinstance(pc.expected_scalar, int) and not isinstance(pc.expected_scalar, bool)
                        a_tol = (0.0 if is_int else 0.01) if pc.abs_tol is None else pc.abs_tol
                        r_tol = (0.0 if is_int else 0.001) if pc.rel_tol is None else pc.rel_tol
                        val_ok = abs(got_f - exp_f) <= max(a_tol, abs(exp_f) * r_tol)
                ok = sla_ok and val_ok
                if ok:
                    passed_checks += 1
                results[key] = {
                    "ok": ok,
                    "detail": f"median_exec_ms={med_ms:.2f} (sla<{pc.expected}ms), scalar={last_scalar!r} (exp={pc.expected_scalar!r})",
                }
        elif pc.kind == "plan_no_seq_scan":
            res = _exec_postcondition_query(engine, pc, "EXPLAIN " + pc.sql, timeout_s=30.0, max_rows=500)
            if res.error is not None:
                results[key] = {"ok": False, "detail": f"explain_error: {res.error}"}
            else:
                plan_txt = "\n".join(str(r[0]) for r in res.rows)
                target_table = str(pc.expected) if pc.expected else None
                if target_table:
                    has_seq = f"Seq Scan on {target_table}" in plan_txt
                else:
                    has_seq = "Seq Scan" in plan_txt
                ok = not has_seq
                if ok:
                    passed_checks += 1
                results[key] = {"ok": ok, "detail": f"has_seq_scan={has_seq}"}
        elif pc.kind == "sql_error_contains":
            res = _exec_postcondition_query(
                engine, pc, pc.sql, timeout_s=30.0, max_rows=5, read_only=not pc.allow_write
            )
            needle = str(pc.expected or "").lower()
            ok = res.error is not None and needle in res.error.lower()
            if ok:
                passed_checks += 1
            results[key] = {
                "ok": ok,
                "detail": f"error={res.error!r}, expected_substr={pc.expected!r}",
            }
        elif pc.kind == "write_succeeds":
            res = _exec_postcondition_query(
                engine, pc, pc.sql, timeout_s=30.0, max_rows=5, read_only=False
            )
            ok = res.error is None
            if ok and pc.expected is not None:
                ok = res.row_count == int(pc.expected)
            if ok:
                passed_checks += 1
            results[key] = {
                "ok": ok,
                "detail": f"error={res.error!r}, row_count={res.row_count}, expected_rows={pc.expected!r}",
            }
        else:
            results[key] = {"ok": False, "detail": f"unknown postcondition kind {pc.kind!r}"}

    # 2. Optional answer.json fields
    if task.fields:
        ans_grade = grade_answer(task, answer)
        for k, v in ans_grade.field_results.items():
            total_checks += 1
            if v.get("ok"):
                passed_checks += 1
            results[f"json:{k}"] = v

    score = passed_checks / max(1, total_checks)
    return GradeResult(
        passed=(passed_checks == total_checks and total_checks > 0),
        score=round(score, 4),
        field_results=results,
    )
