"""Task specifications and deterministic JSON answer grading."""

from __future__ import annotations

import datetime as dt
import re
from dataclasses import dataclass, field
from typing import Any


@dataclass
class FieldSpec:
    """Deterministic grading rule for one key in answer.json."""

    kind: str  # "int", "float", "str", "bool", "date"
    expected: Any
    rel_tol: float = 0.01  # 1% relative tolerance for float/derived metrics
    abs_tol: float = 0.15  # absolute tolerance fallback (e.g. for small pp deltas)
    aliases: list[str] = field(default_factory=list)


@dataclass
class TaskSpec:
    task_id: str
    track: str  # "shift1a_index", "shift1b_consensus", "shift2a_curation", "shift2c_traces"
    shift: int
    title: str
    prompt: str
    oracle_sql: str
    oracle_sql_seconds: float
    fields: dict[str, FieldSpec]
    metadata: dict[str, Any] = field(default_factory=dict)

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
    if isinstance(val, (int, float)):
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
        got_n = _norm_str(actual)
        candidates = [_norm_str(spec.expected)] + [_norm_str(a) for a in spec.aliases]
        ok = got_n in candidates or any(
            (c in got_n or got_n in c) and len(got_n) >= 4 for c in candidates
        )
        return ok, f"got={actual!r}, expected={spec.expected!r}"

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
