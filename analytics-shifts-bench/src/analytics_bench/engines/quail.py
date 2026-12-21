"""Pluggable Quail AI-SQL QueryEngine adapter.

Enables benchmarking Quail's native semantic SQL operators (`AI.IF`, `AI.CLASSIFY`,
`AI.MAP`, `AI.EXTRACT`) head-to-head against plain PostgreSQL + parallel `subagent`
CLI on the exact same Shift 2 benchmark tasks while keeping all metering identical.

Usage:
- Connect to a Quail Postgres-wire or CLI endpoint via `QUAIL_DSN` (Postgres-compatible
  wire protocol) or `QUAIL_BIN` (CLI binary accepting SQL + `--json`).
- When neither is configured, raises a clear setup error rather than silently faking results.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
from typing import Any

from .base import QueryEngine, QueryResult


class QuailEngine(QueryEngine):
    """QueryEngine backend for Quail AI-SQL (`AI.IF`, `AI.CLASSIFY`, `AI.MAP`, `AI.EXTRACT`)."""

    name: str = "quail"

    def __init__(
        self,
        *,
        dsn: str | None = None,
        quail_bin: str | None = None,
        default_timeout_s: float = 120.0,
    ) -> None:
        self.dsn = dsn or os.environ.get("QUAIL_DSN")
        self.quail_bin = quail_bin or os.environ.get("QUAIL_BIN") or shutil.which("quail")
        self.default_timeout_s = default_timeout_s
        self._pg_fallback: Any = None
        if self.dsn:
            from .postgres import PostgresEngine

            self._pg_fallback = PostgresEngine(self.dsn, default_timeout_s=default_timeout_s)

    def execute_readonly(
        self,
        sql: str,
        *,
        timeout_s: float = 120.0,
        max_rows: int = 2000,
    ) -> QueryResult:
        if self._pg_fallback is not None:
            return self._pg_fallback.execute_readonly(sql, timeout_s=timeout_s, max_rows=max_rows)
        if not self.quail_bin:
            now = time.monotonic()
            return QueryResult(
                error="QuailEngine is not configured: set QUAIL_DSN or QUAIL_BIN to run AI-SQL queries.",
                t_start=now,
                t_end=now,
            )
        t_start = time.monotonic()
        try:
            proc = subprocess.run(
                [self.quail_bin, "--json", "-c", sql],
                capture_output=True,
                text=True,
                timeout=timeout_s,
            )
            t_end = time.monotonic()
            if proc.returncode != 0:
                return QueryResult(
                    error=(proc.stderr or proc.stdout or f"quail exited with {proc.returncode}").strip(),
                    t_start=t_start,
                    t_end=t_end,
                )
            rows_json = json.loads(proc.stdout or "[]")
            if not isinstance(rows_json, list):
                rows_json = [rows_json]
            truncated = len(rows_json) > max_rows
            sliced = rows_json[:max_rows]
            cols = list(sliced[0].keys()) if sliced and isinstance(sliced[0], dict) else []
            rows = [tuple(r.get(c) for c in cols) for r in sliced] if cols else []
            return QueryResult(
                columns=cols,
                rows=rows,
                row_count=len(rows),
                truncated=truncated,
                t_start=t_start,
                t_end=t_end,
            )
        except Exception as exc:  # noqa: BLE001
            t_end = time.monotonic()
            return QueryResult(error=str(exc), t_start=t_start, t_end=t_end)

    def close(self) -> None:
        if self._pg_fallback is not None:
            self._pg_fallback.close()
            self._pg_fallback = None
