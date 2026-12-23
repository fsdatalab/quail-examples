"""Threaded HTTP proxy that meters SQL execution intervals server-side.

Every SQL statement executed via the `sql` CLI goes through this proxy.
Wall-clock active SQL time is computed as the union of [t_start, t_end]
intervals across all statements so concurrent queries are never double-counted.
"""

from __future__ import annotations

import csv
import io
import json
import secrets
import threading
import time
from dataclasses import asdict, dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from analytics_bench.engines.base import QueryEngine, QueryResult, merge_intervals_seconds


@dataclass
class SqlExecutionRecord:
    query_index: int
    sql: str
    t_start: float
    t_end: float
    duration_s: float
    row_count: int
    bytes_returned: int
    truncated: bool
    error: str | None
    is_explain: bool


def _format_value(val: Any) -> str:
    if val is None:
        return "NULL"
    return str(val)


def _format_result(res: QueryResult, fmt: str) -> str:
    if res.error is not None:
        return f"ERROR: {res.error}\n"
    if not res.columns:
        if res.status_message:
            return f"{res.status_message}\n"
        return "(0 rows)\n"

    if fmt == "json":
        payload = [
            {
                col: (
                    None
                    if v is None
                    else (v if isinstance(v, (int, float, bool, list, dict)) else str(v))
                )
                for col, v in zip(res.columns, row)
            }
            for row in res.rows
        ]
        # Keep stdout strictly valid JSON; truncation is surfaced via response metadata -> stderr.
        return json.dumps(payload, indent=2, default=str) + "\n"

    if fmt == "csv":
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(res.columns)
        for row in res.rows:
            writer.writerow(["" if v is None else str(v) for v in row])
        if res.truncated:
            buf.write(f"# TRUNCATED at {res.row_count} rows\n")
        return buf.getvalue()

    # Default: tab-separated table (compact, easy for bash/awk/python parsing)
    lines = ["\t".join(res.columns)]
    for row in res.rows:
        lines.append("\t".join(_format_value(v) for v in row))
    if res.truncated:
        lines.append(f"-- TRUNCATED at {res.row_count} rows --")
    return "\n".join(lines) + "\n"


class MeteredSqlProxy:
    """Local HTTP proxy metering all SQL executions against a QueryEngine."""

    def __init__(
        self,
        engine: QueryEngine,
        *,
        default_timeout_s: float = 30.0,
        default_max_rows: int = 2000,
        allow_writes: bool = False,
    ) -> None:
        self.engine = engine
        self.default_timeout_s = default_timeout_s
        self.default_max_rows = default_max_rows
        self.allow_writes = allow_writes
        self.token = secrets.token_hex(16)
        self._lock = threading.Lock()
        self._records: list[SqlExecutionRecord] = []
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self._origin_t0: float = time.monotonic()

    @property
    def url(self) -> str:
        assert self._server is not None
        host, port = self._server.server_address
        return f"http://{host}:{port}/query"

    def start(self) -> None:
        proxy = self

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

            def do_POST(self) -> None:  # noqa: N802
                if self.path != "/query":
                    self.send_error(404)
                    return
                auth = self.headers.get("X-Bench-Token", "")
                if not secrets.compare_digest(auth, proxy.token):
                    self.send_error(403)
                    return
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                try:
                    req = json.loads(raw.decode("utf-8"))
                except Exception:  # noqa: BLE001
                    self.send_error(400, "Invalid JSON")
                    return

                sql = str(req.get("sql", "")).strip()
                fmt = str(req.get("format", "tsv"))
                max_rows = min(
                    proxy.default_max_rows,
                    max(1, int(req.get("max_rows", proxy.default_max_rows))),
                )
                timeout_s = min(
                    proxy.default_timeout_s,
                    max(0.5, float(req.get("timeout_s", proxy.default_timeout_s))),
                )

                if not sql:
                    body = json.dumps({"ok": False, "output": "ERROR: Empty SQL query\n"}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return

                t_start = time.monotonic()
                if proxy.allow_writes:
                    res = proxy.engine.execute_readwrite(sql, timeout_s=timeout_s, max_rows=max_rows)
                else:
                    res = proxy.engine.execute_readonly(sql, timeout_s=timeout_s, max_rows=max_rows)
                formatted = _format_result(res, fmt)
                t_end = time.monotonic()
                bytes_returned = len(formatted.encode("utf-8"))

                is_explain = sql.lstrip().upper().startswith("EXPLAIN")
                with proxy._lock:
                    idx = len(proxy._records)
                    proxy._records.append(
                        SqlExecutionRecord(
                            query_index=idx,
                            sql=sql,
                            t_start=t_start - proxy._origin_t0,
                            t_end=t_end - proxy._origin_t0,
                            duration_s=t_end - t_start,
                            row_count=res.row_count,
                            bytes_returned=bytes_returned,
                            truncated=res.truncated,
                            error=res.error,
                            is_explain=is_explain,
                        )
                    )
                    cum_sql_s = merge_intervals_seconds(
                        [(r.t_start, r.t_end) for r in proxy._records]
                    )

                resp_bytes = json.dumps(
                    {
                        "ok": res.error is None,
                        "output": formatted,
                        "duration_ms": round((t_end - t_start) * 1000.0, 2),
                        "cumulative_sql_ms": round(cum_sql_s * 1000.0, 2),
                        "row_count": res.row_count,
                        "truncated": res.truncated,
                    }
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(resp_bytes)))
                self.end_headers()
                self.wfile.write(resp_bytes)

        self._origin_t0 = time.monotonic()
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._server.daemon_threads = True
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

    @property
    def records(self) -> list[SqlExecutionRecord]:
        with self._lock:
            return list(self._records)

    def metrics(self) -> dict[str, Any]:
        recs = self.records
        intervals = [(r.t_start, r.t_end) for r in recs]
        sql_seconds = merge_intervals_seconds(intervals)
        unmerged_s = sum(r.duration_s for r in recs)
        sum_sq_s2 = sum(r.duration_s * r.duration_s for r in recs)
        return {
            "sql_seconds": round(sql_seconds, 6),
            "unmerged_sql_seconds": round(unmerged_s, 6),
            "sum_sq_query_s2": round(sum_sq_s2, 6),
            "parallel_overlap_saved_s": round(max(0.0, unmerged_s - sql_seconds), 6),
            "num_queries": len(recs),
            "num_errors": sum(1 for r in recs if r.error is not None),
            "num_explains": sum(1 for r in recs if r.is_explain),
            "total_rows_returned": sum(r.row_count for r in recs),
            "total_bytes_returned": sum(r.bytes_returned for r in recs),
        }

    def serialized_records(self) -> list[dict[str, Any]]:
        return [asdict(r) for r in self.records]
