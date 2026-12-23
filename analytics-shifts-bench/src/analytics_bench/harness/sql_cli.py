#!/usr/bin/env python3
"""Minimal `sql` CLI placed on the bash agent's PATH.

Talks exclusively to the local MeteredSqlProxy using ASBENCH_SQL_URL and
ASBENCH_SQL_TOKEN. Supports inline SQL, `-f query.sql`, stdin, `--json`,
`--csv`, and `--explain`.
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import socket
import sys
import urllib.error
import urllib.request


class UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, sock_path: str, timeout: float) -> None:
        super().__init__("localhost", timeout=timeout)
        self.sock_path = sock_path

    def connect(self) -> None:
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.sock_path)


def _post(url: str, body: bytes, headers: dict[str, str], timeout: float) -> bytes:
    """POST to `http://...` or `unix://<socket_path>|<http_path>`; errors raise URLError."""
    if not url.startswith("unix://"):
        req = urllib.request.Request(url, data=body, headers=headers, method="POST")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.read()
    sock_path, _, http_path = url[len("unix://"):].partition("|")
    conn = UnixHTTPConnection(sock_path, timeout)
    try:
        conn.request("POST", http_path or "/", body=body, headers=headers)
        resp = conn.getresponse()
        data = resp.read()
    except (OSError, http.client.HTTPException) as exc:
        raise urllib.error.URLError(exc) from exc
    finally:
        conn.close()
    if resp.status >= 400:
        raise urllib.error.HTTPError(url, resp.status, resp.reason, resp.headers, None)
    return data


def main() -> int:
    parser = argparse.ArgumentParser(
        prog="sql",
        description="Execute read-only SQL against the metered analytics warehouse.",
    )
    parser.add_argument("query", nargs="?", help="SQL query string (or pass -f / stdin)")
    parser.add_argument("-f", "--file", help="Read SQL query from a file")
    parser.add_argument("--json", dest="fmt", action="store_const", const="json", default="tsv")
    parser.add_argument("--csv", dest="fmt", action="store_const", const="csv")
    parser.add_argument("--explain", action="store_true", help="Prefix query with EXPLAIN")
    parser.add_argument("--max-rows", type=int, default=2000)
    parser.add_argument("--timeout", type=float, default=30.0)
    args = parser.parse_args()

    if args.file:
        with open(args.file, "r", encoding="utf-8") as fh:
            sql = fh.read()
    elif args.query is not None:
        sql = args.query
    elif not sys.stdin.isatty():
        sql = sys.stdin.read()
    else:
        parser.print_usage(sys.stderr)
        return 2

    sql = sql.strip()
    if args.explain and not sql.upper().startswith("EXPLAIN"):
        sql = f"EXPLAIN {sql}"

    url = os.environ.get("ASBENCH_SQL_URL")
    token = os.environ.get("ASBENCH_SQL_TOKEN")
    if not url or not token:
        sys.stderr.write("ERROR: ASBENCH_SQL_URL / ASBENCH_SQL_TOKEN not set.\n")
        return 1

    payload = json.dumps(
        {
            "sql": sql,
            "format": args.fmt,
            "max_rows": args.max_rows,
            "timeout_s": args.timeout,
        }
    ).encode("utf-8")

    headers = {
        "Content-Type": "application/json",
        "X-Bench-Token": token,
    }

    try:
        data = json.loads(_post(url, payload, headers, args.timeout + 5.0).decode("utf-8"))
    except urllib.error.URLError as exc:
        sys.stderr.write(f"ERROR: Could not reach SQL proxy: {exc}\n")
        return 1

    out = data.get("output", "")
    dur_ms = data.get("duration_ms")
    cum_ms = data.get("cumulative_sql_ms")
    trunc_note = (
        f"[truncated at {data.get('row_count')} rows; pass --max-rows N for more]\n"
        if data.get("truncated") and args.fmt == "json"
        else ""
    )
    meter = (
        f"[sql: {dur_ms:.1f} ms | total_union: {cum_ms:.1f} ms]\n"
        if dur_ms is not None and cum_ms is not None
        else ""
    )
    if data.get("ok"):
        sys.stdout.write(out)
        if trunc_note:
            sys.stderr.write(trunc_note)
        if meter:
            sys.stderr.write(meter)
        return 0
    sys.stderr.write(out)
    if meter:
        sys.stderr.write(meter)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
