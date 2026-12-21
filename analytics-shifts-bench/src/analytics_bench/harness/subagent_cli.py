#!/usr/bin/env python3
"""Metered `subagent` CLI shim installed on PATH inside BashWorkspace.

Allows bash agents to run single or high-concurrency parallel semantic LLM passes
over rows/traces/documents exported from SQL while keeping all tokens and wall
time metered server-side (and without exposing provider API keys in bash).

Examples:
  subagent --prompt "Is this contract capped at <=5%?" --text "..."
  subagent --prompt "Classify..." --input rows.jsonl --id-col session_id --text-col body --concurrency 16 --out labeled.jsonl
  sql --json "SELECT contract_id, contract_text FROM docs.enterprise_contracts" | \
    subagent --prompt "Return JSON {capped: bool, cap_pct: number|null}" --json --id-col contract_id --text-col contract_text --concurrency 16
"""

from __future__ import annotations

import argparse
import csv
import http.client
import json
import os
import socket
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any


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


def _load_items(path: str | None, text_arg: str | None, id_col: str, text_col: str) -> list[dict[str, Any]]:
    if text_arg is not None:
        return [{"id": "0", "text": text_arg}]
    raw = Path(path).read_text(encoding="utf-8") if path else sys.stdin.read()
    raw_s = raw.strip()
    if not raw_s:
        return []
    # Support JSON array, JSONL, or TSV
    if raw_s.startswith("["):
        rows = json.loads(raw_s)
        return [
            {
                "id": str(r.get(id_col, i)),
                "text": str(r.get(text_col, json.dumps(r))),
            }
            for i, r in enumerate(rows)
        ]
    lines = [ln for ln in raw_s.splitlines() if ln.strip()]
    if lines and lines[0].lstrip().startswith("{"):
        items = []
        for i, ln in enumerate(lines):
            r = json.loads(ln)
            items.append({"id": str(r.get(id_col, i)), "text": str(r.get(text_col, json.dumps(r)))})
        return items
    # Fallback: TSV with header
    reader = csv.DictReader(lines, delimiter="\t")
    items = []
    for i, r in enumerate(reader):
        items.append({"id": str(r.get(id_col, i)), "text": str(r.get(text_col, json.dumps(r)))})
    return items


def main() -> int:
    parser = argparse.ArgumentParser(prog="subagent", description="Run metered semantic LLM calls or parallel batch passes")
    parser.add_argument("--prompt", "-p", required=True, help="Instruction prompt applied to each item")
    parser.add_argument("--text", "-t", default=None, help="Single input text (alternative to --input / stdin)")
    parser.add_argument("--input", "-i", default=None, help="Path to JSON, JSONL, or TSV file (default: stdin)")
    parser.add_argument("--id-col", default="id", help="ID column/field name for batch input")
    parser.add_argument("--text-col", default="text", help="Text column/field name for batch input")
    parser.add_argument("--choices", default=None, help="Comma-separated allowed classification labels")
    parser.add_argument("--json", action="store_true", dest="json_mode", help="Request JSON output from each call")
    parser.add_argument("--concurrency", "-c", type=int, default=12, help="Parallel worker calls (max 24)")
    parser.add_argument("--out", "-o", default=None, help="Write JSONL results to file instead of stdout")
    args = parser.parse_args()

    url = os.environ.get("ASBENCH_SUBAGENT_URL")
    token = os.environ.get("ASBENCH_SUBAGENT_TOKEN")
    if not url or not token:
        sys.stderr.write("ERROR: ASBENCH_SUBAGENT_URL or ASBENCH_SUBAGENT_TOKEN not set.\n")
        return 2

    items = _load_items(args.input, args.text, args.id_col, args.text_col)
    if not items:
        sys.stderr.write("ERROR: No input items provided.\n")
        return 2

    payload = json.dumps(
        {
            "prompt": args.prompt,
            "items": items,
            "choices": [c.strip() for c in args.choices.split(",") if c.strip()] if args.choices else None,
            "json_mode": args.json_mode,
            "concurrency": args.concurrency,
        }
    ).encode("utf-8")

    headers = {
        "Content-Type": "application/json",
        "X-Bench-Token": token,
    }
    try:
        data = json.loads(_post(url, payload, headers, 300).decode("utf-8"))
    except urllib.error.URLError as exc:
        sys.stderr.write(f"ERROR: Could not reach subagent proxy: {exc}\n")
        return 3

    if not data.get("ok"):
        sys.stderr.write(f"ERROR: {data.get('error', 'unknown error')}\n")
        return 1

    results = data.get("results") or []
    lines = [json.dumps(r, ensure_ascii=False) for r in results]
    output_text = "\n".join(lines) + ("\n" if lines else "")
    if args.out:
        Path(args.out).write_text(output_text, encoding="utf-8")
    else:
        sys.stdout.write(output_text)

    m = data.get("metrics") or {}
    sys.stderr.write(
        f"[subagent: calls={len(results)} | total_calls={m.get('semantic_calls', 0)} | "
        f"total_wall={m.get('semantic_seconds', 0):.2f}s | "
        f"tokens={m.get('semantic_prompt_tokens', 0)}in/{m.get('semantic_output_tokens', 0)}out]\n"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
