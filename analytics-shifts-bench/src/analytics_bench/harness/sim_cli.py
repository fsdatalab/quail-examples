#!/usr/bin/env python3
"""Metered `sim` CLI shim installed on PATH inside BashWorkspace for Track 2B tasks.

Usage:
  sim status
  sim catalog
  sim diagnose [--segment SEG]
  sim launch --action <action_id> [--pct 100] [--params '{}']
  sim scale --id <run_id> --pct <5-100>
  sim stop --id <run_id>
  sim inspect --id <run_id>
  sim step [--weeks 1]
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
    parser = argparse.ArgumentParser(prog="sim", description="Interact with the live business simulator")
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("status")
    sub.add_parser("catalog")

    p_diag = sub.add_parser("diagnose")
    p_diag.add_argument("--segment", default=None)

    p_launch = sub.add_parser("launch")
    p_launch.add_argument("--action", required=True, dest="action_id")
    p_launch.add_argument("--pct", type=int, default=100, dest="traffic_pct")
    p_launch.add_argument("--params", default="{}")

    p_scale = sub.add_parser("scale")
    p_scale.add_argument("--id", required=True, dest="run_id")
    p_scale.add_argument("--pct", type=int, required=True, dest="traffic_pct")

    p_stop = sub.add_parser("stop")
    p_stop.add_argument("--id", required=True, dest="run_id")

    p_insp = sub.add_parser("inspect")
    p_insp.add_argument("--id", required=True, dest="run_id")

    p_step = sub.add_parser("step")
    p_step.add_argument("--weeks", type=int, default=1)

    args = parser.parse_args()
    url = os.environ.get("ASBENCH_SIM_URL")
    token = os.environ.get("ASBENCH_SIM_TOKEN")
    if not url or not token:
        sys.stderr.write("ERROR: ASBENCH_SIM_URL or ASBENCH_SIM_TOKEN not set.\n")
        return 2

    req_obj: dict = {"cmd": args.cmd}
    if args.cmd == "diagnose":
        req_obj["segment"] = args.segment
    elif args.cmd == "launch":
        req_obj["action_id"] = args.action_id
        req_obj["traffic_pct"] = args.traffic_pct
        try:
            req_obj["params"] = json.loads(args.params)
        except Exception:
            req_obj["params"] = {}
    elif args.cmd == "scale":
        req_obj["run_id"] = args.run_id
        req_obj["traffic_pct"] = args.traffic_pct
    elif args.cmd in ("stop", "inspect"):
        req_obj["run_id"] = args.run_id
    elif args.cmd == "step":
        req_obj["weeks"] = args.weeks

    headers = {"Content-Type": "application/json", "X-Bench-Token": token}
    try:
        raw = _post(url, json.dumps(req_obj).encode("utf-8"), headers, 30).decode("utf-8")
    except urllib.error.URLError as exc:
        sys.stderr.write(f"ERROR: Could not reach sim proxy: {exc}\n")
        return 3

    sys.stdout.write(raw + "\n")
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict) and parsed.get("ok") is False:
            return 1
    except Exception:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
