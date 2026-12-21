"""Threaded HTTP proxy wrapping a reactive SimScenario for Track 2B tasks.

Keeps hidden simulator physics, guardrails, and oracle grading completely outside
the bash workspace while exposing clean metered `sim` CLI actions.
"""

from __future__ import annotations

import json
import secrets
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from .sim_env import SimScenario


class MeteredSimProxy:
    """Local HTTP proxy for interactive `sim` CLI commands."""

    def __init__(self, scenario: SimScenario) -> None:
        self.scenario = scenario
        self.token = secrets.token_hex(16)
        self._lock = threading.Lock()
        self._action_log: list[dict[str, Any]] = []
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @property
    def url(self) -> str:
        assert self._server is not None
        host, port = self._server.server_address
        return f"http://{host}:{port}/sim"

    def start(self) -> None:
        proxy = self

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

            def do_POST(self) -> None:  # noqa: N802
                if self.path != "/sim":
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

                cmd = str(req.get("cmd", "")).strip()
                with proxy._lock:
                    if cmd == "status":
                        res: Any = proxy.scenario.status()
                    elif cmd == "catalog":
                        res = {"actions": proxy.scenario.catalog()}
                    elif cmd == "diagnose":
                        res = proxy.scenario.diagnose(req.get("segment"))
                    elif cmd == "launch":
                        res = proxy.scenario.launch(
                            str(req.get("action_id", "")),
                            traffic_pct=int(req.get("traffic_pct", 100)),
                            params=req.get("params") or {},
                        )
                    elif cmd == "scale":
                        res = proxy.scenario.scale(
                            str(req.get("run_id", "")),
                            traffic_pct=int(req.get("traffic_pct", 100)),
                        )
                    elif cmd == "stop":
                        res = proxy.scenario.stop(str(req.get("run_id", "")))
                    elif cmd == "inspect":
                        res = proxy.scenario.inspect(str(req.get("run_id", "")))
                    elif cmd == "step":
                        res = proxy.scenario.step(weeks=int(req.get("weeks", 1)))
                    else:
                        res = {"ok": False, "error": f"Unknown sim cmd {cmd!r}"}

                    proxy._action_log.append(
                        {
                            "ts": round(time.monotonic(), 3),
                            "week": proxy.scenario.week,
                            "cmd": cmd,
                            "req": req,
                        }
                    )

                body = json.dumps(res, indent=2).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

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

    def evaluate(self) -> dict[str, Any]:
        with self._lock:
            out = self.scenario.evaluate()
            out["sim_actions"] = len(self._action_log)
            out["final_week"] = self.scenario.week
            return out
