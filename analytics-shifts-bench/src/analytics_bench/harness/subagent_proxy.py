"""Threaded HTTP proxy metering parallel semantic subagent / batch-LLM calls.

Exposed inside `BashWorkspace` via the `subagent` CLI (`ASBENCH_SUBAGENT_URL` +
`ASBENCH_SUBAGENT_TOKEN`) so API keys never enter the bash environment and every
semantic call is metered with exact union-of-intervals wall time, call count,
and token usage alongside `MeteredSqlProxy`.
"""

from __future__ import annotations

import json
import os
import random
import secrets
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from analytics_bench.engines.base import merge_intervals_seconds


@dataclass
class SemanticCallRecord:
    call_index: int
    model: str
    item_id: str | None
    t_start: float
    t_end: float
    duration_s: float
    prompt_tokens: int
    output_tokens: int
    error: str | None


class MeteredSubagentProxy:
    """Local HTTP proxy for single or parallel batch semantic LLM calls."""

    def __init__(
        self,
        *,
        model: str | None = None,
        api_key: str | None = None,
        max_concurrency: int = 24,
        temperature: float = 0.0,
    ) -> None:
        self.model = model or os.environ.get("ASBENCH_SUBAGENT_MODEL", "gemini-4-hydrogen")
        self.api_key = api_key or os.environ.get("GEMINI_API_KEY")
        self.max_concurrency = max(1, min(64, max_concurrency))
        self.temperature = temperature
        self.token = secrets.token_hex(16)
        self._lock = threading.Lock()
        self._records: list[SemanticCallRecord] = []
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self._origin_t0: float = time.monotonic()
        self._client: Any = None

    def _get_client(self) -> Any:
        if self._client is None:
            if not self.api_key:
                raise RuntimeError("GEMINI_API_KEY is required for MeteredSubagentProxy")
            from google import genai
            from google.genai import types

            self._client = genai.Client(
                api_key=self.api_key,
                http_options=types.HttpOptions(timeout=45_000),
            )
        return self._client

    def _call_one(
        self,
        *,
        prompt: str,
        text: str,
        item_id: str | None = None,
        choices: list[str] | None = None,
        json_mode: bool = False,
    ) -> dict[str, Any]:
        from google.genai import types

        full_prompt = prompt.strip()
        if choices:
            full_prompt += (
                f"\n\nRespond with ONLY one exact label from: {', '.join(choices)}."
                if not json_mode
                else f"\n\nReturn compact JSON with a `label` field from: {', '.join(choices)}."
            )
        full_prompt += f"\n\n--- INPUT ---\n{text}\n--- END INPUT ---"

        t_start = time.monotonic()
        err: str | None = None
        out_text = ""
        p_tok = 0
        o_tok = 0

        try:
            client = self._get_client()
            cfg_kwargs: dict[str, Any] = {
                "temperature": self.temperature,
                "max_output_tokens": 4096,
            }
            if json_mode:
                cfg_kwargs["response_mime_type"] = "application/json"
            last_exc: Exception | None = None
            resp = None
            for attempt in range(4):
                try:
                    resp = client.models.generate_content(
                        model=self.model,
                        contents=full_prompt,
                        config=types.GenerateContentConfig(**cfg_kwargs),
                    )
                    break
                except Exception as exc:  # noqa: BLE001
                    last_exc = exc
                    msg = str(exc)
                    if any(
                        c in msg
                        for c in (
                            "429",
                            "500",
                            "502",
                            "503",
                            "504",
                            "RESOURCE_EXHAUSTED",
                            "UNAVAILABLE",
                            "DEADLINE",
                            "timed out",
                            "Timeout",
                            "ReadError",
                            "RemoteProtocolError",
                        )
                    ):
                        time.sleep(min(15.0, 1.5 * (2**attempt)) + random.uniform(0.0, 1.0))
                        continue
                    raise
            if resp is None and last_exc is not None:
                raise last_exc
            out_text = (getattr(resp, "text", None) or "").strip()
            usage = getattr(resp, "usage_metadata", None)
            if usage is not None:
                p_tok = int(getattr(usage, "prompt_token_count", 0) or 0)
                o_tok = int(getattr(usage, "candidates_token_count", 0) or 0)
        except Exception as exc:  # noqa: BLE001
            err = str(exc)

        t_end = time.monotonic()
        with self._lock:
            idx = len(self._records)
            self._records.append(
                SemanticCallRecord(
                    call_index=idx,
                    model=self.model,
                    item_id=item_id,
                    t_start=t_start - self._origin_t0,
                    t_end=t_end - self._origin_t0,
                    duration_s=t_end - t_start,
                    prompt_tokens=p_tok,
                    output_tokens=o_tok,
                    error=err,
                )
            )

        return {
            "id": item_id,
            "ok": err is None,
            "output": out_text,
            "error": err,
            "prompt_tokens": p_tok,
            "output_tokens": o_tok,
        }

    @property
    def url(self) -> str:
        assert self._server is not None
        host, port = self._server.server_address
        return f"http://{host}:{port}/semantic"

    def start(self) -> None:
        proxy = self

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

            def do_POST(self) -> None:  # noqa: N802
                if self.path != "/semantic":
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

                prompt = str(req.get("prompt", "")).strip()
                items = req.get("items") or []
                choices = req.get("choices")
                json_mode = bool(req.get("json_mode", False))
                conc = min(
                    proxy.max_concurrency,
                    max(1, int(req.get("concurrency", 8))),
                )

                if not prompt or not items:
                    body = json.dumps({"ok": False, "error": "prompt and non-empty items are required", "results": []}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return

                results: list[dict[str, Any] | None] = [None] * len(items)
                if len(items) == 1 or conc == 1:
                    for idx, it in enumerate(items):
                        results[idx] = proxy._call_one(
                            prompt=prompt,
                            text=str(it.get("text", "")),
                            item_id=it.get("id"),
                            choices=choices,
                            json_mode=json_mode,
                        )
                else:
                    with ThreadPoolExecutor(max_workers=conc) as pool:
                        futs = {
                            pool.submit(
                                proxy._call_one,
                                prompt=prompt,
                                text=str(it.get("text", "")),
                                item_id=it.get("id"),
                                choices=choices,
                                json_mode=json_mode,
                            ): idx
                            for idx, it in enumerate(items)
                        }
                        for fut in as_completed(futs):
                            idx = futs[fut]
                            results[idx] = fut.result()

                m = proxy.metrics()
                resp_bytes = json.dumps(
                    {
                        "ok": True,
                        "results": results,
                        "metrics": m,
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

    def metrics(self) -> dict[str, Any]:
        with self._lock:
            recs = list(self._records)
        intervals = [(r.t_start, r.t_end) for r in recs]
        wall_s = merge_intervals_seconds(intervals)
        unmerged_s = sum(r.duration_s for r in recs)
        return {
            "subagent_model": self.model,
            "semantic_seconds": round(wall_s, 6),
            "unmerged_semantic_seconds": round(unmerged_s, 6),
            "semantic_calls": len(recs),
            "semantic_errors": sum(1 for r in recs if r.error is not None),
            "semantic_prompt_tokens": sum(r.prompt_tokens for r in recs),
            "semantic_output_tokens": sum(r.output_tokens for r in recs),
        }

    def serialized_records(self) -> list[dict[str, Any]]:
        with self._lock:
            return [asdict(r) for r in self._records]
