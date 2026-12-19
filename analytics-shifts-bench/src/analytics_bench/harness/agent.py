"""Minimal bash-only agent loop backed by the Gemini API."""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass, field
from typing import Any

from google import genai
from google.genai import types

from .bash_env import BashWorkspace


SYSTEM_PROMPT = """You are a data analyst working in a bash environment.
You have a single tool: `bash`.

A read-only PostgreSQL warehouse is accessible through the `sql` CLI on your PATH:
  sql "SELECT ..."           # run SQL (TSV output; prints timing meter to stderr)
  sql --json "SELECT ..."    # JSON output
  sql --explain "SELECT ..." # query plan (fast, no table scan)
  sql -f file.sql            # run SQL from file
You may run independent `sql` calls concurrently in bash (`sql "..." & sql "..." & wait`).

Scoring:
- Accuracy on `answer.json`, AND
- Minimizing total active SQL wall-clock seconds (`total_union` reported after each `sql` call; overlapping concurrent queries are not double-counted).

Work efficiently:
- Check your current working directory first; if `./context/` documentation is present, rely on it directly rather than redundantly re-scanning raw tables or catalog views.
- Before scanning large tables, inspect row counts/indexes cheaply (`pg_stat_user_tables`, `pg_indexes`, `sql --explain`) and prefer pre-aggregated rollups, partition filters, and parallel queries.
- Only explore as much as needed to be confident in the exact answer.

When finished, write your final answer as valid JSON to `answer.json` in the current working directory (unless asked to edit files in place), then reply briefly."""


SYSTEM_PROMPT_RW = """You are a database & analytics engineer working in a bash environment.
You have a single tool: `bash`.

An isolated writable PostgreSQL database is accessible through the `sql` CLI on your PATH:
  sql "SELECT ..."           # run SELECT, INSERT, UPDATE, DELETE, MERGE, DDL, or BEGIN...COMMIT scripts
  sql --json "SELECT ..."    # JSON output
  sql --explain "SELECT ..." # query plan (fast, no table scan)
  sql -f script.sql          # run multi-statement SQL or transaction from file
You may run independent `sql` calls concurrently in bash (`sql "..." & sql "..." & wait`).

Scoring:
- Exact database postconditions (correct mutations, constraints, idempotency, SLA targets) + `answer.json` when requested, AND
- Minimizing total active SQL wall-clock seconds (`total_union` reported after each `sql` call; overlapping concurrent queries are not double-counted).

Work efficiently:
- Check `./context/` first if present.
- Inspect schemas/constraints/indexes cheaply before modifying tables, wrap related multi-table writes in atomic transactions (`BEGIN; ... COMMIT;`), and avoid unnecessary full-table scans.
- When finished, write `answer.json` if requested by the task, then reply briefly."""


@dataclass
class AgentRunResult:
    model: str
    task_id: str
    context_mode: str
    turns: int
    wall_seconds: float
    llm_seconds: float
    prompt_tokens: int
    output_tokens: int
    thought_tokens: int
    answer: dict[str, Any] | None
    answer_error: str | None
    final_text: str
    sql_metrics: dict[str, Any]
    sql_records: list[dict[str, Any]]
    bash_history: list[dict[str, Any]] = field(default_factory=list)
    error: str | None = None


class GeminiBashAgent:
    """Minimal single-tool (`bash`) agent using google-genai."""

    def __init__(
        self,
        model: str,
        *,
        api_key: str | None = None,
        max_turns: int = 24,
        temperature: float = 0.0,
    ) -> None:
        self.model = model
        self.max_turns = max_turns
        self.temperature = temperature
        key = api_key or os.environ.get("GEMINI_API_KEY")
        if not key:
            raise ValueError("GEMINI_API_KEY is required")
        self.client = genai.Client(
            api_key=key,
            http_options=types.HttpOptions(timeout=180_000),
        )
        self._tool = types.Tool(
            function_declarations=[
                types.FunctionDeclaration(
                    name="bash",
                    description="Execute a bash command in the workspace and return stdout/stderr and exit_code.",
                    parameters_json_schema={
                        "type": "object",
                        "properties": {
                            "command": {
                                "type": "string",
                                "description": "The bash command to run.",
                            }
                        },
                        "required": ["command"],
                    },
                )
            ]
        )

    def _call_model(self, contents: list[Any], system_prompt: str) -> Any:
        import random

        last_exc: Exception | None = None
        for attempt in range(7):
            try:
                return self.client.models.generate_content(
                    model=self.model,
                    contents=contents,
                    config=types.GenerateContentConfig(
                        system_instruction=system_prompt,
                        tools=[self._tool],
                        temperature=self.temperature,
                    ),
                )
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                msg = str(exc)
                if any(
                    code in msg
                    for code in ("429", "500", "502", "503", "504", "RESOURCE_EXHAUSTED", "UNAVAILABLE", "DEADLINE", "timeout", "Timeout")
                ):
                    time.sleep(min(30.0, 2.0 * (2**attempt)) + random.uniform(0.0, 1.5))
                    continue
                raise
        assert last_exc is not None
        raise last_exc

    def run(
        self,
        *,
        task_id: str,
        prompt: str,
        workspace: BashWorkspace,
        context_mode: str,
        expect_answer_json: bool = True,
        system_prompt: str = SYSTEM_PROMPT,
    ) -> AgentRunResult:
        t0 = time.monotonic()
        llm_s = 0.0
        prompt_tokens = 0
        output_tokens = 0
        thought_tokens = 0
        bash_history: list[dict[str, Any]] = []
        final_text = ""
        run_error: str | None = None

        contents: list[Any] = [
            types.Content(role="user", parts=[types.Part.from_text(text=prompt)])
        ]

        turns = 0
        try:
            for turn in range(1, self.max_turns + 1):
                turns = turn
                tl0 = time.monotonic()
                resp = self._call_model(contents, system_prompt)
                llm_s += time.monotonic() - tl0

                usage = getattr(resp, "usage_metadata", None)
                if usage is not None:
                    prompt_tokens += getattr(usage, "prompt_token_count", 0) or 0
                    output_tokens += getattr(usage, "candidates_token_count", 0) or 0
                    thought_tokens += getattr(usage, "thoughts_token_count", 0) or 0

                cand = resp.candidates[0] if resp.candidates else None
                if cand is None or cand.content is None:
                    run_error = "Empty candidate returned by model"
                    break

                contents.append(cand.content)
                fcs = resp.function_calls or []

                if not fcs:
                    final_text = resp.text or ""
                    # If answer.json is expected and missing, give one brief reminder if turns remain
                    if expect_answer_json and not (workspace.workdir / "answer.json").exists() and turn < self.max_turns:
                        contents.append(
                            types.Content(
                                role="user",
                                parts=[
                                    types.Part.from_text(
                                        text="Please write your final JSON answer to `answer.json` using the bash tool."
                                    )
                                ],
                            )
                        )
                        continue
                    break

                response_parts: list[types.Part] = []
                for fc in fcs:
                    if fc.name != "bash":
                        response_parts.append(
                            types.Part.from_function_response(
                                name=fc.name,
                                response={"error": f"Unknown tool: {fc.name}"},
                            )
                        )
                        continue
                    cmd = str((fc.args or {}).get("command", ""))
                    res = workspace.run_bash(cmd)
                    bash_history.append(
                        {
                            "turn": turn,
                            "command": cmd,
                            "exit_code": res["exit_code"],
                            "output_preview": str(res["output"])[:1000],
                        }
                    )
                    response_parts.append(
                        types.Part.from_function_response(
                            name="bash",
                            response=res,
                        )
                    )
                contents.append(types.Content(role="user", parts=response_parts))
        except Exception as exc:  # noqa: BLE001
            run_error = str(exc)

        answer: dict[str, Any] | None = None
        answer_err: str | None = None
        if expect_answer_json:
            answer, answer_err = workspace.read_answer_json()
            # Fallback: try extracting JSON block from final_text if answer.json wasn't written
            if answer is None and final_text:
                extracted = _try_extract_json(final_text)
                if extracted is not None:
                    answer = extracted
                    answer_err = None

        return AgentRunResult(
            model=self.model,
            task_id=task_id,
            context_mode=context_mode,
            turns=turns,
            wall_seconds=round(time.monotonic() - t0, 3),
            llm_seconds=round(llm_s, 3),
            prompt_tokens=prompt_tokens,
            output_tokens=output_tokens,
            thought_tokens=thought_tokens,
            answer=answer,
            answer_error=answer_err,
            final_text=final_text[:2000],
            sql_metrics=workspace.proxy.metrics(),
            sql_records=workspace.proxy.serialized_records(),
            bash_history=bash_history,
            error=run_error,
        )


def _try_extract_json(text: str) -> dict[str, Any] | None:
    start = text.find("{")
    end = text.rfind("}")
    if start == -1 or end == -1 or end <= start:
        return None
    try:
        parsed = json.loads(text[start : end + 1])
        return parsed if isinstance(parsed, dict) else None
    except Exception:  # noqa: BLE001
        return None
