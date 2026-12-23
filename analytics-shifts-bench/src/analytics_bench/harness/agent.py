"""Minimal bash-only agent loops backed by Gemini, Anthropic Claude, and OpenAI-compatible (Inferact) APIs."""

from __future__ import annotations

import json
import os
import random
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


SYSTEM_PROMPT_SHIFT2 = """You are an autonomous data & decision analyst working in a bash environment.
You have a single tool: `bash`.

Tools on your PATH:
1. `sql` — PostgreSQL warehouse CLI (`sql "SELECT ..."`, `sql --json "..."`, `sql --explain "..."`, `sql -f file.sql`).
2. `subagent` — Metered parallel semantic LLM batch processor for analyzing unstructured prose, multi-turn agent traces, and contracts at scale:
     subagent --prompt "..." --text "..."
     subagent --prompt "..." --input rows.jsonl --id-col id --text-col text --concurrency 16 --out labeled.jsonl
     subagent --prompt "..." --input rows.jsonl --choices a,b,c --json --concurrency 16
   (`subagent` accepts JSON arrays, JSONL, or TSV via `--input` or stdin and prints JSONL results `{id, ok, output}`.)

Scoring:
- High-recall exact accuracy on `answer.json` (and DB postconditions when writable), AND
- Efficiency on both active `sql_seconds` and metered `subagent` tokens/wall time.

Work carefully and systematically:
- Check `./context/` first if present.
- When analyzing large unstructured corpora (agent traces, overrides, contracts, tickets, overnight reports), prefer full-coverage semantic passes with `subagent` over brittle keyword/regex guesses or small random samples.
- When finished, write your final answer as valid JSON to `answer.json` in the current working directory, then reply briefly."""


SYSTEM_PROMPT_SHIFT2_RW = """You are an autonomous database, analytics & reliability engineer working in a bash environment.
You have a single tool: `bash`.

Tools on your PATH:
1. `sql` — Isolated writable PostgreSQL database CLI:
     sql "SELECT ..."           # run SELECT, INSERT, UPDATE, DELETE, MERGE, DDL, or BEGIN...COMMIT scripts
     sql --json "SELECT ..."    # JSON output
     sql --explain "SELECT ..." # query plan (fast, no table scan)
     sql -f script.sql          # run multi-statement SQL or transaction from file
   You may run independent `sql` calls concurrently in bash (`sql "..." & sql "..." & wait`).
2. `subagent` — Metered parallel semantic LLM batch processor for analyzing unstructured prose, multi-turn traces, tickets, emails, and operational threads at scale:
     subagent --prompt "..." --text "..."
     subagent --prompt "..." --input rows.jsonl --id-col id --text-col text --concurrency 16 --out labeled.jsonl
     subagent --prompt "..." --input rows.jsonl --choices a,b,c --json --concurrency 16
   (`subagent` accepts JSON arrays, JSONL, or TSV via `--input` or stdin and prints JSONL results `{id, ok, output}`.)

Scoring:
- Exact database postconditions (correct mutations, views, indexes, constraints, planner/vacuum fixes, SLA targets) AND high-recall exact accuracy on `answer.json`, AND
- Efficiency on both active `sql_seconds` and metered `subagent` tokens/wall time.

Work carefully and systematically:
- Check `./context/` first if present.
- Inspect schemas/constraints/indexes/catalogs cheaply before modifying tables, wrap related multi-table writes in atomic transactions (`BEGIN; ... COMMIT;`), and verify fixes against live PostgreSQL behavior.
- When analyzing large unstructured corpora (tickets, emails, Slack threads, traces), prefer full-coverage semantic passes with `subagent` over brittle keyword/regex guesses or small random samples.
- When finished, write your final answer as valid JSON to `answer.json` in the current working directory, then reply briefly."""


SYSTEM_PROMPT_QUAIL = """You are an autonomous data & decision analyst working in a bash environment.
You have a single tool: `bash`.

Tools on your PATH:
1. `sql` — Quail AI-SQL CLI connected directly to the live PostgreSQL warehouse via ADBC:
     sql "SELECT ..."           # run SQL + AI functions (TSV output; prints timing meter to stderr)
     sql --json "SELECT ..."    # JSON output
     sql --explain "SELECT ..." # DataFusion + Quail plan (`DatabaseScanExec` pushdown + `model_region`)
     sql -f file.sql            # run SQL from file

Attached PostgreSQL catalog:
- Reference PostgreSQL tables under the attached ADBC catalog prefix `{catalog}.<schema>.<table>`
  (for example `{catalog}.prod.dim_accounts`, `{catalog}.arena.audit_sessions`, `{catalog}.revops.deal_communications`).
- Quail reads live PostgreSQL rows on demand via Arrow ADBC (pushing down projections, simple filters, and unfiltered LIMITs).
- Native Quail AI SQL operators (run batched on GPU inside SQL):
  - `AI.IF(PROMPT('Question about {0}', col))`
  - `AI.CLASSIFY(PROMPT('Classify {0}', col), ARRAY['label_a', 'label_b'])`
  - `AI.EXTRACT(PROMPT('Extract field from {0}', col))` / `AI.EXTRACT_SPAN(...)`
  - `AI.MAP(PROMPT('Summarize {0}', col))` / `AI.SCORE(...)`

Scoring:
- High-recall exact accuracy on `answer.json` (and DB postconditions when writable), AND
- Minimizing total active SQL wall-clock seconds (`total_union`) and Quail AI token/GPU cost.

Work efficiently:
- Check `./context/` first if present.
- Filter/join down to the relevant candidate set in SQL before calling `AI.*`, and use `sql --explain` to verify pushdown (`DatabaseScanExec`) and AI batching (`model_region`).
- When finished, write your final answer as valid JSON to `answer.json` in the current working directory, then reply briefly."""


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
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0


def _attach_turn_metadata(
    res: dict[str, Any],
    *,
    turn: int,
    max_turns: int,
    expect_answer_json: bool,
    workdir: Any,
) -> dict[str, Any]:
    remaining = max(0, max_turns - turn)
    payload = {**res, "turn": turn, "max_turns": max_turns, "turns_remaining": remaining}
    if expect_answer_json and 0 < remaining <= 3 and not (workdir / "answer.json").exists():
        payload["budget_warning"] = (
            f"Only {remaining} turn(s) remaining before cutoff. Finalize and write `answer.json` now."
        )
    return payload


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
                            response=_attach_turn_metadata(
                                res,
                                turn=turn,
                                max_turns=self.max_turns,
                                expect_answer_json=expect_answer_json,
                                workdir=workspace.workdir,
                            ),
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


def _retry_delay_seconds(exc: Exception, attempt: int) -> float:
    """Compute backoff delay honoring Retry-After / x-ratelimit-reset headers when present."""
    resp = getattr(exc, "response", None)
    headers = getattr(resp, "headers", None) if resp is not None else None
    if headers:
        for hdr in ("retry-after", "x-ratelimit-reset"):
            val = headers.get(hdr)
            if val is not None:
                try:
                    secs = float(val)
                    if 0.0 < secs <= 120.0:
                        return secs + random.uniform(0.3, 1.5)
                except ValueError:
                    pass
    return min(45.0, 2.0 * (2 ** min(attempt, 5))) + random.uniform(0.2, 1.5)


class AnthropicBashAgent:
    """Minimal single-tool (`bash`) agent using the official Anthropic Python SDK.

    Uses adaptive thinking, configurable effort (`output_config.effort`), streaming
    (`.get_final_message()`), and ephemeral prompt caching (`cache_control`).
    """

    def __init__(
        self,
        model: str,
        *,
        api_key: str | None = None,
        max_turns: int = 24,
        effort: str | None = None,
        max_tokens: int = 16384,
    ) -> None:
        import anthropic

        self.model = model
        self.max_turns = max_turns
        self.effort = effort or os.environ.get("ANTHROPIC_EFFORT", "medium")
        self.max_tokens = max_tokens
        key = api_key or os.environ.get("ANTHROPIC_API_KEY")
        if not key:
            raise ValueError("ANTHROPIC_API_KEY is required")
        self._anthropic = anthropic
        self.client = anthropic.Anthropic(api_key=key, timeout=300.0)
        self._tools: list[dict[str, Any]] = [
            {
                "name": "bash",
                "description": "Execute a bash command in the workspace and return stdout/stderr and exit_code.",
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "command": {
                            "type": "string",
                            "description": "The bash command to run.",
                        }
                    },
                    "required": ["command"],
                },
            }
        ]

    def _call_model(self, messages: list[dict[str, Any]], system_prompt: str) -> Any:
        anthropic = self._anthropic
        last_exc: Exception | None = None
        for attempt in range(16):
            try:
                kwargs: dict[str, Any] = {
                    "model": self.model,
                    "max_tokens": self.max_tokens,
                    "system": system_prompt,
                    "tools": self._tools,
                    "messages": messages,
                    "thinking": {"type": "adaptive"},
                    "output_config": {"effort": self.effort},
                    "cache_control": {"type": "ephemeral"},
                }
                with self.client.messages.stream(**kwargs) as stream:
                    return stream.get_final_message()
            except (
                anthropic.RateLimitError,
                anthropic.APIConnectionError,
                anthropic.APITimeoutError,
                anthropic.InternalServerError,
            ) as exc:
                last_exc = exc
                time.sleep(_retry_delay_seconds(exc, attempt))
                continue
            except anthropic.APIStatusError as exc:
                last_exc = exc
                if exc.status_code in (429, 500, 502, 503, 504, 529):
                    time.sleep(_retry_delay_seconds(exc, attempt))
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
        cache_read_tokens = 0
        cache_write_tokens = 0
        output_tokens = 0
        bash_history: list[dict[str, Any]] = []
        final_text = ""
        run_error: str | None = None

        messages: list[dict[str, Any]] = [{"role": "user", "content": prompt}]
        turns = 0
        try:
            for turn in range(1, self.max_turns + 1):
                turns = turn
                tl0 = time.monotonic()
                resp = self._call_model(messages, system_prompt)
                llm_s += time.monotonic() - tl0

                usage = getattr(resp, "usage", None)
                if usage is not None:
                    in_tok = getattr(usage, "input_tokens", 0) or 0
                    cw_tok = getattr(usage, "cache_creation_input_tokens", 0) or 0
                    cr_tok = getattr(usage, "cache_read_input_tokens", 0) or 0
                    out_tok = getattr(usage, "output_tokens", 0) or 0
                    prompt_tokens += in_tok + cw_tok + cr_tok
                    cache_write_tokens += cw_tok
                    cache_read_tokens += cr_tok
                    output_tokens += out_tok

                # Preserve assistant content blocks unmodified (keeps thinking + tool_use blocks intact)
                assistant_blocks = [
                    b.model_dump(exclude_none=True) if hasattr(b, "model_dump") else b
                    for b in (resp.content or [])
                ]
                messages.append({"role": "assistant", "content": assistant_blocks})

                tool_uses = [b for b in (resp.content or []) if getattr(b, "type", None) == "tool_use"]
                text_parts = [
                    getattr(b, "text", "")
                    for b in (resp.content or [])
                    if getattr(b, "type", None) == "text" and getattr(b, "text", "")
                ]

                if not tool_uses:
                    final_text = "\n".join(text_parts)
                    if expect_answer_json and not (workspace.workdir / "answer.json").exists() and turn < self.max_turns:
                        messages.append(
                            {
                                "role": "user",
                                "content": "Please write your final JSON answer to `answer.json` using the bash tool.",
                            }
                        )
                        continue
                    break

                tool_results: list[dict[str, Any]] = []
                for tu in tool_uses:
                    if tu.name != "bash":
                        tool_results.append(
                            {
                                "type": "tool_result",
                                "tool_use_id": tu.id,
                                "content": json.dumps({"error": f"Unknown tool: {tu.name}"}),
                                "is_error": True,
                            }
                        )
                        continue
                    tu_in = tu.input if isinstance(tu.input, dict) else json.loads(str(tu.input or "{}"))
                    cmd = str(tu_in.get("command", ""))
                    res = workspace.run_bash(cmd)
                    bash_history.append(
                        {
                            "turn": turn,
                            "command": cmd,
                            "exit_code": res["exit_code"],
                            "output_preview": str(res["output"])[:1000],
                        }
                    )
                    tool_results.append(
                        {
                            "type": "tool_result",
                            "tool_use_id": tu.id,
                            "content": json.dumps(
                                _attach_turn_metadata(
                                    res,
                                    turn=turn,
                                    max_turns=self.max_turns,
                                    expect_answer_json=expect_answer_json,
                                    workdir=workspace.workdir,
                                )
                            ),
                        }
                    )
                messages.append({"role": "user", "content": tool_results})
        except Exception as exc:  # noqa: BLE001
            run_error = str(exc)

        answer: dict[str, Any] | None = None
        answer_err: str | None = None
        if expect_answer_json:
            answer, answer_err = workspace.read_answer_json()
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
            thought_tokens=0,
            cache_read_tokens=cache_read_tokens,
            cache_write_tokens=cache_write_tokens,
            answer=answer,
            answer_error=answer_err,
            final_text=final_text[:2000],
            sql_metrics=workspace.proxy.metrics(),
            sql_records=workspace.proxy.serialized_records(),
            bash_history=bash_history,
            error=run_error,
        )


class OpenAICompatibleBashAgent:
    """Minimal single-tool (`bash`) agent using an OpenAI-compatible Chat Completions API (e.g. Inferact vLLM).

    Supports DeepSeek-V4.1-Flash recommended thinking (`chat_template_kwargs` + preserving
    `reasoning_content` / `reasoning` across multi-turn tool calls).
    """

    def __init__(
        self,
        model: str,
        *,
        api_key: str | None = None,
        base_url: str | None = None,
        max_turns: int = 24,
        temperature: float = 1.0,
        top_p: float = 0.95,
        max_tokens: int = 16384,
        reasoning_effort: int | str | None = None,
    ) -> None:
        import openai

        self.model = model
        self.max_turns = max_turns
        self.temperature = temperature
        self.top_p = top_p
        self.max_tokens = max_tokens
        is_inferact = (
            model.startswith("deepseek-")
            or model.startswith("inferact/")
            or model.startswith("moonshot")
            or (base_url is not None and "inferact" in base_url)
        )
        key = (
            api_key
            or (os.environ.get("INFERACT_API_KEY") if is_inferact else None)
            or os.environ.get("OPENAI_API_KEY")
        )
        if not key:
            raise ValueError("INFERACT_API_KEY (or OPENAI_API_KEY) is required")
        resolved_base = (
            base_url
            or (os.environ.get("INFERACT_BASE_URL", "https://api.inferact.ai/v1") if is_inferact else None)
            or os.environ.get("OPENAI_BASE_URL")
        )
        self._openai = openai
        self._is_deepseek = "deepseek" in model.lower()
        # DeepSeek-V4.1-Flash recommended thinking effort: 75 (high on DeepSeek API; 60-80 sweet spot per tech report)
        env_eff = os.environ.get("DEEPSEEK_REASONING_EFFORT")
        if reasoning_effort is not None:
            self.reasoning_effort: int | str | None = reasoning_effort
        elif env_eff is not None:
            self.reasoning_effort = int(env_eff) if env_eff.isdigit() else env_eff
        elif self._is_deepseek:
            self.reasoning_effort = "xhigh"
        else:
            self.reasoning_effort = None

        self.client = openai.OpenAI(api_key=key, base_url=resolved_base, timeout=300.0)
        self._tools: list[dict[str, Any]] = [
            {
                "type": "function",
                "function": {
                    "name": "bash",
                    "description": "Execute a bash command in the workspace and return stdout/stderr and exit_code.",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "command": {
                                "type": "string",
                                "description": "The bash command to run.",
                            }
                        },
                        "required": ["command"],
                    },
                },
            }
        ]

    def _call_model(self, messages: list[dict[str, Any]]) -> Any:
        openai = self._openai
        last_exc: Exception | None = None
        for attempt in range(16):
            try:
                kwargs: dict[str, Any] = {
                    "model": self.model,
                    "messages": messages,
                    "tools": self._tools,
                    "tool_choice": "auto",
                    "max_tokens": self.max_tokens,
                    "temperature": self.temperature,
                    "top_p": self.top_p,
                }
                if self._is_deepseek and self.reasoning_effort is not None:
                    kwargs["extra_body"] = {
                        "chat_template_kwargs": {
                            "thinking": True,
                            "reasoning_effort": self.reasoning_effort,
                        }
                    }
                return self.client.chat.completions.create(**kwargs)
            except (
                openai.RateLimitError,
                openai.APIConnectionError,
                openai.APITimeoutError,
                openai.InternalServerError,
            ) as exc:
                last_exc = exc
                time.sleep(_retry_delay_seconds(exc, attempt))
                continue
            except openai.APIStatusError as exc:
                last_exc = exc
                if exc.status_code in (429, 500, 502, 503, 504):
                    time.sleep(_retry_delay_seconds(exc, attempt))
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
        cache_read_tokens = 0
        output_tokens = 0
        thought_tokens = 0
        bash_history: list[dict[str, Any]] = []
        final_text = ""
        run_error: str | None = None

        messages: list[dict[str, Any]] = [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": prompt},
        ]
        turns = 0
        try:
            for turn in range(1, self.max_turns + 1):
                turns = turn
                tl0 = time.monotonic()
                resp = self._call_model(messages)
                llm_s += time.monotonic() - tl0

                usage = getattr(resp, "usage", None)
                if usage is not None:
                    prompt_tokens += getattr(usage, "prompt_tokens", 0) or 0
                    output_tokens += getattr(usage, "completion_tokens", 0) or 0
                    ptd = getattr(usage, "prompt_tokens_details", None)
                    cached_tok = (getattr(ptd, "cached_tokens", 0) or 0) if ptd is not None else 0
                    if not cached_tok:
                        u_extra = getattr(usage, "model_extra", None) or {}
                        cached_tok = getattr(usage, "prompt_cache_hit_tokens", 0) or u_extra.get("prompt_cache_hit_tokens", 0) or 0
                    cache_read_tokens += cached_tok
                    ctd = getattr(usage, "completion_tokens_details", None)
                    if ctd is not None:
                        thought_tokens += getattr(ctd, "reasoning_tokens", 0) or 0

                choice = resp.choices[0] if resp.choices else None
                if choice is None or choice.message is None:
                    run_error = "Empty choice returned by model"
                    break

                msg = choice.message
                # Preserve reasoning_content / reasoning across tool turns for DeepSeek V4.1
                extra = getattr(msg, "model_extra", None) or {}
                reasoning_txt = getattr(msg, "reasoning_content", None)
                if reasoning_txt is None:
                    reasoning_txt = getattr(msg, "reasoning", None)
                if reasoning_txt is None:
                    reasoning_txt = extra.get("reasoning_content", extra.get("reasoning"))
                asst_msg: dict[str, Any] = {
                    "role": "assistant",
                    "content": msg.content or "",
                }
                if reasoning_txt is not None:
                    asst_msg["reasoning_content"] = reasoning_txt
                elif self._is_deepseek:
                    asst_msg["reasoning_content"] = ""
                tcs = msg.tool_calls or []
                if tcs:
                    asst_msg["tool_calls"] = [
                        {
                            "id": tc.id,
                            "type": "function",
                            "function": {
                                "name": tc.function.name,
                                "arguments": tc.function.arguments or "{}",
                            },
                        }
                        for tc in tcs
                    ]
                messages.append(asst_msg)

                if not tcs:
                    final_text = msg.content or ""
                    if expect_answer_json and not (workspace.workdir / "answer.json").exists() and turn < self.max_turns:
                        messages.append(
                            {
                                "role": "user",
                                "content": "Please write your final JSON answer to `answer.json` using the bash tool.",
                            }
                        )
                        continue
                    break

                for tc in tcs:
                    if tc.function.name != "bash":
                        messages.append(
                            {
                                "role": "tool",
                                "tool_call_id": tc.id,
                                "content": json.dumps({"error": f"Unknown tool: {tc.function.name}"}),
                            }
                        )
                        continue
                    try:
                        args = json.loads(tc.function.arguments or "{}")
                    except Exception:  # noqa: BLE001
                        args = {}
                    cmd = str(args.get("command", ""))
                    res = workspace.run_bash(cmd)
                    bash_history.append(
                        {
                            "turn": turn,
                            "command": cmd,
                            "exit_code": res["exit_code"],
                            "output_preview": str(res["output"])[:1000],
                        }
                    )
                    messages.append(
                        {
                            "role": "tool",
                            "tool_call_id": tc.id,
                            "content": json.dumps(
                                _attach_turn_metadata(
                                    res,
                                    turn=turn,
                                    max_turns=self.max_turns,
                                    expect_answer_json=expect_answer_json,
                                    workdir=workspace.workdir,
                                )
                            ),
                        }
                    )
        except Exception as exc:  # noqa: BLE001
            run_error = str(exc)

        answer: dict[str, Any] | None = None
        answer_err: str | None = None
        if expect_answer_json:
            answer, answer_err = workspace.read_answer_json()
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
            cache_read_tokens=cache_read_tokens,
            cache_write_tokens=0,
            answer=answer,
            answer_error=answer_err,
            final_text=final_text[:2000],
            sql_metrics=workspace.proxy.metrics(),
            sql_records=workspace.proxy.serialized_records(),
            bash_history=bash_history,
            error=run_error,
        )


def create_bash_agent(model: str, *, max_turns: int = 24) -> Any:
    """Route a model slug to the appropriate provider agent."""
    low = model.lower()
    if low.startswith("claude-"):
        return AnthropicBashAgent(model=model, max_turns=max_turns)
    if low.startswith(("deepseek-", "inferact/", "moonshot")):
        return OpenAICompatibleBashAgent(model=model, max_turns=max_turns)
    return GeminiBashAgent(model=model, max_turns=max_turns)
