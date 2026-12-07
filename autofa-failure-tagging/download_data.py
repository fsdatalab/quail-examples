"""Download NVIDIA AutoFA's bundled LiveCodeBench rollouts and reference reports.

Fetches the three compressed NeMo Gym rollout archives and matching offline HTML
reports directly from NVIDIA/AutoFA at a pinned commit, stores structured
rollout columns (metadata, problem, reasoning head/tail, final response, and
grader evidence) in Parquet so plain SQL builds the bounded trace view, and
writes:

  - data/rollouts.parquet          (failed rollouts by default; 581 rows across 3 models)
  - data/autofa_reference.parquet  (per-rollout labels from AutoFA's bundled HTML reports)
  - data/dataset_summary.json      (row counts and source provenance)

Run on CPU before `--explain-only` or local GPU runs (`modal run run.py` runs
this automatically into a cached Modal volume):

    python download_data.py
"""

from __future__ import annotations

import argparse
import collections
import json
import random
import re
import tarfile
import urllib.request
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import zstandard

AUTOFA_REPO = "NVIDIA/AutoFA"
AUTOFA_REVISION = "06590648525424c824ce65e0e93b843695dd0d4c"
RAW_BASE = f"https://raw.githubusercontent.com/{AUTOFA_REPO}/{AUTOFA_REVISION}"

MODEL_ARCHIVE_FILES: dict[str, dict[str, str]] = {
    "super": {
        "archive": "eval_data/super.tar.zst",
        "report": "eval_data/example_reports/super.html",
        "fallback_model": "NVIDIA-Nemotron-3.5-Super-VL-120B-A12B-BF16",
    },
    "inkling": {
        "archive": "eval_data/inkling.tar.zst",
        "report": "eval_data/example_reports/inkling.html",
        "fallback_model": "inkling-small-bf16-8cc5877b",
    },
    "glm": {
        "archive": "eval_data/glm.tar.zst",
        "report": "eval_data/example_reports/glm.html",
        "fallback_model": "glm-5.3-flash",
    },
}

DEFAULT_DATA_DIR = Path(__file__).resolve().parent / "data"
PROBLEM_STORAGE_CHARS = 8_000
REASONING_HEAD_CHARS = 12_000
REASONING_MID_CHARS = 4_000
REASONING_TAIL_CHARS = 6_000
REASONING_COMPACT_CHARS = 6_500
REASONING_LONG_CHARS = 28_000
RESPONSE_STORAGE_CHARS = 8_000
GRADER_FIELD_CHARS = 1_200

READY_CUE_RE = re.compile(
    r"(?i)\b(final answer|final solution|let me finalize|write the final|ready to write|DONE\.)"
)
FILLER_RE = re.compile(
    r"(?i)^(wait|hmm+|okay|ok|yes|no|right|correct|good|great|done|so|well|uh+|oh|aha|"
    r"interesting|alright|actually|hold on|let'?s see|let me think|let'?s think|"
    r"now|next|then|sure|indeed|exactly|perfect|nice|awesome|oops|whoa)[\s.,!?:;\-—…]*$"
)
RECHECK_RE = re.compile(
    r"(?i)^(let me (double[- ]?check|re-?check|re-?verify|check again|re-?derive|start over)|"
    r"let'?s (double[- ]?check|re-?check|check again|re-?verify|start over|re-?derive|test again|trace again)|"
    r"double[- ]?check|check again|re-?verify|start over|let me check (this|that|it) again)"
)
SIGNAL_RE = re.compile(
    r"(?i)\b(therefore|thus|conclude|conclusion|final|approach|algorithm|complexity|O\(|"
    r"time limit|TLE|too slow|edge case|corner case|bug|wrong|incorrect|fails|crash|error|"
    r"index|bound|overflow|modulo|base case|dp\[|heuristic|guess|unsure|hope|approximate|"
    r"assume|suppose|probably|might be|let'?s implement|write the code|ready to write)\b"
)
FENCE_RE = re.compile(r"(```[\s\S]*?(?:```|$))")
PARA_SPLIT_RE = re.compile(r"\n\s*\n+")
NON_WORD_RE = re.compile(r"\W+")

ROLLOUTS_SCHEMA = pa.schema([
    ("id", pa.string()),
    ("model_key", pa.string()),
    ("model", pa.string()),
    ("benchmark", pa.string()),
    ("task_id", pa.string()),
    ("repeat", pa.int32()),
    ("difficulty", pa.string()),
    ("reward", pa.float64()),
    ("status", pa.string()),
    ("incomplete_reason", pa.string()),
    ("input_tokens", pa.int64()),
    ("output_tokens", pa.int64()),
    ("reasoning_tokens", pa.int64()),
    ("tests_passed", pa.int32()),
    ("tests_total", pa.int32()),
    ("error_code", pa.string()),
    ("error_message", pa.string()),
    ("problem", pa.string()),
    ("reasoning_chars", pa.int32()),
    ("reasoning_code_blocks", pa.int32()),
    ("reasoning_ready_cues", pa.int32()),
    ("reasoning_tail_unique_ratio", pa.float64()),
    ("reasoning_head", pa.string()),
    ("reasoning_mid", pa.string()),
    ("reasoning_tail", pa.string()),
    ("reasoning_compact", pa.string()),
    ("reasoning_long", pa.string()),
    ("final_response", pa.string()),
    ("grader_evidence", pa.string()),
])

REFERENCE_SCHEMA = pa.schema([
    ("id", pa.string()),
    ("model_key", pa.string()),
    ("model", pa.string()),
    ("task_id", pa.string()),
    ("repeat", pa.int32()),
    ("autofa_code", pa.string()),
    ("autofa_leaf_id", pa.string()),
    ("autofa_display_mode", pa.string()),
    ("autofa_fault_side", pa.string()),
    ("autofa_localization_status", pa.string()),
    ("autofa_decision", pa.string()),
    ("autofa_judge", pa.string()),
])


def _cut_middle(text: str, limit: int) -> str:
    text = text.strip()
    if len(text) <= limit:
        return text
    if limit <= 80:
        return text[:limit]
    head = (limit * 2) // 3
    tail = limit - head
    omitted = len(text) - limit
    return f"{text[:head]}\n[... {omitted} characters omitted ...]\n{text[-tail:]}"


def _clip_block(text: str, limit: int, label: str = "trimmed") -> str:
    text = text.strip()
    if len(text) <= limit:
        return text
    if limit <= 80:
        return text[:limit]
    head = (limit * 3) // 5
    tail = limit - head - 30
    return f"{text[:head].rstrip()}\n[... {label} ...]\n{text[-tail:].lstrip()}"


def _pick_key_lines(text: str, limit: int) -> str:
    text = text.strip()
    if len(text) <= limit:
        return text
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    if not lines:
        return text[:limit]
    chosen = [(0, lines[0])]
    used = {0}
    for i, ln in enumerate(lines):
        if i not in used and SIGNAL_RE.search(ln):
            chosen.append((i, ln))
            used.add(i)
            if len(chosen) >= 12:
                break
    if len(lines) - 1 not in used:
        chosen.append((len(lines) - 1, lines[-1]))
    chosen.sort(key=lambda x: x[0])
    out: list[str] = []
    total = 0
    for _, ln in chosen:
        ln_short = ln[:220] + ("..." if len(ln) > 220 else "")
        if total + len(ln_short) + 1 > limit:
            if not out:
                out.append(ln_short[:limit])
            break
        out.append(ln_short)
        total += len(ln_short) + 1
    return "\n".join(out)


def compact_reasoning(reasoning: str, target_chars: int = REASONING_COMPACT_CHARS) -> str:
    """Shorten a full reasoning trace in order while reporting what was collapsed."""
    raw_len = len(reasoning)
    if raw_len == 0:
        return "(no reasoning trace recorded)"
    if raw_len <= target_chars:
        return f"[Full reasoning shown: {raw_len:,} characters; nothing collapsed]\n{reasoning}"

    units: list[tuple[str, str]] = []
    for part in FENCE_RE.split(reasoning):
        if not part or not part.strip():
            continue
        if part.startswith("```"):
            units.append(("code", part.strip()))
        else:
            for para in PARA_SPLIT_RE.split(part):
                para = para.strip()
                if para:
                    units.append(("text", para))

    draft_indices = [i for i, (kind, txt) in enumerate(units) if kind == "code" and len(txt) >= 80]
    collapsed_drafts = 0
    retained_drafts = set(draft_indices)
    if len(draft_indices) > 2:
        retained_drafts = {draft_indices[0], draft_indices[-1]}
        collapsed_drafts = len(draft_indices) - 2

    first_draft_idx = draft_indices[0] if draft_indices else -1
    last_draft_idx = draft_indices[-1] if draft_indices else -1
    draft_cap_first = min(1_500, max(500, target_chars // 10))
    draft_cap_last = min(2_400, max(800, target_chars // 6))

    cleaned: list[tuple[str, str]] = []
    filler_dropped = 0
    rechecks_collapsed = 0
    dup_collapsed = 0
    seen_keys: set[str] = set()
    recent_recheck_run = 0
    pending_draft_drops = 0
    pending_recheck_drops = 0

    def flush_markers() -> None:
        nonlocal pending_draft_drops, pending_recheck_drops
        parts: list[str] = []
        if pending_draft_drops:
            label = "code drafts" if pending_draft_drops != 1 else "code draft"
            parts.append(f"{pending_draft_drops} {label} collapsed")
            pending_draft_drops = 0
        if pending_recheck_drops:
            label = "repeated re-checks/restarts" if pending_recheck_drops != 1 else "repeated re-check/restart"
            parts.append(f"{pending_recheck_drops} {label} collapsed")
            pending_recheck_drops = 0
        if parts:
            cleaned.append(("marker", f"[... {'; '.join(parts)} ...]"))

    for i, (kind, txt) in enumerate(units):
        if kind == "code":
            if len(txt) >= 80 and i not in retained_drafts:
                pending_draft_drops += 1
                continue
            flush_markers()
            recent_recheck_run = 0
            if i == first_draft_idx and collapsed_drafts > 0:
                cleaned.append(("draft_first", "[first code draft]\n" + _clip_block(txt, draft_cap_first, "first draft shortened")))
            elif i == last_draft_idx and collapsed_drafts > 0:
                cleaned.append(("draft_last", "[last code draft]\n" + _clip_block(txt, draft_cap_last, "last draft shortened")))
            else:
                cleaned.append(("code", _clip_block(txt, draft_cap_first, "code snippet shortened")))
            continue

        if len(txt) >= 120:
            words = txt[:1000].split()
            if len(words) >= 25 and len(set(w.lower() for w in words)) / len(words) < 0.25:
                pending_recheck_drops += 1
                rechecks_collapsed += 1
                continue

        if len(txt) <= 70 and (FILLER_RE.match(txt) or not any(ch.isalnum() for ch in txt)):
            filler_dropped += 1
            continue

        if "\n" in txt:
            lines = txt.splitlines()
            if len(lines) >= 5:
                out_l: list[str] = []
                prev_l: str | None = None
                run_l = 0
                removed_l = 0
                for ln in lines:
                    k_l = ln.strip().lower()[:80]
                    if k_l and k_l == prev_l:
                        run_l += 1
                        removed_l += 1
                    else:
                        if run_l >= 2:
                            out_l.append(f"[... line repeated {run_l + 1}x ...]")
                        out_l.append(ln)
                        prev_l = k_l
                        run_l = 0
                if run_l >= 2:
                    out_l.append(f"[... line repeated {run_l + 1}x ...]")
                if removed_l >= 3:
                    txt = "\n".join(out_l)
                    dup_collapsed += 1

        key = NON_WORD_RE.sub(" ", txt[:160].lower()).strip()[:100]
        if len(key) >= 25:
            if key in seen_keys:
                pending_recheck_drops += 1
                dup_collapsed += 1
                continue
            seen_keys.add(key)

        if RECHECK_RE.match(txt):
            recent_recheck_run += 1
            if recent_recheck_run > 1:
                pending_recheck_drops += 1
                rechecks_collapsed += 1
                continue
        else:
            recent_recheck_run = 0

        flush_markers()
        cleaned.append(("text", txt))

    flush_markers()

    joined_all = "\n\n".join(txt for _, txt in cleaned)
    steps_shortened = 0
    if len(joined_all) <= target_chars:
        body = joined_all
    else:
        n = len(cleaned)
        open_budget = int(target_chars * 0.14)
        end_budget = int(target_chars * 0.46)
        mid_budget = target_chars - open_budget - end_budget

        open_parts: list[str] = []
        open_len = 0
        open_end_idx = 0
        for idx, (kind, txt) in enumerate(cleaned):
            rem = open_budget - open_len
            if rem <= 80 and open_parts:
                break
            piece = txt if kind != "text" else _pick_key_lines(txt, min(len(txt), rem))
            open_parts.append(piece[: max(120, rem)])
            open_len += len(open_parts[-1]) + 2
            open_end_idx = idx + 1
            if open_len >= open_budget:
                break

        end_parts: list[str] = []
        end_len = 0
        end_start_idx = n
        for idx in range(n - 1, open_end_idx - 1, -1):
            kind, txt = cleaned[idx]
            rem = end_budget - end_len
            if rem <= 100 and end_parts:
                break
            if len(txt) <= rem:
                end_parts.append(txt)
                end_len += len(txt) + 2
                end_start_idx = idx
            else:
                piece = _clip_block(txt, rem, "code shortened") if kind != "text" else txt[-rem:].lstrip()
                end_parts.append(piece)
                end_len += len(piece) + 2
                end_start_idx = idx
                break
        end_parts.reverse()

        mid_units = cleaned[open_end_idx:end_start_idx]
        mid_parts: list[str] = []
        if mid_units:
            n_slices = min(12, max(1, len(mid_units)))
            per_slice = max(140, mid_budget // n_slices)
            slice_size = max(1, (len(mid_units) + n_slices - 1) // n_slices)
            for s in range(0, len(mid_units), slice_size):
                chunk = mid_units[s : s + slice_size]
                drafts = [t for k, t in chunk if k in ("draft_first", "draft_last")]
                markers = [t for k, t in chunk if k == "marker"]
                texts = [t for k, t in chunk if k in ("text", "code")]
                pieces: list[str] = []
                if drafts:
                    pieces.append(drafts[0][: min(draft_cap_last, max(per_slice, 500))])
                chunk_text = "\n".join(texts)
                if chunk_text:
                    rem = max(120, per_slice - sum(len(p) for p in pieces))
                    if len(chunk_text) > rem:
                        steps_shortened += 1
                    pieces.append(_pick_key_lines(chunk_text, rem))
                if markers and not any("collapsed" in p for p in pieces):
                    pieces.append(markers[0])
                if pieces:
                    mid_parts.append("\n".join(pieces))

        sections: list[str] = []
        if open_parts:
            sections.append("[start]\n" + "\n\n".join(open_parts))
        if mid_parts:
            sections.append("[shortened steps in order]\n" + "\n\n".join(mid_parts))
        if end_parts:
            sections.append("[end]\n" + "\n\n".join(end_parts))
        body = "\n\n".join(sections)

    removed = max(0, raw_len - len(body))
    notes: list[str] = []
    if collapsed_drafts > 0:
        notes.append(f"{collapsed_drafts} earlier code drafts collapsed (first and last shown)")
    total_rechecks = rechecks_collapsed + dup_collapsed
    if total_rechecks > 0:
        notes.append(f"{total_rechecks} repeated re-checks/restarts collapsed")
    if filler_dropped > 0:
        notes.append(f"{filler_dropped} filler lines dropped")
    notes.append(f"{removed:,} of {raw_len:,} reasoning characters removed")
    header = "[Display shortened: " + "; ".join(notes) + "]"
    return f"{header}\n{body}"


def _download_file(url: str, dest: Path, *, force: bool = False) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and dest.stat().st_size > 0 and not force:
        return dest
    tmp = dest.with_suffix(dest.suffix + ".part")
    print(f"Downloading {url} -> {dest}", flush=True)
    req = urllib.request.Request(url, headers={"User-Agent": "quail-examples/0.1"})
    with urllib.request.urlopen(req, timeout=120) as resp, tmp.open("wb") as out:
        while chunk := resp.read(1 << 20):
            out.write(chunk)
    tmp.replace(dest)
    return dest


def _parse_run_config(text: str, fallback_model: str) -> tuple[str, str]:
    """Extract model_id and benchmark from NeMo Gym's run_config.yml without PyYAML."""
    model_match = re.search(r"^\s*model_id:\s*(.+?)\s*$", text, re.MULTILINE)
    bench_match = re.search(r"^\s*benchmark:\s*(.+?)\s*$", text, re.MULTILINE)
    model = model_match.group(1).strip().strip("'\"") if model_match else fallback_model
    benchmark = (
        bench_match.group(1).strip().strip("'\"")
        if bench_match
        else "livecodebench/v6_2408_2505/cascade"
    )
    return model, benchmark


def _extract_user_prompt(row: dict) -> str:
    params = row.get("responses_create_params") or {}
    messages = params.get("input") or []
    parts = []
    for msg in messages:
        if msg.get("role") == "user":
            content = msg.get("content")
            if isinstance(content, str) and content.strip():
                parts.append(content.strip())
            elif isinstance(content, list):
                for item in content:
                    if isinstance(item, dict) and item.get("text"):
                        parts.append(str(item["text"]).strip())
    return "\n\n".join(parts)


def _extract_reasoning_and_message(row: dict) -> tuple[str, str]:
    response = row.get("response") or {}
    outputs = response.get("output") or []
    reasoning_parts: list[str] = []
    message_parts: list[str] = []

    for item in outputs:
        kind = item.get("type")
        if kind == "reasoning":
            for field in ("content", "summary"):
                entries = item.get(field) or []
                for entry in entries:
                    if isinstance(entry, dict) and entry.get("text"):
                        reasoning_parts.append(str(entry["text"]))
                    elif isinstance(entry, str) and entry:
                        reasoning_parts.append(entry)
        elif kind == "message":
            for entry in item.get("content") or []:
                if isinstance(entry, dict) and entry.get("text"):
                    message_parts.append(str(entry["text"]))
                elif isinstance(entry, str) and entry:
                    message_parts.append(entry)

    reasoning = "\n".join(p for p in reasoning_parts if p.strip()).strip()
    message = "\n".join(p for p in message_parts if p.strip()).strip()
    if not message:
        message = (row.get("extracted_model_output") or row.get("extracted_model_code") or "").strip()
    return reasoning, message


def _format_grader_evidence(tests_passed: int, tests_total: int, metadata: dict) -> str:
    # Matches AutoFA's _EVALUATOR_METADATA_KEYS in outcome_evidence.py (keeps
    # error_code, error_message, error, output, expected; omits hidden test inputs
    # and raw tracebacks so the judge uses the same evidence contract as AutoFA).
    lines = [f"Unit tests passed: {tests_passed} / {tests_total}"]
    if metadata.get("error_code") is not None:
        lines.append(f"Error code: {metadata['error_code']}")
    if metadata.get("error_message"):
        lines.append(
            f"Error message: {_cut_middle(str(metadata['error_message']), GRADER_FIELD_CHARS)}"
        )
    if metadata.get("error"):
        lines.append(
            f"Exception / error detail: {_cut_middle(str(metadata['error']), GRADER_FIELD_CHARS)}"
        )
    if metadata.get("output") is not None:
        lines.append(
            f"Model stdout: {_cut_middle(str(metadata['output']), GRADER_FIELD_CHARS)}"
        )
    if metadata.get("expected") is not None:
        lines.append(
            f"Expected stdout: {_cut_middle(str(metadata['expected']), GRADER_FIELD_CHARS)}"
        )
    if not metadata and tests_total == 0:
        lines.append("Verifier note: no code was extracted or executed against unit tests.")
    return "\n".join(lines)


def load_rollouts_from_archive(
    archive_path: Path,
    model_key: str,
    fallback_model: str,
    *,
    include_passed: bool = False,
) -> tuple[list[dict], dict]:
    """Stream one AutoFA .tar.zst archive into structured rollout dicts."""
    model = fallback_model
    benchmark = "livecodebench/v6_2408_2505/cascade"
    raw_rows: list[dict] = []
    total_rollouts = 0
    failed_rollouts = 0

    with archive_path.open("rb") as raw_fh:
        dctx = zstandard.ZstdDecompressor()
        with dctx.stream_reader(raw_fh) as reader:
            with tarfile.open(fileobj=reader, mode="r|") as tar:
                for member in tar:
                    if member.name.endswith("run_config.yml"):
                        ef = tar.extractfile(member)
                        if ef is not None:
                            model, benchmark = _parse_run_config(
                                ef.read().decode("utf-8", errors="replace"),
                                fallback_model,
                            )
                    elif member.name.endswith("evaluator_rollouts.jsonl"):
                        ef = tar.extractfile(member)
                        if ef is None:
                            continue
                        for line in ef:
                            if not line.strip():
                                continue
                            row = json.loads(line)
                            total_rollouts += 1
                            reward = float(row.get("reward", 0.0) or 0.0)
                            is_failed = reward <= 0.0
                            if is_failed:
                                failed_rollouts += 1
                            if include_passed or is_failed:
                                raw_rows.append(row)

    formatted: list[dict] = []
    for row in raw_rows:
        task_id = str(row.get("_ng_task_index", ""))
        repeat = int(row.get("_ng_rollout_index", 0))
        reward = float(row.get("reward", 0.0) or 0.0)
        difficulty = str(row.get("difficulty") or "")
        resp = row.get("response") or {}
        status = str(resp.get("status") or "unknown")
        incomplete = resp.get("incomplete_details") or {}
        incomplete_reason = str(incomplete.get("reason") or "") if isinstance(incomplete, dict) else ""

        usage = resp.get("usage") or {}
        perf = row.get("ng_perf") or {}
        input_tokens = int(usage.get("input_tokens") or perf.get("prompt_tokens") or 0)
        output_tokens = int(usage.get("output_tokens") or perf.get("completion_tokens") or 0)
        out_details = usage.get("output_tokens_details") or {}
        reasoning_tokens = int(
            out_details.get("reasoning_tokens") or perf.get("reasoning_tokens") or 0
        )

        results = row.get("result") or []
        tests_total = len(results)
        tests_passed = sum(1 for item in results if item is True)

        metadata = row.get("metadata") or {}
        error_code = "" if metadata.get("error_code") is None else str(metadata["error_code"])
        error_message = str(metadata.get("error_message") or "")

        problem = _cut_middle(_extract_user_prompt(row), PROBLEM_STORAGE_CHARS)
        reasoning, final_response = _extract_reasoning_and_message(row)
        reasoning_chars = len(reasoning)
        reasoning_code_blocks = reasoning.count("```") // 2
        reasoning_ready_cues = len(READY_CUE_RE.findall(reasoning))
        tail_words = reasoning[-2000:].split()
        reasoning_tail_unique_ratio = (
            round(len(set(tail_words)) / len(tail_words), 2) if tail_words else 0.0
        )
        reasoning_head = reasoning[:REASONING_HEAD_CHARS]
        if reasoning_chars > REASONING_HEAD_CHARS + REASONING_TAIL_CHARS:
            mid_start = max(
                REASONING_HEAD_CHARS,
                (reasoning_chars - REASONING_MID_CHARS) // 2,
            )
            reasoning_mid = reasoning[mid_start : mid_start + REASONING_MID_CHARS]
        else:
            reasoning_mid = ""
        reasoning_tail = (
            reasoning[-REASONING_TAIL_CHARS:]
            if reasoning_chars > REASONING_HEAD_CHARS
            else ""
        )
        reasoning_compact = (
            compact_reasoning(reasoning, REASONING_COMPACT_CHARS)
            if reward <= 0.0
            else ""
        )
        reasoning_long = (
            compact_reasoning(reasoning, REASONING_LONG_CHARS)
            if reward <= 0.0
            else ""
        )
        final_response_bounded = _cut_middle(final_response, RESPONSE_STORAGE_CHARS)
        grader_evidence = _format_grader_evidence(tests_passed, tests_total, metadata)

        formatted.append({
            "id": f"{model_key}:{task_id}:{repeat}",
            "model_key": model_key,
            "model": model,
            "benchmark": benchmark,
            "task_id": task_id,
            "repeat": repeat,
            "difficulty": difficulty,
            "reward": reward,
            "status": status,
            "incomplete_reason": incomplete_reason,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "reasoning_tokens": reasoning_tokens,
            "tests_passed": tests_passed,
            "tests_total": tests_total,
            "error_code": error_code,
            "error_message": error_message,
            "problem": problem,
            "reasoning_chars": reasoning_chars,
            "reasoning_code_blocks": reasoning_code_blocks,
            "reasoning_ready_cues": reasoning_ready_cues,
            "reasoning_tail_unique_ratio": reasoning_tail_unique_ratio,
            "reasoning_head": reasoning_head,
            "reasoning_mid": reasoning_mid,
            "reasoning_tail": reasoning_tail,
            "reasoning_compact": reasoning_compact,
            "reasoning_long": reasoning_long,
            "final_response": final_response_bounded,
            "grader_evidence": grader_evidence,
        })

    formatted.sort(
        key=lambda r: (int(r["task_id"]) if r["task_id"].isdigit() else r["task_id"], r["repeat"])
    )
    stats = {
        "model_key": model_key,
        "model": model,
        "benchmark": benchmark,
        "total_rollouts": total_rollouts,
        "failed_rollouts": failed_rollouts,
        "written_rows": len(formatted),
    }
    return formatted, stats


def extract_autofa_reference(report_html_path: Path, model_key: str) -> list[dict]:
    """Parse AutoFA's bundled offline HTML report for per-rollout taxonomy labels."""
    html = report_html_path.read_text(encoding="utf-8")
    match = re.search(
        r'<script[^>]*id="report-data"[^>]*>(.*?)</script>',
        html,
        re.DOTALL,
    )
    if match is None:
        raise ValueError(f"Could not find embedded report-data JSON in {report_html_path}")
    payload = json.loads(match.group(1))
    rows: list[dict] = []
    for item in payload.get("rollouts", []):
        task_id = str(item.get("task_id", ""))
        repeat = int(item.get("repeat", 0))
        code = item.get("selected_code")
        if not code:
            code = str(item.get("localization_status") or "no_supported_failure")
        rows.append({
            "id": f"{model_key}:{task_id}:{repeat}",
            "model_key": model_key,
            "model": str(item.get("evaluated_model") or ""),
            "task_id": task_id,
            "repeat": repeat,
            "autofa_code": str(code),
            "autofa_leaf_id": str(item.get("selected_leaf_id") or ""),
            "autofa_display_mode": str(item.get("display_mode") or ""),
            "autofa_fault_side": str(item.get("fault_side") or ""),
            "autofa_localization_status": str(item.get("localization_status") or ""),
            "autofa_decision": str(item.get("decision") or ""),
            "autofa_judge": str(item.get("judge_name") or ""),
        })
    return rows


def build_discovery_splits(rows: list[dict], *, seed: int = 42) -> dict[str, list[str]]:
    """Build deterministic stratified splits for bottom-up induction (45) and dev panel (240)."""
    rng = random.Random(seed)
    by_bucket: dict[tuple[str, bool], list[str]] = collections.defaultdict(list)
    for row in rows:
        by_bucket[(row["model_key"], row["reward"] <= 0.0)].append(row["id"])

    induction_ids: list[str] = []
    panel_ids: list[str] = []
    for model_key in sorted({row["model_key"] for row in rows}):
        fails = sorted(by_bucket[(model_key, True)])
        passes = sorted(by_bucket[(model_key, False)])
        rng.shuffle(fails)
        rng.shuffle(passes)
        induction_ids.extend(fails[:15])
        panel_ids.extend(fails[:40])
        panel_ids.extend(passes[:40])

    return {
        "induction_ids": sorted(induction_ids),
        "panel_ids": sorted(panel_ids),
    }


def download_and_prepare(
    *,
    data_dir: Path = DEFAULT_DATA_DIR,
    models: list[str] | None = None,
    include_passed: bool = False,
    include_reports: bool = True,
    force_download: bool = False,
) -> dict:
    """Download AutoFA LiveCodeBench archives (and reports) and build Parquet tables."""
    selected = models or list(MODEL_ARCHIVE_FILES.keys())
    unknown = [m for m in selected if m not in MODEL_ARCHIVE_FILES]
    if unknown:
        raise ValueError(
            f"Unknown model key(s): {unknown}. Valid choices: {list(MODEL_ARCHIVE_FILES)}"
        )

    raw_dir = data_dir / "raw"
    all_rows_with_passes: list[dict] = []
    all_references: list[dict] = []
    per_model_stats: list[dict] = []

    for key in selected:
        info = MODEL_ARCHIVE_FILES[key]
        archive_url = f"{RAW_BASE}/{info['archive']}"
        archive_path = _download_file(
            archive_url, raw_dir / f"{key}.tar.zst", force=force_download
        )
        rows, stats = load_rollouts_from_archive(
            archive_path,
            key,
            info["fallback_model"],
            include_passed=True,
        )
        all_rows_with_passes.extend(rows)
        per_model_stats.append(stats)

        if include_reports:
            report_url = f"{RAW_BASE}/{info['report']}"
            report_path = _download_file(
                report_url, raw_dir / f"{key}.html", force=force_download
            )
            all_references.extend(extract_autofa_reference(report_path, key))

    data_dir.mkdir(parents=True, exist_ok=True)
    selected_rollouts = (
        all_rows_with_passes
        if include_passed
        else [row for row in all_rows_with_passes if row["reward"] <= 0.0]
    )
    rollouts_path = data_dir / "rollouts.parquet"
    rollouts_table = pa.Table.from_pylist(selected_rollouts, schema=ROLLOUTS_SCHEMA)
    pq.write_table(rollouts_table, rollouts_path)

    all_rollouts_path = data_dir / "all_rollouts.parquet"
    all_rollouts_table = pa.Table.from_pylist(all_rows_with_passes, schema=ROLLOUTS_SCHEMA)
    pq.write_table(all_rollouts_table, all_rollouts_path)

    splits = build_discovery_splits(all_rows_with_passes)
    (data_dir / "discovery_splits.json").write_text(
        json.dumps(splits, indent=2) + "\n", encoding="utf-8"
    )

    reference_path = data_dir / "autofa_reference.parquet"
    if all_references:
        ref_table = pa.Table.from_pylist(all_references, schema=REFERENCE_SCHEMA)
        pq.write_table(ref_table, reference_path)

    summary = {
        "schema_version": 7,
        "source_repo": AUTOFA_REPO,
        "source_revision": AUTOFA_REVISION,
        "include_passed": include_passed,
        "rollouts_parquet": str(rollouts_path),
        "all_rollouts_parquet": str(all_rollouts_path),
        "reference_parquet": str(reference_path) if all_references else None,
        "total_rows": rollouts_table.num_rows,
        "all_rows": all_rollouts_table.num_rows,
        "reference_rows": len(all_references),
        "induction_sample_size": len(splits["induction_ids"]),
        "dev_panel_size": len(splits["panel_ids"]),
        "models": per_model_stats,
    }
    (data_dir / "dataset_summary.json").write_text(
        json.dumps(summary, indent=2) + "\n", encoding="utf-8"
    )
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help="Directory for downloaded raw archives and prepared Parquet files.",
    )
    parser.add_argument(
        "--models",
        nargs="+",
        choices=list(MODEL_ARCHIVE_FILES.keys()),
        default=list(MODEL_ARCHIVE_FILES.keys()),
        help="Subset of AutoFA bundled models to download (default: all three).",
    )
    parser.add_argument(
        "--include-passed",
        action="store_true",
        help="Include passing rollouts (reward > 0) in rollouts.parquet as well.",
    )
    parser.add_argument(
        "--skip-reports",
        action="store_true",
        help="Skip downloading AutoFA's bundled HTML reports for comparison.",
    )
    parser.add_argument(
        "--force-download",
        action="store_true",
        help="Re-download raw archives and reports even if already cached locally.",
    )
    args = parser.parse_args()

    summary = download_and_prepare(
        data_dir=args.data_dir,
        models=args.models,
        include_passed=args.include_passed,
        include_reports=not args.skip_reports,
        force_download=args.force_download,
    )
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
