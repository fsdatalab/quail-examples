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
RESPONSE_STORAGE_CHARS = 8_000
GRADER_FIELD_CHARS = 1_200

READY_CUE_RE = re.compile(
    r"(?i)\b(final answer|final solution|let me finalize|write the final|ready to write|DONE\.)"
)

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
        "schema_version": 5,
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
