"""Run NVIDIA AutoFA-style failure tagging in Quail SQL on Modal.

Usage:
    # Quick smoke test (15 failed rollouts: 5 per model) with Qwen4-35B-A3B FP8 on H100
    modal run run.py --limit 15

    # Full run across all 581 failed rollouts on H100
    modal run run.py

    # CPU-only plan validation (requires local data via `python download_data.py`)
    python run.py --explain-only --limit 15

Downloads NVIDIA AutoFA's bundled LiveCodeBench rollouts and reference HTML
reports into a cached Modal volume, builds the bounded `failed_traces` SQL view,
runs the Quail SQL queries on GPU, compares against AutoFA's bundled reports,
and writes outputs locally to `outputs/`:

  - outputs/labels.csv                 (per-rollout failure_mode, evidence, spans, suspected_gaming)
  - outputs/breakdown_by_model.csv     (GROUP BY failure-mode breakdown per model)
  - outputs/comparison_vs_autofa.json  (agreement against AutoFA's bundled HTML reports)
  - outputs/metrics.json               (Quail wall_s, boot_s, token counts, GPU cost)
  - outputs/plan.txt                   (DataFusion + Quail estimated query plan)
  - outputs/measured_plan.txt          (measured execution plan from result.explain())
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from pathlib import Path

REMOTE_EXAMPLE_DIR = "/root/example"
_SCRIPT_DIR = Path(__file__).resolve().parent
EXAMPLE_DIR = (
    Path(REMOTE_EXAMPLE_DIR)
    if not (_SCRIPT_DIR / "queries").exists() and Path(REMOTE_EXAMPLE_DIR).exists()
    else _SCRIPT_DIR
)
if str(EXAMPLE_DIR) not in sys.path:
    sys.path.insert(0, str(EXAMPLE_DIR))

from compare_reports import compare_labels

try:
    import modal
except ModuleNotFoundError:  # Allows CPU `--explain-only` without Modal installed.
    modal = None  # type: ignore[assignment]

DEFAULT_DATA_DIR = EXAMPLE_DIR / "data"
DEFAULT_OUTPUT_DIR = EXAMPLE_DIR / "outputs"
QUERIES_DIR = EXAMPLE_DIR / "queries"

DEFAULT_MODEL = "qwen4-35b-a3b-fp8"
DEFAULT_DEVICE = "h100-sxm"
DATA_SCHEMA_VERSION = 7

# Matches Quail's documented Modal image base and kernel/HF cache conventions
# (see fsdatalab/quail: quail/deploy/images.py).
CUDA_BASE = "nvidia/cuda:13.0.1-devel-ubuntu24.04"
UV_VERSION = "0.12.13"
CACHE_ENV = {
    "QUAIL_CACHE_DIR": "/root/.cache/kernels",
    "FLASHINFER_WORKSPACE_BASE": "/root/.cache/kernels",
    "VLLM_CACHE_ROOT": "/root/.cache/kernels/vllm",
    "VLLM_LOGGING_LEVEL": "WARNING",
    "VLLM_USE_FLASHINFER_SAMPLER": "0",
    "PYTORCH_CUDA_ALLOC_CONF": "expandable_segments:True",
    "HF_HUB_ENABLE_HF_TRANSFER": "1",
    "DG_CACHE_DIR": "/root/.cache/kernels/deep_gemm",
    "DG_JIT_CACHE_DIR": "/root/.cache/kernels/deep_gemm",
    "TRITON_CACHE_DIR": "/root/.cache/kernels/triton",
    "TORCHINDUCTOR_CACHE_DIR": "/root/.cache/kernels/torchinductor",
    "CUDA_CACHE_PATH": "/root/.cache/kernels/cuda",
    "CUDA_CACHE_MAXSIZE": "4294967296",
    "FLASH_ATTENTION_CUTE_DSL_CACHE_ENABLED": "1",
    "FLASH_ATTENTION_CUTE_DSL_CACHE_DIR": "/root/.cache/kernels/flash_attention_cute",
}

DEVICE_TO_MODAL_GPU = {
    "h100-sxm": "H100!",
    "b200": "B200",
    "l40s": "L40S",
}

ARTIFACT_FILES = (
    "labels.csv",
    "pass1_labels.csv",
    "pass2_labels.csv",
    "breakdown_by_model.csv",
    "comparison_vs_autofa.json",
    "induced_hypotheses.csv",
    "detector_scores.csv",
    "detector_summary.csv",
    "detector_by_model.csv",
    "custom_result.csv",
    "metrics.json",
    "plan.txt",
    "measured_plan.txt",
)

BREAKDOWN_OVER_TAGGED_SQL = """
WITH counts AS (
    SELECT
        model_key,
        model,
        failure_mode,
        COUNT(*) AS failures,
        SUM(CASE WHEN suspected_gaming THEN 1 ELSE 0 END) AS gaming_flagged
    FROM tagged_rollouts
    GROUP BY model_key, model, failure_mode
)
SELECT
    model_key AS model_key,
    model AS model,
    failure_mode AS failure_mode,
    failures AS failures,
    ROUND(100.0 * failures / SUM(failures) OVER (PARTITION BY model_key), 1) AS pct_of_model_failures,
    gaming_flagged AS gaming_flagged
FROM counts
ORDER BY model_key, failures DESC, failure_mode
"""


def _strip_table_qualifiers(table):
    """Drop table-alias prefixes (e.g. 'counts.model_key' -> 'model_key') from Arrow columns."""
    renamed = [name.rsplit(".", 1)[-1] for name in table.column_names]
    if len(set(renamed)) == len(renamed):
        return table.rename_columns(renamed)
    return table


def load_rollouts_table(
    parquet_path: Path,
    *,
    models: list[str] | None = None,
    limit: int | None = None,
    rollout_ids: list[str] | None = None,
):
    """Load rollouts.parquet, optionally filtering models, IDs, and applying a balanced limit."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pq.read_table(parquet_path)
    rows = table.to_pylist()
    if models:
        allowed = set(models)
        rows = [row for row in rows if row["model_key"] in allowed]
    if rollout_ids is not None:
        wanted = set(rollout_ids)
        rows = [row for row in rows if row["id"] in wanted]
    if limit is not None and limit > 0 and len(rows) > limit:
        # Take a deterministic round-robin slice across models so small smoke
        # runs (e.g. --limit 15) exercise every model in the table.
        by_model: dict[str, list[dict]] = {}
        for row in rows:
            by_model.setdefault(row["model_key"], []).append(row)
        picked: list[dict] = []
        keys = sorted(by_model)
        idx = 0
        while len(picked) < limit:
            added = False
            for key in keys:
                if idx < len(by_model[key]) and len(picked) < limit:
                    picked.append(by_model[key][idx])
                    added = True
            if not added:
                break
            idx += 1
        rows = picked
    return pa.Table.from_pylist(rows, schema=table.schema)


def _strip_sql_comments(sql: str) -> str:
    lines = [line for line in sql.splitlines() if not line.lstrip().startswith("--")]
    return "\n".join(lines).strip().rstrip(";")


def _write_csv(table, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = table.to_pylist()
    fieldnames = list(table.column_names)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def _format_markdown_table(rows: list[dict], columns: list[str]) -> str:
    if not rows:
        return "(no rows)"
    header = "| " + " | ".join(columns) + " |"
    sep = "| " + " | ".join("---" for _ in columns) + " |"
    body = [
        "| " + " | ".join(str(row.get(col, "")) for col in columns) + " |"
        for row in rows
    ]
    return "\n".join([header, sep, *body])


def _write_dicts_csv(rows: list[dict], fieldnames: list[str], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def _summarize_detectors(rows: list[dict]) -> tuple[list[dict], list[dict]]:
    """Compute coverage, pass FP rate, failure precision, and lift for every det_* column."""
    if not rows:
        return [], []
    det_cols = [k for k in rows[0].keys() if k.startswith("det_")]
    if not det_cols:
        return [], []

    def _stats(subset: list[dict], col: str | None) -> dict:
        total = len(subset)
        n_fail = sum(1 for r in subset if bool(r.get("failed")))
        n_pass = total - n_fail
        base_rate = n_fail / total if total else 0.0
        if col is None:
            matched = [r for r in subset if any(bool(r.get(c)) for c in det_cols)]
        else:
            matched = [r for r in subset if bool(r.get(col))]
        m_total = len(matched)
        m_fail = sum(1 for r in matched if bool(r.get("failed")))
        m_pass = m_total - m_fail
        cov = (100.0 * m_fail / n_fail) if n_fail else 0.0
        fp_rate = (100.0 * m_pass / n_pass) if n_pass else 0.0
        prec = (100.0 * m_fail / m_total) if m_total else 0.0
        lift = (m_fail / m_total / base_rate) if (m_total and base_rate > 0) else 0.0
        return {
            "detector": "ANY_DETECTOR" if col is None else col,
            "matches": m_total,
            "fail_matches": m_fail,
            "pass_matches": m_pass,
            "failure_coverage_pct": round(cov, 1),
            "pass_fp_rate_pct": round(fp_rate, 1),
            "failure_precision_pct": round(prec, 1),
            "lift": round(lift, 2),
        }

    overall = [_stats(rows, col) for col in det_cols] + [_stats(rows, None)]
    by_model: list[dict] = []
    for mk in sorted({str(r.get("model_key", "")) for r in rows}):
        sub = [r for r in rows if str(r.get("model_key", "")) == mk]
        for col in [*det_cols, None]:
            entry = _stats(sub, col)
            by_model.append({"model_key": mk, **entry})
    return overall, by_model


def inspect_rollouts(data_dir: Path, ids: list[str]) -> None:
    """Print readable trace excerpts and grader outcomes for specific rollout IDs (CPU only)."""
    import pyarrow.parquet as pq

    parquet_path = data_dir / "all_rollouts.parquet"
    if not parquet_path.exists():
        parquet_path = data_dir / "rollouts.parquet"
    rows = {r["id"]: r for r in pq.read_table(parquet_path).to_pylist()}
    for rid in ids:
        r = rows.get(rid)
        if r is None:
            print(f"\n=== {rid}: NOT FOUND ===")
            continue
        outcome = "FAIL" if r["reward"] <= 0 else "PASS"
        print(
            f"\n=== {rid} ({r['model_key']}) | {outcome} (reward={r['reward']}) "
            f"| status={r['status']} inc={r['incomplete_reason']!r} "
            f"| tests={r['tests_passed']}/{r['tests_total']} "
            f"| drafts={r['reasoning_code_blocks']} ready={r['reasoning_ready_cues']} "
            f"uniq={r['reasoning_tail_unique_ratio']} ==="
        )
        print(f"[GRADER] {r['grader_evidence'].replace(chr(10), ' | ')[:320]}")
        print(f"[PROBLEM] {r['problem'][:320].replace(chr(10), ' ')}")
        if r["reasoning_tail"]:
            print(f"[REASONING TAIL] {r['reasoning_tail'][-500:].replace(chr(10), ' ')}")
        elif r["reasoning_head"]:
            print(f"[REASONING HEAD] {r['reasoning_head'][-500:].replace(chr(10), ' ')}")
        if r["final_response"]:
            print(f"[FINAL RESPONSE] {r['final_response'][:600].replace(chr(10), ' ')}")


def _clean_report(raw_report: dict | None) -> dict:
    raw = dict(raw_report) if raw_report else {}
    drop_keys = ("executed_plan", "memory_trace", "memory_workers")
    report: dict = {}
    for k, v in raw.items():
        if k in drop_keys:
            continue
        if k == "regions" and isinstance(v, list):
            report[k] = [
                {rk: rv for rk, rv in reg.items() if rk not in drop_keys}
                if isinstance(reg, dict)
                else reg
                for reg in v
            ]
        else:
            report[k] = v
    return report


def _report_totals(report: dict) -> dict:
    regions = report.get("regions") if isinstance(report, dict) else None
    if isinstance(regions, list) and regions:
        wall_s = sum(float(r.get("wall_s") or 0.0) for r in regions if isinstance(r, dict))
        boot_s = sum(float(r.get("boot_s") or 0.0) for r in regions if isinstance(r, dict))
        fresh_tokens = sum(int(r.get("fresh_tokens") or 0) for r in regions if isinstance(r, dict))
        usd = sum(float(r.get("usd_per_query") or 0.0) for r in regions if isinstance(r, dict))
        return {
            "wall_s": round(wall_s, 3),
            "boot_s": round(boot_s, 3),
            "fresh_tokens": fresh_tokens,
            "usd_per_query": round(usd, 6),
        }
    return {
        "wall_s": round(float(report.get("wall_s") or 0.0), 3),
        "boot_s": round(float(report.get("boot_s") or 0.0), 3),
        "fresh_tokens": int(report.get("fresh_tokens") or 0),
        "usd_per_query": round(float(report.get("usd_per_query") or 0.0), 6),
    }


ESCALATION_AI_IF_SQL = """    ,
    AI.IF(
        PROMPT(
            'Was [MODEL REASONING] shortened or collapsed too much to name the failure cause with verbatim evidence? Answer TRUE only when collapsed drafts or shortened middle steps hide the actual mistake or stall and reading more of the reasoning or code is needed; answer FALSE when the visible text already proves the cause or when only hidden test inputs are missing. {0}',
            s.trace_text
        ),
        {'selectivity': 0.2}
    ) AS needs_escalation"""


def run_pipeline(
    *,
    data_dir: Path = DEFAULT_DATA_DIR,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    model: str = DEFAULT_MODEL,
    device: str = DEFAULT_DEVICE,
    gpus: int = 1,
    models: list[str] | None = None,
    limit: int | None = None,
    rollout_ids: list[str] | None = None,
    query_mode: str = "tag",
    escalation_trigger: str = "either",
    custom_sql: str | None = None,
    custom_sql_name: str = "custom.sql",
    explain_only: bool = False,
) -> dict:
    """Execute Quail SQL over prepared rollouts and write outputs to `output_dir`."""
    import pyarrow.parquet as pq
    import quail

    uses_all_rollouts = query_mode in ("discover-panel", "discover") or (
        query_mode == "sql" and custom_sql is not None and "behavior_traces" in custom_sql
    )
    splits_path = data_dir / "discovery_splits.json"
    effective_ids = rollout_ids
    if effective_ids is None and splits_path.exists():
        splits = json.loads(splits_path.read_text(encoding="utf-8"))
        if query_mode == "induce":
            effective_ids = splits.get("induction_ids")
        elif query_mode == "discover-panel":
            effective_ids = splits.get("panel_ids")

    parquet_path = (
        data_dir / "all_rollouts.parquet"
        if uses_all_rollouts
        else data_dir / "rollouts.parquet"
    )
    if not parquet_path.exists():
        raise FileNotFoundError(
            f"{parquet_path} not found. Run `python download_data.py` first."
        )

    rollouts = load_rollouts_table(
        parquet_path, models=models, limit=limit, rollout_ids=effective_ids
    )
    if query_mode in ("tag-compact", "tag-escalate"):
        failed_view_sql = _strip_sql_comments(
            (QUERIES_DIR / "failed_traces_compact_view.sql").read_text(encoding="utf-8")
        ).replace("CREATE VIEW failed_traces_compact AS", "CREATE VIEW failed_traces AS", 1)
    else:
        failed_view_sql = _strip_sql_comments(
            (QUERIES_DIR / "failed_traces_view.sql").read_text(encoding="utf-8")
        )
    behavior_view_path = QUERIES_DIR / "behavior_traces_view.sql"
    behavior_view_sql = (
        _strip_sql_comments(behavior_view_path.read_text(encoding="utf-8"))
        if behavior_view_path.exists()
        else None
    )

    if custom_sql is not None:
        sql = _strip_sql_comments(custom_sql)
        sql_name = custom_sql_name
    elif query_mode == "tag":
        sql_file = QUERIES_DIR / "tag_failures.sql"
        sql = _strip_sql_comments(sql_file.read_text(encoding="utf-8"))
        sql_name = sql_file.name
    elif query_mode == "tag-compact":
        sql_file = QUERIES_DIR / "tag_failures.sql"
        sql = _strip_sql_comments(sql_file.read_text(encoding="utf-8")).replace(
            "Compare [SUBMITTED CODE] with what [MODEL REASONING] concluded. Does the code fail to implement the conclusion of the reasoning?",
            "Compare [SUBMITTED CODE] with the final conclusion at the end of [MODEL REASONING] (ignore earlier discarded drafts or shortened middle steps). Does the code fail to implement the final conclusion?",
            1,
        )
        sql_name = f"{sql_file.name} (compact)"
    elif query_mode == "tag-escalate":
        sql_file = QUERIES_DIR / "tag_failures.sql"
        base_sql = _strip_sql_comments(sql_file.read_text(encoding="utf-8")).replace(
            "Compare [SUBMITTED CODE] with what [MODEL REASONING] concluded. Does the code fail to implement the conclusion of the reasoning?",
            "Compare [SUBMITTED CODE] with the final conclusion at the end of [MODEL REASONING] (ignore earlier discarded drafts or shortened middle steps). Does the code fail to implement the final conclusion?",
            1,
        )
        if escalation_trigger in ("ai_if", "either"):
            anchor = ") AS suspected_gaming\nFROM stage2 s"
            if anchor not in base_sql:
                raise RuntimeError("Could not find suspected_gaming anchor in tag_failures.sql")
            sql = base_sql.replace(
                anchor,
                f") AS suspected_gaming{ESCALATION_AI_IF_SQL}\nFROM stage2 s",
                1,
            )
        else:
            sql = base_sql
        sql_name = f"{sql_file.name} (two-pass:{escalation_trigger})"
    elif query_mode == "breakdown":
        sql_file = QUERIES_DIR / "breakdown_by_model.sql"
        sql = _strip_sql_comments(sql_file.read_text(encoding="utf-8"))
        sql_name = sql_file.name
    elif query_mode == "induce":
        sql_file = QUERIES_DIR / "discover_induce.sql"
        sql = _strip_sql_comments(sql_file.read_text(encoding="utf-8"))
        sql_name = sql_file.name
    elif query_mode in ("discover-panel", "discover"):
        sql_file = QUERIES_DIR / "discover_detectors.sql"
        sql = _strip_sql_comments(sql_file.read_text(encoding="utf-8"))
        sql_name = sql_file.name
    else:
        raise ValueError(f"Unknown query_mode: {query_mode!r}")

    output_dir.mkdir(parents=True, exist_ok=True)
    config = quail.EngineConfig(model=model, device=device, gpus=gpus)
    started = time.perf_counter()

    with quail.Session(config=config) as session:
        if uses_all_rollouts:
            session.register(
                "all_rollouts",
                quail.DocumentProvider.from_table(rollouts, id_col="id"),
            )
            session.register(
                "rollouts",
                quail.DocumentProvider.from_table(rollouts, id_col="id"),
            )
            if behavior_view_sql:
                session.sql(behavior_view_sql).run()
            session.sql(failed_view_sql).run()
        else:
            session.register(
                "rollouts",
                quail.DocumentProvider.from_table(rollouts, id_col="id"),
            )
            session.sql(failed_view_sql).run()

        query = session.sql(sql)
        plan_text = query.explain()
        (output_dir / "plan.txt").write_text(plan_text + "\n", encoding="utf-8")

        if explain_only:
            print(plan_text)
            return {
                "mode": "explain_only",
                "query_file": sql_name,
                "model": model,
                "device": device,
                "gpus": gpus,
                "input_rows": rollouts.num_rows,
                "plan_path": str(output_dir / "plan.txt"),
            }

        result = query.run()
        measured_plan = result.explain()
        (output_dir / "measured_plan.txt").write_text(
            measured_plan + "\n", encoding="utf-8"
        )
        primary_table = _strip_table_qualifiers(result.collect())
        report = _clean_report(result.report)
        pass1_report = None
        pass2_report = None
        escalated_count = 0

        if query_mode == "tag-escalate":
            import pyarrow as pa

            pass1_report = report
            _write_csv(primary_table, output_dir / "pass1_labels.csv")
            pass1_rows = primary_table.to_pylist()
            esc_ids: set[str] = set()
            for r in pass1_rows:
                need_ai = bool(r.get("needs_escalation"))
                is_abstain = r.get("failure_mode") == "no_supported_failure"
                if escalation_trigger == "ai_if" and need_ai:
                    esc_ids.add(r["id"])
                elif escalation_trigger == "abstain" and is_abstain:
                    esc_ids.add(r["id"])
                elif escalation_trigger == "either" and (need_ai or is_abstain):
                    esc_ids.add(r["id"])
            escalated_count = len(esc_ids)
            print(
                f"Pass 1 done ({len(pass1_rows)} rows); escalating {escalated_count} rows "
                f"(trigger={escalation_trigger})",
                flush=True,
            )

            pass2_by_id: dict[str, dict] = {}
            if esc_ids:
                esc_rollouts = [r for r in rollouts.to_pylist() if r["id"] in esc_ids]
                esc_table = pa.Table.from_pylist(esc_rollouts, schema=rollouts.schema)
                session.register(
                    "rollouts_escalated",
                    quail.DocumentProvider.from_table(esc_table, id_col="id"),
                )
                long_view_sql = _strip_sql_comments(
                    (QUERIES_DIR / "failed_traces_long_view.sql").read_text(encoding="utf-8")
                )
                session.sql(long_view_sql).run()
                pass2_sql = (
                    _strip_sql_comments(
                        (QUERIES_DIR / "tag_failures.sql").read_text(encoding="utf-8")
                    )
                    .replace("FROM failed_traces t", "FROM failed_traces_long t", 1)
                    .replace(
                        "Compare [SUBMITTED CODE] with what [MODEL REASONING] concluded. Does the code fail to implement the conclusion of the reasoning?",
                        "Compare [SUBMITTED CODE] with the final conclusion at the end of [MODEL REASONING] (ignore earlier discarded drafts or shortened middle steps). Does the code fail to implement the final conclusion?",
                        1,
                    )
                )
                res2 = session.sql(pass2_sql).run()
                pass2_table = _strip_table_qualifiers(res2.collect())
                pass2_report = _clean_report(res2.report)
                _write_csv(pass2_table, output_dir / "pass2_labels.csv")
                pass2_by_id = {r["id"]: r for r in pass2_table.to_pylist()}

            merged_rows: list[dict] = []
            for r1 in pass1_rows:
                rid = r1["id"]
                if rid in pass2_by_id:
                    row_out = dict(pass2_by_id[rid])
                    row_out["escalated"] = True
                    row_out["pass1_failure_mode"] = r1["failure_mode"]
                    if "needs_escalation" in r1:
                        row_out["needs_escalation"] = bool(r1["needs_escalation"])
                else:
                    row_out = dict(r1)
                    row_out["escalated"] = False
                    row_out["pass1_failure_mode"] = r1["failure_mode"]
                merged_rows.append(row_out)

            primary_table = pa.Table.from_pylist(merged_rows)
            p1_tot = _report_totals(pass1_report)
            p2_tot = _report_totals(pass2_report) if pass2_report else {"wall_s": 0.0, "boot_s": 0.0, "fresh_tokens": 0, "usd_per_query": 0.0}
            report = {
                "wall_s": round(p1_tot["wall_s"] + p2_tot["wall_s"], 3),
                "boot_s": round(p1_tot["boot_s"] + p2_tot["boot_s"], 3),
                "fresh_tokens": p1_tot["fresh_tokens"] + p2_tot["fresh_tokens"],
                "usd_per_query": round(p1_tot["usd_per_query"] + p2_tot["usd_per_query"], 6),
                "pass1": p1_tot,
                "pass2": p2_tot,
                "escalated_count": escalated_count,
                "escalation_trigger": escalation_trigger,
                "pass1_report": pass1_report,
                "pass2_report": pass2_report,
            }

        elapsed_s = time.perf_counter() - started

        breakdown_table = None
        detector_summary: list[dict] = []
        detector_by_model: list[dict] = []
        if query_mode in ("tag", "tag-compact", "tag-escalate"):
            _write_csv(primary_table, output_dir / "labels.csv")
            session.register(
                "tagged_rollouts",
                quail.DocumentProvider.from_table(primary_table, id_col="id"),
            )
            breakdown_table = _strip_table_qualifiers(
                session.sql(BREAKDOWN_OVER_TAGGED_SQL).collect()
            )
            _write_csv(breakdown_table, output_dir / "breakdown_by_model.csv")
        elif query_mode == "breakdown":
            breakdown_table = primary_table
            _write_csv(breakdown_table, output_dir / "breakdown_by_model.csv")
        elif query_mode == "induce":
            _write_csv(primary_table, output_dir / "induced_hypotheses.csv")
        elif query_mode in ("discover-panel", "discover"):
            _write_csv(primary_table, output_dir / "detector_scores.csv")
            detector_summary, detector_by_model = _summarize_detectors(
                primary_table.to_pylist()
            )
            if detector_summary:
                _write_dicts_csv(
                    detector_summary,
                    list(detector_summary[0].keys()),
                    output_dir / "detector_summary.csv",
                )
            if detector_by_model:
                _write_dicts_csv(
                    detector_by_model,
                    list(detector_by_model[0].keys()),
                    output_dir / "detector_by_model.csv",
                )
        else:
            _write_csv(primary_table, output_dir / "custom_result.csv")
            detector_summary, detector_by_model = _summarize_detectors(
                primary_table.to_pylist()
            )
            if detector_summary:
                _write_dicts_csv(
                    detector_summary,
                    list(detector_summary[0].keys()),
                    output_dir / "detector_summary.csv",
                )

    comparison = None
    ref_path = data_dir / "autofa_reference.parquet"
    if query_mode in ("tag", "tag-compact", "tag-escalate") and ref_path.exists():
        ref_rows = pq.read_table(ref_path).to_pylist()
        comparison = compare_labels(primary_table.to_pylist(), ref_rows)
        (output_dir / "comparison_vs_autofa.json").write_text(
            json.dumps(comparison, indent=2) + "\n", encoding="utf-8"
        )

    metrics = {
        "query_mode": query_mode,
        "query_file": sql_name,
        "quail_model": model,
        "device": device,
        "gpus": gpus,
        "input_rows": rollouts.num_rows,
        "output_rows": primary_table.num_rows,
        "total_wall_s": round(elapsed_s, 3),
        "quail_report": report,
        "comparison_summary": (
            comparison.get("overall") if isinstance(comparison, dict) else None
        ),
        "detector_summary": detector_summary or None,
    }
    (output_dir / "metrics.json").write_text(
        json.dumps(metrics, indent=2, default=str) + "\n", encoding="utf-8"
    )

    if breakdown_table is not None:
        print("\n=== Failure-Mode Breakdown by Model ===")
        print(
            _format_markdown_table(
                breakdown_table.to_pylist(),
                ["model_key", "failure_mode", "failures", "pct_of_model_failures", "gaming_flagged"],
            )
        )
    elif detector_summary:
        print("\n=== Bottom-Up Detector Validation Summary (Leak-Free) ===")
        print(
            _format_markdown_table(
                detector_summary,
                [
                    "detector",
                    "matches",
                    "fail_matches",
                    "pass_matches",
                    "failure_coverage_pct",
                    "pass_fp_rate_pct",
                    "failure_precision_pct",
                    "lift",
                ],
            )
        )
    print(f"\nWrote outputs to {output_dir}")
    if "wall_s" in report:
        usd = report.get("usd_per_query")
        cost_str = f", est. GPU cost: ${usd:.4f}" if isinstance(usd, (int, float)) else ""
        print(
            f"Quail AI execution: {report['wall_s']:.2f} s "
            f"(boot: {report.get('boot_s', 0.0):.1f} s, "
            f"fresh tokens: {report.get('fresh_tokens', 'n/a')}, "
            f"cached tokens: {report.get('cached_tokens', 'n/a')}{cost_str})"
        )
    elif isinstance(report.get("regions"), list) and report["regions"]:
        regs = [reg for reg in report["regions"] if isinstance(reg, dict)]
        wall_s = sum(float(reg.get("wall_s", 0.0)) for reg in regs)
        boot_s = sum(float(reg.get("boot_s", 0.0)) for reg in regs)
        fresh = sum(int(reg.get("fresh_tokens", 0)) for reg in regs)
        usd = sum(float(reg.get("usd_per_query", 0.0)) for reg in regs)
        print(
            f"Quail AI execution ({len(regs)} regions): {wall_s:.2f} s "
            f"(boot: {boot_s:.1f} s, fresh tokens: {fresh}, est. GPU cost: ${usd:.4f})"
        )
    if comparison and comparison.get("matched_rollouts"):
        overall = comparison["overall"]
        print(
            f"Agreement vs AutoFA reports ({comparison['matched_rollouts']} rollouts): "
            f"exact={overall['exact_code_agreement']:.1%}, "
            f"fault_bucket={overall['fault_bucket_agreement']:.1%}"
        )
    return metrics


def _ignore_local_artifacts(path: Path) -> bool:
    parts = set(path.parts)
    return bool(parts & {"data", "outputs", "results", "__pycache__", ".venv", ".pytest_cache"})


if modal is not None:
    app = modal.App("quail-example-autofa-failure-tagging")

    # Reuse Quail's standard HF and kernel cache volumes so weights and compiled
    # DeepGEMM/FlashInfer kernels persist across runs.
    hf_cache = modal.Volume.from_name("quail-hf-cache", create_if_missing=True)
    kernel_cache = modal.Volume.from_name("quail-kernel-cache", create_if_missing=True)
    data_cache = modal.Volume.from_name("quail-examples-autofa-data", create_if_missing=True)

    # Overlay fsdatalab/quail main (with its matching prebuilt _quail_native wheel)
    # on top of quail-engine>=0.2.0 so Modal gets Qwen4 support (#356, #361) and
    # the latest pipelining fixes without compiling Rust from scratch.
    _QUAIL_MAIN_REV = "d2e33619"
    _QUAIL_NATIVE_KEY = "4b66ba396a107a80"
    # Qwen4 needs the same dependency overrides as quail main's pyproject.toml.
    _OVERRIDES = ("flashinfer-python==0.7.6.post1", "nvidia-cutlass-dsl[cu13]==4.8.1")
    _INSTALL_QUAIL_MAIN = (
        "python -c '"
        "import io, shutil, sysconfig, tarfile, urllib.request, zipfile; "
        "from pathlib import Path; "
        "pure = Path(sysconfig.get_paths()[\"purelib\"]); "
        "plat = Path(sysconfig.get_paths()[\"platlib\"]); "
        f"src = urllib.request.urlopen(\"https://github.com/fsdatalab/quail/archive/{_QUAIL_MAIN_REV}.tar.gz\", timeout=60).read(); "
        "tf = tarfile.open(fileobj=io.BytesIO(src), mode=\"r:gz\"); "
        "root = tf.getnames()[0].split(\"/\", 1)[0]; "
        "shutil.rmtree(pure / \"quail\", ignore_errors=True); "
        "[(setattr(m, \"name\", m.name[len(root) + 1:]), tf.extract(m, pure)) for m in tf.getmembers() if m.name.startswith(root + \"/quail/\")]; "
        f"whl = urllib.request.urlopen(\"https://github.com/fsdatalab/quail/releases/download/native-wheels/quail_native-{_QUAIL_NATIVE_KEY}-linux-x86_64.whl\", timeout=60).read(); "
        "zf = zipfile.ZipFile(io.BytesIO(whl)); "
        "shutil.rmtree(plat / \"_quail_native\", ignore_errors=True); "
        "zf.extractall(plat, [n for n in zf.namelist() if n.startswith(\"_quail_native/\")]); "
        "import quail, _quail_native; "
        "print(\"Installed quail main + native\", len(_quail_native.LOGICAL_RULES))"
        "'"
    )

    gpu_image = (
        modal.Image.from_registry(CUDA_BASE, add_python="3.12")
        .entrypoint([])
        .apt_install("git")
        .env(CACHE_ENV)
        .run_commands("printf '%s\\n' " + " ".join(f"'{o}'" for o in _OVERRIDES) + " > /tmp/overrides.txt")
        .uv_pip_install(
            "quail-engine>=0.2.0",
            "zstandard>=0.23.0",
            *_OVERRIDES,
            uv_version=UV_VERSION,
            extra_options="--override /tmp/overrides.txt",
        )
        .run_commands(_INSTALL_QUAIL_MAIN)
        .add_local_dir(
            EXAMPLE_DIR,
            remote_path=REMOTE_EXAMPLE_DIR,
            ignore=_ignore_local_artifacts,
        )
    )

    @app.function(
        image=gpu_image,
        gpu="H100!",
        timeout=7_200,
        memory=65_536,
        volumes={
            "/root/.cache/huggingface": hf_cache,
            "/root/.cache/kernels": kernel_cache,
            "/vol/data": data_cache,
        },
    )
    def run_on_gpu(
        *,
        model: str = DEFAULT_MODEL,
        device: str = DEFAULT_DEVICE,
        gpus: int = 1,
        models: list[str] | None = None,
        limit: int | None = None,
        rollout_ids: list[str] | None = None,
        query_mode: str = "tag",
        escalation_trigger: str = "either",
        custom_sql: str | None = None,
        custom_sql_name: str = "custom.sql",
        force_download: bool = False,
    ) -> dict[str, object]:
        """Download AutoFA data into the cached volume, run Quail SQL, return artifacts."""
        if REMOTE_EXAMPLE_DIR not in sys.path:
            sys.path.insert(0, REMOTE_EXAMPLE_DIR)

        from download_data import download_and_prepare

        data_cache.reload()
        hf_cache.reload()
        kernel_cache.reload()

        data_dir = Path("/vol/data")
        rollouts_path = data_dir / "rollouts.parquet"
        all_rollouts_path = data_dir / "all_rollouts.parquet"
        summary_path = data_dir / "dataset_summary.json"
        needs_prepare = (
            force_download
            or not rollouts_path.exists()
            or not all_rollouts_path.exists()
        )
        if not needs_prepare and summary_path.exists():
            cached = json.loads(summary_path.read_text(encoding="utf-8"))
            if cached.get("schema_version") != DATA_SCHEMA_VERSION:
                needs_prepare = True

        if needs_prepare:
            print("Preparing AutoFA LiveCodeBench dataset in /vol/data ...", flush=True)
            download_and_prepare(
                data_dir=data_dir,
                models=None,
                include_passed=False,
                include_reports=True,
                force_download=force_download,
            )
            data_cache.commit()

        remote_out = Path("/tmp/autofa_outputs")
        metrics = run_pipeline(
            data_dir=data_dir,
            output_dir=remote_out,
            model=model,
            device=device,
            gpus=gpus,
            models=models,
            limit=limit,
            rollout_ids=rollout_ids,
            query_mode=query_mode,
            escalation_trigger=escalation_trigger,
            custom_sql=custom_sql,
            custom_sql_name=custom_sql_name,
        )

        hf_cache.commit()
        kernel_cache.commit()

        artifacts: dict[str, str] = {}
        for name in ARTIFACT_FILES:
            file_path = remote_out / name
            if file_path.exists():
                artifacts[name] = file_path.read_text(encoding="utf-8")

        return {"metrics": metrics, "artifacts": artifacts}

    @app.local_entrypoint()
    def main(
        model: str = DEFAULT_MODEL,
        device: str = DEFAULT_DEVICE,
        gpus: int = 1,
        models: str = "",
        limit: int = 0,
        ids_file: str = "",
        query: str = "tag",
        escalation_trigger: str = "either",
        sql_file: str = "",
        output_dir: str = "outputs",
        force_download: bool = False,
        explain_only: bool = False,
        data_dir: str = "data",
    ):
        """Run AutoFA top-down tagging or bottom-up discovery on Modal.

        Args:
            model: Quail model spec (default: qwen4-35b-a3b-fp8).
            device: Quail device spec (h100-sxm, b200, or l40s).
            gpus: Number of GPUs (1, 2, 4, or 8).
            models: Optional comma-separated subset of AutoFA models (e.g. "super,inkling").
            limit: Max rollouts to evaluate (0 = full table or split).
            ids_file: Optional JSON file containing a list of rollout IDs to evaluate.
            query: "tag" (top-down taxonomy, 8k budget),
                "tag-compact" (in-order compact reasoning),
                "tag-escalate" (two-pass compact -> 30k escalation),
                "breakdown" (top-down GROUP BY),
                "induce" (bottom-up Round 1 AI.MAP over 45 failures),
                "discover-panel" (bottom-up detector scoring on 240-rollout panel),
                "discover" (bottom-up detector validation on all 4,086 rollouts),
                or "sql" (run custom --sql-file).
            escalation_trigger: Escalation trigger for "tag-escalate" ("abstain", "ai_if", or "either").
            sql_file: Optional path to a custom Quail SQL file (used with --query sql or to override).
            output_dir: Local directory where CSV/JSON/plan outputs are written.
            force_download: Re-download AutoFA archives on Modal even if cached.
            explain_only: Compile and print query.explain() locally on CPU without launching Modal.
            data_dir: Local data directory (used only with --explain-only).
        """
        selected_models = [m.strip() for m in models.split(",") if m.strip()] or None
        effective_limit = None if limit == 0 else limit
        rollout_ids = (
            json.loads(Path(ids_file).read_text(encoding="utf-8")) if ids_file else None
        )
        custom_sql = None
        custom_sql_name = "custom.sql"
        if sql_file:
            sf = Path(sql_file)
            if not sf.is_absolute() and not sf.exists():
                sf = EXAMPLE_DIR / sf
            custom_sql = sf.read_text(encoding="utf-8")
            custom_sql_name = sf.name
            if query == "tag":
                query = "sql"

        local_out = Path(output_dir)
        if not local_out.is_absolute():
            local_out = EXAMPLE_DIR / local_out

        if explain_only:
            local_data = Path(data_dir)
            if not local_data.is_absolute():
                local_data = EXAMPLE_DIR / local_data
            run_pipeline(
                data_dir=local_data,
                output_dir=local_out,
                model=model,
                device=device,
                gpus=gpus,
                models=selected_models,
                limit=effective_limit,
                rollout_ids=rollout_ids,
                query_mode=query,
                escalation_trigger=escalation_trigger,
                custom_sql=custom_sql,
                custom_sql_name=custom_sql_name,
                explain_only=True,
            )
            return

        if device not in DEVICE_TO_MODAL_GPU:
            raise ValueError(
                f"Unsupported Modal device {device!r}; choose from {sorted(DEVICE_TO_MODAL_GPU)}"
            )
        if gpus not in (1, 2, 4, 8):
            raise ValueError("gpus must be 1, 2, 4, or 8")
        if limit < 0:
            raise ValueError("limit must be >= 0")

        gpu_spec = DEVICE_TO_MODAL_GPU[device]
        if gpus > 1:
            gpu_spec = f"{gpu_spec}:{gpus}"

        payload = run_on_gpu.with_options(gpu=gpu_spec).remote(
            model=model,
            device=device,
            gpus=gpus,
            models=selected_models,
            limit=effective_limit,
            rollout_ids=rollout_ids,
            query_mode=query,
            escalation_trigger=escalation_trigger,
            custom_sql=custom_sql,
            custom_sql_name=custom_sql_name,
            force_download=force_download,
        )

        local_out.mkdir(parents=True, exist_ok=True)
        artifacts: dict[str, str] = payload["artifacts"]  # type: ignore[assignment]
        for name, content in artifacts.items():
            (local_out / name).write_text(content, encoding="utf-8")

        metrics = payload["metrics"]
        print(f"\nSaved {len(artifacts)} files to {local_out}: {', '.join(sorted(artifacts))}")
        print(json.dumps(metrics, indent=2, default=str))


def _cli() -> None:
    """Direct CLI for CPU `--explain-only` validation (or running on a local CUDA GPU)."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument(
        "--model",
        default=DEFAULT_MODEL,
        help="Quail model spec (default: qwen4-35b-a3b-fp8).",
    )
    parser.add_argument(
        "--device",
        default=DEFAULT_DEVICE,
        help="Quail GPU device spec (h100-sxm, b200, l40s, rtx-pro-6000-blackwell-server).",
    )
    parser.add_argument("--gpus", type=int, default=1, choices=[1, 2, 4, 8])
    parser.add_argument(
        "--models",
        nargs="+",
        default=None,
        choices=["super", "inkling", "glm"],
        help="Filter input rollouts to a subset of AutoFA's bundled models.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Limit total rollouts evaluated (balanced across selected models; great for smoke tests).",
    )
    parser.add_argument(
        "--query",
        choices=["tag", "breakdown", "induce", "discover-panel", "discover", "sql"],
        default="tag",
        help="Workflow stage: 'tag', 'breakdown', 'induce', 'discover-panel', 'discover', or 'sql'.",
    )
    parser.add_argument(
        "--inspect",
        nargs="+",
        default=None,
        help="Inspect specific rollout IDs locally on CPU (e.g. --inspect glm:151:1 super:196:1).",
    )
    parser.add_argument(
        "--explain-only",
        action="store_true",
        help="Compile and print query.explain() on CPU without running GPU inference.",
    )
    args = parser.parse_args()

    if args.inspect:
        inspect_rollouts(args.data_dir, args.inspect)
        return

    run_pipeline(
        data_dir=args.data_dir,
        output_dir=args.output_dir,
        model=args.model,
        device=args.device,
        gpus=args.gpus,
        models=args.models,
        limit=args.limit,
        query_mode=args.query,
        explain_only=args.explain_only,
    )


if __name__ == "__main__":
    _cli()
