"""Run NVIDIA AutoFA-style failure tagging in Quail SQL on Modal.

Usage:
    # Quick smoke test (15 failed rollouts: 5 per model) with Qwen3.8-27B FP8 on H100
    modal run run.py --limit 15

    # Full run across all 581 failed rollouts on H100
    modal run run.py

    # Run with NVFP4 weights on B200
    modal run run.py --model qwen3.8-27b-nvfp4 --device b200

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

DEFAULT_MODEL = "qwen3.8-27b-fp8"
DEFAULT_DEVICE = "h100-sxm"
DATA_SCHEMA_VERSION = 4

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
    "breakdown_by_model.csv",
    "comparison_vs_autofa.json",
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
    explain_only: bool = False,
) -> dict:
    """Execute Quail SQL over prepared rollouts and write outputs to `output_dir`."""
    import pyarrow.parquet as pq
    import quail

    rollouts_path = data_dir / "rollouts.parquet"
    if not rollouts_path.exists():
        raise FileNotFoundError(
            f"{rollouts_path} not found. Run `python download_data.py` first."
        )

    rollouts = load_rollouts_table(
        rollouts_path, models=models, limit=limit, rollout_ids=rollout_ids
    )
    view_sql = _strip_sql_comments(
        (QUERIES_DIR / "failed_traces_view.sql").read_text(encoding="utf-8")
    )
    sql_file = (
        QUERIES_DIR / "tag_failures.sql"
        if query_mode == "tag"
        else QUERIES_DIR / "breakdown_by_model.sql"
    )
    sql = _strip_sql_comments(sql_file.read_text(encoding="utf-8"))

    output_dir.mkdir(parents=True, exist_ok=True)
    config = quail.EngineConfig(model=model, device=device, gpus=gpus)
    started = time.perf_counter()

    with quail.Session(config=config) as session:
        session.register(
            "rollouts",
            quail.DocumentProvider.from_table(rollouts, id_col="id"),
        )
        # Build the bounded failed_traces context view once with plain SQL (0 GPU tokens).
        session.sql(view_sql).run()

        query = session.sql(sql)
        plan_text = query.explain()
        (output_dir / "plan.txt").write_text(plan_text + "\n", encoding="utf-8")

        if explain_only:
            print(plan_text)
            return {
                "mode": "explain_only",
                "query_file": sql_file.name,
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
        elapsed_s = time.perf_counter() - started
        raw_report = dict(result.report) if result.report else {}
        drop_keys = ("executed_plan", "memory_trace", "memory_workers")
        report = {}
        for k, v in raw_report.items():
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

        if query_mode == "tag":
            _write_csv(primary_table, output_dir / "labels.csv")
            # Compute the per-model failure-mode breakdown via pure SQL on the
            # tagged Arrow table so AI.CLASSIFY runs only once on the GPU.
            session.register(
                "tagged_rollouts",
                quail.DocumentProvider.from_table(primary_table, id_col="id"),
            )
            breakdown_table = _strip_table_qualifiers(
                session.sql(BREAKDOWN_OVER_TAGGED_SQL).collect()
            )
            _write_csv(breakdown_table, output_dir / "breakdown_by_model.csv")
        else:
            breakdown_table = primary_table
            _write_csv(breakdown_table, output_dir / "breakdown_by_model.csv")

    comparison = None
    ref_path = data_dir / "autofa_reference.parquet"
    if query_mode == "tag" and ref_path.exists():
        ref_rows = pq.read_table(ref_path).to_pylist()
        comparison = compare_labels(primary_table.to_pylist(), ref_rows)
        (output_dir / "comparison_vs_autofa.json").write_text(
            json.dumps(comparison, indent=2) + "\n", encoding="utf-8"
        )

    metrics = {
        "query_mode": query_mode,
        "query_file": sql_file.name,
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
    }
    (output_dir / "metrics.json").write_text(
        json.dumps(metrics, indent=2, default=str) + "\n", encoding="utf-8"
    )

    print("\n=== Failure-Mode Breakdown by Model ===")
    print(
        _format_markdown_table(
            breakdown_table.to_pylist(),
            ["model_key", "failure_mode", "failures", "pct_of_model_failures", "gaming_flagged"],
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

    # Backport two H100 (SM90) warmup fixes for quail-engine==0.2.0 that are
    # fixed upstream in fsdatalab/quail (#325 int64 cu_seqlens for FlashInfer
    # SM90 GDN prefill, #332 skip _warm_row_classes when state slots < 2*m+1).
    # Automatically a no-op once quail-engine > 0.2.0 is installed.
    _PATCH_QUAIL_020 = (
        "python -c '"
        "import importlib.metadata, pathlib, quail; "
        "ver = importlib.metadata.version(\"quail-engine\"); "
        "root = pathlib.Path(quail.__file__).parent / \"backends/quail/executor\"; "
        "gdn = root / \"gdn.py\"; "
        "s = gdn.read_text(); "
        "old = \"output_final_state=output_final_state, cu_seqlens=cu_seqlens,\"; "
        "new = \"output_final_state=output_final_state, cu_seqlens=(cu_seqlens.int() if q.is_cuda and torch.cuda.get_device_capability(q.device)[0] == 10 else cu_seqlens.long()),\"; "
        "gdn.write_text(s.replace(old, new, 1)) if ver == \"0.2.0\" and old in s else None; "
        "wu = root / \"warmup.py\"; "
        "w = wu.read_text(); "
        "wold = \"    readers = max(m for _, m in ROW_CLASSES)\\n\"; "
        "wnew = wold + \"    slots = getattr(arena, \\\"num_state_slots\\\", 0)\\n    if slots and slots < 2 * readers + 1:\\n        return\\n\"; "
        "wu.write_text(w.replace(wold, wnew, 1)) if ver == \"0.2.0\" and wold in w and \"num_state_slots\" not in w else None"
        "'"
    )

    gpu_image = (
        modal.Image.from_registry(CUDA_BASE, add_python="3.12")
        .entrypoint([])
        .apt_install("git")
        .env(CACHE_ENV)
        .uv_pip_install("quail-engine>=0.2.0", "zstandard>=0.23.0", uv_version=UV_VERSION)
        .run_commands(_PATCH_QUAIL_020)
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
        summary_path = data_dir / "dataset_summary.json"
        needs_prepare = force_download or not rollouts_path.exists()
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
        output_dir: str = "outputs",
        force_download: bool = False,
        explain_only: bool = False,
        data_dir: str = "data",
    ):
        """Run AutoFA failure tagging on Modal and save results to local `outputs/`.

        Args:
            model: Quail model spec (default: qwen3.8-27b-fp8 on h100-sxm;
                or qwen3.8-27b-nvfp4 on b200).
            device: Quail device spec (h100-sxm, b200, or l40s).
            gpus: Number of GPUs (1, 2, 4, or 8).
            models: Optional comma-separated subset of AutoFA models (e.g. "super,inkling").
            limit: Max failed rollouts to evaluate (0 = all 581; e.g. 15 for a smoke test).
            ids_file: Optional JSON file containing a list of rollout IDs to evaluate.
            query: "tag" (per-rollout labels + SQL GROUP BY breakdown) or "breakdown" (single query).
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
        help="Quail model spec (default: qwen3.8-27b-fp8 on h100-sxm; or qwen3.8-27b-nvfp4 on b200).",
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
        choices=["tag", "breakdown"],
        default="tag",
        help="'tag' runs tag_failures.sql + SQL GROUP BY; 'breakdown' runs breakdown_by_model.sql directly.",
    )
    parser.add_argument(
        "--explain-only",
        action="store_true",
        help="Compile and print query.explain() on CPU without running GPU inference.",
    )
    args = parser.parse_args()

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
