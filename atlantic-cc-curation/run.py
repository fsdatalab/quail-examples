"""Run Atlantic-CC Generative Curation in Quail SQL on Modal.

Usage:
    # Quick smoke test (25 pages, proportional across all 5 cascade stages)
    modal run run.py --limit 25

    # Default measured curation run (Phase 1 AI.IF filter + Phase 2 AI.MAP extraction)
    modal run run.py

    # Phase 1 filter + AI.SCORE calibration run across accepted and rejected pages
    modal run run.py --query filter --limit 5000

    # CPU-only plan validation (requires local data via `python download_data.py`)
    python run.py --explain-only --limit 25

Downloads Common Crawl HTML WARC records and pinned pre-dedup Atlantic-CC
cascade labels into a cached Modal volume, runs the Appendix D Generative
Curation SQL queries on GPU, compares keep/drop decisions and scores against the
distilled cascade classifiers, projects cost per million pages, and writes
outputs locally to `outputs/`:

  - outputs/curated_pages.parquet   (kept pages + extracted Markdown; gitignored)
  - outputs/filter_scores.csv       (per-page IDs + scores, no raw web text)
  - outputs/stage_agreement.csv     (agreement broken down by cascade stage)
  - outputs/analysis.json           (agreement, correlation, extraction, and $/1M docs)
  - outputs/metrics.json            (Quail wall_s, boot_s, tokens, GPU cost)
  - outputs/plan.txt                (DataFusion + Quail estimated query plan)
  - outputs/measured_plan.txt       (measured execution plan from result.explain())
"""

from __future__ import annotations

import argparse
import csv
import json
import random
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

from analyze_results import (
    CASCADE_STAGE_ORDER,
    analyze_curation_run,
    extract_quail_totals,
)
from download_data import DATA_SCHEMA_VERSION, DEFAULT_FIXTURES

try:
    import modal
except ModuleNotFoundError:  # Allows CPU `--explain-only` without Modal installed.
    modal = None  # type: ignore[assignment]

DEFAULT_DATA_DIR = EXAMPLE_DIR / "data"
DEFAULT_OUTPUT_DIR = EXAMPLE_DIR / "outputs"
QUERIES_DIR = EXAMPLE_DIR / "queries"

DEFAULT_MODEL = "qwen4-35b-a3b-fp8"
DEFAULT_DEVICE = "h100-sxm"
DEFAULT_CURATE_LIMIT = 2_000
SAMPLE_SEED = 42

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
}

TEXT_ARTIFACT_FILES = (
    "filter_scores.csv",
    "stage_agreement.csv",
    "analysis.json",
    "metrics.json",
    "plan.txt",
    "measured_plan.txt",
)

BINARY_ARTIFACT_FILES = (
    "curated_pages.parquet",
)


def _strip_table_qualifiers(table):
    renamed = [name.rsplit(".", 1)[-1] for name in table.column_names]
    if len(set(renamed)) == len(renamed):
        return table.rename_columns(renamed)
    return table


def _strip_sql_comments(sql: str) -> str:
    lines = [line for line in sql.splitlines() if not line.lstrip().startswith("--")]
    return "\n".join(lines).strip().rstrip(";")


def load_pages_table(
    parquet_path: Path,
    *,
    limit: int | None = None,
    seed: int = SAMPLE_SEED,
):
    """Load pages.parquet with deterministic proportional sampling across cascade stages.

    Preserving natural WARC stage proportions ensures both agreement rates and
    cost-per-million-document projections remain unbiased at any `--limit`.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pq.read_table(parquet_path)
    if limit is None or limit <= 0 or limit >= table.num_rows:
        return table

    rows = table.to_pylist()
    rng = random.Random(seed)
    by_stage: dict[str, list[dict]] = {}
    for row in rows:
        by_stage.setdefault(str(row["cascade_stage"]), []).append(row)

    total = len(rows)
    stages = [s for s in CASCADE_STAGE_ORDER if s in by_stage]
    for stage in stages:
        rng.shuffle(by_stage[stage])

    # Largest-remainder allocation with a floor of 1 per present stage when limit >= len(stages).
    raw_quotas = {s: (limit * len(by_stage[s]) / total) for s in stages}
    counts = {s: int(raw_quotas[s]) for s in stages}
    if limit >= len(stages):
        for s in stages:
            if counts[s] == 0:
                counts[s] = 1
    while sum(counts.values()) > limit:
        largest = max(stages, key=lambda s: counts[s])
        counts[largest] -= 1
    while sum(counts.values()) < limit:
        best = max(
            (s for s in stages if counts[s] < len(by_stage[s])),
            key=lambda s: raw_quotas[s] - counts[s],
        )
        counts[best] += 1

    picked: list[dict] = []
    for s in stages:
        picked.extend(by_stage[s][: counts[s]])
    rng.shuffle(picked)
    return pa.Table.from_pylist(picked, schema=table.schema)


def _write_dicts_csv(rows: list[dict], fieldnames: list[str], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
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
    limit: int | None = None,
    query_mode: str = "curate",
    explain_only: bool = False,
) -> dict:
    """Execute Atlantic-CC Generative Curation Quail SQL and write summary outputs."""
    import pyarrow.parquet as pq
    import quail

    parquet_path = data_dir / "pages.parquet"
    if not parquet_path.exists():
        raise FileNotFoundError(
            f"{parquet_path} not found. Run `python download_data.py` first."
        )

    pages = load_pages_table(parquet_path, limit=limit)
    query_files = {
        "curate": "curate_pages.sql",
        "curate-hybrid": "curate_hybrid.sql",
        "filter": "filter_and_score.sql",
        "curate-prefiltered": "curate_prefiltered.sql",
        "filter-prefiltered": "filter_prefiltered.sql",
    }
    if query_mode not in query_files:
        raise ValueError(
            f"Unknown query_mode: {query_mode!r}; choose from {sorted(query_files)}"
        )
    sql_file = QUERIES_DIR / query_files[query_mode]
    is_filter_query = query_mode in ("filter", "filter-prefiltered")

    sql = _strip_sql_comments(sql_file.read_text(encoding="utf-8"))
    output_dir.mkdir(parents=True, exist_ok=True)
    config = quail.EngineConfig(model=model, device=device, gpus=gpus)
    started = time.perf_counter()

    with quail.Session(config=config) as session:
        session.register(
            "pages",
            quail.DocumentProvider.from_table(pages, id_col="doc_id"),
        )
        query = session.sql(sql)
        plan_text = query.explain()
        (output_dir / "plan.txt").write_text(plan_text + "\n", encoding="utf-8")

        if explain_only:
            print(plan_text)
            return {
                "mode": "explain_only",
                "query_mode": query_mode,
                "query_file": sql_file.name,
                "model": model,
                "device": device,
                "gpus": gpus,
                "input_rows": pages.num_rows,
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

    input_rows = pages.to_pylist()
    output_rows = primary_table.to_pylist()
    quail_totals = extract_quail_totals(report, device=device, gpus=gpus)
    analysis = analyze_curation_run(
        input_rows,
        output_rows,
        query_mode="filter" if is_filter_query else "curate",
        quail_totals=quail_totals,
    )

    if not is_filter_query:
        pq.write_table(primary_table, output_dir / "curated_pages.parquet", compression="zstd")
    else:
        score_cols = [
            "doc_id",
            "fixture",
            "crawl",
            "cascade_kept",
            "cascade_stage",
            "fasttext_score",
            "pooled_prob",
            "modernbert_prob",
            "plain_text_chars",
            "quail_keep",
            "quail_score",
        ]
        _write_dicts_csv(
            [{c: row.get(c) for c in score_cols} for row in output_rows],
            score_cols,
            output_dir / "filter_scores.csv",
        )

    by_stage = analysis.get("by_cascade_stage") or []
    if by_stage:
        _write_dicts_csv(
            by_stage,
            list(by_stage[0].keys()),
            output_dir / "stage_agreement.csv",
        )

    (output_dir / "analysis.json").write_text(
        json.dumps(analysis, indent=2) + "\n", encoding="utf-8"
    )

    metrics = {
        "query_mode": query_mode,
        "query_file": sql_file.name,
        "quail_model": model,
        "device": device,
        "gpus": gpus,
        "input_rows": pages.num_rows,
        "output_rows": primary_table.num_rows,
        "total_wall_s": round(elapsed_s, 3),
        "quail_totals": quail_totals,
        "quail_report": report,
        "overall_agreement": analysis["overall_agreement"],
        "cost_per_million": analysis["cost_per_million"],
    }
    (output_dir / "metrics.json").write_text(
        json.dumps(metrics, indent=2, default=str) + "\n", encoding="utf-8"
    )

    print("\n=== Agreement by Atlantic-CC Cascade Stage ===")
    print(
        _format_markdown_table(
            by_stage,
            [
                "cascade_stage",
                "cascade_decision",
                "docs",
                "quail_kept",
                "quail_keep_rate",
                "agreement_with_cascade",
                "mean_quail_score",
                "mean_modernbert_prob",
            ],
        )
    )

    ov = analysis["overall_agreement"]
    cpm = analysis["cost_per_million"]
    print(
        f"\nOverall agreement vs cascade ({ov['n']} pages): "
        f"acc={ov['agreement']:.1%}, F1={ov['f1']:.3f}, "
        f"prec={ov['precision']:.1%}, rec={ov['recall']:.1%}, "
        f"keep_rate={ov['quail_keep_rate']:.1%} (cascade={ov['cascade_keep_rate']:.1%})"
    )
    if quail_totals:
        print(
            f"Quail AI execution: {quail_totals['wall_s']:.2f} s "
            f"(boot: {quail_totals['boot_s']:.1f} s, "
            f"fresh tokens: {quail_totals['fresh_tokens']:,}, "
            f"est. GPU cost: ${quail_totals['est_query_usd']:.4f})"
        )
    if cpm:
        print(
            f"Projected full-spec cost per 1M pages: ${cpm['usd_per_1m_docs']:.2f} "
            f"({cpm['docs_per_sec']:.2f} pages/s, {cpm['gpu_hours_per_1m_docs']:.1f} GPU-hrs/1M)"
        )
    return metrics


def _ignore_local_artifacts(path: Path) -> bool:
    parts = set(path.parts)
    return bool(parts & {"data", "outputs", "results", "__pycache__", ".venv", ".pytest_cache"})


if modal is not None:
    app = modal.App("quail-example-atlantic-cc-curation")

    hf_cache = modal.Volume.from_name("quail-hf-cache", create_if_missing=True)
    kernel_cache = modal.Volume.from_name("quail-kernel-cache", create_if_missing=True)
    data_cache = modal.Volume.from_name("quail-examples-atlantic-cc-data", create_if_missing=True)

    # Overlay fsdatalab/quail main (with its matching prebuilt _quail_native wheel)
    # on top of quail-engine>=0.2.0 so Modal gets native Qwen4-35B-A3B-FP8 (#356,
    # #361), pipelined AI.SCORE (#359), and AI pipeline pushdown fixes (#362).
    _QUAIL_MAIN_REV = "d2e33619"
    _QUAIL_NATIVE_KEY = "4b66ba396a107a80"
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
        .run_commands(
            "printf 'flashinfer-python==0.7.6.post1\\nnvidia-cutlass-dsl[cu13]==4.8.1\\n' > /tmp/quail-overrides.txt"
        )
        .uv_pip_install(
            "quail-engine>=0.2.0",
            "hf-transfer==0.1.9",
            "warcio>=1.8.0",
            "resiliparse>=2.1.0",
            "charset-normalizer>=3.0.0",
            extra_options="--override /tmp/quail-overrides.txt",
            uv_version=UV_VERSION,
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
        memory=98_304,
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
        fixtures: list[str] | None = None,
        limit: int | None = None,
        query_mode: str = "curate",
        force_download: bool = False,
    ) -> dict[str, object]:
        """Download Common Crawl WARC data into cached volume, run Quail SQL, return artifacts."""
        if REMOTE_EXAMPLE_DIR not in sys.path:
            sys.path.insert(0, REMOTE_EXAMPLE_DIR)

        from download_data import download_and_prepare

        data_cache.reload()
        hf_cache.reload()
        kernel_cache.reload()

        selected_fixtures = fixtures or list(DEFAULT_FIXTURES)
        data_dir = Path("/vol/data")
        pages_path = data_dir / "pages.parquet"
        summary_path = data_dir / "dataset_summary.json"
        needs_prepare = force_download or not pages_path.exists()
        if not needs_prepare and summary_path.exists():
            cached = json.loads(summary_path.read_text(encoding="utf-8"))
            if (
                cached.get("schema_version") != DATA_SCHEMA_VERSION
                or cached.get("fixtures") != selected_fixtures
            ):
                needs_prepare = True

        if needs_prepare:
            print(
                f"Preparing Common Crawl pages ({', '.join(selected_fixtures)}) in /vol/data ...",
                flush=True,
            )
            download_and_prepare(
                data_dir=data_dir,
                fixtures=selected_fixtures,
                force_download=force_download,
            )
            data_cache.commit()

        remote_out = Path("/tmp/atlantic_cc_outputs")
        metrics = run_pipeline(
            data_dir=data_dir,
            output_dir=remote_out,
            model=model,
            device=device,
            gpus=gpus,
            limit=limit,
            query_mode=query_mode,
        )

        hf_cache.commit()
        kernel_cache.commit()

        text_artifacts: dict[str, str] = {}
        for name in TEXT_ARTIFACT_FILES:
            file_path = remote_out / name
            if file_path.exists():
                text_artifacts[name] = file_path.read_text(encoding="utf-8")

        binary_artifacts: dict[str, bytes] = {}
        for name in BINARY_ARTIFACT_FILES:
            file_path = remote_out / name
            if file_path.exists():
                binary_artifacts[name] = file_path.read_bytes()

        return {
            "metrics": metrics,
            "text_artifacts": text_artifacts,
            "binary_artifacts": binary_artifacts,
        }

    @app.local_entrypoint()
    def main(
        model: str = DEFAULT_MODEL,
        device: str = DEFAULT_DEVICE,
        gpus: int = 1,
        fixtures: str = "f1",
        limit: int = -1,
        query: str = "curate",
        output_dir: str = "outputs",
        force_download: bool = False,
        explain_only: bool = False,
        data_dir: str = "data",
    ):
        """Run Atlantic-CC Generative Curation in Quail SQL on Modal.

        Args:
            model: Quail model spec (default: qwen4-35b-a3b-fp8 on h100-sxm).
            device: Quail GPU device spec (h100-sxm or b200).
            gpus: Number of GPUs (1, 2, 4, or 8).
            fixtures: Comma-separated Common Crawl WARC fixtures ('f1', 'f3', or 'f1,f3').
            limit: Max pages to evaluate (-1 = default: 2,000 for curate, all rows for filter;
                0 = all rows in pages.parquet; positive N = proportional sample of N pages).
            query: 'curate' (Phase 1 AI.IF + Phase 2 AI.MAP) or 'filter' (AI.IF + AI.SCORE).
            output_dir: Local directory for saved metrics, CSVs, plans, and curated Parquet.
            force_download: Re-download Common Crawl WARC on Modal even if cached.
            explain_only: Print query.explain() locally on CPU without launching Modal.
            data_dir: Local data directory (used only with --explain-only).
        """
        selected_fixtures = [f.strip() for f in fixtures.split(",") if f.strip()] or list(
            DEFAULT_FIXTURES
        )
        if limit == -1:
            effective_limit: int | None = (
                DEFAULT_CURATE_LIMIT if query in ("curate", "curate-prefiltered") else None
            )
        elif limit == 0:
            effective_limit = None
        elif limit > 0:
            effective_limit = limit
        else:
            raise ValueError("limit must be >= -1")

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
                limit=effective_limit,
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

        gpu_spec = DEVICE_TO_MODAL_GPU[device]
        if gpus > 1:
            gpu_spec = f"{gpu_spec}:{gpus}"

        payload = run_on_gpu.with_options(gpu=gpu_spec).remote(
            model=model,
            device=device,
            gpus=gpus,
            fixtures=selected_fixtures,
            limit=effective_limit,
            query_mode=query,
            force_download=force_download,
        )

        local_out.mkdir(parents=True, exist_ok=True)
        text_artifacts: dict[str, str] = payload["text_artifacts"]  # type: ignore[assignment]
        binary_artifacts: dict[str, bytes] = payload["binary_artifacts"]  # type: ignore[assignment]
        for name, content in text_artifacts.items():
            (local_out / name).write_text(content, encoding="utf-8")
        for name, content in binary_artifacts.items():
            (local_out / name).write_bytes(content)

        saved = sorted([*text_artifacts.keys(), *binary_artifacts.keys()])
        print(f"\nSaved {len(saved)} files to {local_out}: {', '.join(saved)}")
        print(json.dumps(payload["metrics"], indent=2, default=str))


def _cli() -> None:
    """Direct CLI for local CPU `--explain-only` validation (or local CUDA GPU execution)."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--model", default=DEFAULT_MODEL)
    parser.add_argument("--device", default=DEFAULT_DEVICE)
    parser.add_argument("--gpus", type=int, default=1, choices=[1, 2, 4, 8])
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument(
        "--query",
        choices=["curate", "curate-hybrid", "filter", "curate-prefiltered", "filter-prefiltered"],
        default="curate",
    )
    parser.add_argument("--explain-only", action="store_true")
    args = parser.parse_args()

    run_pipeline(
        data_dir=args.data_dir,
        output_dir=args.output_dir,
        model=args.model,
        device=args.device,
        gpus=args.gpus,
        limit=args.limit,
        query_mode=args.query,
        explain_only=args.explain_only,
    )


if __name__ == "__main__":
    _cli()
