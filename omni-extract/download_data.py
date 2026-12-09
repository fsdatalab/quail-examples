"""Download and prepare OmniExtractBench (datalab-to/omni_extract_bench) into data/.

Downloads the dataset at a pinned Hugging Face revision so runs stay reproducible,
applies the official OmniExtractBench schema preprocessing (stripping benchmark-only
keys and applying the gold-convention overlay), and writes metadata tables under
`data/`. PDF bytes are loaded into PyArrow tables at runtime; no benchmark PDFs or
ground-truth files are committed to this repository.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from huggingface_hub import hf_hub_download, snapshot_download
from omni_extract_bench.harness import schema as oeb_schema

HF_DATASET_REPO = "datalab-to/omni_extract_bench"
HF_DATASET_REV = "4459377858f750128a446d65c701e08d4250ec32"
DATA_SCHEMA_VERSION = 1

DEFAULT_DATA_DIR = Path(__file__).resolve().parent / "data"


def _clean_schema_json(raw_schema: bytes | str) -> str:
    text = raw_schema.decode("utf-8") if isinstance(raw_schema, bytes) else raw_schema
    parsed = json.loads(text)
    cleaned = oeb_schema.strip_benchmark_keys(oeb_schema.apply_overlay(parsed))
    return json.dumps(cleaned)


def _select_stratified(rows: list[dict], limit: int) -> list[dict]:
    """Select a deterministic, suite-balanced slice of documents for smoke tests."""
    if limit <= 0 or len(rows) <= limit:
        return rows
    by_suite: dict[str, list[dict]] = {}
    for row in rows:
        by_suite.setdefault(row["suite"], []).append(row)
    # Within each suite, sort by pages ascending, interleaving scanned docs
    # early so small smoke tests exercise both AI.PARSE_DOCUMENT and AI.PDF_PAGES.
    for suite_rows in by_suite.values():
        digital = sorted((r for r in suite_rows if not r["scanned"]), key=lambda r: (r["pages"], r["doc_id"]))
        scanned = sorted((r for r in suite_rows if r["scanned"]), key=lambda r: (r["pages"], r["doc_id"]))
        interleaved: list[dict] = []
        for i in range(max(len(digital), len(scanned))):
            if i < len(digital):
                interleaved.append(digital[i])
            if i < len(scanned):
                interleaved.append(scanned[i])
        suite_rows[:] = interleaved
    picked: list[dict] = []
    suites = sorted(by_suite)
    idx = 0
    while len(picked) < limit:
        added = False
        for suite in suites:
            if idx < len(by_suite[suite]) and len(picked) < limit:
                picked.append(by_suite[suite][idx])
                added = True
        if not added:
            break
        idx += 1
    return picked


def download_and_prepare(
    *,
    data_dir: Path = DEFAULT_DATA_DIR,
    limit: int | None = None,
    suites: list[str] | None = None,
    doc_ids: list[str] | None = None,
    force_download: bool = False,
) -> Path:
    """Download OmniExtractBench files at the pinned revision and write metadata Parquet.

    When `limit`, `suites`, or `doc_ids` is set, only downloads the requested PDFs
    and gold files (fast for local CPU checks). When all three are None, downloads
    the full 620-document dataset snapshot.
    """
    data_dir = Path(data_dir)
    hf_dir = data_dir / "hf_dataset"
    hf_dir.mkdir(parents=True, exist_ok=True)

    manifest_file = Path(
        hf_hub_download(
            repo_id=HF_DATASET_REPO,
            filename="manifest.parquet",
            repo_type="dataset",
            revision=HF_DATASET_REV,
            local_dir=str(hf_dir),
            force_download=force_download,
        )
    )
    hf_hub_download(
        repo_id=HF_DATASET_REPO,
        filename="results.parquet",
        repo_type="dataset",
        revision=HF_DATASET_REV,
        local_dir=str(hf_dir),
        force_download=force_download,
    )

    raw_rows = pq.read_table(manifest_file).to_pylist()
    selected = raw_rows
    if suites:
        allowed_suites = set(suites)
        selected = [r for r in selected if r["suite"] in allowed_suites]
    if doc_ids:
        allowed_ids = set(doc_ids)
        selected = [r for r in selected if r["doc_id"] in allowed_ids]
    if limit is not None and limit > 0:
        selected = _select_stratified(selected, limit)

    is_full = len(selected) == len(raw_rows)
    if is_full:
        snapshot_download(
            repo_id=HF_DATASET_REPO,
            repo_type="dataset",
            revision=HF_DATASET_REV,
            local_dir=str(hf_dir),
            allow_patterns=["manifest.parquet", "results.parquet", "pdfs/*", "gold/*", "licenses/*"],
            force_download=force_download,
        )
    else:
        allow = ["manifest.parquet", "results.parquet"]
        for row in selected:
            allow.append(row["doc_path"])
            allow.append(row["gt_path"])
        snapshot_download(
            repo_id=HF_DATASET_REPO,
            repo_type="dataset",
            revision=HF_DATASET_REV,
            local_dir=str(hf_dir),
            allow_patterns=allow,
            force_download=force_download,
        )

    meta_rows = []
    for row in raw_rows:
        raw_schema = row["schema"]
        raw_schema_str = raw_schema.decode("utf-8") if isinstance(raw_schema, bytes) else raw_schema
        meta_rows.append(
            {
                "doc_id": row["doc_id"],
                "suite": row["suite"],
                "doc_path": row["doc_path"],
                "gt_path": row["gt_path"],
                "pages": int(row["pages"]),
                "scanned": bool(row["scanned"]),
                "gold_chars": int(row["gold_chars"]),
                "num_values": int(row["num_values"]),
                "num_null": int(row["num_null"]),
                "max_depth": int(row["max_depth"]),
                "source": str(row.get("source") or ""),
                "license": str(row.get("license") or ""),
                "raw_schema_json": raw_schema_str,
                "schema_json": _clean_schema_json(raw_schema_str),
            }
        )

    meta_path = data_dir / "documents_meta.parquet"
    pq.write_table(pa.Table.from_pylist(meta_rows), meta_path)

    summary = {
        "schema_version": DATA_SCHEMA_VERSION,
        "hf_dataset_repo": HF_DATASET_REPO,
        "hf_dataset_rev": HF_DATASET_REV,
        "total_docs": len(meta_rows),
        "total_pages": sum(r["pages"] for r in meta_rows),
        "downloaded_full": is_full,
        "downloaded_docs": len(selected),
    }
    (data_dir / "dataset_summary.json").write_text(
        json.dumps(summary, indent=2) + "\n", encoding="utf-8"
    )
    print(
        f"Prepared OmniExtractBench ({len(selected)}/{len(meta_rows)} docs downloaded, "
        f"{sum(r['pages'] for r in selected)} pages) in {data_dir}",
        flush=True,
    )
    return meta_path


def load_documents_meta(
    data_dir: Path = DEFAULT_DATA_DIR,
    *,
    suites: list[str] | None = None,
    doc_ids: list[str] | None = None,
    limit: int | None = None,
) -> list[dict]:
    """Load document metadata rows with optional suite, doc_id, and balanced limit filters."""
    meta_path = Path(data_dir) / "documents_meta.parquet"
    if not meta_path.exists():
        raise FileNotFoundError(
            f"{meta_path} not found. Run `python download_data.py` first."
        )
    rows = pq.read_table(meta_path).to_pylist()
    if suites:
        allowed_suites = set(suites)
        rows = [r for r in rows if r["suite"] in allowed_suites]
    if doc_ids:
        allowed_ids = set(doc_ids)
        rows = [r for r in rows if r["doc_id"] in allowed_ids]
    if limit is not None and limit > 0:
        rows = _select_stratified(rows, limit)
    return rows


def build_pdf_table(data_dir: Path, rows: list[dict]) -> pa.Table:
    """Build an Arrow table holding raw PDF bytes in a LargeBinary column for Quail SQL."""
    hf_dir = Path(data_dir) / "hf_dataset"
    doc_ids = []
    suites = []
    pages = []
    scanned = []
    pdfs = []
    for row in rows:
        pdf_file = hf_dir / row["doc_path"]
        doc_ids.append(row["doc_id"])
        suites.append(row["suite"])
        pages.append(int(row["pages"]))
        scanned.append(bool(row["scanned"]))
        pdfs.append(pdf_file.read_bytes())
    return pa.table(
        {
            "doc_id": pa.array(doc_ids, type=pa.string()),
            "suite": pa.array(suites, type=pa.string()),
            "pages": pa.array(pages, type=pa.int32()),
            "scanned": pa.array(scanned, type=pa.bool_()),
            "pdf": pa.array(pdfs, type=pa.large_binary()),
        }
    )


def _cli() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional balanced document limit (downloads only those PDFs for fast local tests).",
    )
    parser.add_argument("--suites", nargs="+", default=None)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    download_and_prepare(
        data_dir=args.data_dir,
        limit=args.limit,
        suites=args.suites,
        force_download=args.force,
    )


if __name__ == "__main__":
    _cli()
