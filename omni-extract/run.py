"""Run schema-driven PDF extraction with citations in Quail SQL on Modal, scored on OmniExtractBench.

Usage:
    # Quick smoke test (8 documents: 2 per suite, including scanned & table PDFs) on 1x H100
    modal run run.py --limit 8

    # Full OmniExtractBench run (620 documents, 20,001 pages) on 1x H100
    modal run run.py

    # Resume a full run from saved Modal volume checkpoints
    modal run run.py --resume

    # CPU-only SQL plan validation (requires local data via `python download_data.py --limit 4`)
    python run.py --explain-only --limit 4
"""

from __future__ import annotations

import argparse
import collections
import concurrent.futures
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Any

REMOTE_EXAMPLE_DIR = "/root/example"
_SCRIPT_DIR = Path(__file__).resolve().parent
EXAMPLE_DIR = (
    Path(REMOTE_EXAMPLE_DIR)
    if not (_SCRIPT_DIR / "queries").exists() and Path(REMOTE_EXAMPLE_DIR).exists()
    else _SCRIPT_DIR
)
if str(EXAMPLE_DIR) not in sys.path:
    sys.path.insert(0, str(EXAMPLE_DIR))

from download_data import (
    DATA_SCHEMA_VERSION,
    HF_DATASET_REV,
    build_pdf_table,
    download_and_prepare,
    load_documents_meta,
)
from schema_utils import (
    ArrayFieldSpec,
    DecomposedSchema,
    ScalarFieldSpec,
    assemble_document_json,
    build_array_prompt_spec,
    build_classify_only_sql,
    build_extract_only_sql,
    build_route_arrays_prompt,
    build_scalar_gapfill_prompt,
    decode_array_chunk,
    decode_routed_indices,
    decompose_schema,
    parse_json_lenient,
)

try:
    import modal
except ModuleNotFoundError:  # Allows CPU `--explain-only` without Modal installed.
    modal = None  # type: ignore[assignment]

DEFAULT_DATA_DIR = EXAMPLE_DIR / "data"
DEFAULT_OUTPUT_DIR = EXAMPLE_DIR / "outputs"
QUERIES_DIR = EXAMPLE_DIR / "queries"

DEFAULT_MODEL = "qwen4-35b-a3b-fp8"
DEFAULT_DEVICE = "h100-sxm"
# Live Modal H100 SXM5 price ($0.001192/sec * 3600 = $4.2912/hr; https://modal.com/pricing).
H100_MODAL_USD_PER_HOUR = 4.2912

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
    "summary.json",
    "scores.jsonl",
    "example_extractions.json",
    "plan.txt",
)

SCALAR_CHUNK_MAX_CHARS = 18_000
SCALAR_MAX_CHUNKS_PER_DOC = 2  # First chunk (~18k chars) + last chunk (~18k chars)
MAX_FIELDS_PER_EXTRACT_QUERY = 40
MAX_FIELDS_PER_CLASSIFY_QUERY = 40
MAX_QUERIES_PER_STAGE3_WAVE = 90  # Keeps every Quail Session well under CUDA graph limits
ARRAY_CHUNK_MAX_CHARS = 7_000
ARRAY_CHUNK_MAX_LINES = 90
DOC_HEADER_MAX_CHARS = 500
OCR_BATCH_MAX_PAGES = 350
ROUTE_BATCH_SIZE = 1_500
ARRAY_MAP_BATCH_SIZE = 2_000


def _strip_sql_comments(sql: str) -> str:
    lines = [line for line in sql.splitlines() if not line.lstrip().startswith("--")]
    return "\n".join(lines).strip().rstrip(";")


def _strip_table_qualifiers(table):
    renamed = [name.rsplit(".", 1)[-1] for name in table.column_names]
    if len(set(renamed)) == len(renamed):
        return table.rename_columns(renamed)
    return table


def _report_totals(report: dict | None) -> dict[str, float | int]:
    if not isinstance(report, dict):
        return {"wall_s": 0.0, "boot_s": 0.0, "fresh_tokens": 0, "usd_per_query": 0.0}
    regions = report.get("regions")
    if isinstance(regions, list) and regions:
        return {
            "wall_s": sum(float(r.get("wall_s") or 0.0) for r in regions if isinstance(r, dict)),
            "boot_s": sum(float(r.get("boot_s") or 0.0) for r in regions if isinstance(r, dict)),
            "fresh_tokens": sum(
                int(r.get("fresh_tokens") or 0) for r in regions if isinstance(r, dict)
            ),
            "usd_per_query": sum(
                float(r.get("usd_per_query") or 0.0) for r in regions if isinstance(r, dict)
            ),
        }
    return {
        "wall_s": float(report.get("wall_s") or 0.0),
        "boot_s": float(report.get("boot_s") or 0.0),
        "fresh_tokens": int(report.get("fresh_tokens") or 0),
        "usd_per_query": float(report.get("usd_per_query") or 0.0),
    }


def _chunk_text_for_scalar_extract(doc_text: str, max_chars: int = SCALAR_CHUNK_MAX_CHARS) -> list[dict]:
    """Split a `\f`-separated document text into bounded chunks preserving exact char offsets."""
    if not doc_text:
        return []
    if len(doc_text) <= max_chars:
        return [{"chunk_idx": 0, "char_offset": 0, "text": doc_text}]

    pages = doc_text.split("\f")
    chunks: list[dict] = []
    cur_parts: list[str] = []
    cur_len = 0
    cur_start = 0
    offset = 0

    for idx, page in enumerate(pages):
        sep_len = 1 if idx > 0 else 0
        page_start = offset + sep_len
        if len(page) > max_chars:
            if cur_parts:
                chunks.append(
                    {
                        "chunk_idx": len(chunks),
                        "char_offset": cur_start,
                        "text": "\f".join(cur_parts),
                    }
                )
                cur_parts = []
                cur_len = 0
            pos = 0
            while pos < len(page):
                end = min(len(page), pos + max_chars)
                chunks.append(
                    {
                        "chunk_idx": len(chunks),
                        "char_offset": page_start + pos,
                        "text": page[pos:end],
                    }
                )
                pos = end
            offset = page_start + len(page)
            cur_start = offset + 1
            continue

        added_len = len(page) + (1 if cur_parts else 0)
        if cur_parts and cur_len + added_len > max_chars:
            chunks.append(
                {
                    "chunk_idx": len(chunks),
                    "char_offset": cur_start,
                    "text": "\f".join(cur_parts),
                }
            )
            cur_parts = [page]
            cur_len = len(page)
            cur_start = page_start
        else:
            if not cur_parts:
                cur_start = page_start
            cur_parts.append(page)
            cur_len += added_len
        offset = page_start + len(page)

    if cur_parts:
        chunks.append(
            {
                "chunk_idx": len(chunks),
                "char_offset": cur_start,
                "text": "\f".join(cur_parts),
            }
        )
    return chunks


def _chunk_text_for_arrays(
    doc_text: str,
    *,
    max_chars: int = ARRAY_CHUNK_MAX_CHARS,
    max_lines: int = ARRAY_CHUNK_MAX_LINES,
) -> list[dict]:
    """Split a `\f`-separated document text into page-annotated chunks for array extraction."""
    if not doc_text or not doc_text.strip():
        return []

    pages = doc_text.split("\f")
    segments: list[tuple[int, str]] = []
    for p_idx, page in enumerate(pages, start=1):
        cleaned = page.strip()
        if not cleaned:
            continue
        lines = cleaned.splitlines()
        if len(cleaned) <= max_chars and len(lines) <= max_lines:
            segments.append((p_idx, f"[Page {p_idx}]\n{cleaned}"))
            continue
        header_lines = [ln for ln in lines[:4] if ln.strip()][:3]
        header_prefix = "\n".join(header_lines)
        buf: list[str] = []
        buf_chars = 0
        part_num = 0
        for ln in lines:
            if buf and (len(buf) >= max_lines or buf_chars + len(ln) + 1 > max_chars):
                prefix = f"[Page {p_idx} part {part_num + 1}]\n"
                if part_num > 0 and header_prefix:
                    prefix += f"(continued; page header: {header_prefix})\n"
                segments.append((p_idx, prefix + "\n".join(buf)))
                buf = []
                buf_chars = 0
                part_num += 1
            buf.append(ln)
            buf_chars += len(ln) + 1
        if buf:
            prefix = f"[Page {p_idx} part {part_num + 1}]\n" if part_num > 0 else f"[Page {p_idx}]\n"
            if part_num > 0 and header_prefix:
                prefix += f"(continued; page header: {header_prefix})\n"
            segments.append((p_idx, prefix + "\n".join(buf)))

    chunks: list[dict] = []
    cur_texts: list[str] = []
    cur_pages: list[int] = []
    cur_chars = 0
    cur_lines = 0
    last_heading = ""

    def _extract_heading(seg_text: str) -> str:
        for raw_ln in seg_text.splitlines()[1:6]:
            s = " ".join(raw_ln.split())
            if 8 <= len(s) <= 140 and sum(c.isalpha() for c in s) >= 6:
                if re.search(r"(?i)\b(table|schedule|section|part|appendix|exhibit|summary|statement)\b", s):
                    return s
        for raw_ln in seg_text.splitlines()[1:4]:
            s = " ".join(raw_ln.split())
            if 10 <= len(s) <= 120 and sum(c.isalpha() for c in s) > sum(c.isdigit() for c in s) * 2:
                return s
        return ""

    for p_idx, seg in segments:
        seg_lines = seg.count("\n") + 1
        if cur_texts and (
            cur_chars + len(seg) + 2 > max_chars or cur_lines + seg_lines > max_lines
        ):
            chunk_text = "\n\n".join(cur_texts)
            chunks.append(
                {
                    "chunk_idx": len(chunks),
                    "page_start": cur_pages[0],
                    "page_end": cur_pages[-1],
                    "prev_heading": last_heading,
                    "text": chunk_text,
                }
            )
            found_h = _extract_heading(chunk_text)
            if found_h:
                last_heading = found_h
            cur_texts = [seg]
            cur_pages = [p_idx]
            cur_chars = len(seg)
            cur_lines = seg_lines
        else:
            cur_texts.append(seg)
            cur_pages.append(p_idx)
            cur_chars += len(seg) + 2
            cur_lines += seg_lines
    if cur_texts:
        chunks.append(
            {
                "chunk_idx": len(chunks),
                "page_start": cur_pages[0],
                "page_end": cur_pages[-1],
                "prev_heading": last_heading,
                "text": "\n\n".join(cur_texts),
            }
        )
    return chunks


def _needs_vision_fallback(text: str | None, num_pages: int) -> bool:
    if text is None:
        return True
    non_ws = len(re.sub(r"\s+", "", text))
    if non_ws < 40:
        return True
    if num_pages >= 2 and (non_ws / num_pages) < 25:
        return True
    return False


def _decompose_all(meta_rows: list[dict]) -> tuple[dict[str, DecomposedSchema], dict[str, str]]:
    from omni_extract_bench.harness import schema as oeb_schema

    decomposed_by_doc: dict[str, DecomposedSchema] = {}
    canonical_schema_key: dict[str, str] = {}
    for row in meta_rows:
        raw_sc = json.loads(row["raw_schema_json"])
        cleaned_sc = oeb_schema.strip_benchmark_keys(oeb_schema.apply_overlay(raw_sc))
        decomposed_by_doc[row["doc_id"]] = decompose_schema(cleaned_sc)
        canonical_schema_key[row["doc_id"]] = json.dumps(cleaned_sc, sort_keys=True)
    return decomposed_by_doc, canonical_schema_key


def _ordered_scalar_schema_groups(
    meta_rows: list[dict],
    decomposed_by_doc: dict[str, DecomposedSchema],
    canonical_schema_key: dict[str, str],
) -> list[tuple[str, list[dict]]]:
    groups: dict[str, list[dict]] = collections.defaultdict(list)
    for row in meta_rows:
        if decomposed_by_doc[row["doc_id"]].scalar_fields:
            groups[canonical_schema_key[row["doc_id"]]].append(row)
    # Deterministic order: larger shared schemas first, then sorted canonical key.
    return sorted(groups.items(), key=lambda kv: (-len(kv[1]), kv[0]))


def _pack_stage3_waves(
    ordered_groups: list[tuple[str, list[dict]]],
    decomposed_by_doc: dict[str, DecomposedSchema],
    max_queries: int = MAX_QUERIES_PER_STAGE3_WAVE,
) -> list[list[tuple[str, list[dict]]]]:
    """Pack schema groups into balanced GPU waves bounded by total SQL query count."""
    waves: list[list[tuple[str, list[dict]]]] = []
    cur_wave: list[tuple[str, list[dict]]] = []
    cur_q = 0
    for item in ordered_groups:
        decomp = decomposed_by_doc[item[1][0]["doc_id"]]
        n_ext = sum(1 for f in decomp.scalar_fields if f.json_type in ("string", "number", "integer"))
        n_cls = sum(1 for f in decomp.scalar_fields if f.json_type in ("boolean", "enum"))
        q_cost = (
            ((n_ext + MAX_FIELDS_PER_EXTRACT_QUERY - 1) // MAX_FIELDS_PER_EXTRACT_QUERY if n_ext else 0)
            + ((n_cls + MAX_FIELDS_PER_CLASSIFY_QUERY - 1) // MAX_FIELDS_PER_CLASSIFY_QUERY if n_cls else 0)
        )
        if cur_wave and cur_q + q_cost > max_queries:
            waves.append(cur_wave)
            cur_wave = [item]
            cur_q = q_cost
        else:
            cur_wave.append(item)
            cur_q += q_cost
    if cur_wave:
        waves.append(cur_wave)
    return waves


def _score_one_doc(args: tuple[str, str, dict, dict, dict, dict]) -> dict[str, Any]:
    from omni_extract_bench.scorers.field_matching import compare

    doc_id, suite, stats, pred, gold, schema = args
    got = compare.score(pred, gold, schema)
    return {
        "id": doc_id,
        "row": {"suite": suite, **stats},
        **got,
    }


def score_predictions(
    data_dir: Path,
    meta_rows: list[dict],
    predictions: dict[str, dict[str, Any]],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Score predictions with the official OmniExtractBench field_matching scorer."""
    from omni_extract_bench.scorers.field_matching import field_matching

    hf_dir = Path(data_dir) / "hf_dataset"
    tasks = []
    for row in meta_rows:
        doc_id = row["doc_id"]
        gold = json.loads((hf_dir / row["gt_path"]).read_text(encoding="utf-8"))
        schema = json.loads(row["raw_schema_json"])
        pred = predictions.get(doc_id) or {}
        stats = {
            "pages": int(row["pages"]),
            "scanned": bool(row["scanned"]),
            "gold_chars": int(row["gold_chars"]),
            "num_values": int(row["num_values"]),
            "num_null": int(row["num_null"]),
            "max_depth": int(row["max_depth"]),
        }
        tasks.append((doc_id, row["suite"], stats, pred, gold, schema))

    workers = min(8, os.cpu_count() or 1, max(1, len(tasks)))
    if workers > 1 and len(tasks) > 1:
        with concurrent.futures.ProcessPoolExecutor(max_workers=workers) as pool:
            lines = list(pool.map(_score_one_doc, tasks))
    else:
        lines = [_score_one_doc(t) for t in tasks]

    summary = field_matching.summarize(lines)
    return summary, lines


def _run_stage12(
    session,
    data_dir: Path,
    meta_rows: list[dict],
    output_dir: Path,
) -> dict[str, Any]:
    import quail

    parse_sql = _strip_sql_comments((QUERIES_DIR / "parse_pdfs.sql").read_text(encoding="utf-8"))
    ocr_sql = _strip_sql_comments((QUERIES_DIR / "ocr_scanned_pages.sql").read_text(encoding="utf-8"))
    single_schema_sql = _strip_sql_comments(
        (QUERIES_DIR / "extract_single_schema.sql").read_text(encoding="utf-8")
    )

    meta_by_id = {r["doc_id"]: r for r in meta_rows}
    doc_texts: dict[str, str] = {}
    docs_parsed_by_text = 0
    docs_parsed_by_vision = 0
    docs_fallback_to_vision = 0
    ocr_gpu_wall_s = 0.0
    boot_s = 0.0
    fresh_tokens = 0
    quail_usd = 0.0
    plan_saved = False

    t_parse = time.perf_counter()
    digital_rows = [r for r in meta_rows if not r["scanned"]]
    vision_queue: list[dict] = [r for r in meta_rows if r["scanned"]]

    for b_idx, start in enumerate(range(0, len(digital_rows), 150)):
        batch_rows = digital_rows[start : start + 150]
        pdf_table = build_pdf_table(data_dir, batch_rows)
        tbl_name = f"documents_{b_idx}"
        session.register(tbl_name, quail.DocumentProvider.from_table(pdf_table, id_col="doc_id"))
        if not plan_saved:
            plan_text = session.sql(
                single_schema_sql.replace("FROM documents d", f"FROM {tbl_name} d")
            ).explain()
            (output_dir / "plan.txt").write_text(plan_text + "\n", encoding="utf-8")
            plan_saved = True
        res = session.sql(parse_sql.replace("FROM documents d", f"FROM {tbl_name} d")).run()
        for r in _strip_table_qualifiers(res.collect()).to_pylist():
            did = r["doc_id"]
            txt = r["doc_text"]
            if _needs_vision_fallback(txt, int(meta_by_id[did]["pages"])):
                vision_queue.append(meta_by_id[did])
                docs_fallback_to_vision += 1
            else:
                doc_texts[did] = txt or ""
                docs_parsed_by_text += 1
    parse_cpu_s = time.perf_counter() - t_parse
    print(
        f"[Stage 1] AI.PARSE_DOCUMENT parsed {docs_parsed_by_text} digital PDFs in "
        f"{parse_cpu_s:.1f}s (routed {len(vision_queue)} PDFs to vision OCR: "
        f"{len(vision_queue) - docs_fallback_to_vision} scanned + "
        f"{docs_fallback_to_vision} empty/fallback)",
        flush=True,
    )

    if vision_queue:
        vision_queue.sort(key=lambda r: (r["pages"], r["doc_id"]))
        ocr_batches: list[list[dict]] = []
        cur_b: list[dict] = []
        cur_pg = 0
        for r in vision_queue:
            pg = int(r["pages"])
            if cur_b and cur_pg + pg > OCR_BATCH_MAX_PAGES:
                ocr_batches.append(cur_b)
                cur_b = [r]
                cur_pg = pg
            else:
                cur_b.append(r)
                cur_pg += pg
        if cur_b:
            ocr_batches.append(cur_b)

        pages_by_doc: dict[str, dict[int, str]] = collections.defaultdict(dict)
        for b_idx, b_rows in enumerate(ocr_batches):
            b_pages = sum(int(r["pages"]) for r in b_rows)
            pdf_table = build_pdf_table(data_dir, b_rows)
            tbl_name = f"scanned_documents_{b_idx}"
            session.register(
                tbl_name, quail.DocumentProvider.from_table(pdf_table, id_col="doc_id")
            )
            t0 = time.perf_counter()
            res = session.sql(
                ocr_sql.replace("FROM scanned_documents d", f"FROM {tbl_name} d")
            ).run()
            dt = time.perf_counter() - t0
            tot = _report_totals(res.report)
            ocr_gpu_wall_s += tot["wall_s"] if tot["wall_s"] > 0 else dt
            boot_s += tot["boot_s"]
            fresh_tokens += int(tot["fresh_tokens"])
            quail_usd += float(tot["usd_per_query"])
            for row_out in _strip_table_qualifiers(res.collect()).to_pylist():
                did = row_out["doc_id"]
                pnum = int(row_out["page_num"] or 0)
                pages_by_doc[did][pnum] = row_out["page_text"] or ""
            print(
                f"  [Stage 2] OCR batch {b_idx + 1}/{len(ocr_batches)} "
                f"({len(b_rows)} docs, {b_pages} pages) in {dt:.1f}s "
                f"(gpu={tot['wall_s']:.1f}s, boot={tot['boot_s']:.1f}s)",
                flush=True,
            )

        for r in vision_queue:
            did = r["doc_id"]
            page_map = pages_by_doc.get(did, {})
            ordered_pages = [page_map[p] for p in sorted(page_map)]
            doc_texts[did] = "\f".join(ordered_pages)
            docs_parsed_by_vision += 1

    return {
        "parse_cpu_s": parse_cpu_s,
        "ocr_gpu_wall_s": ocr_gpu_wall_s,
        "boot_s": boot_s,
        "fresh_tokens": fresh_tokens,
        "quail_usd": quail_usd,
        "docs_parsed_by_text": docs_parsed_by_text,
        "docs_parsed_by_vision": docs_parsed_by_vision,
        "docs_fallback_to_vision": docs_fallback_to_vision,
        "doc_texts": doc_texts,
    }


def _run_stage3_wave(
    session,
    wave_groups: list[tuple[str, list[dict]]],
    decomposed_by_doc: dict[str, DecomposedSchema],
    doc_texts: dict[str, str],
    wave_label: str = "all",
) -> dict[str, Any]:
    """Run AI.EXTRACT + AI.EXTRACT_SPAN, AI.CLASSIFY, and AI.MAP gap-fill for a wave of schemas."""
    import pyarrow as pa
    import quail

    gapfill_sql = _strip_sql_comments((QUERIES_DIR / "gapfill_scalars.sql").read_text(encoding="utf-8"))
    scalar_values_by_doc: dict[str, dict[str, Any]] = collections.defaultdict(dict)
    citations_by_doc: dict[str, dict[str, dict[str, Any]]] = collections.defaultdict(dict)
    gpu_s = 0.0
    boot_s = 0.0
    fresh_tokens = 0
    quail_usd = 0.0
    queries_run = 0
    t_start = time.perf_counter()

    registered: list[tuple[str, DecomposedSchema, dict[str, dict], list[dict]]] = []
    for g_idx, (_, group_rows) in enumerate(wave_groups):
        decomp = decomposed_by_doc[group_rows[0]["doc_id"]]
        chunk_rows = []
        for row in group_rows:
            did = row["doc_id"]
            full_text = doc_texts.get(did, "")
            all_chunks = _chunk_text_for_scalar_extract(full_text)
            if len(all_chunks) > SCALAR_MAX_CHUNKS_PER_DOC:
                all_chunks = all_chunks[: SCALAR_MAX_CHUNKS_PER_DOC - 1] + [all_chunks[-1]]
            for ch in all_chunks:
                chunk_rows.append(
                    {
                        "row_id": f"{did}__ch{ch['chunk_idx']}",
                        "doc_id": did,
                        "chunk_idx": ch["chunk_idx"],
                        "char_offset": ch["char_offset"],
                        "doc_text": ch["text"],
                    }
                )
        if not chunk_rows:
            continue
        extract_tbl = pa.Table.from_pylist(chunk_rows)
        chunk_meta = {r["row_id"]: r for r in chunk_rows}
        tbl_name = f"extract_docs_{g_idx}"
        session.register(tbl_name, quail.DocumentProvider.from_table(extract_tbl, id_col="row_id"))
        registered.append((tbl_name, decomp, chunk_meta, group_rows))

    # Pass 3A: AI.EXTRACT + AI.EXTRACT_SPAN
    for tbl_name, decomp, chunk_meta, _ in registered:
        ext_fields = [
            f for f in decomp.scalar_fields if f.json_type in ("string", "number", "integer")
        ]
        for f_start in range(0, len(ext_fields), MAX_FIELDS_PER_EXTRACT_QUERY):
            field_batch = ext_fields[f_start : f_start + MAX_FIELDS_PER_EXTRACT_QUERY]
            sql = build_extract_only_sql(
                tbl_name, field_batch, doc_col="doc_text", id_col="row_id", include_spans=True
            )
            res = session.sql(sql).run()
            tot = _report_totals(res.report)
            gpu_s += tot["wall_s"]
            boot_s += tot["boot_s"]
            fresh_tokens += int(tot["fresh_tokens"])
            quail_usd += float(tot["usd_per_query"])
            queries_run += 1

            out_rows = _strip_table_qualifiers(res.collect()).to_pylist()
            out_rows.sort(
                key=lambda r: (chunk_meta[r["row_id"]]["doc_id"], chunk_meta[r["row_id"]]["chunk_idx"])
            )
            field_by_key = {f.sql_key: f for f in field_batch}
            for r_out in out_rows:
                cm = chunk_meta[r_out["row_id"]]
                did = cm["doc_id"]
                char_offset = int(cm["char_offset"])
                full_text = doc_texts.get(did, "")
                extracted_struct = r_out.get("extracted") or {}
                spans_struct = r_out.get("spans") or {}
                for f in field_batch:
                    k = f.sql_key
                    if k in scalar_values_by_doc[did]:
                        continue
                    val = extracted_struct.get(k)
                    if val is not None and str(val).strip():
                        scalar_values_by_doc[did][k] = val
                        sp = spans_struct.get(k)
                        if isinstance(sp, dict) and sp.get("start") is not None:
                            abs_start = char_offset + int(sp["start"])
                            abs_end = char_offset + int(sp["end"])
                            page_num = full_text[:abs_start].count("\f") + 1
                            citations_by_doc[did][field_by_key[k].dotted_path] = {
                                "method": "AI.EXTRACT_SPAN",
                                "page": page_num,
                                "start": abs_start,
                                "end": abs_end,
                                "quote": full_text[abs_start:abs_end],
                            }

    # Pass 3B: AI.CLASSIFY for booleans and enums
    for tbl_name, decomp, chunk_meta, _ in registered:
        cls_fields = [f for f in decomp.scalar_fields if f.json_type in ("boolean", "enum")]
        for f_start in range(0, len(cls_fields), MAX_FIELDS_PER_CLASSIFY_QUERY):
            field_batch = cls_fields[f_start : f_start + MAX_FIELDS_PER_CLASSIFY_QUERY]
            sql = build_classify_only_sql(
                tbl_name, field_batch, doc_col="doc_text", id_col="row_id"
            )
            res = session.sql(sql).run()
            tot = _report_totals(res.report)
            gpu_s += tot["wall_s"]
            boot_s += tot["boot_s"]
            fresh_tokens += int(tot["fresh_tokens"])
            quail_usd += float(tot["usd_per_query"])
            queries_run += 1

            out_rows = _strip_table_qualifiers(res.collect()).to_pylist()
            out_rows.sort(
                key=lambda r: (chunk_meta[r["row_id"]]["doc_id"], chunk_meta[r["row_id"]]["chunk_idx"])
            )
            for r_out in out_rows:
                did = chunk_meta[r_out["row_id"]]["doc_id"]
                for f in field_batch:
                    k = f.sql_key
                    if k in scalar_values_by_doc[did]:
                        continue
                    val = r_out.get(k)
                    if val is not None and str(val).strip() not in ("", "null", "__NULL__"):
                        scalar_values_by_doc[did][k] = val

    wall_s = time.perf_counter() - t_start
    print(
        f"[Stage 3 wave {wave_label}] {queries_run} queries "
        f"in {wall_s:.1f}s wall (gpu={gpu_s:.1f}s, boot={boot_s:.1f}s)",
        flush=True,
    )
    return {
        "gpu_s": gpu_s,
        "wall_s": wall_s,
        "boot_s": boot_s,
        "fresh_tokens": fresh_tokens,
        "quail_usd": quail_usd,
        "queries_run": queries_run,
        "scalar_values_by_doc": dict(scalar_values_by_doc),
        "citations_by_doc": dict(citations_by_doc),
    }


def _build_array_work(
    meta_rows: list[dict],
    decomposed_by_doc: dict[str, DecomposedSchema],
    doc_texts: dict[str, str],
) -> tuple[dict[str, list[dict]], dict[str, str], list[dict[str, Any]]]:
    doc_array_chunks: dict[str, list[dict]] = {}
    doc_headers: dict[str, str] = {}
    route_rows: list[dict[str, Any]] = []
    for row in meta_rows:
        did = row["doc_id"]
        decomp = decomposed_by_doc[did]
        if not decomp.array_fields:
            continue
        full_text = doc_texts.get(did, "")
        text_chunks = _chunk_text_for_arrays(full_text)
        if not text_chunks:
            continue
        doc_array_chunks[did] = text_chunks
        first_page = full_text.split("\f", 1)[0].strip()
        header = first_page[:DOC_HEADER_MAX_CHARS].strip()
        doc_headers[did] = header
        if len(decomp.array_fields) >= 3 and len(text_chunks) >= 2:
            for ch in text_chunks:
                route_rows.append(
                    {
                        "route_id": f"{did}::c{ch['chunk_idx']}",
                        "doc_id": did,
                        "chunk_idx": ch["chunk_idx"],
                        "prompt_input": build_route_arrays_prompt(
                            decomp.array_fields,
                            header,
                            ch.get("prev_heading", ""),
                            ch["text"],
                        ),
                    }
                )
    return doc_array_chunks, doc_headers, route_rows


def _build_array_chunk_rows(
    meta_rows: list[dict],
    decomposed_by_doc: dict[str, DecomposedSchema],
    doc_array_chunks: dict[str, list[dict]],
    doc_headers: dict[str, str],
    routed_targets: dict[tuple[str, int], list[int]],
) -> tuple[list[dict[str, Any]], dict[tuple[str, str], ArrayFieldSpec], dict[str, tuple[int, int]]]:
    array_chunk_rows: list[dict[str, Any]] = []
    array_spec_lookup: dict[tuple[str, str], ArrayFieldSpec] = {}
    chunk_page_lookup: dict[str, tuple[int, int]] = {}
    for row in meta_rows:
        did = row["doc_id"]
        decomp = decomposed_by_doc[did]
        text_chunks = doc_array_chunks.get(did)
        if not text_chunks or not decomp.array_fields:
            continue
        header = doc_headers.get(did, "")
        header_block = f"DOCUMENT HEADER (Page 1):\n{header}\n\n" if header else ""
        used_routing = len(decomp.array_fields) >= 3 and len(text_chunks) >= 2
        for arr_idx, arr in enumerate(decomp.array_fields):
            array_spec_lookup[(did, arr.key)] = arr
            spec_text = build_array_prompt_spec(arr)
            for ch in text_chunks:
                if used_routing:
                    matched = routed_targets.get((did, ch["chunk_idx"]), [])
                    if arr_idx not in matched:
                        continue
                cid = f"{did}::{arr.key}::c{ch['chunk_idx']}"
                chunk_page_lookup[cid] = (ch["page_start"], ch["page_end"])
                prev_h = ch.get("prev_heading", "")
                prev_block = f"PREVIOUS PAGE HEADING: {prev_h}\n\n" if prev_h else ""
                prompt_input = (
                    f"DOCUMENT EXCERPT:\n{ch['text'][:7000]}\n\n"
                    f"{prev_block}{header_block}{spec_text[:4500]}"
                )
                array_chunk_rows.append(
                    {
                        "chunk_id": cid,
                        "doc_id": did,
                        "array_key": arr.key,
                        "chunk_idx": ch["chunk_idx"],
                        "prompt_input": prompt_input,
                    }
                )
    return array_chunk_rows, array_spec_lookup, chunk_page_lookup


def _finalize_and_score(
    *,
    data_dir: Path,
    output_dir: Path,
    meta_rows: list[dict],
    decomposed_by_doc: dict[str, DecomposedSchema],
    doc_texts: dict[str, str],
    scalar_values_by_doc: dict[str, dict[str, Any]],
    array_values_by_doc: dict[str, dict[str, list[Any]]],
    citations_by_doc: dict[str, dict[str, Any]],
    model: str,
    device: str,
    gpus: int,
    stats_in: dict[str, Any],
) -> dict[str, Any]:
    output_dir.mkdir(parents=True, exist_ok=True)
    total_pages = sum(int(r["pages"]) for r in meta_rows)

    predictions: dict[str, dict[str, Any]] = {}
    for row in meta_rows:
        did = row["doc_id"]
        predictions[did] = assemble_document_json(
            decomposed_by_doc[did],
            scalar_values_by_doc.get(did, {}),
            array_values_by_doc.get(did, {}),
        )

    t_score = time.perf_counter()
    oeb_summary, score_lines = score_predictions(data_dir, meta_rows, predictions)
    score_cpu_s = time.perf_counter() - t_score

    ocr_gpu_s = float(stats_in["ocr_gpu_wall_s"])
    scalar_gpu_s = float(stats_in["scalar_gpu_wall_s"])
    array_gpu_s = float(stats_in["array_gpu_wall_s"])
    gpu_execution_s = ocr_gpu_s + scalar_gpu_s + array_gpu_s
    gpu_hours = gpu_execution_s / 3600.0
    gpu_cost_usd = gpu_hours * H100_MODAL_USD_PER_HOUR * gpus
    usd_per_1k_pages = gpu_cost_usd / (total_pages / 1000.0) if total_pages else 0.0

    parse_cpu_s = float(stats_in["parse_cpu_s"])
    boot_s = float(stats_in["boot_s"])
    active_pipeline_s = (
        parse_cpu_s
        + ocr_gpu_s
        + float(stats_in["scalar_wall_clock_s"])
        + float(stats_in["array_wall_clock_s"])
        + boot_s
    )
    active_cost_usd = (active_pipeline_s / 3600.0) * H100_MODAL_USD_PER_HOUR * gpus
    active_usd_per_1k_pages = active_cost_usd / (total_pages / 1000.0) if total_pages else 0.0

    examples = []
    score_by_id = {line["id"]: line for line in score_lines}
    by_suite_ex: dict[str, list[dict]] = collections.defaultdict(list)
    for row in meta_rows:
        by_suite_ex[row["suite"]].append(row)
    picked_examples: list[dict] = []
    for sname in sorted(by_suite_ex):
        s_rows = sorted(
            by_suite_ex[sname],
            key=lambda r: (-float(score_by_id.get(r["doc_id"], {}).get("accuracy", 0.0)), r["pages"]),
        )
        picked_examples.extend(s_rows[:5])
    for row in picked_examples:
        did = row["doc_id"]
        sc_line = score_by_id.get(did, {})
        examples.append(
            {
                "doc_id": did,
                "suite": row["suite"],
                "pages": row["pages"],
                "scanned": row["scanned"],
                "accuracy": round(float(sc_line.get("accuracy", 0.0)), 4),
                "matched": sc_line.get("matched", 0),
                "total": sc_line.get("total", 0),
                "prediction": predictions[did],
                "citations": citations_by_doc.get(did, {}),
                "text_preview": doc_texts.get(did, "")[:2000],
            }
        )

    summary = {
        "quail_model": model,
        "device": device,
        "gpus": gpus,
        "hf_dataset_rev": HF_DATASET_REV,
        "docs": len(meta_rows),
        "pages": total_pages,
        "parse_breakdown": {
            "ai_parse_document_docs": int(stats_in["docs_parsed_by_text"]),
            "ai_pdf_pages_vision_docs": int(stats_in["docs_parsed_by_vision"]),
            "digital_fallback_to_vision_docs": int(stats_in["docs_fallback_to_vision"]),
        },
        "timing_s": {
            "parse_cpu_s": round(parse_cpu_s, 2),
            "ocr_gpu_wall_s": round(ocr_gpu_s, 2),
            "scalar_gpu_wall_s": round(scalar_gpu_s, 2),
            "scalar_wall_clock_s": round(float(stats_in["scalar_wall_clock_s"]), 2),
            "array_gpu_wall_s": round(array_gpu_s, 2),
            "array_wall_clock_s": round(float(stats_in["array_wall_clock_s"]), 2),
            "gpu_execution_s": round(gpu_execution_s, 2),
            "boot_s": round(boot_s, 2),
            "score_cpu_s": round(score_cpu_s, 2),
            "total_wall_s": round(active_pipeline_s + score_cpu_s, 2),
        },
        "tokens": {
            "fresh_tokens": int(stats_in["fresh_tokens"]),
            "scalar_queries_run": int(stats_in["scalar_queries_run"]),
            "array_chunks_run": int(stats_in["array_chunks_run"]),
        },
        "cost": {
            "h100_modal_usd_per_hour": H100_MODAL_USD_PER_HOUR,
            "gpu_hours": round(gpu_hours, 5),
            "gpu_cost_usd": round(gpu_cost_usd, 4),
            "usd_per_1k_pages": round(usd_per_1k_pages, 4),
            "end_to_end_usd_including_boot": round(active_cost_usd, 4),
            "end_to_end_usd_per_1k_pages": round(active_usd_per_1k_pages, 4),
            "quail_reported_usd": round(float(stats_in["quail_usd"]), 4),
        },
        "omni_extract_bench": oeb_summary,
    }

    (output_dir / "summary.json").write_text(
        json.dumps(summary, indent=2) + "\n", encoding="utf-8"
    )
    with (output_dir / "scores.jsonl").open("w", encoding="utf-8") as fh:
        for line in score_lines:
            fh.write(json.dumps(line) + "\n")
    (output_dir / "example_extractions.json").write_text(
        json.dumps(examples, indent=2, default=str) + "\n", encoding="utf-8"
    )

    print("\n=== OmniExtractBench Results ===", flush=True)
    print(
        f"Overall accuracy: {100.0 * oeb_summary['accuracy']:.2f}% "
        f"(precision={100.0 * oeb_summary['precision']:.2f}%, "
        f"recall={100.0 * oeb_summary['recall']:.2f}%)",
        flush=True,
    )
    for suite_name, sdata in sorted(oeb_summary["per_suite"].items()):
        print(
            f"  {suite_name:14s}: {100.0 * sdata['accuracy']:5.2f}% "
            f"({sdata['rows']} docs, misread={100.0 * sdata['misread_rate']:.2f}%, "
            f"unfound={100.0 * sdata['unfound_rate']:.2f}%)",
            flush=True,
        )
    print(
        f"GPU time: {gpu_execution_s:.1f}s ({gpu_hours:.4f} H100-hr) -> "
        f"${gpu_cost_usd:.4f} total (${usd_per_1k_pages:.2f} / 1k pages; "
        f"${active_usd_per_1k_pages:.2f} / 1k pages incl. boot & CPU)",
        flush=True,
    )
    return summary


def run_pipeline(
    *,
    data_dir: Path = DEFAULT_DATA_DIR,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    model: str = DEFAULT_MODEL,
    device: str = DEFAULT_DEVICE,
    gpus: int = 1,
    suites: list[str] | None = None,
    doc_ids: list[str] | None = None,
    limit: int | None = None,
    explain_only: bool = False,
) -> dict[str, Any]:
    """Single-process execution for local GPU runs, smoke tests, and CPU `--explain-only`."""
    import pyarrow as pa
    import quail

    meta_rows = load_documents_meta(data_dir, suites=suites, doc_ids=doc_ids, limit=limit)
    if not meta_rows:
        raise RuntimeError("No documents selected.")

    total_pages = sum(int(r["pages"]) for r in meta_rows)
    output_dir.mkdir(parents=True, exist_ok=True)
    single_schema_sql = _strip_sql_comments(
        (QUERIES_DIR / "extract_single_schema.sql").read_text(encoding="utf-8")
    )
    route_sql = _strip_sql_comments((QUERIES_DIR / "route_arrays.sql").read_text(encoding="utf-8"))
    array_sql = _strip_sql_comments((QUERIES_DIR / "extract_arrays.sql").read_text(encoding="utf-8"))

    decomposed_by_doc, canonical_schema_key = _decompose_all(meta_rows)
    config = quail.EngineConfig(model=model, device=device, gpus=gpus)

    if explain_only:
        pdf_table = build_pdf_table(data_dir, meta_rows)
        with quail.Session(config=config) as session:
            session.register("documents", quail.DocumentProvider.from_table(pdf_table, id_col="doc_id"))
            plan_text = session.sql(single_schema_sql).explain()
            (output_dir / "plan.txt").write_text(plan_text + "\n", encoding="utf-8")
            print(plan_text)
        return {
            "mode": "explain_only",
            "model": model,
            "device": device,
            "gpus": gpus,
            "docs": len(meta_rows),
            "pages": total_pages,
            "plan_path": str(output_dir / "plan.txt"),
        }

    with quail.Session(config=config) as session:
        s12 = _run_stage12(session, data_dir, meta_rows, output_dir)
        doc_texts = s12["doc_texts"]

        ordered_groups = _ordered_scalar_schema_groups(
            meta_rows, decomposed_by_doc, canonical_schema_key
        )
        s3 = _run_stage3_wave(session, ordered_groups, decomposed_by_doc, doc_texts)

        doc_array_chunks, doc_headers, route_rows = _build_array_work(
            meta_rows, decomposed_by_doc, doc_texts
        )
        routed_targets: dict[tuple[str, int], list[int]] = {}
        array_gpu_s = 0.0
        array_boot_s = 0.0
        array_fresh_tokens = 0
        array_quail_usd = 0.0
        t_arr = time.perf_counter()

        if route_rows:
            for rb_idx, rb_start in enumerate(range(0, len(route_rows), ARRAY_MAP_BATCH_SIZE)):
                rb_rows = route_rows[rb_start : rb_start + ARRAY_MAP_BATCH_SIZE]
                rt_name = f"array_route_chunks_{rb_idx}"
                session.register(
                    rt_name,
                    quail.DocumentProvider.from_table(pa.Table.from_pylist(rb_rows), id_col="route_id"),
                )
                t0 = time.perf_counter()
                res = session.sql(
                    route_sql.replace("FROM array_route_chunks r", f"FROM {rt_name} r")
                ).run()
                dt = time.perf_counter() - t0
                tot = _report_totals(res.report)
                array_gpu_s += tot["wall_s"] if tot["wall_s"] > 0 else dt
                array_boot_s += tot["boot_s"]
                array_fresh_tokens += int(tot["fresh_tokens"])
                array_quail_usd += float(tot["usd_per_query"])
                for r_out in _strip_table_qualifiers(res.collect()).to_pylist():
                    did = r_out["doc_id"]
                    cidx = int(r_out["chunk_idx"])
                    routed_targets[(did, cidx)] = decode_routed_indices(
                        r_out.get("matched_indices_json") or "",
                        len(decomposed_by_doc[did].array_fields),
                    )

        array_chunk_rows, array_spec_lookup, chunk_page_lookup = _build_array_chunk_rows(
            meta_rows, decomposed_by_doc, doc_array_chunks, doc_headers, routed_targets
        )
        array_values_by_doc: dict[str, dict[str, list[Any]]] = collections.defaultdict(
            lambda: collections.defaultdict(list)
        )
        citations_by_doc: dict[str, dict[str, Any]] = collections.defaultdict(dict)
        for did, cmap in s3["citations_by_doc"].items():
            citations_by_doc[did].update(cmap)

        for b_idx, b_start in enumerate(range(0, len(array_chunk_rows), ARRAY_MAP_BATCH_SIZE)):
            b_rows = array_chunk_rows[b_start : b_start + ARRAY_MAP_BATCH_SIZE]
            tbl_name = f"array_chunks_{b_idx}"
            session.register(
                tbl_name,
                quail.DocumentProvider.from_table(pa.Table.from_pylist(b_rows), id_col="chunk_id"),
            )
            t0 = time.perf_counter()
            res = session.sql(array_sql.replace("FROM array_chunks c", f"FROM {tbl_name} c")).run()
            dt = time.perf_counter() - t0
            tot = _report_totals(res.report)
            array_gpu_s += tot["wall_s"] if tot["wall_s"] > 0 else dt
            array_boot_s += tot["boot_s"]
            array_fresh_tokens += int(tot["fresh_tokens"])
            array_quail_usd += float(tot["usd_per_query"])
            out_rows = _strip_table_qualifiers(res.collect()).to_pylist()
            out_rows.sort(key=lambda r: (r["doc_id"], r["array_key"], int(r["chunk_idx"])))
            for r_out in out_rows:
                did = r_out["doc_id"]
                akey = r_out["array_key"]
                decoded = decode_array_chunk(
                    r_out.get("items_json") or "", array_spec_lookup[(did, akey)]
                )
                if decoded:
                    array_values_by_doc[did][akey].extend(decoded)
                    p_start, p_end = chunk_page_lookup[r_out["chunk_id"]]
                    cit = citations_by_doc[did].setdefault(
                        akey, {"method": "page_chunk", "pages": []}
                    )
                    for p in range(p_start, p_end + 1):
                        if p not in cit["pages"]:
                            cit["pages"].append(p)
        array_wall_s = time.perf_counter() - t_arr

    return _finalize_and_score(
        data_dir=data_dir,
        output_dir=output_dir,
        meta_rows=meta_rows,
        decomposed_by_doc=decomposed_by_doc,
        doc_texts=doc_texts,
        scalar_values_by_doc=s3["scalar_values_by_doc"],
        array_values_by_doc=array_values_by_doc,
        citations_by_doc=citations_by_doc,
        model=model,
        device=device,
        gpus=gpus,
        stats_in={
            "parse_cpu_s": s12["parse_cpu_s"],
            "ocr_gpu_wall_s": s12["ocr_gpu_wall_s"],
            "scalar_gpu_wall_s": s3["gpu_s"],
            "scalar_wall_clock_s": s3["wall_s"],
            "array_gpu_wall_s": array_gpu_s,
            "array_wall_clock_s": array_wall_s,
            "boot_s": s12["boot_s"] + s3["boot_s"] + array_boot_s,
            "fresh_tokens": s12["fresh_tokens"] + s3["fresh_tokens"] + array_fresh_tokens,
            "quail_usd": s12["quail_usd"] + s3["quail_usd"] + array_quail_usd,
            "scalar_queries_run": s3["queries_run"],
            "array_chunks_run": len(array_chunk_rows),
            "docs_parsed_by_text": s12["docs_parsed_by_text"],
            "docs_parsed_by_vision": s12["docs_parsed_by_vision"],
            "docs_fallback_to_vision": s12["docs_fallback_to_vision"],
        },
    )


def _ignore_local_artifacts(path: Path) -> bool:
    parts = set(path.parts)
    return bool(
        parts
        & {
            "data",
            "outputs",
            "outputs_smoke",
            "outputs_smoke_v2",
            "outputs_smoke_v3",
            "results",
            "__pycache__",
            ".venv",
            ".pytest_cache",
        }
    )


if modal is not None:
    app = modal.App("quail-example-omni-extract")

    hf_cache = modal.Volume.from_name("quail-hf-cache", create_if_missing=True)
    kernel_cache = modal.Volume.from_name("quail-kernel-cache", create_if_missing=True)
    data_cache = modal.Volume.from_name("quail-examples-omni-extract-data", create_if_missing=True)

    _QUAIL_MAIN_REV = "35f495a4"
    _QUAIL_NATIVE_KEY = "e6da8ba114019887"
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
        .run_commands(
            "printf '%s\\n' " + " ".join(f"'{o}'" for o in _OVERRIDES) + " > /tmp/overrides.txt"
        )
        .uv_pip_install(
            "quail-engine>=0.2.0",
            "omni-extract-bench>=1.5.0",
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

    cpu_image = (
        modal.Image.debian_slim(python_version="3.12")
        .pip_install("pyarrow>=20.0.0", "omni-extract-bench>=1.5.0", "huggingface-hub>=0.25.0")
        .add_local_dir(
            EXAMPLE_DIR,
            remote_path=REMOTE_EXAMPLE_DIR,
            ignore=_ignore_local_artifacts,
        )
    )

    def _ensure_dataset_on_volume(data_dir: Path, force_download: bool = False) -> None:
        meta_path = data_dir / "documents_meta.parquet"
        summary_path = data_dir / "dataset_summary.json"
        needs_prepare = force_download or not meta_path.exists()
        if not needs_prepare and summary_path.exists():
            cached = json.loads(summary_path.read_text(encoding="utf-8"))
            if (
                cached.get("schema_version") != DATA_SCHEMA_VERSION
                or cached.get("hf_dataset_rev") != HF_DATASET_REV
                or not cached.get("downloaded_full")
            ):
                needs_prepare = True
        if needs_prepare:
            print("Downloading full OmniExtractBench dataset into /vol/data ...", flush=True)
            download_and_prepare(data_dir=data_dir, limit=None, force_download=force_download)
            data_cache.commit()

    @app.function(
        image=gpu_image,
        gpu="H100!",
        timeout=7_200,
        memory=65_536,
        cpu=8,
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
        suites: list[str] | None = None,
        doc_ids: list[str] | None = None,
        limit: int | None = None,
        force_download: bool = False,
    ) -> dict[str, Any]:
        """Single-container GPU run (used for smoke tests and subset runs)."""
        if REMOTE_EXAMPLE_DIR not in sys.path:
            sys.path.insert(0, REMOTE_EXAMPLE_DIR)
        data_cache.reload()
        for vol in (hf_cache, kernel_cache):
            try:
                vol.reload()
            except Exception:
                pass
        data_dir = Path("/vol/data")
        _ensure_dataset_on_volume(data_dir, force_download=force_download)

        remote_out = Path("/tmp/omni_extract_outputs")
        summary = run_pipeline(
            data_dir=data_dir,
            output_dir=remote_out,
            model=model,
            device=device,
            gpus=gpus,
            suites=suites,
            doc_ids=doc_ids,
            limit=limit,
        )
        hf_cache.commit()
        kernel_cache.commit()
        artifacts = {
            name: (remote_out / name).read_text(encoding="utf-8")
            for name in ARTIFACT_FILES
            if (remote_out / name).exists()
        }
        return {"summary": summary, "artifacts": artifacts}

    @app.function(
        image=gpu_image,
        gpu="H100!",
        timeout=3_600,
        memory=65_536,
        cpu=8,
        single_use_containers=True,
        volumes={
            "/root/.cache/huggingface": hf_cache,
            "/root/.cache/kernels": kernel_cache,
            "/vol/data": data_cache,
        },
    )
    def run_full_stage_gpu(
        *,
        stage: str,
        wave_idx: int = 0,
        model: str = DEFAULT_MODEL,
        device: str = DEFAULT_DEVICE,
        gpus: int = 1,
        force_download: bool = False,
        resume: bool = True,
    ) -> dict[str, Any]:
        """Run one bounded checkpointed GPU stage of the full 620-doc benchmark."""
        import pyarrow as pa
        import quail

        if REMOTE_EXAMPLE_DIR not in sys.path:
            sys.path.insert(0, REMOTE_EXAMPLE_DIR)
        data_cache.reload()
        for vol in (hf_cache, kernel_cache):
            try:
                vol.reload()
            except Exception:
                pass
        data_dir = Path("/vol/data")
        ckpt_dir = data_dir / "run_checkpoint"
        ckpt_dir.mkdir(parents=True, exist_ok=True)
        _ensure_dataset_on_volume(data_dir, force_download=force_download)

        meta_rows = load_documents_meta(data_dir)
        decomposed_by_doc, canonical_schema_key = _decompose_all(meta_rows)
        config = quail.EngineConfig(model=model, device=device, gpus=gpus)

        if stage == "stage12":
            ckpt = ckpt_dir / "stage12_texts.json"
            if resume and ckpt.exists():
                print("[Stage 1-2] Checkpoint already exists; skipping.", flush=True)
                return {"stage": "stage12", "status": "cached"}
            with quail.Session(config=config) as session:
                s12 = _run_stage12(session, data_dir, meta_rows, ckpt_dir)
            ckpt.write_text(json.dumps(s12), encoding="utf-8")
            data_cache.commit()
            hf_cache.commit()
            kernel_cache.commit()
            return {"stage": "stage12", "status": "done", "ocr_gpu_wall_s": s12["ocr_gpu_wall_s"]}

        s12 = json.loads((ckpt_dir / "stage12_texts.json").read_text(encoding="utf-8"))
        # Strip non-whitespace ASCII control chars that can corrupt tokenization.
        doc_texts = {
            k: re.sub(r"[\x00-\x08\x0b\x0e-\x1f\x7f]", " ", v or "")
            for k, v in s12["doc_texts"].items()
        }

        if stage == "stage3_wave":
            ckpt = ckpt_dir / f"stage3_wave_{wave_idx}.json"
            if resume and ckpt.exists():
                print(f"[Stage 3 wave {wave_idx}] Checkpoint already exists; skipping.", flush=True)
                return {"stage": "stage3_wave", "wave_idx": wave_idx, "status": "cached"}
            ordered_groups = _ordered_scalar_schema_groups(
                meta_rows, decomposed_by_doc, canonical_schema_key
            )
            waves = _pack_stage3_waves(ordered_groups, decomposed_by_doc)
            if wave_idx >= len(waves):
                return {"stage": "stage3_wave", "wave_idx": wave_idx, "status": "empty"}
            wave_groups = waves[wave_idx]
            with quail.Session(config=config) as session:
                if wave_idx == 0 and not (ckpt_dir / "plan.txt").exists():
                    sample_tbl = build_pdf_table(data_dir, meta_rows[:1])
                    session.register(
                        "documents_plan",
                        quail.DocumentProvider.from_table(sample_tbl, id_col="doc_id"),
                    )
                    single_schema_sql = _strip_sql_comments(
                        (QUERIES_DIR / "extract_single_schema.sql").read_text(encoding="utf-8")
                    )
                    plan_txt = session.sql(
                        single_schema_sql.replace("FROM documents d", "FROM documents_plan d")
                    ).explain()
                    (ckpt_dir / "plan.txt").write_text(plan_txt + "\n", encoding="utf-8")
                out = _run_stage3_wave(
                    session, wave_groups, decomposed_by_doc, doc_texts, wave_label=str(wave_idx)
                )
            ckpt.write_text(json.dumps(out), encoding="utf-8")
            data_cache.commit()
            return {"stage": "stage3_wave", "wave_idx": wave_idx, "status": "done", "gpu_s": out["gpu_s"]}

        if stage == "stage3c_gapfill":
            ckpt = ckpt_dir / "stage3c_gapfill.json"
            if resume and ckpt.exists():
                print("[Stage 3C gap-fill] Checkpoint already exists; skipping.", flush=True)
                return {"stage": "stage3c_gapfill", "status": "cached"}
            # Load all scalar values extracted by Waves 0..N and fill remaining missing fields in ONE pure AI.MAP pass.
            existing_scalars: dict[str, dict[str, Any]] = collections.defaultdict(dict)
            for wp in sorted(ckpt_dir.glob("stage3_wave_*.json")):
                wd = json.loads(wp.read_text(encoding="utf-8"))
                for did, vmap in wd["scalar_values_by_doc"].items():
                    existing_scalars[did].update(vmap)

            gapfill_rows: list[dict[str, Any]] = []
            gapfill_fields_by_doc: dict[str, dict[str, ScalarFieldSpec]] = {}
            for row in meta_rows:
                did = row["doc_id"]
                decomp = decomposed_by_doc[did]
                missing = [
                    f
                    for f in decomp.scalar_fields
                    if f.json_type in ("string", "number", "integer", "enum")
                    and (
                        f.sql_key not in existing_scalars[did]
                        or (
                            len(str(existing_scalars[did][f.sql_key]).strip()) <= 2
                            and any(
                                kw in f.dotted_path.lower()
                                for kw in ("year", "date", "number", "ein", "ssn", "address", "id", "iban")
                            )
                        )
                    )
                ]
                if missing and len(missing) <= 45:
                    gapfill_fields_by_doc[did] = {f.sql_key: f for f in missing}
                    gapfill_rows.append(
                        {
                            "doc_id": did,
                            "prompt_input": build_scalar_gapfill_prompt(
                                missing, doc_texts.get(did, ""), max_doc_chars=18_000
                            ),
                        }
                    )

            filled_values: dict[str, dict[str, Any]] = collections.defaultdict(dict)
            filled_cits: dict[str, dict[str, Any]] = collections.defaultdict(dict)
            gpu_s = 0.0
            boot_s = 0.0
            fresh_tokens = 0
            quail_usd = 0.0
            t0 = time.perf_counter()
            if gapfill_rows:
                gapfill_sql = _strip_sql_comments(
                    (QUERIES_DIR / "gapfill_scalars.sql").read_text(encoding="utf-8")
                )
                with quail.Session(config=config) as session:
                    session.register(
                        "scalar_gapfill_docs",
                        quail.DocumentProvider.from_table(pa.Table.from_pylist(gapfill_rows), id_col="doc_id"),
                    )
                    res = session.sql(gapfill_sql).run()
                    tot = _report_totals(res.report)
                    gpu_s = tot["wall_s"]
                    boot_s = tot["boot_s"]
                    fresh_tokens = int(tot["fresh_tokens"])
                    quail_usd = float(tot["usd_per_query"])
                    for r_out in _strip_table_qualifiers(res.collect()).to_pylist():
                        did = r_out["doc_id"]
                        parsed = parse_json_lenient(r_out.get("scalar_json") or "")
                        if not isinstance(parsed, dict):
                            continue
                        full_text = doc_texts.get(did, "")
                        for k, fspec in gapfill_fields_by_doc[did].items():
                            val = parsed.get(k)
                            if val is None and fspec.dotted_path in parsed:
                                val = parsed[fspec.dotted_path]
                            if val is None or str(val).strip().lower() in ("", "null", "none"):
                                continue
                            filled_values[did][k] = val
                            s_val = str(val).strip()
                            pos = full_text.find(s_val) if len(s_val) >= 2 else -1
                            if pos >= 0:
                                filled_cits[did][fspec.dotted_path] = {
                                    "method": "AI.MAP_span_match",
                                    "page": full_text[:pos].count("\f") + 1,
                                    "start": pos,
                                    "end": pos + len(s_val),
                                    "quote": full_text[pos : pos + len(s_val)],
                                }
            wall_s = time.perf_counter() - t0
            out = {
                "gpu_s": gpu_s,
                "wall_s": wall_s,
                "boot_s": boot_s,
                "fresh_tokens": fresh_tokens,
                "quail_usd": quail_usd,
                "docs_gapfilled": len(gapfill_rows),
                "scalar_values_by_doc": dict(filled_values),
                "citations_by_doc": dict(filled_cits),
            }
            ckpt.write_text(json.dumps(out), encoding="utf-8")
            data_cache.commit()
            print(f"[Stage 3C gap-fill] {len(gapfill_rows)} docs in {wall_s:.1f}s (gpu={gpu_s:.1f}s)", flush=True)
            return {"stage": "stage3c_gapfill", "status": "done", "gpu_s": gpu_s, "docs": len(gapfill_rows)}

        if stage == "stage4a":
            ckpt = ckpt_dir / "stage4a_routes.json"
            if resume and ckpt.exists():
                print("[Stage 4A] Checkpoint already exists; skipping.", flush=True)
                return {"stage": "stage4a", "status": "cached"}
            _, _, route_rows = _build_array_work(meta_rows, decomposed_by_doc, doc_texts)
            route_sql = _strip_sql_comments(
                (QUERIES_DIR / "route_arrays.sql").read_text(encoding="utf-8")
            )
            routed_targets: dict[str, list[int]] = {}
            gpu_s = 0.0
            boot_s = 0.0
            fresh_tokens = 0
            quail_usd = 0.0
            t0_all = time.perf_counter()
            with quail.Session(config=config) as session:
                for rb_idx, rb_start in enumerate(range(0, len(route_rows), ROUTE_BATCH_SIZE)):
                    rb_rows = route_rows[rb_start : rb_start + ROUTE_BATCH_SIZE]
                    rt_name = f"array_route_chunks_{rb_idx}"
                    session.register(
                        rt_name,
                        quail.DocumentProvider.from_table(pa.Table.from_pylist(rb_rows), id_col="route_id"),
                    )
                    t0 = time.perf_counter()
                    res = session.sql(
                        route_sql.replace("FROM array_route_chunks r", f"FROM {rt_name} r")
                    ).run()
                    dt = time.perf_counter() - t0
                    tot = _report_totals(res.report)
                    gpu_s += tot["wall_s"] if tot["wall_s"] > 0 else dt
                    boot_s += tot["boot_s"]
                    fresh_tokens += int(tot["fresh_tokens"])
                    quail_usd += float(tot["usd_per_query"])
                    for r_out in _strip_table_qualifiers(res.collect()).to_pylist():
                        did = r_out["doc_id"]
                        cidx = int(r_out["chunk_idx"])
                        routed_targets[f"{did}::{cidx}"] = decode_routed_indices(
                            r_out.get("matched_indices_json") or "",
                            len(decomposed_by_doc[did].array_fields),
                        )
                    print(
                        f"  [Stage 4A] batch {rb_idx + 1} ({len(rb_rows)} chunks) in {dt:.1f}s "
                        f"(gpu={tot['wall_s']:.1f}s)",
                        flush=True,
                    )
            wall_s = time.perf_counter() - t0_all
            out = {
                "gpu_s": gpu_s,
                "wall_s": wall_s,
                "boot_s": boot_s,
                "fresh_tokens": fresh_tokens,
                "quail_usd": quail_usd,
                "route_chunks": len(route_rows),
                "routes": routed_targets,
            }
            ckpt.write_text(json.dumps(out), encoding="utf-8")
            data_cache.commit()
            return {"stage": "stage4a", "status": "done", "gpu_s": gpu_s, "route_chunks": len(route_rows)}

        if stage == "stage4b_batch":
            ckpt = ckpt_dir / f"stage4b_batch_{wave_idx}.json"
            if resume and ckpt.exists():
                print(f"[Stage 4B batch {wave_idx}] Checkpoint already exists; skipping.", flush=True)
                return {"stage": "stage4b_batch", "batch_idx": wave_idx, "status": "cached"}
            doc_array_chunks, doc_headers, _ = _build_array_work(
                meta_rows, decomposed_by_doc, doc_texts
            )
            saved_rt = json.loads((ckpt_dir / "stage4a_routes.json").read_text(encoding="utf-8"))
            routed_targets = {
                (k.rsplit("::", 1)[0], int(k.rsplit("::", 1)[1])): v
                for k, v in saved_rt["routes"].items()
            }
            array_chunk_rows, array_spec_lookup, chunk_page_lookup = _build_array_chunk_rows(
                meta_rows, decomposed_by_doc, doc_array_chunks, doc_headers, routed_targets
            )
            start = wave_idx * ARRAY_MAP_BATCH_SIZE
            b_rows = array_chunk_rows[start : start + ARRAY_MAP_BATCH_SIZE]
            if not b_rows:
                return {"stage": "stage4b_batch", "batch_idx": wave_idx, "status": "empty", "total_chunks": len(array_chunk_rows)}

            array_sql = _strip_sql_comments(
                (QUERIES_DIR / "extract_arrays.sql").read_text(encoding="utf-8")
            )
            t0 = time.perf_counter()
            with quail.Session(config=config) as session:
                session.register(
                    "array_chunks",
                    quail.DocumentProvider.from_table(pa.Table.from_pylist(b_rows), id_col="chunk_id"),
                )
                res = session.sql(array_sql).run()
                tot = _report_totals(res.report)
                out_rows = _strip_table_qualifiers(res.collect()).to_pylist()
            dt = time.perf_counter() - t0
            step_gpu = tot["wall_s"] if tot["wall_s"] > 0 else dt

            out_rows.sort(key=lambda r: (r["doc_id"], r["array_key"], int(r["chunk_idx"])))
            batch_items: dict[str, dict[str, list[Any]]] = collections.defaultdict(
                lambda: collections.defaultdict(list)
            )
            batch_cits: dict[str, dict[str, list[int]]] = collections.defaultdict(
                lambda: collections.defaultdict(list)
            )
            for r_out in out_rows:
                did = r_out["doc_id"]
                akey = r_out["array_key"]
                decoded = decode_array_chunk(
                    r_out.get("items_json") or "", array_spec_lookup[(did, akey)]
                )
                if decoded:
                    batch_items[did][akey].extend(decoded)
                    p_start, p_end = chunk_page_lookup[r_out["chunk_id"]]
                    for p in range(p_start, p_end + 1):
                        if p not in batch_cits[did][akey]:
                            batch_cits[did][akey].append(p)

            print(
                f"  [Stage 4B batch {wave_idx}] {len(b_rows)}/{len(array_chunk_rows)} chunks "
                f"in {dt:.1f}s (gpu={step_gpu:.1f}s, boot={tot['boot_s']:.1f}s)",
                flush=True,
            )
            out = {
                "batch_idx": wave_idx,
                "total_chunks": len(array_chunk_rows),
                "rows": len(b_rows),
                "gpu_s": step_gpu,
                "wall_s": dt,
                "boot_s": tot["boot_s"],
                "fresh_tokens": int(tot["fresh_tokens"]),
                "quail_usd": float(tot["usd_per_query"]),
                "items": {d: dict(m) for d, m in batch_items.items()},
                "cits": {d: dict(m) for d, m in batch_cits.items()},
            }
            ckpt.write_text(json.dumps(out), encoding="utf-8")
            data_cache.commit()
            return {
                "stage": "stage4b_batch",
                "batch_idx": wave_idx,
                "status": "done",
                "gpu_s": step_gpu,
                "total_chunks": len(array_chunk_rows),
            }

        raise ValueError(f"Unknown stage: {stage!r}")

    @app.function(
        image=cpu_image,
        cpu=8,
        memory=16_384,
        timeout=3_600,
        volumes={"/vol/data": data_cache},
    )
    def score_full_on_cpu(
        *,
        model: str = DEFAULT_MODEL,
        device: str = DEFAULT_DEVICE,
        gpus: int = 1,
        num_stage3_waves: int,
        num_stage4b_batches: int,
    ) -> dict[str, Any]:
        """Assemble all checkpointed stages and score all 620 docs on CPU (zero GPU spend)."""
        if REMOTE_EXAMPLE_DIR not in sys.path:
            sys.path.insert(0, REMOTE_EXAMPLE_DIR)
        data_cache.reload()
        data_dir = Path("/vol/data")
        ckpt_dir = data_dir / "run_checkpoint"
        vol_out = data_dir / "final_results"
        vol_out.mkdir(parents=True, exist_ok=True)

        meta_rows = load_documents_meta(data_dir)
        decomposed_by_doc, _ = _decompose_all(meta_rows)

        s12 = json.loads((ckpt_dir / "stage12_texts.json").read_text(encoding="utf-8"))
        # Strip non-whitespace ASCII control chars that can corrupt tokenization.
        doc_texts = {
            k: re.sub(r"[\x00-\x08\x0b\x0e-\x1f\x7f]", " ", v or "")
            for k, v in s12["doc_texts"].items()
        }
        if (ckpt_dir / "plan.txt").exists():
            (vol_out / "plan.txt").write_text(
                (ckpt_dir / "plan.txt").read_text(encoding="utf-8"), encoding="utf-8"
            )

        scalar_values_by_doc: dict[str, dict[str, Any]] = collections.defaultdict(dict)
        citations_by_doc: dict[str, dict[str, Any]] = collections.defaultdict(dict)
        scalar_gpu_s = 0.0
        scalar_wall_s = 0.0
        scalar_queries_run = 0
        boot_s = float(s12.get("boot_s", 85.7))
        fresh_tokens = int(s12.get("fresh_tokens", 0))
        quail_usd = float(s12.get("quail_usd", 0.0))

        for w in range(num_stage3_waves):
            p = ckpt_dir / f"stage3_wave_{w}.json"
            if not p.exists():
                continue
            d3 = json.loads(p.read_text(encoding="utf-8"))
            scalar_gpu_s += float(d3["gpu_s"])
            scalar_wall_s += float(d3["wall_s"])
            scalar_queries_run += int(d3["queries_run"])
            fresh_tokens += int(d3.get("fresh_tokens", 0))
            quail_usd += float(d3.get("quail_usd", 0.0))
            for did, vmap in d3["scalar_values_by_doc"].items():
                scalar_values_by_doc[did].update(vmap)
            for did, cmap in d3["citations_by_doc"].items():
                citations_by_doc[did].update(cmap)

        gf_p = ckpt_dir / "stage3c_gapfill.json"
        if gf_p.exists():
            dgf = json.loads(gf_p.read_text(encoding="utf-8"))
            scalar_gpu_s += float(dgf["gpu_s"])
            scalar_wall_s += float(dgf["wall_s"])
            scalar_queries_run += 1
            fresh_tokens += int(dgf.get("fresh_tokens", 0))
            quail_usd += float(dgf.get("quail_usd", 0.0))
            for did, vmap in dgf["scalar_values_by_doc"].items():
                scalar_values_by_doc[did].update(vmap)
            for did, cmap in dgf["citations_by_doc"].items():
                citations_by_doc[did].update(cmap)

        s4a = json.loads((ckpt_dir / "stage4a_routes.json").read_text(encoding="utf-8"))
        array_gpu_s = float(s4a["gpu_s"])
        array_wall_s = float(s4a["wall_s"])
        fresh_tokens += int(s4a.get("fresh_tokens", 0))
        quail_usd += float(s4a.get("quail_usd", 0.0))

        array_values_by_doc: dict[str, dict[str, list[Any]]] = collections.defaultdict(
            lambda: collections.defaultdict(list)
        )
        total_array_chunks = 0
        for b in range(num_stage4b_batches):
            p = ckpt_dir / f"stage4b_batch_{b}.json"
            if not p.exists():
                continue
            d4 = json.loads(p.read_text(encoding="utf-8"))
            array_gpu_s += float(d4["gpu_s"])
            array_wall_s += float(d4["wall_s"])
            fresh_tokens += int(d4.get("fresh_tokens", 0))
            quail_usd += float(d4.get("quail_usd", 0.0))
            total_array_chunks = int(d4.get("total_chunks", total_array_chunks))
            for did, amap in d4["items"].items():
                for akey, items in amap.items():
                    array_values_by_doc[did][akey].extend(items)
            for did, cmap in d4.get("cits", {}).items():
                for akey, pages in cmap.items():
                    cit = citations_by_doc[did].setdefault(
                        akey, {"method": "page_chunk", "pages": []}
                    )
                    for pg in pages:
                        if pg not in cit["pages"]:
                            cit["pages"].append(pg)

        summary = _finalize_and_score(
            data_dir=data_dir,
            output_dir=vol_out,
            meta_rows=meta_rows,
            decomposed_by_doc=decomposed_by_doc,
            doc_texts=doc_texts,
            scalar_values_by_doc=scalar_values_by_doc,
            array_values_by_doc=array_values_by_doc,
            citations_by_doc=citations_by_doc,
            model=model,
            device=device,
            gpus=gpus,
            stats_in={
                "parse_cpu_s": s12["parse_cpu_s"],
                "ocr_gpu_wall_s": s12["ocr_gpu_wall_s"],
                "scalar_gpu_wall_s": scalar_gpu_s,
                "scalar_wall_clock_s": scalar_wall_s,
                "array_gpu_wall_s": array_gpu_s,
                "array_wall_clock_s": array_wall_s,
                "boot_s": boot_s,
                "fresh_tokens": fresh_tokens,
                "quail_usd": quail_usd,
                "scalar_queries_run": scalar_queries_run,
                "array_chunks_run": total_array_chunks,
                "docs_parsed_by_text": s12["docs_parsed_by_text"],
                "docs_parsed_by_vision": s12["docs_parsed_by_vision"],
                "docs_fallback_to_vision": s12["docs_fallback_to_vision"],
            },
        )
        data_cache.commit()
        artifacts = {
            name: (vol_out / name).read_text(encoding="utf-8")
            for name in ARTIFACT_FILES
            if (vol_out / name).exists()
        }
        return {"summary": summary, "artifacts": artifacts}

    @app.function(
        image=cpu_image,
        cpu=2,
        memory=8_192,
        timeout=300,
        volumes={"/vol/data": data_cache},
    )
    def plan_full_waves() -> dict[str, Any]:
        """Compute exact Stage 3 wave count, Stage 4B batch count, and existing checkpoints."""
        if REMOTE_EXAMPLE_DIR not in sys.path:
            sys.path.insert(0, REMOTE_EXAMPLE_DIR)
        data_cache.reload()
        data_dir = Path("/vol/data")
        ckpt_dir = data_dir / "run_checkpoint"
        meta_rows = load_documents_meta(data_dir)
        decomposed_by_doc, canonical_schema_key = _decompose_all(meta_rows)
        ordered_groups = _ordered_scalar_schema_groups(
            meta_rows, decomposed_by_doc, canonical_schema_key
        )
        n_s3 = len(_pack_stage3_waves(ordered_groups, decomposed_by_doc))
        n_s4b = 0
        if (ckpt_dir / "stage4a_routes.json").exists() and (ckpt_dir / "stage12_texts.json").exists():
            s12 = json.loads((ckpt_dir / "stage12_texts.json").read_text(encoding="utf-8"))
            s4a = json.loads((ckpt_dir / "stage4a_routes.json").read_text(encoding="utf-8"))
            doc_array_chunks, doc_headers, _ = _build_array_work(
                meta_rows, decomposed_by_doc, s12["doc_texts"]
            )
            routed_targets = {
                (k.rsplit("::", 1)[0], int(k.rsplit("::", 1)[1])): v
                for k, v in s4a["routes"].items()
            }
            arr_rows, _, _ = _build_array_chunk_rows(
                meta_rows, decomposed_by_doc, doc_array_chunks, doc_headers, routed_targets
            )
            n_s4b = (len(arr_rows) + ARRAY_MAP_BATCH_SIZE - 1) // ARRAY_MAP_BATCH_SIZE
        existing = [p.name for p in ckpt_dir.glob("*.json")] if ckpt_dir.exists() else []
        return {
            "num_stage3_waves": n_s3,
            "num_stage4b_batches": n_s4b,
            "existing": existing,
        }

    @app.function(
        image=cpu_image,
        cpu=2,
        memory=4_096,
        timeout=14_400,
        volumes={"/vol/data": data_cache},
    )
    def orchestrate_full_benchmark(
        *,
        model: str = DEFAULT_MODEL,
        device: str = DEFAULT_DEVICE,
        gpus: int = 1,
        gpu_spec: str = "H100!",
        force_download: bool = False,
        resume: bool = True,
    ) -> dict[str, Any]:
        """Run all checkpointed GPU waves + CPU scoring remotely so `--detach` survives local disconnects."""
        stage_fn = run_full_stage_gpu.with_options(gpu=gpu_spec)

        def _call_with_retry(**kwargs):
            for attempt in range(2):
                try:
                    return stage_fn.remote(**kwargs)
                except Exception as exc:
                    if attempt == 0:
                        print(f"  [retry] {kwargs.get('stage')} wave={kwargs.get('wave_idx')} failed ({exc}); retrying...", flush=True)
                    else:
                        raise

        plan_info = plan_full_waves.remote()
        existing = set(plan_info.get("existing", []))

        if not (resume and "stage12_texts.json" in existing):
            print("=== Full 620-doc OmniExtractBench: Stage 1-2 (PDF parse & OCR) ===", flush=True)
            print(
                _call_with_retry(
                    stage="stage12",
                    model=model,
                    device=device,
                    gpus=gpus,
                    force_download=force_download,
                    resume=resume,
                ),
                flush=True,
            )
        else:
            print("=== Stage 1-2 already cached on volume; skipping ===", flush=True)

        n_s3 = plan_info["num_stage3_waves"]
        print(f"=== Full 620-doc: Stage 3 ({n_s3} scalar waves) ===", flush=True)
        for w in range(n_s3):
            if resume and f"stage3_wave_{w}.json" in existing:
                print(f"  wave {w}: cached", flush=True)
                continue
            print(
                _call_with_retry(
                    stage="stage3_wave",
                    wave_idx=w,
                    model=model,
                    device=device,
                    gpus=gpus,
                    resume=resume,
                ),
                flush=True,
            )

        if not (resume and "stage3c_gapfill.json" in existing):
            print("=== Full 620-doc: Stage 3C (batched AI.MAP scalar gap-fill) ===", flush=True)
            print(
                _call_with_retry(
                    stage="stage3c_gapfill",
                    model=model,
                    device=device,
                    gpus=gpus,
                    resume=resume,
                ),
                flush=True,
            )
        else:
            print("=== Stage 3C already cached on volume; skipping ===", flush=True)

        if not (resume and "stage4a_routes.json" in existing):
            print("=== Full 620-doc: Stage 4A (multi-array page routing) ===", flush=True)
            print(
                _call_with_retry(
                    stage="stage4a",
                    model=model,
                    device=device,
                    gpus=gpus,
                    resume=resume,
                ),
                flush=True,
            )
        else:
            print("=== Stage 4A already cached on volume; skipping ===", flush=True)

        plan_info = plan_full_waves.remote()
        existing = set(plan_info.get("existing", []))
        n_s4b = plan_info["num_stage4b_batches"]
        print(f"=== Full 620-doc: Stage 4B ({n_s4b} array extraction batches) ===", flush=True)
        for b in range(n_s4b):
            if resume and f"stage4b_batch_{b}.json" in existing:
                print(f"  batch {b}: cached", flush=True)
                continue
            print(
                _call_with_retry(
                    stage="stage4b_batch",
                    wave_idx=b,
                    model=model,
                    device=device,
                    gpus=gpus,
                    resume=resume,
                ),
                flush=True,
            )

        print("=== Full 620-doc: Stage 5 (Official OmniExtractBench CPU scoring) ===", flush=True)
        return score_full_on_cpu.remote(
            model=model,
            device=device,
            gpus=gpus,
            num_stage3_waves=n_s3,
            num_stage4b_batches=n_s4b,
        )

    @app.local_entrypoint()
    def main(
        model: str = DEFAULT_MODEL,
        device: str = DEFAULT_DEVICE,
        gpus: int = 1,
        suites: str = "",
        doc_ids: str = "",
        limit: int = 0,
        output_dir: str = "outputs",
        force_download: bool = False,
        resume: bool = False,
        spawn: bool = False,
        explain_only: bool = False,
        data_dir: str = "data",
    ):
        """Run OmniExtractBench extraction in Quail SQL on Modal."""
        selected_suites = [s.strip() for s in suites.split(",") if s.strip()] or None
        selected_doc_ids = [d.strip() for d in doc_ids.split(",") if d.strip()] or None
        effective_limit = None if limit == 0 else limit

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
                suites=selected_suites,
                doc_ids=selected_doc_ids,
                limit=effective_limit,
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

        # Subset / smoke runs execute in one fast GPU container call.
        if effective_limit is not None or selected_suites is not None or selected_doc_ids is not None:
            payload = run_on_gpu.with_options(gpu=gpu_spec).remote(
                model=model,
                device=device,
                gpus=gpus,
                suites=selected_suites,
                doc_ids=selected_doc_ids,
                limit=effective_limit,
                force_download=force_download,
            )
        else:
            if spawn:
                call = orchestrate_full_benchmark.spawn(
                    model=model,
                    device=device,
                    gpus=gpus,
                    gpu_spec=gpu_spec,
                    force_download=force_download,
                    resume=resume,
                )
                print(f"Spawned remote orchestrator call_id={call.object_id}", flush=True)
                return
            payload = orchestrate_full_benchmark.remote(
                model=model,
                device=device,
                gpus=gpus,
                gpu_spec=gpu_spec,
                force_download=force_download,
                resume=resume,
            )

        local_out.mkdir(parents=True, exist_ok=True)
        artifacts: dict[str, str] = payload["artifacts"]
        for name, content in artifacts.items():
            (local_out / name).write_text(content, encoding="utf-8")

        print(f"\nSaved {len(artifacts)} files to {local_out}: {', '.join(sorted(artifacts))}")
        print(json.dumps(payload["summary"], indent=2, default=str))


def _cli() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--model", default=DEFAULT_MODEL)
    parser.add_argument("--device", default=DEFAULT_DEVICE)
    parser.add_argument("--gpus", type=int, default=1, choices=[1, 2, 4, 8])
    parser.add_argument("--suites", nargs="+", default=None)
    parser.add_argument("--doc-ids", nargs="+", default=None)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--explain-only", action="store_true")
    args = parser.parse_args()

    run_pipeline(
        data_dir=args.data_dir,
        output_dir=args.output_dir,
        model=args.model,
        device=args.device,
        gpus=args.gpus,
        suites=args.suites,
        doc_ids=args.doc_ids,
        limit=args.limit,
        explain_only=args.explain_only,
    )


if __name__ == "__main__":
    _cli()
