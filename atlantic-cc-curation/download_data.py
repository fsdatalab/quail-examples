"""Download Common Crawl WARC pages and Atlantic-CC cascade labels for Quail SQL.

Fetches one or more pinned Common Crawl HTML WARC files over HTTPS directly from
Common Crawl (governed by the Common Crawl Terms of Use) and joins each HTML
record by exact `WARC-Record-ID` against the pre-dedup production cascade scores
(`survivors.parquet`, IDs and scores only) from `marin-community/atlantic-cc` at
a pinned commit.

Why join a raw Common Crawl WARC with pre-dedup cascade scores?
The published `commoncrawl/atlantic-cc-v1.0` corpus keeps only documents that
survived both the classifier cascade AND global deduplication (~84% of cascade
survivors are removed by global dedup). Using a full Common Crawl WARC with its
pre-dedup cascade survivor table gives exact ground-truth keep/drop labels across
all five cascade outcomes without deduplication confounding:
  - `pooled_accept`     (kept: fastText >= 0.0048, pooled_prob >= 0.8883)
  - `modernbert_accept` (kept: 0.079 <= pooled_prob < 0.8883, modernbert_prob >= 0.4378)
  - `modernbert_drop`   (dropped: 0.079 <= pooled_prob < 0.8883, modernbert_prob < 0.4378)
  - `pooled_drop`       (dropped: fastText >= 0.0048, pooled_prob < 0.079)
  - `fasttext_drop`     (dropped: in-population HTML page rejected by fastText < 0.0048)

Each row stores both Resiliparse plain text (`plain_text`, Phase 1 Filter Spec
input) and script/style-stripped `<body>` HTML (`body_html`, Phase 2 Extraction
Spec input) in `data/pages.parquet`, alongside `data/dataset_summary.json`.

Usage:
    python download_data.py                   # default fixture: f1 (CC-MAIN-2014-23, ~222 MB)
    python download_data.py --fixtures f1 f3  # add f3 (CC-MAIN-2026-12, ~845 MB)
"""

from __future__ import annotations

import argparse
import codecs
import collections
import json
import math
import re
import urllib.request
from pathlib import Path

import charset_normalizer
import pyarrow as pa
import pyarrow.parquet as pq
import warcio
from resiliparse.extract.html2text import extract_plain_text

ATLANTIC_CC_REPO = "marin-community/atlantic-cc"
ATLANTIC_CC_REVISION = "5df9bcc48e7b5e968565725546580efc0350ac30"
RAW_GITHUB_BASE = f"https://raw.githubusercontent.com/{ATLANTIC_CC_REPO}/{ATLANTIC_CC_REVISION}"
COMMON_CRAWL_BASE = "https://data.commoncrawl.org"

DATA_SCHEMA_VERSION = 2

FIXTURES: dict[str, dict[str, str]] = {
    "f1": {
        "crawl": "CC-MAIN-2014-23",
        "warc_hash": "3302ab887ad0",
        "warc_relpath": (
            "crawl-data/CC-MAIN-2014-23/segments/1405997884573.18/warc/"
            "CC-MAIN-20140722025804-00181-ip-10-33-131-23.ec2.internal.warc.gz"
        ),
        "survivors_relpath": "tests/golden/per_warc/3302ab887ad0/survivors.parquet",
    },
    "f3": {
        "crawl": "CC-MAIN-2026-12",
        "warc_hash": "4ff1f9108b5a",
        "warc_relpath": (
            "crawl-data/CC-MAIN-2026-12/segments/1772687277590.81/warc/"
            "CC-MAIN-20260308022436-20260308052436-00349.warc.gz"
        ),
        "survivors_relpath": "tests/golden/per_warc/4ff1f9108b5a/survivors.parquet",
    },
}

DEFAULT_DATA_DIR = Path(__file__).resolve().parent / "data"
DEFAULT_FIXTURES = ["f1"]

# Character caps keep every single-chunk LLM call well inside 8k context while
# preserving full prose on >90% of Common Crawl pages.
PLAIN_TEXT_MAX_CHARS = 12_000
BODY_HTML_MAX_CHARS = 18_000
MAX_RAW_HTML_CHARS = 5_000_000

CASCADE_STAGES = (
    "pooled_accept",
    "modernbert_accept",
    "modernbert_drop",
    "pooled_drop",
    "fasttext_drop",
)

PAGES_SCHEMA = pa.schema([
    ("doc_id", pa.string()),
    ("fixture", pa.string()),
    ("crawl", pa.string()),
    ("warc_path", pa.string()),
    ("url", pa.string()),
    ("cascade_kept", pa.bool_()),
    ("cascade_stage", pa.string()),
    ("fasttext_score", pa.float64()),
    ("pooled_prob", pa.float64()),
    ("modernbert_prob", pa.float64()),
    ("plain_text_chars", pa.int32()),
    ("body_html_chars", pa.int32()),
    ("plain_text", pa.string()),
    ("body_html", pa.string()),
])

# HTML decoding and body-stripping helpers adapted from marin-community/atlantic-cc
# (Apache-2.0) so population selection matches the published cascade labels.
_REPLACEMENT_CHAR = "\ufffd"
_HTTP_CHARSET_RE = re.compile(r"charset\s*=\s*[\"']?([a-zA-Z0-9_\-:.]+)", re.IGNORECASE)
_META_CHARSET_RE = re.compile(rb"""<meta[^>]+charset[\s"'=]*([a-zA-Z0-9_\-:.]+)""", re.IGNORECASE)
_SCRIPT_TAG_RE = re.compile(r"<script\b[^>]*>.*?</script\s*>", re.IGNORECASE | re.DOTALL)
_STYLE_TAG_RE = re.compile(r"<style\b[^>]*>.*?</style\s*>", re.IGNORECASE | re.DOTALL)
_NOSCRIPT_TAG_RE = re.compile(r"<noscript\b[^>]*>.*?</noscript\s*>", re.IGNORECASE | re.DOTALL)
_SVG_TAG_RE = re.compile(r"<svg\b[^>]*>.*?</svg\s*>", re.IGNORECASE | re.DOTALL)
_COMMENT_RE = re.compile(r"<!--.*?-->", re.DOTALL)
_BODY_TAG_RE = re.compile(r"<body\b[^>]*>(.*?)</body\s*>", re.IGNORECASE | re.DOTALL)
_TAG_ATTR_RE = re.compile(r"<([a-zA-Z][a-zA-Z0-9:-]*)(?:\s+[^<>]*?)?\s*(/?)>")
_WS_RE = re.compile(r"\s+")

_LATIN1_FAMILY = frozenset({
    "iso-8859-1",
    "iso8859-1",
    "iso_8859-1",
    "iso-8859-1:1987",
    "latin-1",
    "latin1",
    "l1",
    "ascii",
    "us-ascii",
    "cp819",
    "ibm819",
    "8859-1",
    "windows-1252",
    "cp1252",
})


def _download_file(url: str, dest: Path, *, force: bool = False) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and dest.stat().st_size > 0 and not force:
        return dest
    tmp = dest.with_suffix(dest.suffix + ".part")
    print(f"Downloading {url} -> {dest}", flush=True)
    req = urllib.request.Request(url, headers={"User-Agent": "quail-examples/0.1"})
    with urllib.request.urlopen(req, timeout=300) as resp, tmp.open("wb") as out:
        while chunk := resp.read(1 << 20):
            out.write(chunk)
    tmp.replace(dest)
    return dest


def _normalize_charset_label(label: str | None) -> str | None:
    if not label:
        return None
    if label.strip().lower() in _LATIN1_FAMILY:
        return "cp1252"
    return label


def _try_strict(raw: bytes, encoding: str | None) -> str | None:
    if not encoding:
        return None
    try:
        codecs.lookup(encoding)
    except LookupError:
        return None
    try:
        return raw.decode(encoding)
    except (UnicodeDecodeError, ValueError):
        return None


def _decode_html(raw: bytes, content_type: str | None) -> str:
    if raw.startswith(codecs.BOM_UTF8):
        s = _try_strict(raw, "utf-8-sig")
        if s is not None and _REPLACEMENT_CHAR not in s:
            return s
    elif raw.startswith((codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)):
        s = _try_strict(raw, "utf-16")
        if s is not None and _REPLACEMENT_CHAR not in s:
            return s

    if content_type:
        m = _HTTP_CHARSET_RE.search(content_type)
        if m:
            s = _try_strict(raw, _normalize_charset_label(m.group(1)))
            if s is not None and _REPLACEMENT_CHAR not in s:
                return s

    m = _META_CHARSET_RE.search(raw[:1024])
    if m:
        s = _try_strict(raw, _normalize_charset_label(m.group(1).decode("ascii", "ignore")))
        if s is not None and _REPLACEMENT_CHAR not in s:
            return s

    s = _try_strict(raw, "utf-8")
    if s is not None and _REPLACEMENT_CHAR not in s:
        return s

    best = charset_normalizer.from_bytes(raw[:65536]).best()
    if best is not None and (best.multi_byte_usage > 0 or best.coherence >= 0.50):
        s = _try_strict(raw, best.encoding)
        if s is not None and _REPLACEMENT_CHAR not in s:
            return s

    try:
        return raw.decode("cp1252")
    except (UnicodeDecodeError, ValueError):
        return raw.decode("latin-1")


def _body_strip(html: str) -> str:
    cleaned = _SCRIPT_TAG_RE.sub("", html)
    bodies = [m.group(1) for m in _BODY_TAG_RE.finditer(cleaned)]
    return "".join(bodies) if bodies else cleaned


def _clean_body_html(html: str) -> str:
    """Extract <body> HTML with scripts, styles, comments, and tag attributes stripped.

    Preserves structural HTML tags (<h1>-<h6>, <pre>, <code>, <table>, <p>, etc.)
    needed by the Appendix D Extraction Spec while removing verbose CSS/tracking
    attributes so full articles fit within a single LLM context window.
    """
    body = _body_strip(html)
    body = _STYLE_TAG_RE.sub("", body)
    body = _NOSCRIPT_TAG_RE.sub("", body)
    body = _SVG_TAG_RE.sub("", body)
    body = _COMMENT_RE.sub("", body)
    body = _TAG_ATTR_RE.sub(r"<\1\2>", body)
    return _WS_RE.sub(" ", body).strip()


def _clean_float(val: object) -> float | None:
    if val is None:
        return None
    f = float(val)
    return None if math.isnan(f) else round(f, 6)


def _classify_stage(surv_row: dict | None) -> tuple[bool, str]:
    if surv_row is None:
        return False, "fasttext_drop"
    kept = bool(surv_row["kept"])
    mb = _clean_float(surv_row.get("modernbert_prob"))
    if kept:
        return True, "pooled_accept" if mb is None else "modernbert_accept"
    return False, "pooled_drop" if mb is None else "modernbert_drop"


def _normalize_record_id(raw_id: str) -> str:
    return raw_id.strip().removeprefix("<urn:uuid:").removesuffix(">")


def load_fixture_pages(
    fixture_key: str,
    raw_dir: Path,
    *,
    force_download: bool = False,
) -> tuple[list[dict], dict]:
    """Download one Common Crawl WARC + its cascade survivor table and build page rows."""
    info = FIXTURES[fixture_key]
    warc_url = f"{COMMON_CRAWL_BASE}/{info['warc_relpath']}"
    survivors_url = f"{RAW_GITHUB_BASE}/{info['survivors_relpath']}"

    warc_path = _download_file(
        warc_url, raw_dir / f"{fixture_key}_{info['warc_hash']}.warc.gz", force=force_download
    )
    survivors_path = _download_file(
        survivors_url,
        raw_dir / f"{fixture_key}_{info['warc_hash']}_survivors.parquet",
        force=force_download,
    )

    surv_rows = pq.read_table(survivors_path).to_pylist()
    surv_map = {row["doc_id"]: row for row in surv_rows}

    pages: list[dict] = []
    stage_counts: collections.Counter[str] = collections.Counter()
    total_html = 0
    skipped_prefilter = 0
    skipped_empty = 0
    skipped_decode_err = 0

    with warc_path.open("rb") as fh:
        for rec in warcio.ArchiveIterator(fh):
            try:
                if rec.rec_type != "response" or rec.http_headers is None:
                    continue
                content_type = rec.http_headers.get_header("Content-Type") or ""
                if "text/html" not in content_type.lower():
                    continue
                total_html += 1

                raw_id = rec.rec_headers.get_header("WARC-Record-ID") or ""
                doc_id = _normalize_record_id(raw_id)
                url = rec.rec_headers.get_header("WARC-Target-URI") or ""
                payload = rec.content_stream().read()
                html = _decode_html(payload, content_type)
                if _REPLACEMENT_CHAR in html:
                    skipped_decode_err += 1
                    continue
            except Exception:
                skipped_decode_err += 1
                continue

            surv_row = surv_map.get(doc_id)
            if len(html) > MAX_RAW_HTML_CHARS or "<frameset" in html or "<FRAMESET" in html:
                if surv_row is None:
                    skipped_prefilter += 1
                    continue
            if surv_row is None and not _WS_RE.sub(" ", _body_strip(html)).strip():
                skipped_prefilter += 1
                continue

            try:
                plain_text = extract_plain_text(html, main_content=True).strip()
            except BaseException:
                plain_text = ""

            if not plain_text:
                if surv_row is None:
                    skipped_empty += 1
                    continue
                # Fallback to non-main-content extraction if a survivor produced empty text
                # under PyPI resiliparse while the Atlantic-CC Rust fork extracted text.
                try:
                    plain_text = extract_plain_text(html, main_content=False).strip()
                except BaseException:
                    plain_text = ""
                if not plain_text:
                    skipped_empty += 1
                    continue

            body_html = _clean_body_html(html)
            if not body_html:
                body_html = plain_text

            cascade_kept, cascade_stage = _classify_stage(surv_row)
            stage_counts[cascade_stage] += 1

            pages.append({
                "doc_id": doc_id,
                "fixture": fixture_key,
                "crawl": info["crawl"],
                "warc_path": info["warc_relpath"],
                "url": url,
                "cascade_kept": cascade_kept,
                "cascade_stage": cascade_stage,
                "fasttext_score": (
                    _clean_float(surv_row.get("fasttext_score")) if surv_row else None
                ),
                "pooled_prob": (
                    _clean_float(surv_row.get("pooled_prob")) if surv_row else None
                ),
                "modernbert_prob": (
                    _clean_float(surv_row.get("modernbert_prob")) if surv_row else None
                ),
                "plain_text_chars": len(plain_text),
                "body_html_chars": len(body_html),
                "plain_text": plain_text[:PLAIN_TEXT_MAX_CHARS],
                "body_html": body_html[:BODY_HTML_MAX_CHARS],
            })

    stats = {
        "fixture": fixture_key,
        "crawl": info["crawl"],
        "warc_hash": info["warc_hash"],
        "warc_relpath": info["warc_relpath"],
        "total_html_records": total_html,
        "skipped_decode_err": skipped_decode_err,
        "skipped_prefilter": skipped_prefilter,
        "skipped_empty": skipped_empty,
        "written_rows": len(pages),
        "stage_counts": {stage: stage_counts[stage] for stage in CASCADE_STAGES},
    }
    return pages, stats


def download_and_prepare(
    *,
    data_dir: Path = DEFAULT_DATA_DIR,
    fixtures: list[str] | None = None,
    force_download: bool = False,
) -> dict:
    """Download Common Crawl WARC(s) + cascade survivor labels and write pages.parquet."""
    selected = fixtures or list(DEFAULT_FIXTURES)
    unknown = [f for f in selected if f not in FIXTURES]
    if unknown:
        raise ValueError(f"Unknown fixture(s): {unknown}. Valid choices: {list(FIXTURES)}")

    raw_dir = data_dir / "raw"
    all_pages: list[dict] = []
    fixture_stats: list[dict] = []

    for key in selected:
        pages, stats = load_fixture_pages(key, raw_dir, force_download=force_download)
        all_pages.extend(pages)
        fixture_stats.append(stats)

    data_dir.mkdir(parents=True, exist_ok=True)
    pages_path = data_dir / "pages.parquet"
    table = pa.Table.from_pylist(all_pages, schema=PAGES_SCHEMA)
    pq.write_table(table, pages_path, compression="zstd")

    total_stages = collections.Counter(row["cascade_stage"] for row in all_pages)
    kept_count = sum(1 for row in all_pages if row["cascade_kept"])
    summary = {
        "schema_version": DATA_SCHEMA_VERSION,
        "atlantic_cc_repo": ATLANTIC_CC_REPO,
        "atlantic_cc_revision": ATLANTIC_CC_REVISION,
        "common_crawl_base": COMMON_CRAWL_BASE,
        "fixtures": selected,
        "pages_parquet": str(pages_path),
        "total_rows": table.num_rows,
        "cascade_kept_rows": kept_count,
        "cascade_dropped_rows": table.num_rows - kept_count,
        "cascade_keep_rate": round(kept_count / table.num_rows, 4) if table.num_rows else 0.0,
        "plain_text_max_chars": PLAIN_TEXT_MAX_CHARS,
        "body_html_max_chars": BODY_HTML_MAX_CHARS,
        "stage_counts": {stage: total_stages[stage] for stage in CASCADE_STAGES},
        "fixture_stats": fixture_stats,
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
        help="Directory for downloaded WARCs and prepared pages.parquet.",
    )
    parser.add_argument(
        "--fixtures",
        nargs="+",
        choices=list(FIXTURES.keys()),
        default=list(DEFAULT_FIXTURES),
        help="Common Crawl WARC fixtures to download (f1 = CC-MAIN-2014-23, f3 = CC-MAIN-2026-12).",
    )
    parser.add_argument(
        "--force-download",
        action="store_true",
        help="Re-download Common Crawl WARC and survivor files even if already cached.",
    )
    args = parser.parse_args()

    summary = download_and_prepare(
        data_dir=args.data_dir,
        fixtures=args.fixtures,
        force_download=args.force_download,
    )
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
