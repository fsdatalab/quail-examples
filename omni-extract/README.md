# Schema-Driven PDF Extraction in Quail SQL

ML and data engineers often pull structured fields and citations from PDFs into database tables. A schema defines the JSON fields to extract from each document, and a citation records where each extracted value appears in the source document. Commercial document extraction APIs charge flat or credit-based fees per 1,000 pages: [Datalab's Lumen Extract](https://www.datalab.to/blog/introducing-lumen-extract) costs **$7.50 per 1,000 pages** in balanced mode (**$5.625** with a 25% data-sharing discount) and **$15.00** in accurate mode (**$11.25** with data sharing), while [Reducto](https://github.com/datalab-to/omni_extract_bench#results), Extend, and LlamaExtract cost **$20.00 to $89.28 per 1,000 pages** at pay-as-you-go rates.

[Quail](https://github.com/fsdatalab/quail) (a SQL engine running open-weight large language models, or LLMs, on GPUs) runs schema-driven PDF extraction and citation tracking inside SQL for a fraction of commercial API prices. One Quail SQL query parses PDF text on CPU with `AI.PARSE_DOCUMENT`, extracts every schema field with `AI.EXTRACT`, and returns exact character-position citations with `AI.EXTRACT_SPAN` using `qwen4-35b-a3b-fp8` on one NVIDIA H100 SXM5 GPU (`$4.2912` per hour on [Modal](https://modal.com/pricing), billed at `$0.001192` per second). Quail processes all **620 documents (20,001 pages)** of [OmniExtractBench](https://huggingface.co/datasets/datalab-to/omni_extract_bench) (a public benchmark pairing PDFs with JSON schemas and ground-truth values) in **3.47 H100-hours (12,481 seconds of GPU execution)** for **$14.88 total**, or **$0.74 per 1,000 pages** (**$0.89 per 1,000 pages** including CPU PDF parsing, model loading, and orchestration overhead). Quail costs **10.1x less** than Lumen Extract's balanced list price (**7.6x less** than the data-sharing price) and **27x to 120x less** than competing extraction APIs, reaching **56.33%** official accuracy (**72.02%** precision) with zero fine-tuning and zero vendor lock-in.

## Example input and Quail output

Each row in the `documents` table stores one PDF as raw bytes in a binary column named `pdf`. Quail reads text stored inside digital PDFs on CPU with `AI.PARSE_DOCUMENT`, then runs `AI.EXTRACT` to copy each scalar field verbatim from the parsed text and `AI.EXTRACT_SPAN` to return the exact `{start, end}` character positions of each answer. Scanned PDFs store page pictures instead of text, so Quail renders scanned pages to PNG images on CPU with `AI.PDF_PAGES` and transcribes each page with `AI.MAP` using `qwen4-35b-a3b-fp8`'s image encoder. Multi-row tables and repeating arrays run through `AI.IF` and `AI.MAP` over bounded page chunks.

### Example document: SEC Form 13F-HR filing (`short__13f__audent_global_2025q4`)

Institutional investment managers file SEC Form 13F-HR quarterly to report equity holdings. The schema for `short__13f__audent_global_2025q4` asks for cover-page fields alongside a repeating `holdings` array, including two headline scalar fields:

```json
{
  "filing_manager_name": {
    "type": "string",
    "description": "Cover-page filing-manager name."
  },
  "table_value_total_usd": {
    "type": "integer",
    "description": "Cover-page total market value across all positions, in whole dollars."
  }
}
```

`AI.PARSE_DOCUMENT` extracts the opening text of the two-page filing on CPU:

```text
FORM 13F-HR — Information Table

Quarterly Report Filed by Institutional Investment Manager

Filing Manager: Audent Global Asset Management, LLC Period: 12-31-2025
Report Type: 13F HOLDINGS REPORT Amendment: false
Confidential Omitted: Total Holdings: 52
Total Value (USD): $158,022,229

# Name of Issuer Title of Class CUSIP Value ($) Shares/Prin ...
1 ACCENTURE PLC IRELAND SHS CLASS A G1151C101 1,609,800 6,000 SH SOLE ...
```

Quail runs `AI.EXTRACT` and `AI.EXTRACT_SPAN` over the parsed text and returns each answer beside its exact character span and page number:

```text
filing_manager_name:   "Audent Global Asset Management, LLC"
  citation:            page 1, chars [109, 144] -> "Audent Global Asset Management, LLC"

table_value_total_usd: 158022229
  citation:            page 1, chars [274, 286] -> "$158,022,229"

table_entry_total:     52
  citation:            page 2, chars [4407, 4426] -> "Total positions: 52"
```

Quail also extracts all 52 rows of `holdings` across pages 1 and 2 via `AI.MAP`, matching **525 of 528** graded addresses (**99.4% accuracy**). Engineers can inspect the saved output in [`results/example_13f_audent.json`](./results/example_13f_audent.json).

## Quick start

Install and authenticate [Modal](https://modal.com) (a cloud service running Python functions on GPUs), then run an 8-document smoke test or all 620 documents with `qwen4-35b-a3b-fp8` on one NVIDIA H100 SXM5 GPU:

```bash
uv pip install modal
modal setup

cd omni-extract
modal run run.py --limit 8     # 8 documents (2 per suite, including scanned & table PDFs)
modal run run.py               # all 620 documents (20,001 pages)
modal run run.py --resume      # resume a full run from saved Modal volume checkpoints
```

`modal run run.py` downloads OmniExtractBench into a cached Modal volume, runs the Quail SQL pipeline, grades every prediction with the official `omni-extract-bench` scorer, and writes four files into `outputs/`: `summary.json` (overall and per-suite accuracy, timing, and cost), `scores.jsonl` (per-document official scores), `example_extractions.json` (sample predictions with citations), and `plan.txt` (Quail's query plan). Run `python download_data.py --limit 4` followed by `python run.py --explain-only --limit 4` to inspect the compiled SQL plan locally on CPU without a GPU.

## Cost and accuracy per 1,000 pages

Quail results come from one full evaluation across all 620 documents (20,001 pages) of OmniExtractBench v1.1 (`datalab-to/omni_extract_bench` revision `44593778`) with `qwen4-35b-a3b-fp8` on one Modal H100 SXM5 GPU (`$4.2912` per hour, [`results/summary.json`](./results/summary.json)). Published API prices and accuracies come directly from Datalab's [OmniExtractBench v1.1 leaderboard](https://huggingface.co/datasets/datalab-to/omni_extract_bench) (`results.parquet`) and [Lumen Extract launch post](https://www.datalab.to/blog/introducing-lumen-extract).

| System | Setting or hardware | USD per 1,000 pages | Accuracy | Coverage | Misread | Unfound |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| **Quail SQL (`qwen4-35b-a3b-fp8`)** | 1x H100 SXM5 ($4.29/hr on Modal) | **$0.74** ($0.89 incl. boot & CPU) | 56.33% | 98.2% | 11.08% | 23.97% |
| Codex | GPT-6 Luna (medium) | $1.12 | 91.22% | 99.5% | 3.37% | 3.76% |
| Claude Code | Sonnet 5.5 | $4.33 | 93.74% | 100.0% | 2.79% | 2.62% |
| Datalab Lumen Extract | balanced | $7.50 list ($5.625 data sharing) | 94.98% | 100.0% | 2.23% | 1.68% |
| Codex | GPT-6.2 Sol (medium) | $6.37 | 94.95% | 100.0% | 2.19% | 1.80% |
| Datalab Lumen Extract | accurate | $15.00 list ($11.25 data sharing) | 95.27% | 100.0% | 2.10% | 1.43% |
| Reducto | Extract v4 | $20.00 | 75.99% | 95.8% | 3.11% | 19.50% |
| LlamaExtract | Agentic | $37.50 | 92.84% | 98.7% | 2.74% | 2.85% |
| Reducto | Deep Extract v3 | $40.00 | 94.57% | 100.0% | 2.70% | 1.65% |
| Extend | Operator (parse 2.5.0) | $60.00 | 94.47% | 99.7% | 2.64% | 1.62% |
| LlamaExtract | Agentic Plus | $89.28 | 93.25% | 99.2% | 2.84% | 2.65% |

Column definitions:
- **System**: the extraction tool or pipeline under test.
- **Setting or hardware**: the API mode or GPU and hourly cloud rate used to compute cost.
- **USD per 1,000 pages**: total GPU execution hours times Modal's `$4.2912` hourly H100 SXM5 rate divided by 20.001 thousand pages for Quail (with the end-to-end figure including CPU parsing, model loading, and orchestration in parentheses); published list, data-sharing, pay-as-you-go credit, or amortized token plus sandbox prices from OmniExtractBench v1.1 for every other system.
- **Accuracy**: matched field addresses divided by all field addresses used by either the prediction or the ground truth, averaged across all 620 documents using OmniExtractBench's official `field_matching` scorer.
- **Coverage**: share of the 620 documents producing a non-empty structured extraction; failed or empty documents score `0%`.
- **Misread**: share of graded addresses where the address matches the ground truth but the value disagrees.
- **Unfound**: share of graded addresses present in the ground truth and missing from the prediction.

### Per-suite Quail breakdown

| Suite | Documents | Pages | Accuracy | Precision | Recall | Misread | Unfound |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `extractbench` | 329 | 4,523 | 56.17% | 68.72% | 62.07% | 11.81% | 22.35% |
| `internal` | 202 | 5,870 | 58.09% | 73.38% | 63.60% | 12.48% | 21.62% |
| `longarray` | 42 | 2,116 | 59.06% | 82.36% | 62.53% | 5.00% | 29.25% |
| `micro1` | 47 | 7,492 | 47.49% | 79.99% | 51.20% | 5.40% | 40.62% |
| **Overall** | **620** | **20,001** | **56.33%** | **72.02%** | **61.77%** | **11.08%** | **23.97%** |

Column definitions:
- **Suite**: the document group inside OmniExtractBench (`extractbench` holds mixed business forms and scans, `internal` holds synthetic multi-page reports, `longarray` holds long bank and transaction registers, and `micro1` holds dense multi-hundred-page statistical tables).
- **Documents**: number of PDFs evaluated in the suite.
- **Pages**: total PDF pages in the suite.
- **Accuracy**: official `field_matching` accuracy averaged over documents in the suite.
- **Precision**: matched addresses divided by all predicted addresses.
- **Recall**: matched addresses divided by all ground-truth addresses.
- **Misread**: mean share of addresses with wrong values.
- **Unfound**: mean share of ground-truth addresses missing from the prediction.

Two clear factors explain the accuracy gap between Quail (`56.33%`) and dedicated commercial pipelines such as Lumen Extract (`94.98%`). `AI.PARSE_DOCUMENT` extracts raw text streams via Rust `pdf-extract` without visual column alignment, scrambling dense multi-column financial tables; scanned PDFs (121 documents) routed through `AI.PDF_PAGES` and `qwen4-35b-a3b-fp8`'s image encoder actually score higher (**60.05%**) than digital PDFs (**55.43%**). `qwen4-35b-a3b-fp8` also runs single-pass SQL extraction with 3 billion active parameters and zero multi-step agent retries, achieving **90% to 100%** accuracy on clean filings while missing tail rows (`40.62%` unfound) on 200-to-878-page dense tabular dumps in `micro1`. Teams running high-volume extraction over clean digital templates gain a 10x cost reduction in SQL, while teams needing 95% recall on degraded scans or 800-page nested tables will prefer layout-aware optical character recognition (OCR) or multi-step agent verification.

## How the query works

`queries/extract_single_schema.sql` runs PDF text parsing, multi-field extraction, and citation tracking as one SQL statement over a table `documents(doc_id STRING, pdf BINARY)`:

```sql
SELECT
    d.doc_id,
    AI.EXTRACT(
        AI.PARSE_DOCUMENT(d.pdf),
        {
            'account_number': 'Bank account number printed on the statement.',
            'iban': 'Account IBAN printed in the identifier block.',
            'settlement_date': 'Closing-statement settlement date.',
            'balance_at_settlement': 'Account balance at the settlement date. Copy only the numeric value as printed.'
        }
    ) AS extracted,
    AI.EXTRACT_SPAN(
        AI.PARSE_DOCUMENT(d.pdf),
        {
            'account_number': 'Bank account number printed on the statement.',
            'iban': 'Account IBAN printed in the identifier block.',
            'settlement_date': 'Closing-statement settlement date.',
            'balance_at_settlement': 'Account balance at the settlement date. Copy only the numeric value as printed.'
        }
    ) AS citations
FROM documents d;
```

Quail evaluates `AI.PARSE_DOCUMENT(d.pdf)` on CPU once per row, computes each document's key-value (KV) cache (the LLM's cached attention state) once on GPU, and branches across all schema fields in parallel while reusing the resident KV cache. `AI.EXTRACT_SPAN` reads the exact `{start, end}` character offsets from the same `AI.EXTRACT` pass at zero extra model cost.

OmniExtractBench spans 317 distinct JSON schemas, 121 scanned PDFs, and multi-hundred-page repeating tables, so `run.py` composes four standalone SQL files under [`queries/`](./queries):

1. [`queries/parse_pdfs.sql`](./queries/parse_pdfs.sql): parses digital PDFs to form-feed-separated (`\f`) text on CPU with `AI.PARSE_DOCUMENT` (484 of 499 digital PDFs; 15 empty or unreadable digital PDFs fall back automatically to vision).
2. [`queries/ocr_scanned_pages.sql`](./queries/ocr_scanned_pages.sql): renders the 136 scanned and fallback PDFs to 1,536-pixel PNGs on CPU with `UNNEST(AI.PDF_PAGES(d.pdf, 1536))` and transcribes each page with `AI.MAP`.
3. `AI.EXTRACT` + `AI.EXTRACT_SPAN` (plus `AI.CLASSIFY` for boolean checkboxes and enum fields, and [`queries/gapfill_scalars.sql`](./queries/gapfill_scalars.sql) for non-verbatim fields): flattens nested JSON objects into field questions and reconstructs typed JSON with character-offset citations.
4. [`queries/route_arrays.sql`](./queries/route_arrays.sql) and [`queries/extract_arrays.sql`](./queries/extract_arrays.sql): routes multi-array documents to the pages holding each table, filters empty excerpts with `WHERE AI.IF(...)`, and extracts repeating table rows into compact self-describing columnar JSON (`{"columns": [...], "rows": [[...]]}`) via `AI.MAP` while reusing each surviving chunk's resident KV cache.

Point [`queries/extract_single_schema.sql`](./queries/extract_single_schema.sql) at any Parquet table containing a binary `pdf` column and replace the field map with your own plain-English questions to run extraction on custom documents. Quail runs the same SQL on any supported CUDA GPU after `uv pip install quail-engine` (see `run_pipeline` in [`run.py`](./run.py)).

## Licensing and attribution

- Code in `omni-extract/` uses the MIT License (see root [`LICENSE`](../LICENSE)).
- The repository stores zero OmniExtractBench PDFs, schemas, or ground-truth files; `download_data.py` downloads [`datalab-to/omni_extract_bench`](https://huggingface.co/datasets/datalab-to/omni_extract_bench) (CC BY 4.0; per-suite upstream licenses Apache 2.0, CC BY 4.0, and MIT) at runtime from pinned revision `4459377858f750128a446d65c701e08d4250ec32`.
- Scoring uses Datalab's official [`omni-extract-bench`](https://github.com/datalab-to/omni_extract_bench) package (Apache 2.0). See root [`THIRD_PARTY_NOTICES.md`](../THIRD_PARTY_NOTICES.md) for full notices.
