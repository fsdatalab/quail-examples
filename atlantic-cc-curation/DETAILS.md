# Detailed Analysis and Dataset Notes

`DETAILS.md` expands on the summary in [`README.md`](./README.md) with the
Atlantic-CC baseline cost derivation, five-stage cascade agreement tables,
continuous score calibration, extraction metrics, dataset construction, and
repository layout.

## Atlantic-CC baseline cost derivation

Baseline throughput figures for Atlantic-CC's `GC-LLM` and `GC-Cascade` come
from `sections/sec4_gc_cascade/cache/planner/planner_series.json` in
[`marin-community/generative-curation`](https://github.com/marin-community/generative-curation),
which projects 317,015,920,000 Common Crawl pages onto a 1,000-chip TPU v6e
cluster:

- **`GC-LLM` filter + extract** (`anchors.lpv11`, fine-tuned Qwen3-8B):
  `7,971.15` cluster-days (`191,307,633` TPU v6e chip-hours) for `317,015.92M`
  pages = **`603.5` TPU v6e chip-hours per 1M pages** (`0.46` pages/s/chip). At
  Google Cloud's published on-demand TPU v6e rate (`$2.70` per chip-hour in
  `us-east1`/`us-east5`), `GC-LLM` costs **`~$1,630` per 1M pages**.
- **`GC-LLM` filter only** (`anchors.lpv11` minus `anchors.oracle_then_lpv11`):
  `7,971.15 - 1,666.28 = 6,304.87` cluster-days = **`477.3` TPU v6e chip-hours
  per 1M pages** (`0.58` pages/s/chip), or **`~$1,289` per 1M pages** on
  demand.
- **`GC-Cascade`** (`anchors.v2`, fastText + 26M pooled transformer + 68M
  ModernBERT + Rust Resiliparse): `5.99` TPU cluster-days (`0.45` TPU v6e
  chip-hours per 1M pages, **`~$1.22` per 1M pages** on demand) plus `2.66`
  CPU cluster-days (on 5,000 CPU cores), after labeling 90M–474M pages and
  training the three classifiers.

## Agreement across all five cascade stages

Atlantic-CC's classifier cascade scores each page through three models in
sequence:

1. **fastText** (stage 1): forwards pages with probability `>= 0.0048` and
   rejects all other pages (`fasttext_drop`).
2. **Pooled transformer** (stage 2, 25.9M parameters): accepts pages with
   probability `>= 0.8883` (`pooled_accept`), rejects pages below `0.079`
   (`pooled_drop`), and sends the middle band to stage 3.
3. **ModernBERT** (stage 3, 68M parameters): accepts pages with probability
   `>= 0.4378` (`modernbert_accept`) and rejects all other middle-band pages
   (`modernbert_drop`).

Column values such as `pooled_drop` and `fasttext_drop` match the upstream
stage names stored in `pages.parquet`.

Quail (`qwen4-35b-a3b-fp8`) achieves `84.9%` agreement (`95.5%` precision,
`57.6%` recall, Cohen's kappa `0.623`) across all 13,183 pages of Common Crawl
crawl `CC-MAIN-2014-23`
([`results/filter_qwen4_full_stage_agreement.csv`](./results/filter_qwen4_full_stage_agreement.csv)):

| Cascade stage | Cascade decision | Pages | Quail accepted | Agreement | Mean `AI.SCORE` | Mean `pooled_prob` | Mean `modernbert_prob` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `pooled_accept` | accept | 2,599 | 2,087 | 80.3% | 0.802 | 0.971 | — |
| `modernbert_accept` | accept | 1,823 | 460 | 25.2% | 0.269 | 0.619 | 0.760 |
| `modernbert_drop` | reject | 2,370 | 80 | 96.6% | 0.046 | 0.236 | 0.163 |
| `pooled_drop` | reject | 3,812 | 20 | 99.5% | 0.009 | 0.030 | — |
| `fasttext_drop` | reject | 2,579 | 21 | 99.2% | 0.011 | — | — |

Quail agrees with the classifier cascade on `96.6%` to `99.5%` of rejected
pages and on `80.3%` of high-confidence `pooled_accept` pages. Disagreements
concentrate in `modernbert_accept` (`25.2%` accepted by Quail at the default
`0.5` cutoff), where Quail's zero-shot, non-thinking `AI.IF` filter applies a
stricter bar than the paper's fine-tuned Qwen3-8B teacher (which used up to
4,000 reasoning tokens per page).

## Graded scoring (`AI.SCORE`) vs cascade probabilities

`queries/filter_and_score.sql` pairs `AI.IF` with `AI.SCORE` on the same
filtering instructions. Quail computes each page's key-value (KV) cache once
and reuses the resident KV cache for `AI.SCORE` in under 1 ms
([`results/filter_qwen4_full_measured_plan.txt`](./results/filter_qwen4_full_measured_plan.txt)).
Metrics across all 13,183 pages with `qwen4-35b-a3b-fp8`
([`results/filter_qwen4_full_analysis.json`](./results/filter_qwen4_full_analysis.json)):

- **Ranking quality**: `AI.SCORE` reaches `0.9179` ROC-AUC (area under the
  receiver operating characteristic curve) for predicting the classifier
  cascade's accept decision.
- **Correlation with `pooled_prob`** (10,604 pages forwarded by fastText):
  Spearman rank correlation `0.7484`, Pearson correlation `0.7610`.
- **Correlation with `modernbert_prob`** (4,193 borderline ModernBERT-band
  pages): Spearman rank correlation `0.4739`, Pearson correlation `0.4646`.
- **Threshold calibration**: lowering the cutoff to `AI.SCORE >= 0.05` raises
  agreement from `84.9%` to `86.8%` and raises F1 from `0.719` to `0.783`.
  Pages scoring `AI.SCORE >= 0.9` (2,228 pages) match the classifier cascade's
  accept decision `98.3%` of the time (`mean modernbert_prob = 0.841`).

## Extraction quality (`AI.MAP`) and cost breakdown

The 2,000-page curation run with `qwen4-35b-a3b-fp8`
([`results/curate_qwen4_analysis.json`](./results/curate_qwen4_analysis.json))
separates filtering cost from extraction cost:

- **Filtering stage (`AI.IF`)**: Quail filters 2,000 pages in `127.4 s`
  (`15.7 pages/s`, `$69.80 / 1M pages`), rejecting `79.6%` of pages before
  extraction starts. Filtering and scoring reaches `18.7 pages/s`
  (`$58.70 / 1M pages`) on the full 13,183-page archive due to prefix sharing
  and full batching.
- **Extraction stage (`AI.MAP`)**: Quail converts all 409 accepted pages into
  Markdown in `681.0 s` (`0.60 accepted pages/s`, `0` empty outputs, median
  `471` words per page).
- **Content preservation vs Resiliparse**: extracted Markdown achieves `91.2%`
  token precision and `0.779` token F1 against plain text extracted by
  Resiliparse (a rule-based HTML-to-text library), removing navigation and
  boilerplate while preserving prose, headings, lists, and code blocks.
- **Why web-scale runs distill classifiers**: running the full two-stage LLM
  pipeline over Common Crawl's ~300 billion HTML pages at `$443.40 / 1M pages`
  (`112.3 H100-hours / 1M`) would require roughly `34 million` H100-hours
  (~`$133 million`), and filtering alone at `$58.70 / 1M` would cost
  ~`$17.6 million`. Direct Quail SQL fits smaller or domain-specific corpora
  (tens of thousands to tens of millions of pages), fast instruction
  iteration, and generating training labels for distilled classifiers.

## Dataset construction and rejected pages

The published [`commoncrawl/atlantic-cc-v1.0`](https://huggingface.co/datasets/commoncrawl/atlantic-cc-v1.0)
release stores only pages accepted by the classifier cascade and remaining after
global deduplication (which removes roughly 84% of accepted pages). Comparing a raw
Common Crawl archive directly against the deduplicated release would mislabel
deduplicated accepted pages as filter rejections.

`download_data.py` avoids deduplication confounding by downloading a complete
Common Crawl Web Archive (WARC) file over HTTPS from
`https://data.commoncrawl.org` and joining every HTML response by
`WARC-Record-ID` against the pre-dedup production cascade scores
(`survivors.parquet`, IDs and probabilities only) pinned in
[`marin-community/atlantic-cc`](https://github.com/marin-community/atlantic-cc)
at commit `5df9bcc48e`. Every in-population HTML page receives an exact
pre-dedup cascade label (`pooled_accept`, `modernbert_accept`,
`modernbert_drop`, `pooled_drop`, or `fasttext_drop`), Resiliparse `plain_text`
for filtering, and attribute-stripped `<body>` HTML (`body_html`, preserving
structural tags such as `<h1>`–`<h6>`, `<pre>`, `<code>`, and `<table>`) for
Markdown extraction.

Two pinned Common Crawl fixtures are supported via `--fixtures`:

- `f1` (default): `CC-MAIN-2014-23` (`3302ab887ad0`, 222 MB WARC, 13,183
  in-population pages, 33.5% cascade accept rate).
- `f3` (optional): `CC-MAIN-2026-12` (`4ff1f9108b5a`, 845 MB WARC, ~18,463
  in-population pages, recent 2026 web crawl).

`run.py` draws a deterministic proportionally stratified sample (seed 42)
across all five cascade stages whenever `--limit N` is set, ensuring unbiased
agreement rates and cost-per-million projections at small sample sizes.

## Repository files

```text
atlantic-cc-curation/
├── README.md                 # Plain-language overview, example, quick start, and results
├── DETAILS.md                # Five-stage breakdown, score correlation, and dataset notes
├── pyproject.toml            # Python 3.12 dependencies
├── download_data.py          # Fetches Common Crawl WARC + cascade score IDs into data/
├── analyze_results.py        # Computes agreement, correlation, extraction, and $/1M stats
├── run.py                    # Modal GPU app (`modal run run.py`) + `--explain-only` check
├── queries/
│   ├── curate_pages.sql        # One-query AI.IF filter + AI.MAP Markdown extraction
│   ├── curate_prefiltered.sql  # Stage-0 SQL prefilter + AI.IF + AI.MAP extraction
│   ├── filter_and_score.sql    # AI.IF filter + AI.SCORE calibration query
│   └── filter_prefiltered.sql  # Stage-0 SQL prefilter + AI.IF + AI.SCORE calibration
└── results/                    # Committed aggregate JSON/CSV/plan summaries (no raw pages)
```
