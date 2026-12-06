# Curating Common Crawl Web Pages in Quail SQL

Building a pretraining dataset from the web requires two steps for every crawled
page: deciding whether the page holds useful writing, and turning the page's raw
HTML into clean training text. A strong large language model (LLM) performs both
steps accurately from plain-English instructions, yet running an LLM over
billions of web pages costs too much compute for most teams. Researchers from
Stanford and the Marin community introduced **Generative Curation** in the
[Atlantic-CC paper](https://arxiv.org/abs/2612.02061) to define both steps as
natural-language specifications, then trained three smaller classifiers (a
cascade) to imitate the LLM at web scale.

[Quail](https://github.com/fsdatalab/quail) executes SQL queries whose functions
run open-weight LLMs directly on a GPU. The example in `atlantic-cc-curation/`
runs the Atlantic-CC paper's filtering and Markdown-extraction specifications as
one Quail SQL query over real [Common Crawl](https://commoncrawl.org) web pages.
The benchmark measures how much the full LLM pipeline costs per million pages on
one H100 GPU, and measures how often Quail's LLM decisions agree with the
paper's cheaper classifier cascade.

## One kept page and one dropped page

The SQL query (`queries/curate_pages.sql`) evaluates every page with `AI.IF`
(a boolean yes/no LLM filter) on extracted plain text, skips rejected pages, and
calls `AI.MAP` (an LLM text transform) on the HTML body of kept pages only:

```sql
SELECT url,
       AI.MAP(body_html, '<Appendix D extraction spec>', 1536) AS clean_text
FROM pages
WHERE AI.IF(PROMPT('<Appendix D filter spec> {0}', plain_text));
```

Quail runs the SQL query above on two real pages from Common Crawl crawl
`CC-MAIN-2014-23` using `qwen4-35b-a3b-fp8` on one NVIDIA H100 SXM GPU:

- **Kept page** — Clojure issue thread
  (`dev.clojure.org/jira/browse/CLJ-1054`), cascade keep probability `0.943`:
  - `AI.IF` returns `TRUE` (`AI.SCORE` = `0.967`), matching the cascade's keep
    decision.
  - `AI.MAP` strips the JIRA navigation header and search form, then writes
    clean Markdown with fenced code and author attribution matching Appendix D:

```markdown
# Syntax quoted form produces a sequence, not a list

## Description

Syntax quote returns clojure.lang.Cons instead of IPersistenList.
But simple quote always returns list.

```
(list? '(1)) => true
(list? '(1 2 3)) => true
(list? `(1)) => true
(list? `(1 2 3)) => false
```

## Activity

**Stuart Halloway** -- 18/Sep/12 6:42 AM
It is unusual in Clojure to expect/rely on concrete list? checks, particularly given the prevalence of seq?
```

- **Dropped page** — password recovery screen
  (`odusports.com/ForgotLogin.dbml`), cascade keep probability `0.043`:
  - `AI.IF` returns `FALSE` (`AI.SCORE` = `0.0007`), matching the cascade's drop
    decision.
  - Quail removes the row before `AI.MAP` runs, spending zero extraction tokens.

## Quick start

Install and authenticate [Modal](https://modal.com) (a cloud platform for
running Python functions on GPUs), then run a 25-page smoke test or the full
example:

```bash
uv pip install modal
modal setup

cd atlantic-cc-curation
modal run run.py --limit 25                        # 25-page smoke test
modal run run.py                                   # 2,000-page filter + extraction
modal run run.py --query filter --limit 0          # full 13,183-page filter + AI.SCORE
```

`run.py` defaults to `qwen4-35b-a3b-fp8` on one H100 SXM GPU (`h100-sxm`). Pass
`--model qwen3.8-27b-fp8 --device h100-sxm` or
`--model qwen3.8-27b-nvfp4 --device b200` to run Qwen3.8-27B instead. Run
`python download_data.py` followed by `python run.py --explain-only --limit 25`
for a CPU-only SQL plan check with no GPU.

## Measured results

Every run below executes on one Modal H100 SXM GPU (`$3.95/hr`, matching Quail's
cost accounting) over pages from Common Crawl WARC `CC-MAIN-2014-23`
(`3302ab887ad0`, 13,183 in-population HTML pages). Summary artifacts with zero
raw web text live under [`results/`](./results).

| Query | Model | Pages | Wall time | GPU cost | Cost per 1M pages | Cascade agreement | F1 vs cascade |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Filter + extract (`curate_pages.sql`) | `qwen4-35b-a3b-fp8` | 2,000 | 808.4 s | $0.89 | $443.40 | 85.0% | 0.722 |
| Filter + extract (`curate_pages.sql`) | `qwen3.8-27b-fp8` | 2,000 | 1,041.6 s | $1.14 | $571.35 | 82.2% | 0.640 |
| Filter + score (`filter_and_score.sql`) | `qwen4-35b-a3b-fp8` | 13,183 | 705.5 s | $0.77 | $58.70 | 84.9% | 0.719 |

Column definitions:
- **Query**: the Quail SQL file executed on the GPU.
- **Model**: the open-weight LLM checkpoint loaded by Quail.
- **Pages**: the number of Common Crawl HTML pages evaluated in the run.
- **Wall time**: GPU query execution time in seconds, excluding container boot
  and model loading.
- **GPU cost**: estimated on-demand Modal H100 SXM cost (`$3.95/hr`) for the
  query's wall time.
- **Cost per 1M pages**: GPU cost scaled linearly to 1,000,000 pages at the
  measured throughput.
- **Cascade agreement**: share of pages where Quail's `AI.IF` keep/drop verdict
  matches the Atlantic-CC classifier cascade's keep/drop verdict.
- **F1 vs cascade**: harmonic mean of precision and recall for Quail's `AI.IF`
  keep verdict against the cascade's keep verdict.

`qwen4-35b-a3b-fp8` serves as the default model because Qwen4 runs faster and
matches the cascade more closely than `qwen3.8-27b-fp8` on H100 SXM. Qwen4
finishes Phase 1 filtering 1.13x faster on the 2,000-page curation run
(`127.4 s` vs `143.4 s`), extracts kept pages 1.69x faster per page
(`681.0 s` for 409 kept pages vs `898.0 s` for 320 kept pages), cuts end-to-end
cost per million pages by 22% (`$443.40` vs `$571.35`), and raises cascade F1
from `0.640` to `0.722`.

---

## Detailed analysis

### Agreement across all five cascade stages

Atlantic-CC's production cascade scores each page through three models in
sequence: a fastText classifier (stage 1, passes at `>= 0.0048`), a 25.9M-param
pooled transformer (stage 2, keeps at `>= 0.8883`, drops at `< 0.079`, and sends
the middle band to stage 3), and a 68M-param ModernBERT model (stage 3, keeps at
`>= 0.4378`). Quail (`qwen4-35b-a3b-fp8`) achieves `84.9%` overall agreement
(`95.5%` precision, `57.6%` recall, Cohen's kappa `0.623`) against the cascade
across all 13,183 pages of `CC-MAIN-2014-23`
([`results/filter_qwen4_full_stage_agreement.csv`](./results/filter_qwen4_full_stage_agreement.csv)):

| Cascade stage | Cascade verdict | Pages | Quail kept | Agreement | Mean `AI.SCORE` | Mean `pooled_prob` | Mean `modernbert_prob` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `pooled_accept` | keep | 2,599 | 2,087 | 80.3% | 0.802 | 0.971 | — |
| `modernbert_accept` | keep | 1,823 | 460 | 25.2% | 0.269 | 0.619 | 0.760 |
| `modernbert_drop` | drop | 2,370 | 80 | 96.6% | 0.046 | 0.236 | 0.163 |
| `pooled_drop` | drop | 3,812 | 20 | 99.5% | 0.009 | 0.030 | — |
| `fasttext_drop` | drop | 2,579 | 21 | 99.2% | 0.011 | — | — |

Quail agrees with the cascade on `96.6%` to `99.5%` of dropped pages and on
`80.3%` of high-confidence `pooled_accept` pages. Disagreements concentrate in
`modernbert_accept` (`25.2%` kept by Quail at the default `0.5` cutoff), where
Quail's zero-shot, non-thinking `AI.IF` filter applies a stricter threshold than
the paper's fine-tuned Qwen3-8B teacher (which used up to 4,000 reasoning tokens
per page).

### Graded scoring (`AI.SCORE`) vs `modernbert_prob` and `pooled_prob`

`queries/filter_and_score.sql` pairs `AI.IF` with `AI.SCORE` on the same
Appendix D filter prompt. Quail computes each page's key-value (KV) cache once
and reuses the resident KV cache for `AI.SCORE` in under 1 ms
([`results/filter_qwen4_full_measured_plan.txt`](./results/filter_qwen4_full_measured_plan.txt)).
Metrics across all 13,183 pages
([`results/filter_qwen4_full_analysis.json`](./results/filter_qwen4_full_analysis.json))
show how `AI.SCORE` tracks both neural classifiers:

- **Ranking quality**: `AI.SCORE` reaches `0.9179` ROC-AUC for predicting
  `cascade_kept`.
- **Correlation with `pooled_prob`** (`10,604` fastText survivors): Spearman
  rank correlation `0.7484`, Pearson correlation `0.7610`.
- **Correlation with `modernbert_prob`** (`4,193` borderline ModernBERT-band
  pages): Spearman rank correlation `0.4739`, Pearson correlation `0.4646`.
- **Threshold calibration**: lowering the cutoff to `AI.SCORE >= 0.05` raises
  cascade agreement from `84.9%` to `86.8%` and raises F1 from `0.719` to
  `0.783`. Pages with `AI.SCORE >= 0.9` (`2,228` pages) match cascade keep
  verdicts `98.3%` of the time (`mean modernbert_prob = 0.841`).

### Extraction fidelity (`AI.MAP`) and cost breakdown

The 2,000-page curation run with `qwen4-35b-a3b-fp8`
([`results/curate_qwen4_analysis.json`](./results/curate_qwen4_analysis.json))
breaks down cost and fidelity across both phases:

- **Phase 1 filter (`AI.IF`)**: Quail evaluates 2,000 pages in `127.4 s`
  (`15.7 pages/s`, `$69.80 / 1M pages`), pruning `79.6%` of pages before
  extraction runs. Phase 1 filter + score reaches `18.7 pages/s`
  (`$58.70 / 1M pages`) on the full 13,183-page WARC due to higher prefix
  sharing and amortized batching.
- **Phase 2 extraction (`AI.MAP`)**: Quail transcribes all 409 kept pages in
  `681.0 s` (`0.60 kept pages/s`, `0` empty outputs, median `471` words per
  page).
- **Content preservation vs Resiliparse**: extracted Markdown achieves `91.2%`
  token precision and `0.779` token F1 against Resiliparse plain text, removing
  boilerplate while retaining page prose, headings, lists, and code blocks.
- **Why Atlantic-CC distilled a cascade**: running the full two-phase LLM spec
  over Common Crawl's ~300 billion HTML pages at `$443.40` per million pages
  (`112.3 GPU-hours / 1M` on H100 SXM) would require roughly `34 million`
  H100-hours (~`$133 million`), and filtering alone at `$58.70 / 1M` would
  still cost ~`$17.6 million`. Running Quail SQL directly fits targeted domain
  corpora (tens of thousands to tens of millions of pages), spec iteration, and
  generating distillation training labels.

### Dataset construction and rejected pages

The published [`commoncrawl/atlantic-cc-v1.0`](https://huggingface.co/datasets/commoncrawl/atlantic-cc-v1.0)
release stores only documents that survived both the classifier cascade and
global deduplication (which removes ~84% of cascade survivors). Comparing a raw
WARC directly against the deduplicated release would mislabel deduplicated kept
pages as filter rejections.

`download_data.py` avoids deduplication confounding by fetching a complete
Common Crawl HTML WARC over HTTPS directly from `https://data.commoncrawl.org`
and joining each HTML record by `WARC-Record-ID` against the pre-dedup
production cascade scores (`survivors.parquet`, IDs and float scores only)
pinned in `marin-community/atlantic-cc` at commit `5df9bcc48e`. Every
in-population HTML page in the WARC receives an exact pre-dedup cascade label
(`pooled_accept`, `modernbert_accept`, `modernbert_drop`, `pooled_drop`, or
`fasttext_drop`), plus Resiliparse `plain_text` for Phase 1 and
attribute-stripped `<body>` HTML (`body_html`, preserving structural tags such
as `<h1>`–`<h6>`, `<pre>`, `<code>`, and `<table>`) for Phase 2.

Two pinned Common Crawl fixtures are available via `--fixtures`:
- `f1` (default): `CC-MAIN-2014-23` (`3302ab887ad0`, 222 MB WARC, 13,183
  in-population pages, 33.5% cascade keep rate).
- `f3` (optional): `CC-MAIN-2026-12` (`4ff1f9108b5a`, 845 MB WARC, ~18,463
  in-population pages, recent 2026 web crawl).

`run.py` draws a deterministic proportionally stratified sample (seed 42) across
all five cascade stages whenever `--limit N` is set, keeping agreement rates
and cost-per-million projections unbiased at small sample sizes.

### Repository files

```text
atlantic-cc-curation/
├── README.md                 # Overview, quick start, results, and licensing
├── pyproject.toml            # Python 3.12 dependencies
├── download_data.py          # Fetches Common Crawl WARC + cascade score IDs into data/
├── analyze_results.py        # Computes agreement, correlation, extraction, and $/1M stats
├── run.py                    # Modal GPU app (`modal run run.py`) + `--explain-only` check
├── queries/
│   ├── curate_pages.sql      # One-query Phase 1 AI.IF filter + Phase 2 AI.MAP extraction
│   └── filter_and_score.sql  # Phase 1 AI.IF filter + AI.SCORE calibration query
└── results/                  # Committed aggregate JSON/CSV/plan summaries (no raw pages)
```

## Attribution and licensing

- **Example code**: MIT License (see root [`LICENSE`](../LICENSE)).
- **Appendix D filter and extraction specifications**: adapted from Ryan, Held,
  Kotha, Choi, Yang, and Liang, *Generative Curation Yields Bigger and Better
  Data for Pretraining LLMs* ([arXiv:2612.02061](https://arxiv.org/abs/2612.02061),
  2026), Appendix D. The Phase 2 extraction prompt in `queries/curate_pages.sql`
  copies the paper verbatim; the Phase 1 filter prompt preserves every rule
  verbatim and maps the final `KEEP` / `[NO_USEFUL_CONTENT]` directive onto
  Quail's boolean `TRUE` / `FALSE` answer format.
- **Cascade score tables and HTML preprocessing helpers**: fetched from or
  adapted from [`marin-community/atlantic-cc`](https://github.com/marin-community/atlantic-cc)
  (Apache-2.0 License, pinned at commit `5df9bcc48e`).
- **Common Crawl and Atlantic-CC web data (non-open-source terms)**: Common
  Crawl distributes raw WARC files and Atlantic-CC v1.0 under the
  [Common Crawl Terms of Use](https://commoncrawl.org/terms-of-use), which
  grant a limited, non-assignable, non-transferable, non-sublicensable license
  rather than an open-source license such as MIT or Apache-2.0. Crawled web
  pages may also carry separate third-party copyrights. No Common Crawl or
  Atlantic-CC dataset files are vendored, redistributed, or sublicensed in this
  repository; `download_data.py` fetches pages directly from Common Crawl at
  runtime, and `results/` stores aggregate statistics only. See root
  [`THIRD_PARTY_NOTICES.md`](../THIRD_PARTY_NOTICES.md) for full notices.
