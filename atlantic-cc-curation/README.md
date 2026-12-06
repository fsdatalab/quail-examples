# Running Atlantic-CC Web Curation in Quail SQL

Building open pretraining data (text used to train a language model from
scratch) is critical work for the open-source AI community. Stanford and the
Marin community advanced the field in December 2026 with
[Atlantic-CC](https://arxiv.org/abs/2612.02061), a 17.1-trillion-token dataset
(9.95 billion deduplicated pages from 8.58 million archives) curated from
[Common Crawl](https://commoncrawl.org) (a public archive of crawled web pages)
using a large language model (LLM) and plain-English filtering and
Markdown-extraction instructions. Running Atlantic-CC's LLM pipeline
(`GC-LLM`, a fine-tuned Qwen3-8B model on Google Cloud TPU v6e) reaches 0.46
pages per second per chip, so the authors trained a three-stage **classifier
cascade** (fastText, a 26M-parameter transformer, and a 68M-parameter
ModernBERT model) to scale across the full web. The Atlantic-CC paper reports
compute in FLOPs and TPU days rather than dollars; multiplying the authors'
published throughput (`603.5` TPU v6e chip-hours per million pages in
[`planner_series.json`](https://github.com/marin-community/generative-curation/blob/main/sections/sec4_gc_cascade/cache/planner/planner_series.json))
by Google Cloud's published on-demand TPU v6e rate (`$2.70` per chip-hour)
gives roughly **$1,630 per million pages** (and roughly **$1,289 per million
pages** for LLM filtering alone).

Here we ask a practical question: can expressing Atlantic-CC's curation
workflow directly in [Quail](https://github.com/fsdatalab/quail) (a SQL engine
running open-weight LLMs on GPUs) dramatically reduce the cost of running the
LLM instructions? Quail executes both Atlantic-CC options directly as one SQL
query using `qwen4-35b-a3b-fp8` on one NVIDIA H100 GPU (`$3.95` per hour on
[Modal](https://modal.com)), with zero fine-tuning:

- **Hybrid curation (`queries/curate_hybrid.sql`)**: mirrors Atlantic-CC's
  production architecture (CPU prefiltering + LLM filtering + rule-based HTML
  extraction via Resiliparse) without training any classifiers. Deterministic
  SQL rules reject 48.9% of pages on CPU at zero GPU cost, and Quail's `AI.IF`
  filters the rest at 59.9 pages per second for **$18.32 per million pages**
  (**89x cheaper** than `GC-LLM` and **70x cheaper** than `GC-LLM`'s LLM
  filter), reaching **84.4% agreement** and **97.4% precision** against
  Atlantic-CC's classifier cascade.
- **Full LLM curation (`queries/curate_pages.sql`)**: runs both `AI.IF`
  filtering and `AI.MAP` LLM Markdown extraction on GPU for **$443.40 per
  million pages** (**3.7x cheaper** and **5.4x faster per chip** than
  `GC-LLM`), reaching **85.0% agreement** with Atlantic-CC's classifier
  cascade, where agreement is the share of pages receiving the same
  accept-or-reject decision from both systems.

ML engineers can point the same SQL queries at any Parquet table of web pages
or internal documents and edit the plain-English instructions without training
a classifier.

## Example input and Quail output

Each row in the `pages` table represents one crawled web page and holds three
columns read by the SQL query: `url` (the web address), `plain_text` (page text
with HTML tags removed for fast filtering), and `body_html` (page body HTML
with scripts, styles, and tag attributes removed for Markdown extraction). Quail
evaluates `AI.IF` (a SQL function asking an LLM a yes-or-no question and
returning `TRUE` to accept a page or `FALSE` to reject a page) on `plain_text`,
then runs `AI.MAP` (a SQL function asking an LLM to transform text) on
`body_html` for accepted rows only.

### Accepted page: Clojure bug report (`dev.clojure.org/jira/browse/CLJ-1054`)

Issue-tracker pages bury short technical discussions inside menus, search bars,
and login links. The `body_html` column for Clojure issue `CLJ-1054` starts
with site navigation before reaching the bug description and code block:

```html
<div><form><label>Quick Search</label><input/></form>
<ul><li><a>Online Help</a></li><li><a>Dashboards</a></li><li><a>Log In</a></li></ul>
...
<h2><a>Syntax quoted form produces a sequence, not a list</a></h2>
<p>Syntax quote returns clojure.lang.Cons instead of IPersistenList.
But simple quote always returns list.</p>
<pre>(list? '(1)) => true ...</pre>
```

Quail's `AI.IF` returns `TRUE` (matching the classifier cascade's accept
decision) and runs `AI.MAP` on `body_html`. `AI.MAP` strips the navigation
markup and outputs clean Markdown with headings, fenced code, and comment
attribution:

````markdown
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
````

### Rejected page: password reset form (`odusports.com/ForgotLogin.dbml`)

Many crawled URLs hold login screens or site forms rather than readable prose.
The `plain_text` column for a password recovery page contains only event links
and form instructions:

```text
Monarch Maniacs / Fan Appreciation Night 2014 / Tickets for Troops
Password Recovery
If you've forgotten your password information, use this form to get instructions
on how to change it. We will send password reset instructions to the email address
associated with your account.
```

Quail's `AI.IF` returns `FALSE` (matching the classifier cascade's reject
decision) and excludes the row before `AI.MAP` runs, spending zero tokens on
extraction.

## Quick start

Install and authenticate [Modal](https://modal.com) (a cloud service running
Python functions on GPUs), then run a 25-page smoke test or a benchmark run
with `qwen4-35b-a3b-fp8` on one NVIDIA H100 SXM GPU:

```bash
uv pip install modal
modal setup

cd atlantic-cc-curation
modal run run.py --limit 25                              # 25-page smoke test
modal run run.py --query curate-hybrid --limit 0         # 1-WARC (13,183-page) hybrid curation ($18.32/1M)
modal run run.py                                         # 2,000-page full LLM filter + Markdown extract ($443.40/1M)
modal run run.py --query filter-prefiltered --limit 0    # 1-WARC SQL prefilter + AI.IF + AI.SCORE ($39.45/1M)
modal run run.py --query filter --limit 0                # 1-WARC AI.IF + AI.SCORE without SQL prefilter ($58.70/1M)
```

Run `python download_data.py` followed by
`python run.py --explain-only --limit 25` to validate the SQL plan on CPU
without a GPU.

## Use with an AI coding agent

Paste the prompt below into Claude Code, Cursor, or Codex inside
`atlantic-cc-curation/` for an interactive walkthrough on the sample Common
Crawl archive or on a custom Parquet table:

```text
Guide me step by step through curating web pages or documents with Quail SQL
using the files in atlantic-cc-curation/. Ask one short question at a time:
1. Ask whether I want to run on the bundled Common Crawl sample or on a local
   Parquet table (and inspect the table schema if I provide one).
2. Ask what content I want to accept or reject, and help me adapt the
   plain-English instructions in queries/curate_pages.sql (or
   queries/filter_prefiltered.sql).
3. Run a cheap smoke test first (`modal run run.py --limit 25` or CPU
   `python run.py --explain-only --limit 25`), then show me 3 accepted and 3
   rejected example rows so I can tighten the rules.
4. Suggest deterministic SQL prefilters (length, language, URL, or keyword
   regexes) to reject obvious non-matches on CPU at zero GPU cost before
   running `AI.IF`.
5. Estimate the GPU wall time and dollar cost before launching a larger Modal
   run, and summarize the final throughput, acceptance rate, and cost per
   million pages.
```

## Cost per million pages: Quail vs Atlantic-CC

Atlantic-CC v1.0 spans 8.58 million Common Crawl Web Archive (WARC) files
(9.95 billion deduplicated pages; the smallest 400M-1x academic subset holds
10,364 WARCs and 82.3 million pages). The benchmarks below evaluate one
complete Common Crawl WARC file from crawl `CC-MAIN-2014-23` (222 MB
compressed, containing 13,183 non-empty HTML pages with exact pre-deduplication
classifier cascade labels) so downloads stay fast and each run costs under one
dollar.
Quail runs execute on one Modal H100 SXM GPU (`$3.95` per hour) with
`qwen4-35b-a3b-fp8`: all 13,183 pages of the WARC file in 220.1 seconds
(`$0.24`) on `curate_hybrid.sql`, in 474.2 seconds (`$0.52`) on
`filter_prefiltered.sql`, and in 705.5 seconds (`$0.77`) on
`filter_and_score.sql`; and 2,000 sampled pages in 808.4 seconds (`$0.89`) on
`curate_pages.sql`. Atlantic-CC dollar figures are not printed in the paper;
the table derives them from the authors' published throughput
(`planner_series.json` in
[`marin-community/generative-curation`](https://github.com/marin-community/generative-curation))
multiplied by Google Cloud's published on-demand TPU v6e price (`$2.70` per
chip-hour). Aggregate summary files with zero raw web text live under
[`results/`](./results).

| System | Hardware and rate | Pages/s per chip | Chip-hours per 1M pages | Cost per 1M pages | Agreement | Precision | Upfront training |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| **Quail hybrid: SQL prefilter + `AI.IF` + rule-based extract (`curate_hybrid.sql`)** | 1x H100 SXM ($3.95/hr) | 59.9 | 4.6 | **$18.32** | 84.4% | 97.4% | None |
| **Quail SQL prefilter + `AI.IF` + `AI.SCORE` (`filter_prefiltered.sql`)** | 1x H100 SXM ($3.95/hr) | 27.8 | 10.0 | **$39.45** | 84.4% | 97.3% | None |
| **Quail `AI.IF` + `AI.SCORE` (`filter_and_score.sql`)** | 1x H100 SXM ($3.95/hr) | 18.7 | 14.9 | **$58.70** | 84.9% | 95.5% | None |
| **Quail full LLM: `AI.IF` + `AI.MAP` Markdown extract (`curate_pages.sql`)** | 1x H100 SXM ($3.95/hr) | 2.47 | 112.3 | **$443.40** | 85.0% | 95.4% | None |
| Atlantic-CC `GC-LLM` filter + LLM extract (Qwen3-8B) | TPU v6e ($2.70/chip-hr) | 0.46 | 603.5 | ~$1,630 | Reference | — | Fine-tune on 84k pages |
| Atlantic-CC `GC-LLM` filter only (Qwen3-8B) | TPU v6e ($2.70/chip-hr) | 0.58 | 477.3 | ~$1,289 | Reference | — | Fine-tune on 84k pages |
| Atlantic-CC distilled pipeline (3 trained classifiers + rule-based extractor) | TPU v6e ($2.70/chip-hr) + CPU | 612.6 | 0.45 | ~$1.22 + CPU | 94.6% (vs `GC-LLM`) | 87.0% | Label 90M–474M pages + train 3 models |

Column definitions:
- **System**: the curation pipeline being compared.
- **Hardware and rate**: accelerator type and on-demand hourly cloud price used
  for the cost calculation.
- **Pages/s per chip**: sustained throughput in input pages processed per
  second on one GPU or TPU chip.
- **Chip-hours per 1M pages**: accelerator hours required to process 1,000,000
  pages at the measured throughput.
- **Cost per 1M pages**: estimated on-demand accelerator cost for 1,000,000
  pages (`Chip-hours per 1M pages` multiplied by the hourly rate).
- **Agreement**: share of pages receiving the same accept-or-reject decision
  against Atlantic-CC's classifier cascade (or against `GC-LLM` for the
  Atlantic-CC distilled pipeline row).
- **Precision**: share of accepted pages also accepted by the reference system.
- **Upfront training**: labeling and training work required before running a
  new set of curation instructions.

Quail cuts LLM curation cost by 89x with the hybrid SQL query (`$18.32` per
million pages, using rule-based Resiliparse text extraction like Atlantic-CC's
distilled pipeline) and by 3.7x when running LLM Markdown extraction on GPU
(`$443.40` per million pages), with zero fine-tuning. Distilling three small
classifiers remains cheaper when curating hundreds of billions of pages under
fixed rules, while Quail makes curating up to tens of millions of pages,
iterating on custom instructions, or generating distillation labels practical
in one SQL query.

## Optional Stage-0 deterministic SQL prefilter

Nearly half of raw Common Crawl pages in the 13,183-page WARC sample fail
obvious, deterministic checks already stated in the Atlantic-CC filtering
instructions. `queries/curate_hybrid.sql`, `queries/filter_prefiltered.sql`,
and `queries/curate_prefiltered.sql` encode four pure-SQL rules using
DataFusion's `LENGTH`, `LEFT`, and `regexp_count` functions so CPU filtering
runs before any GPU inference:

1. **Length floor**: rejects pages shorter than 250 characters of plain text.
2. **English language gate**: rejects pages with more than 15% non-ASCII
   characters, fewer than 5 common English words (or under 6% English-word
   density) in the first 3,000 characters, or more common non-English stopwords
   than English words.
3. **Prose sentence gate**: rejects pages containing fewer than 3
   sentence-ending punctuation marks (removing link lists, menus, and tag
   clouds).
4. **Commerce and site-machinery regexes**: rejects login, password-reset,
   shopping-cart, checkout, gallery, and calendar URLs, plus short pages
   matching shopping-cart or 404/login phrases.

The Stage-0 SQL prefilter eliminates **6,449 of 13,183 pages (48.9%) on CPU at
zero GPU cost** with **97.7% agreement with Quail's full LLM filter** and
**100.0% rejection accuracy on `fasttext_drop` pages**. Sending only the
remaining 6,734 pages to `AI.IF` with rule-based Resiliparse extraction
(`curate_hybrid.sql`) runs in **220.1 seconds (59.9 pages per second)** for
**$18.32 per million pages** at **97.4% precision**. Adding `AI.SCORE`
(`filter_prefiltered.sql`) cuts fresh GPU tokens by 42% (from 25.36M to
14.64M), speeds up wall time by 1.49x (705.5 s to 474.2 s), and lowers
filter-and-score cost from **$58.70 to $39.45 per million pages**.

## How the query works

`queries/curate_pages.sql` expresses both Atlantic-CC curation stages as one
SQL statement:

```sql
SELECT url,
       AI.MAP(body_html, '<Atlantic-CC Appendix D extraction instructions>', 1536)
           AS clean_text
FROM pages
WHERE AI.IF(
    PROMPT('<Atlantic-CC Appendix D filtering instructions> {0}', plain_text),
    {'selectivity': 0.35}
);
```

Quail evaluates `WHERE AI.IF(...)` first on `plain_text` and skips `AI.MAP(...)`
on every rejected row, saving extraction compute on 79.6% of input pages.
`queries/filter_and_score.sql` pairs `AI.IF` with `AI.SCORE` (a SQL function
returning a score from `0` to `1` for a yes-or-no question) on the same
filtering instructions, computing each page's key-value (KV) cache once and
reusing the cached state for `AI.SCORE` in under 1 millisecond.

---

## Technical details

### Atlantic-CC baseline cost derivation

Baseline throughput numbers for Atlantic-CC's `GC-LLM` and `GC-Cascade` come
from `sections/sec4_gc_cascade/cache/planner/planner_series.json` in
[`marin-community/generative-curation`](https://github.com/marin-community/generative-curation),
which projects 317,015,920,000 Common Crawl pages onto a 1,000-chip TPU v6e
cluster:

- **`GC-LLM` filter + extract** (`anchors.lpv11`, fine-tuned Qwen3-8B):
  `7,971.15` cluster-days (`191,307,633` TPU v6e chip-hours) for `317,015.92M`
  pages = **`603.5` TPU v6e chip-hours per 1M pages** (`0.46` pages/s/chip).
  Multiplying by Google Cloud's published on-demand TPU v6e rate (`$2.70` per
  chip-hour in `us-east1`/`us-east5`) gives **`~$1,630` per 1M pages**.
- **`GC-LLM` filter only** (`anchors.lpv11` minus `anchors.oracle_then_lpv11`):
  `7,971.15 - 1,666.28 = 6,304.87` cluster-days = **`477.3` TPU v6e chip-hours
  per 1M pages** (`0.58` pages/s/chip), or **`~$1,289` per 1M pages** on
  demand.
- **`GC-Cascade`** (`anchors.v2`, fastText + 26M pooled transformer + 68M
  ModernBERT + Rust Resiliparse): `5.99` TPU cluster-days (`0.45` TPU v6e
  chip-hours per 1M pages, **`~$1.22` per 1M pages** on demand) plus `2.66`
  CPU cluster-days (on 5,000 CPU cores), after labeling 90M–474M pages and
  training the three classifiers.

### Five-stage classifier cascade agreement and `AI.SCORE` calibration

Atlantic-CC's classifier cascade routes each page through fastText (forwards at
`>= 0.0048`), a 26M pooled transformer (accepts at `>= 0.8883`, rejects below
`0.079`, sends the middle band onward), and a 68M ModernBERT model (accepts at
`>= 0.4378`). Column labels such as `pooled_drop` and `fasttext_drop` match the
upstream stage names stored in `pages.parquet`. Across the 13,183-page WARC
sample ([`results/filter_qwen4_full_stage_agreement.csv`](./results/filter_qwen4_full_stage_agreement.csv)),
Quail (`qwen4-35b-a3b-fp8`) reaches `84.9%` agreement (`95.5%` precision,
`57.6%` recall, `0.719` F1, `0.9179` ROC-AUC):

| Cascade stage | Cascade decision | Pages | Quail accepted | Agreement | Mean `AI.SCORE` | Mean `pooled_prob` | Mean `modernbert_prob` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `pooled_accept` | accept | 2,599 | 2,087 | 80.3% | 0.802 | 0.971 | — |
| `modernbert_accept` | accept | 1,823 | 460 | 25.2% | 0.269 | 0.619 | 0.760 |
| `modernbert_drop` | reject | 2,370 | 80 | 96.6% | 0.046 | 0.236 | 0.163 |
| `pooled_drop` | reject | 3,812 | 20 | 99.5% | 0.009 | 0.030 | — |
| `fasttext_drop` | reject | 2,579 | 21 | 99.2% | 0.011 | — | — |

`AI.SCORE` correlates strongly with `pooled_prob` (Spearman `0.7484`, Pearson
`0.7610` across 10,604 fastText-forwarded pages) and with `modernbert_prob`
(Spearman `0.4739`, Pearson `0.4646` across 4,193 middle-band pages). Lowering
the cutoff to `AI.SCORE >= 0.05` raises agreement to `86.8%` (`0.783` F1). On
the 2,000-page extraction run
([`results/curate_qwen4_analysis.json`](./results/curate_qwen4_analysis.json)),
`AI.MAP` produces 409 non-empty Markdown outputs (median 471 words) with
`91.2%` token precision and `0.779` token F1 against Resiliparse plain text.

### Dataset construction and rejected pages

The published [`commoncrawl/atlantic-cc-v1.0`](https://huggingface.co/datasets/commoncrawl/atlantic-cc-v1.0)
release stores only pages accepted by the classifier cascade and remaining
after global deduplication (which removes roughly 84% of accepted pages).
Comparing a raw WARC archive directly against the deduplicated release would
mislabel deduplicated accepted pages as filter rejections.

`download_data.py` avoids deduplication confounding by downloading one complete
Common Crawl WARC file over HTTPS from `https://data.commoncrawl.org` and
joining every HTML response by `WARC-Record-ID` against pre-deduplication
production cascade scores (`survivors.parquet`, IDs and probabilities only)
pinned in [`marin-community/atlantic-cc`](https://github.com/marin-community/atlantic-cc)
at commit `5df9bcc48e`. Two pinned fixtures are supported via `--fixtures`:
`f1` (default: one `CC-MAIN-2014-23` WARC, 222 MB, 13,183 HTML pages, 33.5%
cascade accept rate) and `f3` (optional: one `CC-MAIN-2026-12` WARC, 845 MB,
~18,463 HTML pages). `run.py` draws a deterministic proportionally stratified
sample (seed 42) across all five cascade stages whenever `--limit N` is set.

### Repository files

```text
atlantic-cc-curation/
├── README.md                   # Overview, examples, agent prompt, benchmarks, and details
├── pyproject.toml              # Python 3.12 dependencies
├── download_data.py            # Fetches Common Crawl WARC + cascade score IDs into data/
├── analyze_results.py          # Computes agreement, correlation, extraction, and $/1M stats
├── run.py                      # Modal GPU app (`modal run run.py`) + `--explain-only` check
├── queries/
│   ├── curate_hybrid.sql       # Stage-0 SQL prefilter + AI.IF + Resiliparse extract ($18.32/1M)
│   ├── curate_pages.sql        # One-query AI.IF filter + AI.MAP Markdown extraction ($443.40/1M)
│   ├── curate_prefiltered.sql  # Stage-0 SQL prefilter + AI.IF + AI.MAP extraction
│   ├── filter_and_score.sql    # AI.IF filter + AI.SCORE calibration query ($58.70/1M)
│   └── filter_prefiltered.sql  # Stage-0 SQL prefilter + AI.IF + AI.SCORE ($39.45/1M)
└── results/                    # Committed aggregate JSON/CSV/plan summaries (no raw pages)
```

## Licensing and attribution

- **Example code**: MIT License (see root [`LICENSE`](../LICENSE)).
- **Filtering and extraction instructions**: adapted from Appendix D of Ryan,
  Held, Kotha, Choi, Yang, and Liang, *Generative Curation Yields Bigger and
  Better Data for Pretraining LLMs*
  ([arXiv:2612.02061](https://arxiv.org/abs/2612.02061), 2026). The extraction
  instructions in `queries/curate_pages.sql` copy Appendix D verbatim, and the
  filtering instructions preserve every Appendix D rule while mapping the final
  accept-or-reject output onto Quail's boolean `TRUE` / `FALSE` interface.
- **Classifier cascade labels and HTML helpers**: fetched or adapted from
  [`marin-community/atlantic-cc`](https://github.com/marin-community/atlantic-cc)
  (Apache-2.0 License, commit `5df9bcc48e`).
- **Common Crawl data (non-open-source terms)**: Common Crawl distributes raw
  archives and the Atlantic-CC dataset under the
  [Common Crawl Terms of Use](https://commoncrawl.org/terms-of-use), granting a
  limited, non-assignable, non-transferable, non-sublicensable license rather
  than an open-source license such as MIT or Apache-2.0. Crawled web pages also
  remain subject to third-party copyrights. No Common Crawl or Atlantic-CC
  dataset files are vendored, redistributed, or sublicensed in the repository;
  `download_data.py` fetches pages directly from Common Crawl at runtime, and
  `results/` stores aggregate statistics only. See root
  [`THIRD_PARTY_NOTICES.md`](../THIRD_PARTY_NOTICES.md) for full notices.
