# Replicating Atlantic-CC Web Curation in Quail SQL

Stanford and the Marin community released
[Atlantic-CC](https://arxiv.org/abs/2612.02061) in December 2026 to curate
pretraining data (text used to train a language model from scratch) from
[Common Crawl](https://commoncrawl.org) (a public archive of crawled web
pages). Atlantic-CC replaces brittle rule-based web scrapers with a large
language model (LLM) following plain-English filtering and Markdown-extraction
instructions. Atlantic-CC's own LLM pipeline (`GC-LLM`, a fine-tuned Qwen3-8B
model on Google Cloud TPU v6e) runs at 0.46 pages per second per chip, costing
roughly **$1,630 per million pages** on demand (`$2.70` per TPU v6e chip-hour)
after fine-tuning on 84,389 teacher pages. High LLM cost forced the Atlantic-CC
authors to label 474 million pages and train a three-stage **classifier
cascade** (fastText, a 26M-parameter transformer, and a 68M-parameter
ModernBERT model) to curate the full web.

The demo in `atlantic-cc-curation/` tests whether
[Quail](https://github.com/fsdatalab/quail) (a SQL engine running open-weight
LLMs on GPUs) can run Atlantic-CC's LLM curation directly as one SQL query for
much less. Quail runs the Atlantic-CC instructions out of the box with
`qwen4-35b-a3b-fp8` on one NVIDIA H100 GPU (`$3.95` per hour on
[Modal](https://modal.com)) for **$443.40 per million pages** — **3.7x
cheaper** and **5.4x faster per chip** than Atlantic-CC's LLM pipeline, with
zero fine-tuning. Quail filters pages alone for **$58.70 per million pages**
(**22x cheaper** than Atlantic-CC's ~$1,289 per million-page LLM filter) and
reaches **85.0% agreement** with Atlantic-CC's classifier cascade, where
agreement is the share of pages receiving the same accept-or-reject decision
from both systems. ML engineers can point the same SQL query at any Parquet
table of web pages or internal documents and edit the plain-English
instructions without training a classifier.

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
Python functions on GPUs), then run a 25-page smoke test or a measured run with
`qwen4-35b-a3b-fp8` on one NVIDIA H100 SXM GPU:

```bash
uv pip install modal
modal setup

cd atlantic-cc-curation
modal run run.py --limit 25                        # 25-page smoke test
modal run run.py                                   # 2,000-page filter + extraction
modal run run.py --query filter --limit 0          # 13,183-page filter + score
```

Run `python download_data.py` followed by
`python run.py --explain-only --limit 25` to validate the SQL plan on CPU
without a GPU.

## Cost per million pages: Quail vs Atlantic-CC

Quail measurements run on one Modal H100 SXM GPU (`$3.95` per hour) with
`qwen4-35b-a3b-fp8` over real Common Crawl pages from archive `CC-MAIN-2014-23`
(2,000 pages in 808.4 seconds for `$0.89` on `curate_pages.sql`; all 13,183
pages in 705.5 seconds for `$0.77` on `filter_and_score.sql`). Atlantic-CC
baseline figures come from the authors' published throughput planner
(`planner_series.json` in `marin-community/generative-curation`) priced at
Google Cloud's on-demand TPU v6e rate (`$2.70` per chip-hour). Aggregate
summary files with zero raw web text live under [`results/`](./results).

| System | Hardware and rate | Pages/s per chip | Chip-hours per 1M pages | Cost per 1M pages | Agreement | Upfront training |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| **Quail filter + extract (`curate_pages.sql`)** | 1x H100 SXM ($3.95/hr) | 2.47 | 112.3 | **$443.40** | 85.0% (vs cascade) | None |
| **Quail filter + score (`filter_and_score.sql`)** | 1x H100 SXM ($3.95/hr) | 18.7 | 14.9 | **$58.70** | 84.9% (vs cascade) | None |
| Atlantic-CC `GC-LLM` filter + extract (Qwen3-8B) | TPU v6e ($2.70/chip-hr) | 0.46 | 603.5 | ~$1,630 | Reference teacher | Fine-tune on 84k pages |
| Atlantic-CC `GC-LLM` filter only (Qwen3-8B) | TPU v6e ($2.70/chip-hr) | 0.58 | 477.3 | ~$1,289 | Reference teacher | Fine-tune on 84k pages |
| Atlantic-CC `GC-Cascade` (3 classifiers + Rust) | TPU v6e ($2.70/chip-hr) + CPU | 612.6 | 0.45 | ~$1.22 + CPU | 94.6% (vs `GC-LLM`) | Label 90M–474M pages + train 3 models |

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
  (Quail's `qwen4-35b-a3b-fp8` reaches `0.722` F1 on 2,000 pages and `0.719` F1
  / `0.9179` ROC-AUC on 13,183 pages against Atlantic-CC's classifier cascade).
- **Upfront training**: labeling and training work required before running a
  new set of curation instructions.

Quail cuts LLM curation cost by 3.7x for full filtering and extraction and by
22x for filtering alone, without fine-tuning a model. Distilling a three-model
classifier cascade like `GC-Cascade` remains cheaper when curating hundreds of
billions of pages under fixed rules, while Quail makes curating up to tens of
millions of pages, iterating on custom instructions, or generating distillation
labels practical in one SQL query.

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

See [`DETAILS.md`](./DETAILS.md) for the Atlantic-CC baseline cost derivation,
five-stage classifier cascade breakdown, `AI.SCORE` correlation against the
classifier cascade's probabilities, extraction quality metrics, dataset
construction notes, and repository file layout.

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
