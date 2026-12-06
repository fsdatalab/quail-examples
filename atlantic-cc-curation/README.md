# Curating Web Pages for Pretraining Data with Quail SQL

Building pretraining data (text used to train a language model from scratch)
requires two steps for every crawled web page: deciding which pages to accept
and turning raw HTML into clean text. A strong large language model (LLM)
performs both steps accurately from plain-English instructions, yet running an
LLM over billions of pages costs too much compute for most teams. Researchers
from Stanford and the Marin community wrote plain-English filtering and
extraction instructions for [Common Crawl](https://commoncrawl.org) (a public
archive of crawled web pages), then trained three small models (a classifier
cascade) to imitate the LLM and build the
[Atlantic-CC dataset](https://arxiv.org/abs/2612.02061).

[Quail](https://github.com/fsdatalab/quail) runs open-weight LLMs directly
inside SQL queries on a GPU, making the original LLM instructions practical
without training a classifier. The demo in `atlantic-cc-curation/` executes
the Atlantic-CC filtering and extraction instructions as one Quail SQL query
over real Common Crawl pages. Quail filters and extracts 2,000 pages in 808.4
seconds (2.47 pages per second) on one NVIDIA H100 GPU with
`qwen4-35b-a3b-fp8`. Full filtering and extraction costs **$443.40 per million
pages**, and filtering alone costs **$58.70 per million pages** across 13,183
pages. Quail reaches **85.0% agreement** with the classifier cascade, where
agreement is the share of pages receiving the same accept-or-reject decision
from both systems. ML engineers can point the same SQL query at any Parquet
table of web pages or internal documents and edit the plain-English
instructions for a new domain.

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
Python functions on GPUs), then run a 25-page smoke test or a measured run:

```bash
uv pip install modal
modal setup

cd atlantic-cc-curation
modal run run.py --limit 25                        # 25-page smoke test
modal run run.py                                   # 2,000-page filter + extraction
modal run run.py --query filter --limit 0          # 13,183-page filter + score
```

`run.py` defaults to `qwen4-35b-a3b-fp8` on one NVIDIA H100 SXM GPU
(`h100-sxm`). Set `--model qwen3.8-27b-fp8 --device h100-sxm` or
`--model qwen3.8-27b-nvfp4 --device b200` to run Qwen3.8-27B instead. Run
`python download_data.py` followed by `python run.py --explain-only --limit 25`
to validate the SQL plan on CPU without a GPU.

## Measured results

Every run below uses one Modal H100 SXM GPU (`$3.95/hr`, matching Quail's
built-in cost estimate) over pages from Common Crawl archive `CC-MAIN-2014-23`
(13,183 HTML pages with pre-deduplication classifier cascade labels). Aggregate
summary files with zero raw web text live under [`results/`](./results).

| Query | Model | Pages | Wall time | GPU cost | Cost per 1M pages | Agreement | F1 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Filter + extract (`curate_pages.sql`) | `qwen4-35b-a3b-fp8` | 2,000 | 808.4 s | $0.89 | $443.40 | 85.0% | 0.722 |
| Filter + extract (`curate_pages.sql`) | `qwen3.8-27b-fp8` | 2,000 | 1,041.6 s | $1.14 | $571.35 | 82.2% | 0.640 |
| Filter + score (`filter_and_score.sql`) | `qwen4-35b-a3b-fp8` | 13,183 | 705.5 s | $0.77 | $58.70 | 84.9% | 0.719 |
| Filter + score (`filter_and_score.sql`) | `qwen3.8-27b-fp8` | 13,183 | 1,355.6 s | $1.49 | $112.80 | 81.8% | 0.630 |

Column definitions:
- **Query**: the SQL file executed on the GPU.
- **Model**: the open-weight LLM checkpoint loaded by Quail.
- **Pages**: the count of Common Crawl HTML pages evaluated in the run.
- **Wall time**: GPU query time in seconds, excluding container boot and model
  loading.
- **GPU cost**: estimated on-demand Modal H100 SXM cost (`$3.95/hr`) for the
  query's wall time.
- **Cost per 1M pages**: GPU cost scaled linearly to 1,000,000 pages at the
  measured throughput.
- **Agreement**: the share of pages where Quail's `AI.IF` decision matches the
  classifier cascade's accept-or-reject decision.
- **F1**: the harmonic mean of precision and recall for Quail's accepted pages
  against the classifier cascade's accepted pages.

`qwen4-35b-a3b-fp8` serves as the default model because Qwen4 runs faster and
matches the classifier cascade more closely than `qwen3.8-27b-fp8` on H100 SXM.
Qwen4 finishes the 2,000-page curation query 1.29x faster than Qwen3.8 (808.4 s
vs 1,041.6 s while extracting 409 accepted pages vs 320), finishes the
13,183-page filter query 1.92x faster (705.5 s vs 1,355.6 s), and raises F1 on
both queries (`0.722` vs `0.640` and `0.719` vs `0.630`).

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

See [`DETAILS.md`](./DETAILS.md) for the five-stage classifier cascade
breakdown, `AI.SCORE` correlation against the classifier cascade's
probabilities, extraction quality metrics, dataset construction notes, and
repository file layout.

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
