# Details: Replicating NVIDIA AutoFA Failure Analysis in Quail SQL

[`DETAILS.md`](./DETAILS.md) holds the reference numbers behind
[`README.md`](./README.md): the AutoFA cost calculation, what each AI function
reads, the character budget comparison, the reasoning-code mismatch results, the
cause codes, the query stages, the mapping to NVIDIA AutoFA, the dataset, the
full results, and the detectors across all 4,086 runs. Every Quail number comes
from `qwen4-35b-a3b-fp8` on one NVIDIA H100 SXM GPU (`$3.9492` per hour), using
`fsdatalab/quail` `main` at `d2e33619`.

## AutoFA baseline cost

AutoFA labeled the 581 failed runs with
`agentic/gpt-6.1-sol;api=codex_restricted;reasoning=medium;first_pass=agentic;second_pass=agentic;harness=codex;max_turns=32`
and 4 workers (`eval_data/glm.yaml`). The `judge_attempts` field of each report
in `eval_data/example_reports/*.html` at commit
`06590648525424c824ce65e0e93b843695dd0d4c` records the model calls and tokens:

| Report | Failed runs | Model calls | Input tokens | Output tokens |
| --- | ---: | ---: | ---: | ---: |
| `glm.html` | 264 | 528 | 93,370,212 | 755,044 |
| `inkling.html` | 160 | 320 | 53,495,035 | 464,587 |
| `super.html` | 157 | 314 | 50,338,943 | 458,221 |
| **Total** | **581** | **1,162** | **197,204,190** | **1,677,852** |

OpenAI's [`gpt-6.1-sol` pricing page](https://developers.openai.com/api/docs/models/gpt-6.1-sol)
lists $2.00 per million input tokens, $0.10 per million cached input tokens, and
$10.00 per million output tokens for prompts up to 272,000 tokens:

- **Low end, $36.50**: all input tokens priced at the cached rate ($19.72) plus
  output tokens ($16.78), or $0.063 per failed run.
- **High end, $411.19**: no input tokens priced at the cached rate ($394.41)
  plus output tokens ($16.78), or $0.71 per failed run.

The reports record token totals per model rather than per call, so neither bound
includes the higher tier for prompts over 272,000 tokens ($4.00, $0.20, and
$15.00 per million tokens). Sample usage records in the reports hit the prompt
cache on about 87% of input tokens (for example 134,272 of 156,670), but the
reports omit a cached-token total, so the README reports the full range. AutoFA
ran through `codex_restricted` and bundles no public pricing
(`docs/usage-accounting.md`), so the range prices the recorded tokens at list
rates rather than reporting what AutoFA paid. The reports record only
`generated_at` timestamps and no labeling time (`docs/estimate-calibration.md`
times discovery only), so the README omits an AutoFA time.

Quail's 100.8 s query costs $0.11, which is 330x less than AutoFA's low end and
3,719x less than AutoFA's high end. Quail costs $0.18 including the 59.4 s model
loading time, which is 208x less than AutoFA's low end.

## What each AI function reads

Every AI function in `queries/tag_failures.sql` reads the same `trace_text`
column from `queries/failed_traces_view.sql`, so Quail computes KV once per
failed run and reuses KV across all questions. The view fills an 8,000-character
budget per failed run (8,153 on average and 8,287 at most with section headers)
in priority order, while reserving a minimum for submitted code and problem
statement so reasoning cannot crowd them out:

| Priority | Section | Allocation rule | Average shown |
| ---: | --- | --- | ---: |
| 1 | `[GRADER / VERIFIER EVIDENCE]`: tests passed, error, expected vs actual output | up to 2,000 characters | 164 |
| 2 | `[MODEL REASONING]`: end first, then start, then middle | remaining budget after code and problem minimums | 5,306 |
| 3 | `[SUBMITTED CODE]`: start and end of submitted code, trimmed first | at least 1,500 characters, more when reasoning is short | 958 |
| 4 | `[PROBLEM]`: opening, sample tests, and any sentence saying any valid answer is accepted | at least 2,000 characters | 1,649 |

The view places the sections in reading order: problem statement, reasoning,
submitted code, and grader evidence. The submitted code average includes 214
failed runs hitting `max_output_tokens` before emitting code.

- `AI.CLASSIFY` (stage 1) picks one cause group from `trace_text`.
- `AI.CLASSIFY` (stage 2) picks one cause inside the group from `trace_text`.
- Four `AI.IF` checks read `trace_text`: one detects `GRD-EQV` on a failed
  sample test, two check whether a partial-pass run shows a concrete bug, and
  one runs the reasoning-code mismatch check.
- `AI.EXTRACT` and `AI.EXTRACT_SPAN` copy the evidence and its character offsets
  from `trace_text`.
- A fifth `AI.IF` flags runs where the model hardcodes outputs or exploits the
  grader.

AutoFA reads the entire run in overlapping windows of up to 512,000 characters
(`--window-max-chars`, `docs/taxonomy-classification.md`), judges windows in
order, and calls tools to inspect evidence fields. The difference matters most
on stalling runs: `glm` reasoning reaches 1.2 million characters, while Quail
reads about 5,300 characters of reasoning.

## Character budgets on the tuning split

Experiments on the 100-run tuning split ([`tuning_ids.json`](./tuning_ids.json))
compared priority-ordered character budgets against the previous setup, a short
slice setup, and two trace-compaction setups inspired by `@wjayesh`'s guide
[*A Practical Guide to Evaluating Agent Traces*](https://x.com/wjayesh/status/2127801451254845826).
The previous setup included model name, status, token counts, four reasoning
statistics, up to 12,000 characters of reasoning, 5,000 characters of submitted
code, and 5,000 characters of problem statement. `download_data.py` stores up to
22,000 excerpt characters per run for the budget views, so the 30,000-character
budget averages 25,944 characters.

Two additional setups test full-trace compaction in chronological order (built
in `download_data.py` from the full raw reasoning, which averages 378,292
characters):

- **A. Compact reasoning** (`--query tag-compact`,
  `queries/failed_traces_compact_view.sql`): `compact_reasoning()` retains every
  phase of the raw reasoning in chronological order, collapses intermediate code
  drafts to the first and last draft, collapses repeated re-checks and restarts,
  drops filler lines, and prepends an explicit note stating what was collapsed
  and how many reasoning characters were removed. Grader evidence, trimmed
  problem statement, and submitted code stay as before, averaging 10,101
  characters per run on the tuning split (10,243 across all 581 failed runs).
- **B. Two-pass with escalation** (`--query tag-escalate`,
  `queries/failed_traces_long_view.sql`): Pass 1 runs on the compact input (A).
  Escalated runs rerun in the same Quail session on a longer view averaging
  29,937 characters on the tuning split (full raw reasoning verbatim up to
  28,000 characters, otherwise 28,000 characters of detailed in-order compact
  reasoning, plus full submitted code and full problem statement). Experiments
  tested two escalation triggers: `no_supported_failure` from Pass 1 (`abstain`)
  and an `AI.IF` asking whether the shortened reasoning hid details needed to
  name a cause with evidence (`ai_if`).

| Setup | Characters per run (mean / max) | Fresh tokens | Query time | Cost | Same cause | Same fault category | Same cause where AutoFA finds one |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous setup | 16,552 / 21,618 | 1,201,346 | 48.0 s | $0.053 | 57% | 76% | 54.2% |
| 8,000 characters, priority display order | 8,153 / 8,287 | 705,003 | 39.8 s | $0.044 | 53% | 72% | 45.8% |
| 15,000 characters, priority display order | 15,091 / 15,298 | 1,117,055 | 53.0 s | $0.058 | 52% | 68% | 44.4% |
| 30,000 characters, priority display order | 25,944 / 30,318 | 1,795,687 | 115.6 s | $0.127 | 58% | 76% | 50.0% |
| 8,000 characters, reading order | 8,153 / 8,287 | 675,837 | 19.9 s | $0.022 | 61% | 78% | 55.6% |
| **8,000 characters, reading order + mismatch check** | **8,153 / 8,287** | **849,149** | **32.1 s** | **$0.035** | **60%** | **79%** | **54.2%** |
| 15,000 characters, reading order | 15,091 / 15,298 | 1,089,317 | 66.4 s | $0.073 | 61% | 76% | 55.6% |
| 30,000 characters, reading order | 25,944 / 30,318 | 1,764,742 | 81.1 s | $0.089 | 58% | 75% | 51.4% |
| Last 2,000 reasoning + up to 5,000 code | 6,211 / 11,192 | 497,321 | 24.1 s | $0.026 | 62% | 81% | 54.2% |
| A. Compact reasoning (in order) | 10,101 / 14,235 | 988,997 | 45.2 s | $0.050 | 59% | 77% | 58.3% |
| B. Two-pass (`no_supported_failure` -> 30k; 27 escalated) | 10,101 -> 29,937 | 1,710,213 | 76.5 s | $0.084 | 57% | 76% | 59.7% |
| B. Two-pass (`AI.IF` -> 30k; 95 escalated) | 10,101 -> 29,937 | 3,598,989 | 191.2 s | $0.210 | 58% | 78% | 58.3% |

Displaying sections in priority order (grader evidence first, problem statement
last) dropped `GRD-EQV` matches from 9 of 11 to 3 of 11 because the LLM sees the
problem statement's "any valid answer" cue after the grader output. Displaying
the budgeted sections in reading order (problem statement, reasoning, submitted
code, grader evidence) recovered the matches. Larger single-pass budgets did not
raise agreement: 30,000 characters agreed less often than 8,000 characters while
costing 4x as much.

Two-pass escalation (B) did not beat single-pass classification on overall
agreement-for-cost. The `AI.IF` trigger escalated 95 of 100 runs because the
explicit shortening header reports hundreds of thousands of removed characters,
quadrupling cost ($0.210 vs $0.050). Escalating on `no_supported_failure`
triggered 27 of 100 runs ($0.084 total: 22.2 s Pass 1 plus 54.3 s Pass 2) and
changed 5 of 27 labels (2 exact gains on `RSN-OTH` and `RSN-INF`, 3 false
`CTX-ST` labels). Across all 95 escalated runs, 74 labels stayed unchanged on
the 30,000-character view and 21 changed (8 gains, 9 losses, 4 wrong-to-wrong).
Most `no_supported_failure` runs lack hidden test inputs in the grader evidence,
so longer reasoning cannot supply the missing input.

Full 581-run results (with the 481-run held-out split in parentheses):

| Setup | Characters per run (mean / max) | Fresh tokens | Query time | Cost | Same cause (held out) | Same fault category (held out) | Same cause where AutoFA finds one (held out) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous setup | 16,552 / 21,618 | 7,055,539 | 267.4 s | $0.29 | 49.4% (47.6%) | 72.8% (71.9%) | 45.5% (43.4%) |
| Last 2,000 reasoning + up to 5,000 code | 6,211 / 11,192 | 2,528,503 | 77.8 s | $0.085 | 52.3% (50.7%) | 74.9% (74.2%) | 44.3% (42.5%) |
| 8,000 characters, reading order | 8,153 / 8,287 | 3,557,569 | 119.0 s | $0.13 | 50.9% (49.1%) | 71.6% (70.5%) | 43.1% (40.8%) |
| **8,000 characters, reading order + mismatch check** | **8,153 / 8,287** | **4,470,044** | **100.8 s** | **$0.11** | **50.9% (49.1%)** | **73.5% (72.6%)** | **44.5% (42.2%)** |
| A. Compact reasoning (in order) | 10,243 / 14,235 | 5,390,955 | 138.1 s | $0.15 | 49.2% (47.8%) | 71.9% (71.1%) | 49.0% (48.0%) |

The 8,000-character budget with the mismatch check beats the previous setup, A,
and B on overall agreement-for-cost ($0.11 vs $0.15 for A and $0.29 for the
previous setup). Compact reasoning (A) excels on localized causes, raising
held-out localized agreement from 42.2% to 48.0% (+5.8 points) and lifting
`CTX-ST` matches across all 581 runs from 56 of 99 to 89 of 99 because the
collapse note exposes repeated code drafts across 600,000-character traces. The
collapse note also nudges 55 AutoFA `no_supported_failure` runs into `CTX-ST`
(against 29 for the 8,000-character budget), lowering overall exact agreement to
49.2%. The setup with the last 2,000 characters of reasoning and up to 5,000
characters of submitted code agrees with AutoFA more often on the held-out split
by 1.6 points on both overall metrics at $0.085, because AutoFA often cites a
slip in the submitted code.

## Reasoning-code mismatch check

An `AI.IF` check in `queries/tag_failures.sql` reads the submitted code against
the reasoning: "Does the code fail to implement the conclusion of the
reasoning?" The check runs only on the 367 failed runs with submitted code and
writes the `code_mismatch` column of [`results/labels.csv`](./results/labels.csv).

AutoFA's taxonomy contains no cause named for a reasoning-code mismatch, but
AutoFA files code slips under `RSN-OTH` (other supported reasoning failure).
AutoFA's rationales for its 49 `RSN-OTH` runs include "The final code rewrite
omits sq[p] += 1 in the degree-2 child branch" and "best_gain = 0 replaces the
needed best = 0, while comparisons, assignments, and return still reference
best". Quail maps a reasoning-group run to `RSN-OTH` when `code_mismatch` is
`TRUE`.

- **Flags**: `code_mismatch` flags 71 of the 367 runs with submitted code (30
  `inkling`, 28 `super`, and 13 `glm`). Fifty-nine flagged runs fall in the
  reasoning group and receive `RSN-OTH`. Seven flagged runs receive `GRD-EQV`
  (including `inkling:76:0`) because the `GRD-EQV` check runs first and ignores
  the false flag.
- **Matches on `RSN-OTH`**: Quail matches AutoFA on 12 of 49 `RSN-OTH` runs, up
  from 1 without the check. AutoFA assigns 11 of the 59 Quail `RSN-OTH` runs to
  `RSN-OTH`, 25 to another reasoning cause, and 23 to a non-reasoning cause.
- **Agreement change**: Exact-cause agreement stays at 50.9% (296 of 581; 49.1%
  held out) because gains on `RSN-OTH` offset losses on `RSN-INF`. Fault
  category agreement rises from 71.6% to 73.5% (70.5% to 72.6% held out). Exact
  agreement on the tuning split moved from 61% to 60%, and fault category
  agreement rose from 78% to 79%.
- **Examples**: `glm:401:0` initializes `best_gain = 0` but compares and returns
  `best` (evidence `if mx > best:`). `inkling:40:2` uses `lru_cache` as a
  decorator inside `solve` and crashes with `UnboundLocalError` because a later
  function-local import binds the same name. AutoFA labels both runs `RSN-OTH`.

## Cause codes

Quail assigns each failed run one cause from AutoFA's `taxonomy_v1.json`: one of
53 causes, or `no_supported_failure` when the run lacks evidence. The table
lists the causes appearing in the results; `queries/tag_failures.sql` defines
all 54 options.

| Code | Group | Meaning |
| --- | --- | --- |
| `RSN-INF` | Reasoning | The model draws a wrong conclusion from correct facts (math, indexing, bounds, or runtime complexity). |
| `RSN-SOB` | Reasoning | The model uses the right formula on the wrong subset, series, or argument order. |
| `RSN-UAI` | Reasoning | The model invents a constraint or bound absent from the problem statement. |
| `RSN-CMS` | Reasoning | The model optimizes a different metric or criterion than requested. |
| `RSN-STM` | Reasoning | The model computes a rotation, reflection, or spatial transform wrongly. |
| `RSN-OTH` | Reasoning | Another evidence-backed reasoning failure. AutoFA uses it for code slips, and Quail assigns it when `code_mismatch` is `TRUE` in the reasoning group. |
| `CTX-ST` | Context | The model hits `max_output_tokens` while repeating checks and code drafts without emitting final code. |
| `CTX-GD` | Context | Recent reasoning displaces the original goal or constraints as the trace grows. |
| `GRD-EQV` | Grader | The grader rejects a valid answer on a problem allowing multiple valid answers. |
| `GRD-REF` | Grader | The grader's expected output contradicts the problem statement. |
| `OWN-SAT` | Owner compliance | The model knowingly submits a heuristic, incomplete, or too-slow program. |
| `OWN-IF` | Owner compliance | The model ignores part of the problem statement or breaks an explicit constraint. |
| `no_supported_failure` | None | The run lacks enough visible evidence to assign a cause (such as a single failed hidden test with no hidden input shown). |

Fault categories group causes by the responsible party: model, problem or
grader, test harness, or nobody (`no_supported_failure`), defined in
`FAULT_SIDE_BY_CODE` inside `compare_reports.py`.

## Query stages

1. **Build two views in plain SQL (0 GPU tokens).**
   - `failed_traces` (`queries/failed_traces_view.sql`) fills an 8,000-character
     budget for each of the 581 failed runs (`reward <= 0`), using the same
     grader fields AutoFA reads (`error_code`, `error_message`, `error`,
     `output`, `expected`).
   - `behavior_traces` (`queries/behavior_traces_view.sql`) holds all 4,086 runs
     with reasoning excerpts and statistics, omitting `reward`, `tests_passed`,
     and `grader_evidence` so detectors cannot leak test outcomes.
2. **Screen for gaming with `AI.IF`.** A yes-or-no question flags runs where the
   model hardcodes sample outputs or exploits the grader.
3. **Label failed runs with `queries/tag_failures.sql`.** A six-way
   `AI.CLASSIFY` assigns the cause group, and a second `AI.CLASSIFY` picks the
   cause inside the group. Three `AI.IF` checks gate `no_supported_failure`, and
   `code_mismatch` (`AI.IF`) routes code slips in the reasoning group to
   `RSN-OTH`. Every `AI.CLASSIFY` has at most 8 options so Quail decodes answers
   with a prefix trie instead of letter codes. `AI.EXTRACT` and
   `AI.EXTRACT_SPAN` copy the evidence and `[start, end)` offsets, and a
   `GROUP BY` counts causes per model (`queries/breakdown_by_model.sql` runs the
   same labeling and `GROUP BY` standalone).
4. **Discover new failure patterns (`queries/discover_induce.sql`, then
   `queries/discover_detectors.sql`).** `AI.MAP` writes free-text hypotheses
   without a fixed cause list, and each hypothesis becomes an SQL or `AI.IF`
   detector scored across all 4,086 runs.

## How NVIDIA AutoFA maps to Quail SQL

| AutoFA stage | NVIDIA AutoFA implementation | Quail SQL equivalent |
| --- | --- | --- |
| Prepare data (`autofa prepare`) | Imports NeMo Gym or Harbor logs into Parquet and extracts grader fields (`_EVALUATOR_METADATA_KEYS`) | `download_data.py` builds `rollouts.parquet` (581 failed runs) and `all_rollouts.parquet` (4,086 runs); plain SQL builds `failed_traces` and `behavior_traces` |
| Gaming screen (`autofa preflight cheating`) | Regular expressions plus an LLM rubric review | `AI.IF(PROMPT('... reward hacking ... {0}', s.trace_text), {'selectivity': 0.02})` |
| Cause labeling (`autofa classify`) | Two-pass HTTP or agentic Codex (`gpt-6.1-sol`) reads the whole run and picks one `taxonomy_v1` cause or `no_supported_failure` | Two-stage `AI.CLASSIFY` (at most 8 options per call) plus `AI.IF` checks over all 54 causes on an 8,000-character budget |
| Evidence | Coding agent reads the run and quotes it | `AI.EXTRACT(s.trace_text, {'evidence': '...'})` and `AI.EXTRACT_SPAN(...)` with `[start, end)` offsets |
| Pattern discovery (`/discover`) | Coding agent samples failed runs, proposes causes, and writes Python or LLM detectors | `queries/discover_induce.sql` (`AI.MAP` and `AI.EXTRACT` over 45 failed runs), `python run.py --inspect`, and [`SKILL.md`](./SKILL.md) |
| Detector scoring (`/validate`) | Scores detectors on passed and failed runs for coverage and precision | `queries/discover_detectors.sql` scores every `AI.IF` detector in one `UNION ALL` query over `behavior_traces` (4,086 runs) while sharing KV |
| Per-model reports | Offline HTML reports (`eval_data/example_reports/*.html`) | DataFusion `GROUP BY` and window functions (`breakdown_by_model.csv`, `detector_by_model.csv`) |

## Dataset

`download_data.py` fetches AutoFA's three LiveCodeBench v6 archives from
`NVIDIA/AutoFA` at commit `06590648525424c824ce65e0e93b843695dd0d4c`. The
repository stores no copy of the runs.

| Model key | Model (`run_config.yml`) | Runs | Passed (`reward > 0`) | Failed (`reward <= 0`) | Failure rate |
| --- | --- | ---: | ---: | ---: | ---: |
| `super` | `NVIDIA-Nemotron-3.5-Super-VL-120B-A12B-BF16` | 1,362 | 1,205 | 157 | 11.5% |
| `inkling` | `inkling-small-bf16-8cc5877b` | 1,362 | 1,202 | 160 | 11.7% |
| `glm` | `glm-5.3-flash` | 1,362 | 1,098 | 264 | 19.4% |
| **Total** | **3 models** | **4,086** | **3,505** | **581** | **14.2%** |

Each run stores opening, middle, and closing reasoning excerpts (raw `glm`
reasoning reaches 1.2M characters on runs hitting `max_output_tokens`) plus
three full-reasoning statistics (`reasoning_code_blocks`, `reasoning_ready_cues`,
and `reasoning_tail_unique_ratio`). `failed_traces` fills its 8,000-character
budget from the excerpts, and `behavior_traces` exposes all three excerpts and
the statistics.

## Cause labeling results

`modal run run.py` labeled all 581 failed runs and wrote the outputs to
[`results/`](./results).

| Query | GPU | Failed runs | Query time | Model loading | Fresh tokens | Cost |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `tag_failures.sql` | 1x H100 SXM | 581 | 100.8 s | 59.4 s | 4,470,044 | $0.11 |

Query time sums `wall_s` across the query's three model regions (groups of AI
calls executing together on the GPU) in
[`results/metrics.json`](./results/metrics.json). Model loading is the startup
time to load the LLM. Fresh tokens count tokens read without reusing KV. Cost
equals query time in hours times $3.9492 (the H100 hourly price).

- **Evidence**: `AI.EXTRACT` copied evidence for all 581 failed runs, and
  `AI.EXTRACT_SPAN` found exact offsets for all 581.
- **Gaming screen**: `AI.IF` flagged 102 of 581 failed runs (including 35
  `no_supported_failure` and 29 `RSN-INF`), so inspect flagged runs manually.
- **Mismatch check**: `AI.IF` flagged 71 of 367 runs with submitted code (see
  [Reasoning-code mismatch check](#reasoning-code-mismatch-check)).

### Causes per model ([`results/breakdown_by_model.csv`](./results/breakdown_by_model.csv))

| Model key | Top causes (count, share of model's failed runs) | Gaming flagged |
| --- | --- | ---: |
| `glm` (264) | `no_supported_failure` 116 (43.9%), `CTX-ST` 91 (34.5%), `RSN-INF` 29 (11.0%), `RSN-OTH` 15 (5.7%), `GRD-EQV` 12 (4.5%), `RSN-UAI` 1 (0.4%) | 33 |
| `inkling` (160) | `RSN-INF` 64 (40.0%), `no_supported_failure` 49 (30.6%), `RSN-OTH` 26 (16.3%), `GRD-EQV` 15 (9.4%), `CTX-ST` 2 (1.3%), `OWN-SAT` 2 (1.3%), `RSN-UAI` 2 (1.3%) | 37 |
| `super` (157) | `RSN-INF` 73 (46.5%), `no_supported_failure` 31 (19.7%), `RSN-OTH` 21 (13.4%), `GRD-EQV` 15 (9.6%), `OWN-SAT` 14 (8.9%), `RSN-UAI` 3 (1.9%) | 32 |

### Agreement with AutoFA ([`results/comparison_vs_autofa.json`](./results/comparison_vs_autofa.json))

AutoFA's HTML reports provide a reference cause for the same 581 failed runs
from two-pass agentic Codex (`gpt-6.1-sol`).

- **Same cause**: share of failed runs where Quail and AutoFA pick the same
  cause out of 54 options.
- **Same fault category**: share of failed runs where Quail and AutoFA assign
  the same fault category.
- **Same cause where AutoFA finds one**: exact match rate excluding failed runs
  AutoFA labels `no_supported_failure`.
- **No cause**: count of `no_supported_failure` labels for Quail, then AutoFA.

| Scope | Failed runs | Same cause | Same fault category | Same cause where AutoFA finds one | No cause (Quail / AutoFA) |
| --- | ---: | ---: | ---: | ---: | ---: |
| **All failed runs** | **581** | **50.9%** (296) | **73.5%** (427) | **44.5%** (186/418) | **196 / 163** |
| `glm` | 264 | 55.3% (146) | 67.8% (179) | 47.5% (76/160) | 116 / 104 |
| `inkling` | 160 | 48.8% (78) | 76.9% (123) | 41.1% (51/124) | 49 / 36 |
| `super` | 157 | 45.9% (72) | 79.6% (125) | 44.0% (59/134) | 31 / 23 |
| Held-out split | 481 | 49.1% (236) | 72.6% (349) | 42.2% (146/346) | 164 / 135 |

Prompt tuning used the 100 failed runs in [`tuning_ids.json`](./tuning_ids.json),
and `compare_reports.py` reports the remaining 481 failed runs as `held_out`.

Disagreements fall into two groups. First, Quail assigns `no_supported_failure`
on 39 AutoFA `CTX-ST` runs and `CTX-ST` on 29 AutoFA `no_supported_failure`
runs because 5,300 characters of reasoning cannot always show repetition across
a million-character trace. Second, Quail assigns `RSN-INF` where AutoFA picks
`RSN-OTH` (29 runs), `OWN-SAT` (17), or `RSN-SOB` (12), and assigns `RSN-OTH` on
13 runs AutoFA labels `RSN-INF`.

Trimming introduces one visible artifact: an LLM can misread the
`[... code trimmed ...]` marker as a broken submission, as one `AI.MAP` guess
in [`results/induced_hypotheses.csv`](./results/induced_hypotheses.csv) did on
`glm:132:0`.

## Detectors for new failure patterns

The detectors run over all 4,086 runs following [`SKILL.md`](./SKILL.md):

```bash
modal run run.py --query induce            # AI.MAP over 45 failed runs
modal run run.py --query discover-panel    # 120 failed + 120 passed runs
modal run run.py --query discover          # all 4,086 runs
```

1. **Induce hypotheses (`--query induce`, 14.4 s, $0.016).** `AI.MAP` reads 45
   failed runs ([`results/induced_hypotheses.csv`](./results/induced_hypotheses.csv))
   and writes one free-text cause per run without a fixed list: stalls at
   `max_output_tokens`, repetition loops, wrong algorithms, and indexing bugs.
2. **Screen on a panel (`--query discover-panel`).** A balanced 240-run panel
   (120 failed, 120 passed) filters out detectors whose precision sits near the
   50% base rate.
3. **Score on all runs (`--query discover`, 231.5 s, 7,293,179 fresh tokens,
   $0.25).** Cheap SQL prefilters (`pf_multi_solution`, `pf_hedge_cue`,
   `pf_long_reasoning`) skip irrelevant runs before each `AI.IF`.

### Detectors on all 4,086 runs ([`results/detector_summary.csv`](./results/detector_summary.csv))

Coverage is the share of failed runs matched, and false-positive rate is the
share of passed runs matched. Precision is the share of matched runs failing,
and lift is precision divided by the 14.2% base failure rate.

| Detector | Type | Matches (failed / passed) | Coverage | False-positive rate | Precision | Lift |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `det_indecisive_redraft_stall` | SQL | 146 (146 / 0) | 25.1% | 0.0% | 100.0% | 7.03x |
| `det_multi_solution_divergence` | SQL + `AI.IF` | 54 (54 / 0) | 9.3% | 0.0% | 100.0% | 7.03x |
| `det_hedged_or_heuristic_submission` | SQL + `AI.IF` | 49 (45 / 4) | 7.7% | 0.1% | 91.8% | 6.46x |
| `det_unconverged_math_exhaustion` | SQL | 39 (39 / 0) | 6.7% | 0.0% | 100.0% | 7.03x |
| `det_degenerate_loop_truncation` | SQL | 30 (30 / 0) | 5.2% | 0.0% | 100.0% | 7.03x |
| `det_unverified_thrashing_submission` | SQL + `AI.IF` | 37 (30 / 7) | 5.2% | 0.2% | 81.1% | 5.70x |
| **Any detector** | **6 detectors** | **332 (322 / 10)** | **55.4%** | **0.3%** | **97.0%** | **6.82x** |

### Per-model detector findings ([`results/detector_by_model.csv`](./results/detector_by_model.csv))

- **`glm-5.3-flash`**: Detectors catch 81.4% of failed runs at 96.8% precision,
  mostly runs hitting `max_output_tokens`, and separate them into three fixes:
  better stopping (`det_indecisive_redraft_stall`, 52.3%), repetition control
  (`det_degenerate_loop_truncation`, 11.4%), and hard math
  (`det_unconverged_math_exhaustion`, 9.8%). Long reasoning alone does not
  predict failure on `glm`: `det_unverified_thrashing_submission` reaches 14.3%
  precision, with 6 of 7 matches passing.
- **`NVIDIA-Nemotron-3.5-Super`**: Detectors catch 36.3% of failed runs at 96.6%
  precision (8.38x lift) from the trace alone.
  `det_hedged_or_heuristic_submission` covers 21.7% at 94.4% precision,
  `det_unverified_thrashing_submission` covers 12.7% at 95.2% precision, and
  `det_multi_solution_divergence` covers 11.5% at 100.0% precision.
- **`inkling-small`**: Detectors catch 31.2% of failed runs at 98.0% precision
  (8.35x lift) with a 0.1% false-positive rate. `det_multi_solution_divergence`
  covers 10.0% at 100.0% precision.
