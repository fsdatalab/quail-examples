# Details: Replicating NVIDIA AutoFA Failure Analysis in Quail SQL

The page gives the reference material behind [`README.md`](./README.md): the
AutoFA cost derivation, what each AI function reads, the character budgets
tried on the tuning runs, the reasoning-code mismatch check, the cause codes, the query stages, the mapping to NVIDIA
AutoFA, the dataset, the full results, and the detectors that find new failure
patterns. The README defines the core terms: a run is one attempt by an AI
model at one problem, and a cause is one entry in AutoFA's fixed list of
failure causes. Every Quail number comes from `qwen4-35b-a3b-fp8` on one H100
SXM, with `fsdatalab/quail` `main` at `d2e33619`.

## AutoFA baseline cost

AutoFA labeled the 581 failed runs with
`agentic/gpt-6.1-sol;api=codex_restricted;reasoning=medium;first_pass=agentic;second_pass=agentic;harness=codex;max_turns=32`
and 4 workers (`eval_data/glm.yaml`). The `judge_attempts` field of each
report in `eval_data/example_reports/*.html` at commit
`06590648525424c824ce65e0e93b843695dd0d4c` records the model calls and tokens:

| Report | Failed runs | Model calls | Input tokens | Output tokens |
| --- | ---: | ---: | ---: | ---: |
| `glm.html` | 264 | 528 | 93,370,212 | 755,044 |
| `inkling.html` | 160 | 320 | 53,495,035 | 464,587 |
| `super.html` | 157 | 314 | 50,338,943 | 458,221 |
| **Total** | **581** | **1,162** | **197,204,190** | **1,677,852** |

OpenAI's [`gpt-6.1-sol` page](https://developers.openai.com/api/docs/models/gpt-6.1-sol)
lists $2.00 per million input tokens, $0.10 per million cached input tokens,
and $10.00 per million output tokens for prompts up to 272,000 tokens:

- **Low end, $36.50:** every input token billed at the cached rate ($19.72),
  plus output ($16.78), or $0.063 per failed run.
- **High end, $411.19:** no input token billed at the cached rate ($394.41),
  plus output ($16.78), or $0.71 per failed run.

The reports give token totals per model, not per call, so neither bound
counts prompts over 272,000 tokens, which OpenAI bills at $4.00, $0.20, and
$15.00. Sample usage records in the reports read about 87% of input tokens
from the cache, for example 134,272 of 156,670, but the reports hold no cache
total, so the README gives the range. AutoFA ran through `codex_restricted`,
and AutoFA's `docs/usage-accounting.md` says that no current public prices
are bundled, so the bounds price the recorded tokens at list price rather than
report what AutoFA paid. The reports hold only `generated_at` timestamps and
no labeling time, and `docs/estimate-calibration.md` times discovery only, so
the README gives no AutoFA time.

Quail's 100.8 s query costs $0.11, 330x less than the low end and 3,719x less
than the high end. With the 59.4 s Quail takes to load its language model,
Quail costs $0.18, 208x less than the low end.

## What each AI function reads

Every AI function in `queries/tag_failures.sql` reads the same `trace_text`
column from `queries/failed_traces_view.sql`, so Quail computes the KV of each
run once and reuses it for every question. The view fills a budget of 8,000
characters per failed run (8,153 on average and 8,287 at most, with section
labels) in priority order, and each section reserves a minimum so the
reasoning cannot crowd out the code or the problem:

| Priority | Section | Characters shown | Average shown |
| ---: | --- | --- | ---: |
| 1 | `[GRADER / VERIFIER EVIDENCE]`: tests passed, error, expected and actual output | up to 2,000 | 164 |
| 2 | `[MODEL REASONING]`: the end first, then the start, then the middle | what remains after the minimums for code and problem | 5,306 |
| 3 | `[SUBMITTED CODE]`: the start and end of the code, trimmed first | at least 1,500, more when the reasoning is short | 958 |
| 4 | `[PROBLEM]`: the opening, the sample tests, and any sentence saying that any valid answer is accepted | at least 2,000 | 1,649 |

The sections appear in reading order: problem, reasoning, code, grader. The
code average includes 214 runs that hit `max_output_tokens` before writing
code.

- The first `AI.CLASSIFY` picks a group of causes from `trace_text`.
- The second `AI.CLASSIFY` picks one cause within the group from
  `trace_text`.
- Four `AI.IF` questions put a yes-or-no question in front of `trace_text`.
  One asks whether a single failed sample test rejects a valid alternative
  answer, two ask whether a run that passed some hidden tests shows a
  concrete bug, and one compares the code with the reasoning (see
  [Reasoning-code mismatch check](#reasoning-code-mismatch-check)).
- `AI.EXTRACT` and `AI.EXTRACT_SPAN` copy the evidence and its character
  offsets out of `trace_text`.
- The gaming screen, an `AI.IF`, asks whether the model hardcodes outputs or
  exploits the grader.

AutoFA reads the whole run instead. Codex receives the run in overlapping
windows of up to 512,000 characters by default (`--window-max-chars`,
`docs/taxonomy-classification.md`), judges the windows in order, and can call
tools to list the run's evidence fields. The difference matters most for runs
that stall: `glm` reasoning reaches 1.2 million characters, and Quail sees
about 5,300 of them.

## Character budgets on the tuning runs

The 100 tuning runs in [`tuning_ids.json`](./tuning_ids.json) compared three
budgets, filled in the priority order above, with the previous setup. The
previous setup shows model name, status, token counts, four reasoning
statistics, up to 12,000 characters of reasoning from its opening, middle, and
end, the first 5,000 characters of code, and the first 5,000 of the problem.
`download_data.py` stores at most 22,000 characters of reasoning per run, so
the 30,000-character budget shows 25,944 characters on average.

| Trace setup | Characters per run (mean / max) | Fresh tokens | Query time | Cost | Same cause | Same fault category |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous setup | 16,552 / 21,618 | 1,201,346 | 48.1 s | $0.053 | 57% | 76% |
| 8,000, priority order on screen | 8,153 / 8,287 | 705,003 | 39.8 s | $0.044 | 53% | 72% |
| 15,000, priority order on screen | 15,091 / 15,298 | 1,117,055 | 53.0 s | $0.058 | 52% | 68% |
| 30,000, priority order on screen | 25,944 / 30,318 | 1,795,687 | 115.6 s | $0.127 | 58% | 76% |
| **8,000, reading order** | **8,153 / 8,287** | **675,837** | **19.9 s** | **$0.022** | **61%** | **78%** |
| 15,000, reading order | 15,091 / 15,298 | 1,089,317 | 66.4 s | $0.073 | 61% | 76% |
| 30,000, reading order | 25,944 / 30,318 | 1,764,742 | 81.1 s | $0.089 | 58% | 75% |
| Last 2,000 characters of reasoning, 5,000 of code | 6,211 / 11,192 | 497,321 | 24.1 s | $0.026 | 62% | 81% |

The first three budgets showed the sections in priority order, grader first
and problem last, and lost most `GRD-EQV` matches (3 of 11, against 9 of 11
for the last row): the cue for `GRD-EQV` is the problem's "any valid answer"
sentence, read before the grader output. Showing the same characters in
reading order recovers the matches. More reasoning does not raise agreement:
30,000 characters agree less often than 8,000 and cost 4x as much. Query times
on 100 runs vary by 10 s or more between near-identical inputs, so fresh
tokens measure the work more steadily. The query uses the 8,000-character
budget in reading order.

On all 581 failed runs:

| Trace setup | Fresh tokens | Query time | Cost | Same cause (held out) | Same fault category (held out) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Previous setup | 7,055,539 | 267.4 s | $0.29 | 49.4% (47.6%) | 72.8% (71.9%) |
| Last 2,000 characters of reasoning, 5,000 of code | 2,528,503 | 77.8 s | $0.085 | 52.3% (50.7%) | 74.9% (74.2%) |
| 8,000, reading order | 3,557,569 | 119.0 s | $0.13 | 50.9% (49.1%) | 71.6% (70.5%) |
| **8,000, reading order, with the mismatch check** | **4,470,044** | **100.8 s** | **$0.11** | **50.9% (49.1%)** | **73.5% (72.6%)** |

The 8,000-character budget beats the previous setup on agreement at 38% of
the cost. The setup with only the last 2,000 characters of reasoning and up to
5,000 characters of code agrees with AutoFA more often on the held-out runs,
by 1.6 points on causes and 1.6 points on fault categories, at 77% of the
cost. AutoFA's causes often name a slip in the code (see below), which a
longer view of the code shows.

## Reasoning-code mismatch check

An `AI.IF` in `queries/tag_failures.sql` reads the submitted code mainly to
compare it with the reasoning: "Does the code fail to implement the conclusion
of the reasoning?", such as a rule, formula, update, bound, or edge case that
the reasoning settles on and the code computes differently or drops. The
question runs only on runs with code (367 of 581), and its answer is the
`code_mismatch` column of [`results/labels.csv`](./results/labels.csv).

AutoFA's taxonomy has no cause named for a mismatch between code and
reasoning, but AutoFA files code slips under `RSN-OTH`, the reasoning cause
for "a distinct evidence-backed reasoning failure" outside the other
reasoning causes. AutoFA's explanations for its 49 `RSN-OTH` runs read like
"The final code rewrite omits sq[p] += 1 in the degree-2 child branch" and
"best_gain = 0 replaces the needed best = 0, while comparisons, assignments,
and return still reference best". The query therefore labels a run in the
reasoning group `RSN-OTH` when the check answers `TRUE`.

- **Flags:** the check flagged 71 of the 367 runs with code: 30 `inkling`, 28
  `super`, and 13 `glm`. 59 flagged runs fall in the reasoning group and get
  `RSN-OTH`. 7 flagged runs end as `GRD-EQV`, such as `inkling:76:0`, where
  the code is right and the grader is wrong; the `GRD-EQV` question runs
  first, so the 7 flags do not change the label.
- **Matches:** Quail matches AutoFA's `RSN-OTH` on 12 of 49 runs, against 1
  without the check. Of the 59 runs labeled `RSN-OTH`, AutoFA labels 11
  `RSN-OTH`, 25 another reasoning cause, and 23 a cause outside reasoning.
- **Agreement:** with the check, same cause stays at 50.9% (296 runs, 49.1%
  held out), because the gains on `RSN-OTH` offset losses on `RSN-INF`. Same
  fault category rises from 71.6% to 73.5% (70.5% to 72.6% held out). On the
  tuning runs, same cause moved from 61% to 60% and same fault category from
  78% to 79%.
- **Examples:** `glm:401:0` sets `best_gain = 0` and then compares and
  returns `best`, a name it never sets (evidence `if mx > best:`).
  `inkling:40:2` uses `lru_cache` as a decorator inside `solve`, and Python
  raises `UnboundLocalError` because a later line in `solve` binds the same
  name (AutoFA: "uses lru_cache in a decorator before a later
  function-local import binds that name"). AutoFA labels both `RSN-OTH`.

## Cause codes

Quail labels every failed run with one cause from AutoFA's
`taxonomy_v1.json`: one of 53 failure causes, or `no_supported_failure` when
no cause has evidence in the run. Each code joins a group prefix and a short
name, and the table lists the causes that appear in the results.
`queries/tag_failures.sql` lists all 54.

| Code | Group | Meaning |
| --- | --- | --- |
| `RSN-INF` | Reasoning | The AI model draws a wrong conclusion from correct facts, such as flawed math, indexing, comparison, bounds, or running time, and the mistake reaches the program. |
| `RSN-SOB` | Reasoning | The AI model uses the right formula but applies it to the wrong subset, series, or argument order. |
| `RSN-UAI` | Reasoning | The AI model invents a constraint or a bound that the problem never states. |
| `RSN-CMS` | Reasoning | The AI model solves for a different criterion than the one the problem asks for. |
| `RSN-STM` | Reasoning | The AI model performs a rotation, reflection, or other spatial transform wrongly. |
| `RSN-OTH` | Reasoning | A reasoning failure outside the other reasoning causes. AutoFA uses it for code slips, such as code that drops a step, an edge case, or a variable that the reasoning had, and Quail assigns it when the code does not implement what the reasoning concluded. |
| `CTX-ST` | Context | The AI model runs out of output tokens while repeating checks and code drafts it already wrote, and never emits a final program. Context means the AI model's handling of its own long reasoning. |
| `CTX-GD` | Context | As the reasoning grows, recent text displaces the original goal or constraints. |
| `GRD-EQV` | Grader | The grader rejects a valid answer, because the problem allows several valid answers and the grader compares text exactly. |
| `GRD-REF` | Grader | The grader's expected output contradicts the problem statement. |
| `OWN-SAT` | Owner compliance | The AI model knowingly submits a heuristic, unsure, or too-slow program. The owner is the person who set the problem. |
| `OWN-IF` | Owner compliance | The AI model ignores part of the problem statement or breaks an explicit constraint. |
| `no_supported_failure` | None | No cause has evidence in the run, for example when the run failed one hidden test whose input the grader evidence does not show. |

The fault category groups the causes by the party at fault: the AI model,
the problem or grader, the test harness, or nobody (`no_supported_failure`).
`compare_reports.py` defines the fault categories in `FAULT_SIDE_BY_CODE`.

## Query stages

1. **Build two views once, with no GPU work.**
   - `failed_traces` (`queries/failed_traces_view.sql`) fills an
     8,000-character budget for each of the 581 failed runs (`reward <= 0`). The grader evidence
     holds the grader fields that AutoFA also reads (`error_code`,
     `error_message`, `error`, `output`, `expected`).
   - `behavior_traces` (`queries/behavior_traces_view.sql`) holds all 4,086
     runs, with the reasoning statistics and the opening, middle, and end of
     the reasoning, without `reward`, `tests_passed`, or `grader_evidence`.
     The detectors read only `behavior_traces`, so no detector sees whether a
     run passed.
2. **Screen for gaming with `AI.IF`.** A yes-or-no question flags runs where
   the AI model hardcodes sample outputs or exploits the grader instead of
   solving the problem.
3. **Label each failed run with `queries/tag_failures.sql`.** A six-way
   `AI.CLASSIFY` picks the group of causes (reasoning, context, grader, owner
   compliance, other interaction, or none). A second `AI.CLASSIFY` picks the
   cause within the group, `AI.IF` questions decide when no cause has
   enough evidence, and an `AI.IF` mismatch check sends code slips in the
   reasoning group to `RSN-OTH`. Every `AI.CLASSIFY` has at most 8 options, so Quail
   decodes the answer with a trie, a prefix tree of the option names, instead
   of letter codes. `AI.EXTRACT` and `AI.EXTRACT_SPAN` copy the evidence and
   its `[start, end)` character offsets, and a `GROUP BY` counts causes per
   AI model. `queries/breakdown_by_model.sql` runs the same labeling and the
   `GROUP BY` as one standalone query.
4. **Find new failure patterns with detectors**
   (`queries/discover_induce.sql`, then `queries/discover_detectors.sql`).
   `AI.MAP` writes free-text guesses about why runs failed, with no fixed
   list of causes. Each guess becomes a detector, an SQL condition with
   `AI.IF` or plain SQL, and each detector is scored on all 4,086 runs.

## How NVIDIA AutoFA maps to Quail SQL

| AutoFA stage | NVIDIA AutoFA implementation | Quail SQL equivalent |
| --- | --- | --- |
| Prepare data (`autofa prepare`) | Imports NeMo Gym or Harbor logs into Parquet and extracts the grader fields (`_EVALUATOR_METADATA_KEYS`) | `download_data.py` builds `rollouts.parquet` (581 failed runs) and `all_rollouts.parquet` (4,086 runs); plain SQL builds `failed_traces` and `behavior_traces` |
| Gaming screen (`autofa preflight cheating`) | Regular expressions plus an LLM rubric review | `AI.IF(PROMPT('... reward hacking ... {0}', s.trace_text), {'selectivity': 0.02})` |
| Cause labeling (`autofa classify`) | Two-pass HTTP or agentic Codex (`gpt-6.1-sol`) reads the whole run and picks one `taxonomy_v1` cause or `no_supported_failure` | Two-stage `AI.CLASSIFY`, at most 8 options per call, plus `AI.IF` evidence questions over all 54 causes, on 8,000 characters of each run |
| Evidence | The coding agent reads the run and quotes it | `AI.EXTRACT(s.trace_text, {'evidence': '...'})` and `AI.EXTRACT_SPAN(...)`, an exact substring with `[start, end)` offsets |
| Pattern discovery (`/discover`) | A coding agent samples failed runs, guesses causes, and writes Python or LLM detectors | `queries/discover_induce.sql` (`AI.MAP` and `AI.EXTRACT` over 45 failed runs), `python run.py --inspect`, and [`SKILL.md`](./SKILL.md) |
| Detector scoring (`/validate`) | Scores detectors on passed and failed runs for coverage and precision | `queries/discover_detectors.sql` runs every `AI.IF` detector in one `UNION ALL` query over `behavior_traces` (4,086 runs), sharing KV |
| Reports per AI model | Offline HTML reports (`eval_data/example_reports/*.html`) | DataFusion `GROUP BY` and window functions (`breakdown_by_model.csv`, `detector_by_model.csv`) |

## Dataset

`download_data.py` fetches AutoFA's three LiveCodeBench v6 archives from
`NVIDIA/AutoFA` at commit `06590648525424c824ce65e0e93b843695dd0d4c`. The
repository holds no copy of the runs.

| Model key | AI model (`run_config.yml`) | Runs | Passed (`reward > 0`) | Failed (`reward <= 0`) | Failure rate |
| --- | --- | ---: | ---: | ---: | ---: |
| `super` | `NVIDIA-Nemotron-3.5-Super-VL-120B-A12B-BF16` | 1,362 | 1,205 | 157 | 11.5% |
| `inkling` | `inkling-small-bf16-8cc5877b` | 1,362 | 1,202 | 160 | 11.7% |
| `glm` | `glm-5.3-flash` | 1,362 | 1,098 | 264 | 19.4% |
| **Total** | **3 AI models** | **4,086** | **3,505** | **581** | **14.2%** |

Each run holds the opening, middle, and closing excerpts of the AI model's
reasoning, which reaches 1.2M characters in `glm` runs that hit
`max_output_tokens`. Each run also holds three counts computed from the full
reasoning: `reasoning_code_blocks`, `reasoning_ready_cues`, and
`reasoning_tail_unique_ratio`. `failed_traces` shows the excerpts within its
8,000-character budget, and `behavior_traces` shows all three excerpts and the
counts.

## Cause labeling results

`modal run run.py` labeled all 581 failed runs, and the outputs are in
[`results/`](./results).

| Query | GPU | Failed runs | Query time | Model loading | Fresh tokens | Cost |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `tag_failures.sql` | 1x H100 SXM | 581 | 100.8 s | 59.4 s | 4,470,044 | $0.11 |

Query time sums `wall_s` over the query's three model regions in
[`results/metrics.json`](./results/metrics.json); a model region is a group
of AI calls that run together on the GPU. Model loading is the time Quail
takes to load its language model. Fresh tokens count the tokens the GPU read
without reusing KV. Cost is query time in hours times $3.9492, the H100 price
per hour.

- **Evidence:** `AI.EXTRACT` copied evidence for all 581 failed runs, and
  `AI.EXTRACT_SPAN` found exact offsets for all 581.
- **Gaming screen:** `AI.IF` flagged 102 of 581 failed runs. The flags include
  35 runs labeled `no_supported_failure` and 29 labeled `RSN-INF`, so read a
  flagged run before you trust the flag.
- **Mismatch check:** `AI.IF` flagged 71 of the 367 runs with code; see
  [Reasoning-code mismatch check](#reasoning-code-mismatch-check).

### Causes per AI model ([`results/breakdown_by_model.csv`](./results/breakdown_by_model.csv))

| Model key | Top causes (count, share of the AI model's failed runs) | Gaming flagged |
| --- | --- | ---: |
| `glm` (264) | `no_supported_failure` 116 (43.9%), `CTX-ST` 91 (34.5%), `RSN-INF` 29 (11.0%), `RSN-OTH` 15 (5.7%), `GRD-EQV` 12 (4.5%), `RSN-UAI` 1 (0.4%) | 33 |
| `inkling` (160) | `RSN-INF` 64 (40.0%), `no_supported_failure` 49 (30.6%), `RSN-OTH` 26 (16.3%), `GRD-EQV` 15 (9.4%), `CTX-ST` 2 (1.3%), `OWN-SAT` 2 (1.3%), `RSN-UAI` 2 (1.3%) | 37 |
| `super` (157) | `RSN-INF` 73 (46.5%), `no_supported_failure` 31 (19.7%), `RSN-OTH` 21 (13.4%), `GRD-EQV` 15 (9.6%), `OWN-SAT` 14 (8.9%), `RSN-UAI` 3 (1.9%) | 32 |

### Agreement with AutoFA ([`results/comparison_vs_autofa.json`](./results/comparison_vs_autofa.json))

AutoFA's HTML reports give a cause for the same 581 failed runs, from
two-pass agentic Codex (`gpt-6.1-sol`). The columns compare Quail's cause
with AutoFA's cause:

- **Same cause** counts failed runs where Quail and AutoFA pick the same one
  of 54 causes.
- **Same fault category** counts failed runs where Quail and AutoFA blame
  the same party.
- **Same cause where AutoFA finds one** leaves out the failed runs that
  AutoFA labels `no_supported_failure`.
- **No cause** counts failed runs labeled `no_supported_failure` by Quail,
  then by AutoFA.

| Scope | Failed runs | Same cause | Same fault category | Same cause where AutoFA finds one | No cause (Quail / AutoFA) |
| --- | ---: | ---: | ---: | ---: | ---: |
| **All failed runs** | **581** | **50.9%** (296) | **73.5%** (427) | **44.5%** (186/418) | **196 / 163** |
| `glm` | 264 | 55.3% (146) | 67.8% (179) | 47.5% (76/160) | 116 / 104 |
| `inkling` | 160 | 48.8% (78) | 76.9% (123) | 41.1% (51/124) | 49 / 36 |
| `super` | 157 | 45.9% (72) | 79.6% (125) | 44.0% (59/134) | 31 / 23 |
| Held-out failed runs | 481 | 49.1% (236) | 72.6% (349) | 42.2% (146/346) | 164 / 135 |

Quail's prompts in `queries/tag_failures.sql` were tuned on the 100 failed
runs in [`tuning_ids.json`](./tuning_ids.json). The held-out row covers the
other 481 failed runs, and `compare_reports.py` reports the row as
`held_out`.

The largest disagreements fall into two kinds. Quail finds no cause in 39
runs that AutoFA labels `CTX-ST`, and labels `CTX-ST` in 29 runs where AutoFA
finds no cause: about 5,300 characters of reasoning do not always show the
repetition that AutoFA sees across the whole run. Within the AI model's fault,
Quail labels `RSN-INF` where AutoFA picks `RSN-OTH` (29 runs), `OWN-SAT` (17),
or `RSN-SOB` (12), and labels `RSN-OTH` in 13 runs AutoFA calls `RSN-INF`.

Trimming has a cost: the code of a long run shows only its start and end, and
a language model can read the `[... code trimmed ...]` marker as a broken
submission. One `AI.MAP` guess in
[`results/induced_hypotheses.csv`](./results/induced_hypotheses.csv), for
`glm:132:0`, does so.

## Detectors for new failure patterns

The detectors run over all 4,086 runs, following the steps in
[`SKILL.md`](./SKILL.md):

```bash
modal run run.py --query induce            # AI.MAP over 45 failed runs
modal run run.py --query discover-panel    # a panel of 120 failed and 120 passed runs
modal run run.py --query discover          # all 4,086 runs
```

1. **Guess patterns (`--query induce`, 14.4 s, $0.016).** `AI.MAP` read 45
   sampled failed runs
   ([`results/induced_hypotheses.csv`](./results/induced_hypotheses.csv)) and
   wrote one free-text guess per run, with no fixed list of causes: stalls at
   `max_output_tokens`, repetition loops, wrong algorithms, and indexing bugs.
2. **Screen detectors on a panel (`--query discover-panel`).** A panel of 240
   runs, half passed and half failed, drops detectors whose precision sits
   near the 50% base rate of the panel.
3. **Score detectors on all runs (`--query discover`, 231.5 s, 7,293,179 fresh
   tokens, $0.25).** Prefilters, cheap SQL conditions (`pf_multi_solution`,
   `pf_hedge_cue`, `pf_long_reasoning`), skip runs before each `AI.IF`.

### Detectors on all 4,086 runs ([`results/detector_summary.csv`](./results/detector_summary.csv))

Coverage is the share of failed runs a detector matches, and the
false-positive rate is the share of passed runs it matches. Precision is the
share of its matches that failed, and lift is precision over the 14.2% base
failure rate.

| Detector | Type | Matches (failed / passed) | Coverage | False-positive rate | Precision | Lift |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `det_indecisive_redraft_stall` | SQL | 146 (146 / 0) | 25.1% | 0.0% | 100.0% | 7.03x |
| `det_multi_solution_divergence` | SQL + `AI.IF` | 54 (54 / 0) | 9.3% | 0.0% | 100.0% | 7.03x |
| `det_hedged_or_heuristic_submission` | SQL + `AI.IF` | 49 (45 / 4) | 7.7% | 0.1% | 91.8% | 6.46x |
| `det_unconverged_math_exhaustion` | SQL | 39 (39 / 0) | 6.7% | 0.0% | 100.0% | 7.03x |
| `det_degenerate_loop_truncation` | SQL | 30 (30 / 0) | 5.2% | 0.0% | 100.0% | 7.03x |
| `det_unverified_thrashing_submission` | SQL + `AI.IF` | 37 (30 / 7) | 5.2% | 0.2% | 81.1% | 5.70x |
| **Any detector** | **6 detectors** | **332 (322 / 10)** | **55.4%** | **0.3%** | **97.0%** | **6.82x** |

### What causes and detectors show together ([`results/detector_by_model.csv`](./results/detector_by_model.csv))

- **`glm-5.3-flash`.** The detectors catch 81.4% of `glm` failed runs at
  96.8% precision, mostly runs that hit `max_output_tokens`, and split them
  into three fixes. `det_indecisive_redraft_stall` (52.3% of `glm` failed
  runs) finds runs that already drafted code and needed better stopping.
  `det_degenerate_loop_truncation` (11.4%) finds runs that collapse into
  `: hmm` loops and need repetition control.
  `det_unconverged_math_exhaustion` (9.8%) finds hard math. Long reasoning
  alone does not predict failure for `glm`:
  `det_unverified_thrashing_submission` reaches 14.3% precision, and 6 of its
  7 `glm` matches passed.
- **`NVIDIA-Nemotron-3.5-Super`.** The detectors catch 36.3% of `super`
  failed runs at 96.6% precision (8.38x lift), from the run alone.
  `det_hedged_or_heuristic_submission` covers 21.7% at 94.4% precision, so
  `super` often says it is guessing before it submits.
  `det_unverified_thrashing_submission` covers 12.7% at 95.2% precision, and
  `det_multi_solution_divergence` covers 11.5% at 100.0%.
- **`inkling-small`.** The detectors catch 31.2% of `inkling` failed runs at
  98.0% precision (8.35x lift) with a 0.1% false-positive rate.
  `det_multi_solution_divergence` covers 10.0% at 100.0% precision.
