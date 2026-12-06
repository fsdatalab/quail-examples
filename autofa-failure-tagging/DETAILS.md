# Details: AutoFA-style failure analysis in Quail SQL

The page explains the reference material behind [`README.md`](./README.md):
the cause codes, the query stages, the mapping to NVIDIA AutoFA, the dataset,
the full results, the language model comparison, and the detectors that find
new failure patterns. The README defines the core terms: a run is one attempt
by an AI model at one problem, a trace is the log of a run, and a cause is
one entry in AutoFA's fixed list of failure causes.

## Cause codes

Quail labels every failed run with one cause from AutoFA's
`taxonomy_v1.json`: one of 53 failure causes, or `no_supported_failure` when
no cause has evidence in the trace. Each code joins a group prefix and a
short name, and the table lists the causes that appear in the results.
`queries/tag_failures.sql` lists all 54.

| Code | Group | Meaning |
| --- | --- | --- |
| `RSN-INF` | Reasoning | The AI model draws a wrong conclusion from correct facts, such as flawed math, indexing, comparison, bounds, or running time, and the mistake reaches the program. |
| `RSN-SOB` | Reasoning | The AI model uses the right formula but applies it to the wrong subset, series, or argument order. |
| `RSN-UAI` | Reasoning | The AI model invents a constraint or a bound that the problem never states. |
| `RSN-CMS` | Reasoning | The AI model solves for a different criterion than the one the problem asks for. |
| `RSN-STM` | Reasoning | The AI model performs a rotation, reflection, or other spatial transform wrongly. |
| `RSN-OTH` | Reasoning | The algorithm is right except for one missed edge case, such as an empty input. |
| `CTX-ST` | Context | The AI model runs out of output tokens while repeating checks and code drafts it already wrote, and never emits a final program. Context means the AI model's handling of its own long trace. |
| `GRD-EQV` | Grader | The grader rejects a valid answer, because the problem allows several valid answers and the grader compares text exactly. |
| `GRD-REF` | Grader | The grader's expected output contradicts the problem statement. |
| `OWN-SAT` | Owner compliance | The AI model knowingly submits a heuristic, unsure, or too-slow program. The owner is the person who set the problem. |
| `OWN-IF` | Owner compliance | The AI model ignores part of the problem statement or breaks an explicit constraint. |
| `no_supported_failure` | None | No cause has evidence in the trace, for example when the run failed one hidden test whose input the trace does not show. |

The fault category groups the causes by the party at fault: the AI model,
the problem or grader, the test harness, or nobody (`no_supported_failure`).
`compare_reports.py` defines the fault categories in `FAULT_SIDE_BY_CODE`.

## Query stages

1. **Build two views once, with no GPU work.**
   - `failed_traces` (`queries/failed_traces_view.sql`) holds the traces of
     the 581 failed runs (`reward <= 0`), with the grader fields that AutoFA
     also reads (`error_code`, `error_message`, `error`, `output`,
     `expected`).
   - `behavior_traces` (`queries/behavior_traces_view.sql`) holds the traces
     of all 4,086 runs, without `reward`, `tests_passed`, or
     `grader_evidence`. The detectors read only `behavior_traces`, so no
     detector sees whether a run passed.
2. **Screen for gaming with `AI.IF`.** A yes/no question flags runs where the
   AI model hardcodes sample outputs or exploits the grader instead of
   solving the problem.
3. **Label each failed run with `queries/tag_failures.sql`.** A six-way
   `AI.CLASSIFY` picks the group of causes (reasoning, context, grader, owner
   compliance, other interaction, or none). A second `AI.CLASSIFY` picks the
   cause within the group, and `AI.IF` questions decide when no cause has
   enough evidence. Every `AI.CLASSIFY` has at most 8 options, so Quail
   decodes the answer with a trie, a prefix tree of the option names, instead
   of letter codes. `AI.EXTRACT` and `AI.EXTRACT_SPAN` copy the evidence and
   its `[start, end)` character offsets, and a `GROUP BY` counts causes per
   AI model.
4. **Find new failure patterns with detectors**
   (`queries/discover_induce.sql`, then `queries/discover_detectors.sql`).
   `AI.MAP` writes free-text guesses about why runs failed, with no fixed
   list of causes. Each guess becomes a detector, an SQL condition with
   `AI.IF` or plain SQL, and each detector is scored on all 4,086 runs.

Quail holds the KV of each trace, the language model's cached attention
state, on the GPU across every question about the trace.

## How NVIDIA AutoFA maps to Quail SQL

| AutoFA stage | NVIDIA AutoFA implementation | Quail SQL equivalent |
| --- | --- | --- |
| Prepare data (`autofa prepare`) | Imports NeMo Gym or Harbor logs into Parquet and extracts the grader fields (`_EVALUATOR_METADATA_KEYS`) | `download_data.py` builds `rollouts.parquet` (581 failed runs) and `all_rollouts.parquet` (4,086 runs); plain SQL builds `failed_traces` and `behavior_traces` |
| Gaming screen (`autofa preflight cheating`) | Regular expressions plus an LLM rubric review | `AI.IF(PROMPT('... reward hacking ... {0}', s.trace_text), {'selectivity': 0.02})` |
| Cause labeling (`autofa classify`) | Two-pass HTTP or agentic Codex (`gpt-6.1-sol`) picks one `taxonomy_v1` cause or `no_supported_failure` | Two-stage `AI.CLASSIFY`, at most 8 options per call, plus `AI.IF` evidence questions over all 54 causes |
| Evidence | The coding agent reads the trace and quotes it | `AI.EXTRACT(s.trace_text, {'evidence': '...'})` and `AI.EXTRACT_SPAN(...)`, an exact substring with `[start, end)` offsets |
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

Each trace holds the opening, middle, and closing excerpts of the AI model's
reasoning, which reaches 1.2M characters in `glm` runs that hit
`max_output_tokens`. Each trace also holds three counts computed from the
full reasoning: `reasoning_code_blocks`, `reasoning_ready_cues`, and
`reasoning_tail_unique_ratio`.

## Cause labeling results

`modal run run.py` labeled all 581 failed runs with `qwen4-35b-a3b-fp8` on one
H100 SXM, with `fsdatalab/quail` `main` at `d2e33619`. The outputs are in
[`results/`](./results).

| Query | GPU | Failed runs | Query time | Model loading | Fresh tokens | Cost |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `tag_failures.sql` | 1x H100 SXM | 581 | 267.4 s | 62.7 s | 7,055,539 | $0.29 |

Query time sums `wall_s` over the query's three model regions in
[`results/metrics.json`](./results/metrics.json); a model region is a group
of AI calls that run together on the GPU. Query time leaves out model
loading, the time Quail takes to load its language model. Fresh tokens count
the tokens the GPU read without reusing KV. Cost is query time in hours
times $3.9492, the H100 price per hour.

- **Evidence:** `AI.EXTRACT` copied evidence for all 581 failed runs, and
  `AI.EXTRACT_SPAN` found exact offsets for all 581.
- **Gaming screen:** `AI.IF` flagged 89 of 581 failed runs with Qwen4,
  against 1 with Qwen3.8. The flags include 14 runs labeled `CTX-ST`, which
  never emitted a program, so read a flagged trace before you trust the
  flag.

### Causes per AI model ([`results/breakdown_by_model.csv`](./results/breakdown_by_model.csv))

| Model key | Top causes (count, share of the AI model's failed runs) | Gaming flagged |
| --- | --- | ---: |
| `glm` (264) | `CTX-ST` 144 (54.5%), `no_supported_failure` 67 (25.4%), `RSN-INF` 44 (16.7%), `GRD-EQV` 7 (2.7%), `RSN-OTH` 1 (0.4%), `RSN-SOB` 1 (0.4%) | 43 |
| `inkling` (160) | `RSN-INF` 93 (58.1%), `no_supported_failure` 56 (35.0%), `GRD-EQV` 9 (5.6%), `CTX-ST` 1 (0.6%), `RSN-UAI` 1 (0.6%) | 20 |
| `super` (157) | `RSN-INF` 108 (68.8%), `no_supported_failure` 35 (22.3%), `GRD-EQV` 6 (3.8%), `RSN-UAI` 5 (3.2%), `OWN-SAT` 3 (1.9%) | 26 |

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
| **All failed runs** | **581** | **49.4%** (287) | **72.8%** (423) | **45.5%** (190/418) | **158 / 163** |
| `glm` | 264 | 60.2% (159) | 72.4% (191) | 65.6% (105/160) | 67 / 104 |
| `inkling` | 160 | 44.4% (71) | 71.9% (115) | 33.9% (42/124) | 56 / 36 |
| `super` | 157 | 36.3% (57) | 74.5% (117) | 32.1% (43/134) | 35 / 23 |
| Held-out failed runs | 481 | 47.6% (229) | 71.9% (346) | 43.4% (150/346) | 130 / 135 |

Quail's prompts in `queries/tag_failures.sql` were tuned on the 100 failed
runs in [`tuning_ids.json`](./tuning_ids.json). The held-out row covers the
other 481 failed runs, and `compare_reports.py` reports the row as
`held_out`.

## Language model comparison: Qwen4 and Qwen3.8

Every query labeled all 581 failed runs on one H100 SXM, with
`fsdatalab/quail` `main` at `d2e33619`. The current prompts are the prompts
in `queries/tag_failures.sql`; the earlier prompts are the prompts before
three rounds of fixes for Qwen4 on the 100 tuning runs.

| Language model | Prompts | Query time | Cost | Same cause | Same fault category | Held-out same cause | Held-out same fault category |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `qwen4-35b-a3b-fp8` (default) | current | 267.4 s | $0.29 | 49.4% | 72.8% | 47.6% | 71.9% |
| `qwen4-35b-a3b-fp8` | earlier | 325.9 s | $0.36 | 42.9% | 58.4% | 41.8% | 58.6% |
| `qwen3.8-27b-fp8` | current | 524.9 s | $0.58 | 56.8% | 77.1% | 54.3% | 76.5% |
| `qwen3.8-27b-fp8` | earlier | 497.7 s | $0.55 | 60.2% | 80.2% | 58.2% | 79.8% |

Qwen4 with the current prompts runs 2x faster than Qwen3.8 and agrees with
AutoFA less often. With the earlier prompts, Qwen4 found no cause in 274
failed runs, against 163 for AutoFA, mostly in runs that passed some tests
before failing. The fixes limit `no_supported_failure` to runs that passed 10
or more tests, name cue phrases for grader faults and owner compliance, and
add an `AI.IF` question for a single failed sample test on a problem that
accepts any valid answer. Run Qwen3.8 with
`modal run run.py --model qwen3.8-27b-fp8`.

## Detectors for new failure patterns

The detector results come from `qwen3.8-27b-fp8` on one H100 SXM, with
`fsdatalab/quail` `main` at `d3171d3c`, over all 4,086 runs. The steps follow
[`SKILL.md`](./SKILL.md).

```bash
modal run run.py --query induce            # round 1: AI.MAP over 45 failed runs
modal run run.py --query discover-panel    # rounds 2 and 3: a panel of 120 failed and 120 passed runs
modal run run.py --query discover          # final round: all 4,086 runs
```

1. **Round 1 (`--query induce`, 48.0 s, $0.05).** `AI.MAP` read 45 sampled
   failed runs ([`results/induced_hypotheses.csv`](./results/induced_hypotheses.csv))
   and found recurring patterns with no fixed list of causes: three distinct
   ways of hitting `max_output_tokens`, nonstandard outputs on problems with
   several valid answers, admitted heuristic shortcuts, worries about running
   time, long back-and-forth reasoning, and code or indexing bugs.
2. **Rounds 2 and 3 (`--query discover-panel`, 60.4 s, $0.07).** A panel of
   240 runs, half passed and half failed, rejected three noisy detectors:
   - `det_bounds_or_runtime_bug` and `det_core_logic_defect` reached 50.0%
     precision, no better than chance without running the program.
   - `det_explicit_complexity_gamble` reached 9.1% precision: 10 of its 11
     matches passed, because AI models that worry about time limits optimize
     enough to pass.
3. **Final round (`--query discover`, 607.0 s, 10,999,280 fresh tokens,
   $0.67).** Prefilters, cheap SQL conditions (`pf_multi_solution`,
   `pf_hedge_cue`, `pf_long_reasoning`) that skip runs before each `AI.IF`,
   cut the time from 776.8 s ($0.85) to 607.0 s ($0.67). The prefilters also
   raised the combined precision from 76.0% to 84.4%, against a 14.2% base
   failure rate.

### Detectors on all 4,086 runs ([`results/detector_summary.csv`](./results/detector_summary.csv))

Coverage is the share of failed runs a detector matches, and the
false-positive rate is the share of passed runs it matches. Precision is the
share of its matches that failed, and lift is precision over the 14.2% base
failure rate.

| Detector | Type | Matches (failed / passed) | Coverage | False-positive rate | Precision | Lift |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `det_indecisive_redraft_stall` | SQL | 146 (146 / 0) | 25.1% | 0.0% | 100.0% | 7.03x |
| `det_multi_solution_divergence` | SQL + `AI.IF` | 99 (91 / 8) | 15.7% | 0.2% | 91.9% | 6.46x |
| `det_unconverged_math_exhaustion` | SQL | 39 (39 / 0) | 6.7% | 0.0% | 100.0% | 7.03x |
| `det_degenerate_loop_truncation` | SQL | 30 (30 / 0) | 5.2% | 0.0% | 100.0% | 7.03x |
| `det_hedged_or_heuristic_submission` | SQL + `AI.IF` | 29 (28 / 1) | 4.8% | 0.0% | 96.6% | 6.79x |
| `det_unverified_thrashing_submission` | SQL + `AI.IF` | 118 (59 / 59) | 10.2% | 1.7% | 50.0% | 3.52x |
| **Any detector** | **6 detectors** | **424 (358 / 66)** | **61.6%** | **1.9%** | **84.4%** | **5.94x** |

### What causes and detectors show together

- **`glm-5.3-flash`.** 73.5% of `glm` failed runs hit `max_output_tokens`,
  and the detectors split them into three fixes.
  `det_indecisive_redraft_stall` (52.3% of `glm` failed runs) finds runs
  that already drafted code and needed better stopping.
  `det_degenerate_loop_truncation` (11.4%) finds runs that collapse into
  `: hmm` loops and need repetition control.
  `det_unconverged_math_exhaustion` (9.8%) finds hard math. Long reasoning
  alone does not predict failure for `glm`:
  `det_unverified_thrashing_submission` reaches 17.2% precision (0.89x
  lift), and 53 of its 64 `glm` matches passed.
- **`NVIDIA-Nemotron-3.5-Super`.** The detectors catch 43.9% of `super`
  failed runs at 90.8% precision (7.88x lift), from the trace alone.
  `det_unverified_thrashing_submission` covers 26.8% at 87.5% precision
  (7.59x lift), so long back-and-forth reasoning predicts failure for
  `super`, unlike for `glm`. `det_multi_solution_divergence` covers 20.4% at
  97.0% precision (8.41x), and `det_hedged_or_heuristic_submission` covers
  17.8% at 96.6% precision (8.38x).
- **`inkling-small`.** The detectors catch 37.5% of `inkling` failed runs at
  95.2% precision (8.11x lift) with a 0.2% false-positive rate.
  `det_multi_solution_divergence` covers 20.6% at 91.7% precision (7.80x).
