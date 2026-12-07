# Replicating NVIDIA AutoFA Failure Analysis in Quail SQL

ML engineers use [NVIDIA AutoFA](https://github.com/NVIDIA/AutoFA)
([blog](https://huggingface.co/blog/nvidia/autofa)) to diagnose why models fail
evaluation runs. A run is one model attempt on one benchmark problem. A run can
fail for reasons outside the model, such as a grader (the test script checking
the output) rejecting a valid answer. AutoFA assigns each failed run one of 53
causes from a fixed list and quotes the supporting evidence from the run. AutoFA
runs OpenAI's `gpt-6.1-sol` inside Codex (a coding agent) in two passes over the
full run, using windows of up to 512,000 characters. AutoFA's reports for 581
failed LiveCodeBench runs record 197.2 million input tokens and 1.68 million
output tokens, or about 339,000 input tokens per failed run. AutoFA's labeling
costs **$36.50 to $411.19** ($0.063 to $0.71 per failed run) at OpenAI's
published `gpt-6.1-sol` prices, depending on how many input tokens hit OpenAI's
prompt cache. AutoFA's reports record no labeling time.

[Quail](https://github.com/fsdatalab/quail) (a SQL engine running open-weight
large language models, or LLMs, on GPUs) runs AutoFA's labeling as one SQL query
for a fraction of the cost. Quail labels all 581 failed runs with
`qwen4-35b-a3b-fp8` on one NVIDIA H100 GPU (`$3.95` per hour on
[Modal](https://modal.com)) in **100.8 seconds for $0.11**, **330x cheaper**
than AutoFA's lowest cost. Quail reads 7,694 tokens per failed run (44x fewer
than AutoFA) by filling a fixed 8,000-character budget per failed run in
priority order: grader evidence, reasoning, submitted code, and problem
statement. Quail picks the same cause as AutoFA on **50.9%** of failed runs
(49.1% on the held-out split) and the same fault category (model, problem or
grader, test harness, or nobody) on **73.5%** (72.6% on the held-out split). ML
engineers can point the same SQL query at a table of their own failed runs and
edit the plain-English causes without training a model.

## Example input and Quail output

LiveCodeBench is a benchmark of programming contest problems. A model writes
submitted code for each problem, and a grader runs the submitted code on tests
and checks the output character by character.

The SQL view `failed_traces` fills an 8,000-character budget per failed run in
priority order:

1. **Grader evidence**: test counts, error message, and expected versus actual
   output.
2. **Reasoning**: the end of the reasoning first (where the model settles on an
   approach or loops), then the start, then the middle.
3. **Submitted code**: trimmed first when the budget is tight.
4. **Problem statement**: trimmed to the opening, sample input and output, and
   any sentence saying any valid answer is accepted.

Quail runs three AI SQL functions on each row of `failed_traces`. `AI.CLASSIFY`
asks an LLM to pick one option from a list to assign the cause. `AI.IF` asks an
LLM a yes-or-no question to check whether the submitted code implements what the
reasoning concluded. `AI.EXTRACT` asks an LLM to copy the supporting evidence
from the run.

### Failed run `inkling:76:0`: the grader rejects a valid answer

The `inkling-small` model produces submitted code for a problem asking for pairs
of vertices to remove from a tree. The problem statement says "If there are
multiple solutions, you may print any of them." The submitted code prints `1 4`
first, and the grader evidence shows the same pair in reverse order:

```text
Unit tests passed: 0 / 1
Error message: Wrong answer at output_line_idx=0: 1 4 != 4 1
Model stdout: 1 4
2 3
Expected stdout: 4 1
2 3
```

Quail labels the failed run and quotes the evidence:

```text
cause:    GRD-EQV (the grader rejected a valid answer)
evidence: "Wrong answer at output_line_idx=0: 1 4 != 4 1"
```

The grader accepts only one valid output, so the fault lies with the grader
rather than the model. AutoFA assigns the same cause. An ML engineer reading the
label fixes the grader instead of debugging the model.

### Failed run `glm:401:0`: the submitted code drops what the reasoning concluded

The `glm-5.3-flash` model derives an algorithm starting from a gain of `0`, and
checks the sample tests by hand in its reasoning. The submitted code initializes
`best_gain = 0` but compares and returns `best`, an undefined variable. The
grader evidence reports a crash:

```text
Unit tests passed: 0 / 1
Error message: Runtime Error
Exception / error detail: UnboundLocalError("cannot access local variable 'best' where it is not associated with a value")
```

Quail's reasoning-code mismatch check (`AI.IF`) answers `TRUE` because the
submitted code fails to implement what the reasoning concluded. Quail labels the
failed run and quotes the buggy line:

```text
cause:    RSN-OTH (other supported reasoning failure)
evidence: "if mx > best:"
```

The reasoning finds the right algorithm and only the submitted code slips.
AutoFA assigns the same cause and notes `best_gain = 0` replaces the needed
`best = 0`.

## Quick start

Install and authenticate [Modal](https://modal.com) (a cloud service running
Python functions on GPUs), then label 15 failed runs or all 581 failed runs with
`qwen4-35b-a3b-fp8` on one NVIDIA H100 SXM GPU:

```bash
uv pip install modal
modal setup

cd autofa-failure-tagging
modal run run.py --limit 15   # 15 failed runs, 5 per model
modal run run.py              # all 581 failed runs
```

`modal run run.py` downloads AutoFA's runs and causes, runs
[`queries/tag_failures.sql`](./queries/tag_failures.sql), and writes three files
into `outputs/`: `labels.csv` (one cause and evidence per failed run),
`breakdown_by_model.csv` (causes per model), and `comparison_vs_autofa.json`
(agreement with AutoFA). Run `python download_data.py` and
`python run.py --inspect inkling:76:0` to read a failed run locally without a
GPU. Each run ID names the model, the problem ID, and the attempt number.

## Cost for 581 failed runs: Quail vs AutoFA

Quail runs on one Modal H100 SXM GPU (`$3.9492` per hour) with
`qwen4-35b-a3b-fp8` and `fsdatalab/quail` `main` at `d2e33619`
([`results/metrics.json`](./results/metrics.json)). AutoFA token counts come
from the `judge_attempts` field of AutoFA's reports
(`eval_data/example_reports/*.html` at commit `06590648`), priced at OpenAI's
published [`gpt-6.1-sol` rates](https://developers.openai.com/api/docs/models/gpt-6.1-sol)
($2.00 per million input tokens, $0.10 per million cached input tokens, and
$10.00 per million output tokens).

| System | Hardware or service | Tokens per failed run | Time | Cost for 581 runs | Cost per failed run | Same cause as AutoFA | Same fault category as AutoFA |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Quail (`tag_failures.sql`)** | 1x H100 SXM ($3.95/hr) | 7,694 | 100.8 s | **$0.11** | $0.00019 | 50.9% (49.1% held out) | 73.5% (72.6% held out) |
| AutoFA (agentic Codex, `gpt-6.1-sol`) | OpenAI API | 339,422 | not recorded | $36.50–$411.19 | $0.063–$0.71 | Reference | Reference |

Column definitions:
- **System**: the labeling pipeline.
- **Hardware or service**: where the LLM runs, with the hourly GPU price for
  Quail.
- **Tokens per failed run**: fresh tokens (tokens read without reusing KV, the
  LLM's cached attention state) for Quail, and total input tokens sent to OpenAI
  for AutoFA.
- **Time**: query execution time, excluding the 59.4 s Quail spends loading the
  LLM. AutoFA's reports record no labeling time.
- **Cost for 581 runs**: query time in hours times hourly GPU price for Quail.
  AutoFA's low end prices all input tokens at the cached rate, and AutoFA's high
  end prices no input tokens at the cached rate.
- **Same cause as AutoFA**: share of failed runs where Quail picks the same
  cause out of 54 options (53 causes plus `no_supported_failure`).
- **Same fault category as AutoFA**: share of failed runs where Quail and AutoFA
  assign the same fault category (model, problem or grader, test harness, or
  nobody).

Prompt tuning uses 100 of the 581 failed runs (`tuning_ids.json`), and the
held-out split holds the remaining 481 failed runs. AutoFA's causes are LLM labels, so
agreement measures labeler match rate rather than ground-truth accuracy. AutoFA
reads every token of a run, which matters for long multi-turn agent runs. Quail
reaches 330x lower cost by reading an 8,000-character budget per single-turn
(one prompt, one response) run.
[`DETAILS.md`](./DETAILS.md#character-budgets-on-the-tuning-split) compares
budgets of 8,000, 15,000, and 30,000 characters, compact in-order reasoning,
two-pass escalation, and the reasoning-code mismatch check.

## How the query works

`queries/failed_traces_view.sql` fills the 8,000-character budget into one
`trace_text` column in plain SQL, with no GPU work. `queries/tag_failures.sql`
then runs every AI function on `trace_text`:

```sql
WITH stage1 AS (
    SELECT t.*, AI.CLASSIFY(t.trace_text, [<6 groups of causes>]) AS failure_group
    FROM failed_traces t
)
SELECT s.id,
       CASE WHEN s.failure_group = 'reasoning'
                 AND AI.IF(PROMPT('<does the submitted code fail to implement the reasoning?> {0}', s.trace_text))
            THEN 'RSN-OTH'
            WHEN s.failure_group = 'reasoning'
            THEN AI.CLASSIFY(s.trace_text, [<6 reasoning causes>])
            ...
       END AS failure_mode,
       AI.EXTRACT(s.trace_text, {'evidence': '<question>'})['evidence'] AS evidence
FROM stage1 s;
```

A first `AI.CLASSIFY` assigns a group of causes, such as reasoning, context, or
grader. A second `AI.CLASSIFY` picks one cause inside the group. Three `AI.IF`
checks abstain with `no_supported_failure` when the run lacks evidence. A fourth
`AI.IF` checks whether the submitted code implements what the reasoning
concluded, and assigns `RSN-OTH` (the cause AutoFA uses for code slips) when a
reasoning-group run fails the check. Quail shares KV across every AI function on
`trace_text`, so the GPU reads each run once rather than once per question.

Point `queries/failed_traces_view.sql` at your own columns and edit the causes
and prompts in `queries/tag_failures.sql` to label your own failed runs. Quail
runs the same SQL on any supported local GPU after `uv pip install quail-engine`
(see `run_pipeline` in [`run.py`](./run.py)).

[`DETAILS.md`](./DETAILS.md) holds the AutoFA cost calculation, the character
budget comparison, the reasoning-code mismatch results, all cause codes,
per-model agreement, and detectors across all 4,086 runs.
[`SKILL.md`](./SKILL.md) guides a coding agent (Claude Code, Codex, or Cursor)
through running the workflow in Quail SQL.

## Licensing and attribution

- Code in `autofa-failure-tagging/` uses the MIT license (see
  [`LICENSE`](../LICENSE)).
- Cause codes and shortened descriptions (at most 25 words) in `queries/*.sql`
  adapt NVIDIA AutoFA's `taxonomy_v1.json` (CC-BY-4.0 AND Apache-2.0) and Scale
  AI's *Model or Harness? An Interaction-Centric Taxonomy for Localizing Agent
  Failures* (arXiv:2607.28802, CC-BY-4.0).
- The repository stores no LiveCodeBench runs or AutoFA reports;
  `download_data.py` downloads them from `NVIDIA/AutoFA` at runtime (see
  [`THIRD_PARTY_NOTICES.md`](../THIRD_PARTY_NOTICES.md)).
