# Replicating NVIDIA AutoFA Failure Analysis in Quail SQL

NVIDIA released [AutoFA](https://github.com/NVIDIA/AutoFA)
([blog](https://huggingface.co/blog/nvidia/autofa)) to explain why AI models
fail evaluation runs. A run is one attempt by an AI model at one benchmark
problem, and a run can fail for reasons outside the model's control, such as a
grader (the program that checks the answer) rejecting a valid answer. AutoFA
labels each failed run with one of 53 causes from a fixed list, such as
`GRD-EQV` for a grader that rejected a valid answer, and quotes the passage of
the run that shows the cause. AutoFA asks OpenAI's `gpt-6.1-sol` through Codex,
a coding agent that reads the whole run in windows of up to 512,000
characters, in two passes. AutoFA's reports for its 581 failed LiveCodeBench
runs record 197.2 million input tokens and 1.68 million output tokens, about
339,000 input tokens per failed run. At OpenAI's published `gpt-6.1-sol`
prices, AutoFA's labeling costs **$36.50 to $411.19** for the 581 runs ($0.063
to $0.71 per failed run), depending on how many input tokens hit OpenAI's
prompt cache. AutoFA's reports record no labeling time.

The demo in `autofa-failure-tagging/` tests whether
[Quail](https://github.com/fsdatalab/quail) (a SQL engine running open-weight
LLMs on GPUs) can run AutoFA's labeling as one SQL query for much less. Quail
labels all 581 failed runs with `qwen4-35b-a3b-fp8` on one NVIDIA H100 GPU
(`$3.95` per hour on [Modal](https://modal.com)) in **100.8 seconds for
$0.11**, **330x cheaper** than AutoFA's lowest cost, and reads 44x fewer
tokens per failed run. Quail picks the same cause as AutoFA for **50.9%** of
failed runs and blames the same party (the AI model, the problem or grader,
the test harness, or nobody) for **73.5%**. Quail reads less because each
LiveCodeBench run is a single turn, so a fixed budget of 8,000 characters per
failed run holds what decides the cause: the grader's test results, the
model's reasoning, the submitted code, and the problem. ML engineers can
point the same query at a table of their own failed runs and edit the
plain-English causes without training a model.

## Example input and Quail output

LiveCodeBench is a benchmark of programming contest problems. For each
problem, an AI model writes a program, and a grader runs the program on tests
and compares its output with the expected output, character for character.
Each row of the `failed_traces` view holds one failed run in 8,000
characters, filled in priority order: the grader's test results first, then
the model's reasoning (its end, where the model settles on an approach or
loops, then its start, then its middle), then the submitted code, then the
problem statement, trimmed to its opening, its sample tests, and any sentence
saying that any valid answer is accepted. Quail evaluates `AI.CLASSIFY` (a SQL
function asking an LLM to pick one option from a list) on the row to pick the
cause, `AI.IF` (a SQL function asking an LLM a yes-or-no question) to check
whether the code does what the reasoning concluded, and `AI.EXTRACT` (a SQL
function asking an LLM to copy a passage out of text) to quote the evidence.

### Failed run `inkling:76:0`: the grader rejects a valid answer

The inkling-small model wrote a program for a problem that asks for pairs of
vertices to remove from a tree. The problem says "If there are multiple
solutions, you may print any of them." The program printed the pair `1 4`, and
the grader's test results show an expected output with the same pair in the
other order:

```text
Unit tests passed: 0 / 1
Error message: Wrong answer at output_line_idx=0: 1 4 != 4 1
Model stdout: 1 4
2 3
Expected stdout: 4 1
2 3
```

Quail returns the cause and a quote from the run:

```text
cause:    the grader rejected a valid answer (GRD-EQV)
evidence: "Wrong answer at output_line_idx=0: 1 4 != 4 1"
```

The grader accepted only one of several valid answers, so the failure is the
grader's fault, not the model's, and AutoFA gives the run the same cause. An
ML engineer reading the label fixes the grader instead of debugging the model.

### Failed run `glm:401:0`: the code drops what the reasoning concluded

The GLM model reasoned that the answer is the base count plus the best gain
over all values and windows, starting from a gain of 0, and checked the
examples by hand. The submitted code sets `best_gain = 0` but then compares
and returns `best`, a name it never sets, and the grader reports a crash:

```text
Unit tests passed: 0 / 1
Error message: Runtime Error
Exception / error detail: UnboundLocalError("cannot access local variable 'best' where it is not associated with a value")
```

Quail's `AI.IF` answers `TRUE` to "Does the code fail to implement the
conclusion of the reasoning?", and Quail returns:

```text
cause:    a reasoning failure outside the other reasoning causes (RSN-OTH)
evidence: "if mx > best:"
```

The algorithm in the reasoning is right, and only the code slipped, so the fix
is a code review step rather than a better algorithm. AutoFA gives the run the
same cause, with the explanation that `best_gain = 0` replaces the needed
`best = 0`.

## Quick start

Install and authenticate [Modal](https://modal.com) (a cloud service running
Python functions on GPUs), then label 15 failed runs or all 581 with
`qwen4-35b-a3b-fp8` on one NVIDIA H100 SXM GPU:

```bash
uv pip install modal
modal setup

cd autofa-failure-tagging
modal run run.py --limit 15   # 15 failed runs, 5 per AI model
modal run run.py              # all 581 failed runs
```

`modal run run.py` downloads AutoFA's runs and causes, runs
[`queries/tag_failures.sql`](./queries/tag_failures.sql), and writes
`labels.csv` (one cause and quote per failed run), `breakdown_by_model.csv`
(causes per AI model), and `comparison_vs_autofa.json` (agreement with AutoFA)
into `outputs/`. To read a failed run on your own machine without a GPU, run
`python download_data.py`, then `python run.py --inspect inkling:76:0`; a run
ID names the AI model, the problem, and the attempt number.

## Cost for 581 failed runs: Quail vs AutoFA

Quail measurements run on one Modal H100 SXM GPU (`$3.9492` per hour) with
`qwen4-35b-a3b-fp8` and `fsdatalab/quail` `main` at `d2e33619`
([`results/metrics.json`](./results/metrics.json)). AutoFA figures come from
the `judge_attempts` field of AutoFA's reports
(`eval_data/example_reports/*.html` at commit `06590648`), priced at OpenAI's
published [`gpt-6.1-sol` rates](https://developers.openai.com/api/docs/models/gpt-6.1-sol)
($2.00 per million input tokens, $0.10 per million cached input tokens, and
$10.00 per million output tokens).

| System | Hardware or service | Tokens per failed run | Time | Cost for 581 runs | Cost per failed run | Same cause as AutoFA | Same fault category as AutoFA |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Quail (`tag_failures.sql`)** | 1x H100 SXM ($3.95/hr) | 7,694 | 100.8 s | **$0.11** | $0.00019 | 50.9% (49.1% held out) | 73.5% (72.6% held out) |
| AutoFA (agentic Codex, `gpt-6.1-sol`) | OpenAI API | 339,422 | not recorded | $36.50–$411.19 | $0.063–$0.71 | Reference | Reference |

Column definitions:
- **System**: the labeling pipeline being compared.
- **Hardware or service**: where the language model runs, with the hourly GPU
  price used for Quail's cost.
- **Tokens per failed run**: for Quail, fresh tokens (tokens the GPU reads
  without reusing KV, the language model's cached attention state); for
  AutoFA, input tokens sent to OpenAI, cached or not.
- **Time**: query time, without the 59.4 s Quail takes to load its language
  model. AutoFA's reports record no labeling time.
- **Cost for 581 runs**: for Quail, query time in hours times the hourly GPU
  price; for AutoFA, the low end bills every input token at the cached rate
  and the high end bills none at the cached rate.
- **Same cause as AutoFA**: share of failed runs where Quail picks the same one
  of 54 causes as AutoFA: the 53 causes, plus `no_supported_failure` when no
  cause has evidence in the run.
- **Same fault category as AutoFA**: share of failed runs where Quail and
  AutoFA blame the same party.

Quail's prompts were tuned on 100 of the 581 failed runs, and the held-out
numbers cover the other 481. AutoFA's causes are themselves LLM labels, so
agreement measures how often two labelers match, not accuracy. AutoFA's coding
agent reads every token of a run, which matters for long multi-turn agent
runs; Quail's 330x lower cost comes from reading only the 8,000 characters
that decide a single-turn failure. [`DETAILS.md`](./DETAILS.md#character-budgets-on-the-tuning-runs)
compares budgets of 8,000, 15,000, and 30,000 characters.

## How the query works

`queries/failed_traces_view.sql` fills the 8,000-character budget into one
`trace_text` column in plain SQL, with no GPU work. `queries/tag_failures.sql`
then asks every question about `trace_text`:

```sql
WITH stage1 AS (
    SELECT t.*, AI.CLASSIFY(t.trace_text, [<6 groups of causes>]) AS failure_group
    FROM failed_traces t
)
SELECT s.id,
       CASE WHEN s.failure_group = 'reasoning'
                 AND AI.IF(PROMPT('<does the code fail to implement the reasoning?> {0}', s.trace_text))
            THEN 'RSN-OTH'
            WHEN s.failure_group = 'reasoning'
            THEN AI.CLASSIFY(s.trace_text, [<6 reasoning causes>])
            ...
       END AS failure_mode,
       AI.EXTRACT(s.trace_text, {'evidence': '<question>'})['evidence'] AS evidence
FROM stage1 s;
```

A first `AI.CLASSIFY` picks a group of causes, such as reasoning bugs,
stalling, or grader faults, and a second `AI.CLASSIFY` picks one cause within
the group. `AI.IF` questions decide when no cause has enough evidence, and
one `AI.IF` reads the submitted code against the reasoning: a run in the
reasoning group whose code does not implement what the reasoning concluded
gets `RSN-OTH`, the cause AutoFA uses for code slips. Quail holds the KV of
each run on the GPU across all the questions, so the GPU reads each run once
instead of once per question.

To label your own failed runs, point `queries/failed_traces_view.sql` at your
own columns and edit the causes and prompts in `queries/tag_failures.sql`.
Quail runs the same SQL on any supported local GPU after
`uv pip install quail-engine`; `run_pipeline` in [`run.py`](./run.py) shows
the Python calls.

See [`DETAILS.md`](./DETAILS.md) for the AutoFA cost derivation, what each AI
function reads, the character budgets tried on the tuning runs, the
mismatch check, every cause code, agreement per AI model, and detectors that find new failure patterns
across all 4,086 runs. [`SKILL.md`](./SKILL.md) tells a coding agent, such as
Claude Code, Codex, or Cursor, how to run the analysis with Quail SQL.

## Licensing and attribution

- The code in the folder is MIT-licensed (see the root [`LICENSE`](../LICENSE)).
- The cause codes and shortened (at most 25-word) descriptions in
  `queries/*.sql` are adapted from NVIDIA AutoFA's `taxonomy_v1.json`
  (CC-BY-4.0 AND Apache-2.0) and Scale AI's *Model or Harness? An
  Interaction-Centric Taxonomy for Localizing Agent Failures*
  (arXiv:2607.28802, CC-BY-4.0).
- The repository holds no copy of the LiveCodeBench runs or AutoFA's
  reports; `download_data.py` downloads them from `NVIDIA/AutoFA` at runtime.
  See the root [`THIRD_PARTY_NOTICES.md`](../THIRD_PARTY_NOTICES.md) for full
  notices.
